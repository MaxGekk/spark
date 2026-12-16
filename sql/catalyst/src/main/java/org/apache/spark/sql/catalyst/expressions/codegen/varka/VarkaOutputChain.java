/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.catalyst.expressions.codegen.varka;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.apache.spark.sql.catalyst.expressions.codegen.varka.Analysis.WordExpr;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.ColumnRef;
import org.apache.spark.sql.catalyst.expressions.codegen.varka.VarkaVectorIR.Cond;

/**
 * One output over the method budget, cut into a chain of groups (VARKA-776). The size loop asks
 * {@link #cut} when an output is a group of its own and still over the budget, and the emission
 * asks it for an output over its depth cap, in place of declining either.
 *
 * <p>A cut at node {@code X} of output {@code o} appends a <i>hidden output</i>, the root
 * {@code X}, which the kernel's scratch holds one plane of, and rewrites {@code o}'s tree with
 * every {@code X} replaced by a <i>hidden column</i>: a {@link ColumnRef} of an ordinal past the
 * kernel's real inputs, read from that plane. Hidden outputs are the last outputs and hidden
 * columns the last columns, so every array a caller passes keeps its meaning, and the pieces are
 * ordinary groups the driver runs in order, loop after loop and epilogue after epilogue, so a
 * piece finds every row its producer stored. No vector crosses a call: a value crosses as a plane
 * of the batch's length.
 *
 * <p><b>Why the word needs nothing.</b> A masked consumer that loads {@code X} never visits its
 * subtree, so {@code X}'s validity word is not computed there; the hidden column's word is the
 * constant all-true. That is sound where the output's own word is a pure AND of input words, which
 * the driver's bitmap pass writes from the original tree before any loop runs ({@link Chain#words
 * the original word}): a lane valid at the output has every input word set, so every word below
 * it is set and the hidden column's constant is the true one, and a lane not valid is undefined
 * by the engine contract. The same argument needs no node to read a word for a value (a
 * {@code greatest}, an {@code IfElse}), which is why the output's word being pure and uniform is
 * required, and no guard to condemn a lane by a garbage value, which is why no node of the tree
 * may be guarded. Only a floating lane is cut, where no checked operation reads a word.
 */
final class VarkaOutputChain {

  private VarkaOutputChain() {}

  /** The most hidden columns a kernel takes: each is a plane of the batch in the scratch. */
  static final int MAX_LINKS = 8;

  /**
   * What an emission knows of its chain: the real inputs and outputs the caller passes arrays
   * for, the original word of each output that was cut where it was pure, and the depth cap of
   * each piece, which is its output's own: a piece that holds no port would otherwise take the
   * lane's cap, shorter than the one the tree was admitted under. {@link #NONE} for a kernel
   * with no chain, whose hidden ordinals are past any ordinal.
   */
  record Chain(int realInputs, int realOutputs, Map<Integer, WordExpr> words,
      Map<Integer, Integer> caps) {
    static final Chain NONE = new Chain(Integer.MAX_VALUE, Integer.MAX_VALUE, Map.of(), Map.of());

    Chain {
      words = Map.copyOf(words);
      caps = Map.copyOf(caps);
    }

    boolean hiddenInput(int ordinal) {
      return ordinal >= realInputs;
    }

    boolean hiddenOutput(int output) {
      return output >= realOutputs;
    }

    /** The hidden columns (equally, the hidden outputs) of a kernel of {@code numInputs}. */
    int links(int numInputs) {
      return this == NONE ? 0 : numInputs - realInputs;
    }
  }

  /** What one cut leaves: the outputs with the new hidden one, and the chain describing them. */
  record Cut(List<VarkaVectorIR> outputs, int numInputs, Chain chain) {}

  /**
   * The cut of output {@code o} of {@code outputs}, as analysed by {@code analysis} under
   * {@code chain}, or empty where none helps: a shape the argument above does not cover, or no
   * node whose cut makes both pieces smaller than the whole - lighter by the weights of
   * {@link VarkaEmitBudget#weightOf}, or with {@code byDepth} shallower, which is what an output
   * over its depth cap is cut by.
   */
  static Optional<Cut> cut(List<VarkaVectorIR> outputs, int o, int numInputs, Analysis analysis,
      Chain chain, boolean byDepth) {
    VarkaEmitOptions options = analysis.options;
    VarkaVectorIR root = outputs.get(o);
    int links = chain.links(numInputs);
    if (!options.validityByBitmap() || !options.cse() || links >= MAX_LINKS
        || numInputs >= VarkaEmitBudget.MAX_INPUTS || analysis.narrowGroups() != 1
        || analysis.lanes == 0 || analysis.lane.byteStride != Long.BYTES || root instanceof Cond
        || VarkaVectorIR.writesBitmaps(root)) {
      return Optional.empty();
    }
    boolean hidden = chain != Chain.NONE && chain.hiddenOutput(o);
    // Nothing in the tree may be guarded: a guard under an arm condemns by the lanes the arm
    // selects, which the piece that holds the guard alone cannot know (VARKA-79 3.3).
    Set<VarkaVectorIR> tree = new LinkedHashSet<>();
    Analysis.collectReached(root, tree);
    for (VarkaVectorIR node : tree) {
      if (analysis.refusals.containsKey(node)) {
        return Optional.empty();
      }
    }
    VarkaVectorIR best =
        byDepth ? chooseByDepth(root, tree, analysis) : choose(root, tree, analysis);
    if (best == null) {
      return Optional.empty();
    }
    ColumnRef column = new ColumnRef(numInputs, best.laneType());
    List<VarkaVectorIR> rewritten = new ArrayList<>(outputs);
    rewritten.set(o, substitute(root, best, column, new HashMap<>()));
    rewritten.add(best);
    Map<Integer, WordExpr> words = new HashMap<>(chain.words());
    Map<Integer, Integer> caps = new HashMap<>(chain.caps());
    int cap = caps.getOrDefault(o, VarkaEmitBudget.chainDepthCap(options, root));
    caps.put(o, cap);
    caps.put(outputs.size(), cap);
    int realInputs = chain == Chain.NONE ? numInputs : chain.realInputs();
    int realOutputs = chain == Chain.NONE ? outputs.size() : chain.realOutputs();
    if (!hidden && !words.containsKey(o)) {
      // The word the output had before its first cut, where it was a pure function of the inputs'
      // bitmaps: the driver's bitmap pass still writes it, over the real inputs.
      WordExpr word = analysis.pureWord.get(root);
      if (word != null) {
        words.put(o, word);
      }
    }
    return Optional.of(new Cut(List.copyOf(rewritten), numInputs + 1,
        new Chain(realInputs, realOutputs, words, caps)));
  }

  /**
   * The node whose cut leaves the lightest heavier piece, or null where no cut makes both pieces
   * lighter than the tree. A candidate is a value node of the drive lane with operands - not the
   * root, a leaf or a condition. The producer is the node's subtree; the consumer is every node
   * the root reaches without passing the node, with the node itself a leaf.
   */
  private static VarkaVectorIR choose(VarkaVectorIR root, Set<VarkaVectorIR> tree,
      Analysis analysis) {
    long total = 0;
    for (VarkaVectorIR node : tree) {
      total += VarkaEmitBudget.weightOf(node);
    }
    VarkaVectorIR best = null;
    long bestHeavier = total;
    for (VarkaVectorIR node : tree) {
      if (node == root || node instanceof Cond || VarkaVectorIR.childrenOf(node).length == 0
          || Lane.of(node.laneType()).byteStride != Long.BYTES
          || !analysis.sameCount(Lane.of(node.laneType()))
          || VarkaEmitBudget.weightOf(node) <= 0) {
        continue;
      }
      Set<VarkaVectorIR> below = new HashSet<>();
      Analysis.collectReached(node, below);
      Set<VarkaVectorIR> above = new HashSet<>();
      reachAvoiding(root, node, above);
      long producer = 0;
      for (VarkaVectorIR n : below) {
        producer += VarkaEmitBudget.weightOf(n);
      }
      long consumer = 0;
      for (VarkaVectorIR n : above) {
        consumer += VarkaEmitBudget.weightOf(n);
      }
      long heavier = Math.max(producer, consumer);
      if (heavier < bestHeavier) {
        best = node;
        bestHeavier = heavier;
      }
    }
    return best;
  }

  /**
   * The node whose cut leaves the shallower deeper piece, or null where no cut makes both pieces
   * shallower than the tree: the producer is the node's subtree, the consumer the rest with the
   * node a leaf. The same candidates as {@link #choose}.
   */
  private static VarkaVectorIR chooseByDepth(VarkaVectorIR root, Set<VarkaVectorIR> tree,
      Analysis analysis) {
    Map<VarkaVectorIR, Integer> heights = new HashMap<>();
    int whole = height(root, null, heights);
    VarkaVectorIR best = null;
    int bestDeeper = whole;
    for (VarkaVectorIR node : tree) {
      if (node == root || node instanceof Cond || VarkaVectorIR.childrenOf(node).length == 0
          || Lane.of(node.laneType()).byteStride != Long.BYTES
          || !analysis.sameCount(Lane.of(node.laneType()))) {
        continue;
      }
      int producer = height(node, null, heights);
      int consumer = height(root, node, new HashMap<>());
      int deeper = Math.max(producer, consumer);
      if (deeper < bestDeeper) {
        best = node;
        bestDeeper = deeper;
      }
    }
    return best;
  }

  /** The height of {@code node} as the analysis counts it, a leaf being 0 and {@code leaf} one. */
  private static int height(VarkaVectorIR node, VarkaVectorIR leaf,
      Map<VarkaVectorIR, Integer> memo) {
    if (leaf != null && node.equals(leaf)) {
      return 0;
    }
    Integer known = memo.get(node);
    if (known != null) {
      return known;
    }
    VarkaVectorIR[] children = VarkaVectorIR.childrenOf(node);
    int deepest = 0;
    for (VarkaVectorIR child : children) {
      deepest = Math.max(deepest, height(child, leaf, memo));
    }
    int h = children.length == 0 ? 0 : 1 + deepest;
    memo.put(node, h);
    return h;
  }

  /** The nodes {@code from} reaches without entering {@code avoid}, which is left out. */
  private static void reachAvoiding(VarkaVectorIR from, VarkaVectorIR avoid,
      Set<VarkaVectorIR> into) {
    if (from.equals(avoid) || !into.add(from)) {
      return;
    }
    for (VarkaVectorIR child : VarkaVectorIR.childrenOf(from)) {
      reachAvoiding(child, avoid, into);
    }
  }

  /** {@code node} with every {@code target} replaced by {@code by}. */
  private static VarkaVectorIR substitute(VarkaVectorIR node, VarkaVectorIR target,
      VarkaVectorIR by, Map<VarkaVectorIR, VarkaVectorIR> memo) {
    if (node.equals(target)) {
      return by;
    }
    VarkaVectorIR done = memo.get(node);
    if (done != null) {
      return done;
    }
    VarkaVectorIR[] children = VarkaVectorIR.childrenOf(node);
    boolean changed = false;
    for (int i = 0; i < children.length; i++) {
      VarkaVectorIR c = substitute(children[i], target, by, memo);
      changed |= !c.equals(children[i]);
      children[i] = c;
    }
    VarkaVectorIR out = changed ? VarkaVectorIR.withChildren(node, children) : node;
    memo.put(node, out);
    return out;
  }

  /**
   * The groups in the order the driver must run them: each hidden output's group before the
   * groups that read its column, the real outputs' groups last. A hidden output reads the hidden
   * columns its tree holds, whose outputs are the ones with the same position among the hidden.
   */
  static List<List<Integer>> ordered(List<List<Integer>> groups, List<VarkaVectorIR> outputs,
      Chain chain) {
    if (chain == Chain.NONE) {
      return groups;
    }
    Map<Integer, Integer> rank = new HashMap<>();
    for (int o = outputs.size() - 1; o >= chain.realOutputs(); o--) {
      rank(o, outputs, chain, rank);
    }
    List<List<Integer>> sorted = new ArrayList<>(groups);
    sorted.sort((a, b) -> Integer.compare(rank.getOrDefault(a.get(0), Integer.MAX_VALUE),
        rank.getOrDefault(b.get(0), Integer.MAX_VALUE)));
    return sorted;
  }

  /** The depth of hidden output {@code o}: one past the deepest hidden output it reads. */
  private static int rank(int o, List<VarkaVectorIR> outputs, Chain chain,
      Map<Integer, Integer> rank) {
    Integer known = rank.get(o);
    if (known != null) {
      return known;
    }
    Set<VarkaVectorIR> tree = new HashSet<>();
    Analysis.collectReached(outputs.get(o), tree);
    int depth = 0;
    for (VarkaVectorIR node : tree) {
      if (node instanceof ColumnRef c && chain.hiddenInput(c.ordinal())) {
        int producer = chain.realOutputs() + (c.ordinal() - chain.realInputs());
        depth = Math.max(depth, 1 + rank(producer, outputs, chain, rank));
      }
    }
    rank.put(o, depth);
    return depth;
  }
}
