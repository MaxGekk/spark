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
 * One output over a limit of one method, cut into a chain of groups (VARKA-776). The size loop asks
 * {@link #cut} for an output that is a group of its own and still over the byte budget, and the
 * emission asks it for an output over its depth cap, in place of declining either.
 *
 * <p>A cut at node {@code X} of output {@code o} appends a <i>hidden output</i>, the root
 * {@code X}, and rewrites {@code o}'s tree with every {@code X} replaced by a <i>hidden column</i>,
 * a {@link ColumnRef} of an ordinal past the kernel's real inputs. The hidden output writes its
 * values and its validity bits to two planes of the kernel's scratch, and the hidden column reads
 * them as a column with nulls. Hidden outputs are the last outputs and hidden columns the last
 * columns, so every array a caller passes keeps its meaning, and the pieces are ordinary groups the
 * driver runs in order, loop after loop and epilogue after epilogue, so a piece finds every row its
 * producer stored. No vector crosses a call: a value crosses as a plane of the batch's length.
 */
final class VarkaOutputChain {

  private VarkaOutputChain() {}

  /** The most hidden columns a kernel takes: each is two planes of the batch in the scratch. */
  static final int MAX_LINKS = 8;

  /**
   * What an emission knows of its chain: the real inputs and outputs the caller passes arrays
   * for, the word an output that was cut had when it was a pure function of the inputs' bitmaps
   * (the driver's bitmap pass still writes it, over the real inputs), and the depth cap of each
   * piece, its output's own: a piece that holds no port would otherwise take the lane's cap,
   * shorter than the one the tree was admitted under. {@link #NONE} for a kernel with no chain,
   * whose hidden ordinals are past any ordinal.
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
   * {@code chain}, or empty where none helps: a shape the chain does not cover, or no node whose
   * cut makes both pieces smaller than the whole - lighter by {@link VarkaEmitBudget#weightOf}, or
   * with {@code byDepth} shallower, which is what an output over its depth cap is cut by.
   */
  static Optional<Cut> cut(List<VarkaVectorIR> outputs, int o, int numInputs, Analysis analysis,
      Chain chain, boolean byDepth) {
    VarkaEmitOptions options = analysis.options;
    VarkaVectorIR root = outputs.get(o);
    if (options.methodByteBudget() == 0 || !options.validityByBitmap()
        || chain.links(numInputs) >= MAX_LINKS
        || numInputs >= VarkaEmitBudget.MAX_INPUTS || analysis.narrowGroups() != 1
        || analysis.lanes == 0 || !stridesAsPlane(analysis.lane) || root instanceof Cond
        || VarkaVectorIR.writesBitmaps(root)) {
      return Optional.empty();
    }
    // Nothing in the tree may be guarded: a guard under an arm condemns by the lanes the arm
    // selects, which the piece that holds the guard alone cannot know (VARKA-79 3.3).
    Set<VarkaVectorIR> tree = new LinkedHashSet<>();
    Analysis.collectReached(root, tree);
    if (tree.stream().anyMatch(analysis.refusals::containsKey)) {
      return Optional.empty();
    }
    VarkaVectorIR best = choose(root, tree, analysis, byDepth);
    if (best == null) {
      return Optional.empty();
    }
    List<VarkaVectorIR> rewritten = new ArrayList<>(outputs);
    rewritten.set(o, substitute(root, best, new ColumnRef(numInputs, best.laneType()),
        new HashMap<>()));
    rewritten.add(best);
    Map<Integer, WordExpr> words = new HashMap<>(chain.words());
    Map<Integer, Integer> caps = new HashMap<>(chain.caps());
    int cap = caps.getOrDefault(o, VarkaEmitBudget.chainDepthCap(options, root));
    caps.put(o, cap);
    caps.put(outputs.size(), cap);
    boolean first = chain == Chain.NONE;
    // The word an output has before its first cut: once its tree holds a hidden column, its word
    // is over an ordinal the caller passes no bitmap for.
    boolean uncut = (analysis.columns.get(root) & ~analysis.userInputBits()) == 0L;
    if (uncut && !(!first && chain.hiddenOutput(o)) && analysis.pureWord.get(root) != null) {
      words.put(o, analysis.pureWord.get(root));
    }
    return Optional.of(new Cut(List.copyOf(rewritten), numInputs + 1,
        new Chain(first ? numInputs : chain.realInputs(),
            first ? outputs.size() : chain.realOutputs(), words, caps)));
  }

  /** Whether a value of {@code lane} takes one plane of the scratch at the drive lane's stride. */
  private static boolean stridesAsPlane(Lane lane) {
    return lane.byteStride == Long.BYTES;
  }

  /**
   * The node whose cut leaves the smaller larger piece, or null where no cut makes both pieces
   * smaller than the tree. A candidate is a value node with operands, not the root, whose lane
   * takes a plane and has the drive lane's count. The producer is the node's subtree; the consumer
   * is the root's tree with the node a leaf. A piece is as heavy as its nodes' weights, or as high
   * as its tree {@code byDepth}.
   */
  private static VarkaVectorIR choose(VarkaVectorIR root, Set<VarkaVectorIR> tree,
      Analysis analysis, boolean byDepth) {
    VarkaVectorIR best = null;
    long bestLarger = size(root, null, byDepth);
    for (VarkaVectorIR node : tree) {
      Lane lane = Lane.of(node.laneType());
      if (node == root || node instanceof Cond || VarkaVectorIR.childrenOf(node).length == 0
          || changesLane(node)
          || !stridesAsPlane(lane) || !analysis.sameCount(lane)
          || (!byDepth && VarkaEmitBudget.weightOf(node) <= 0)) {
        continue;
      }
      long larger = Math.max(size(node, null, byDepth), size(root, node, byDepth));
      if (larger < bestLarger) {
        best = node;
        bestLarger = larger;
      }
    }
    return best;
  }

  /**
   * Whether {@code node} reads its operand at another lane: a reinterpretation, a conversion or a
   * widening or narrowing. A hidden output of one stores a vector C2 did not keep out of the heap
   * (the haversine kernel cut at a reinterpretation boxed a vector a lane group in every piece),
   * so such a node is passed over for the node below or above it.
   */
  private static boolean changesLane(VarkaVectorIR node) {
    return node instanceof VarkaVectorIR.ReinterpretLane
        || node instanceof VarkaVectorIR.ConvertLane || node instanceof VarkaVectorIR.WidenLane
        || node instanceof VarkaVectorIR.NarrowLane;
  }

  /** The weight or the height of {@code from}'s tree, with {@code leaf} a leaf if it is given. */
  private static long size(VarkaVectorIR from, VarkaVectorIR leaf, boolean byDepth) {
    if (byDepth) {
      return height(from, leaf, new HashMap<>());
    }
    Set<VarkaVectorIR> nodes = new HashSet<>();
    reachAvoiding(from, leaf, nodes);
    return nodes.stream().mapToLong(VarkaEmitBudget::weightOf).sum();
  }

  /** The height of {@code node} as the analysis counts it, a leaf and {@code leaf} being 0. */
  private static int height(VarkaVectorIR node, VarkaVectorIR leaf,
      Map<VarkaVectorIR, Integer> memo) {
    if (node.equals(leaf)) {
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
