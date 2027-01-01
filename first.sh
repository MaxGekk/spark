#!/bin/bash
# Copies an installed PySpark to a tmpfs, where the newest file is listed first, puts
# datasketches-memory there last, and runs the query on the copy.
h=$("$1/bin/python" -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))'); t=/dev/shm/$2; mkdir -p $t; cp -r "$h" $t/
j=$(ls $t/pyspark/jars/datasketches-memory-*.jar); cp $j /tmp/ds.jar; rm $j; cp /tmp/ds.jar $j
ls -U $t/pyspark/jars | grep -nE '^(datasketches-memory|spark-catalyst_)'
for f in $j $t/pyspark/jars/spark-catalyst_*.jar; do echo "$(basename $f): $(unzip -l $f | grep -c 'memory/internal/ResourceImpl.class' || true) copies"; done
if SPARK_HOME=$t/pyspark PYTHONPATH=$t "$1/bin/python" "$(dirname "$0")/check.py" > /tmp/out.txt 2>&1; then echo "RESULT $2 works"; else echo "RESULT $2 FAILS"; fi
grep -E 'Caused by.*Unsupported|ESTIMATE' /tmp/out.txt | sort -u | head -3; [ "$2" = 4.2.1 ] || grep -q ESTIMATE /tmp/out.txt || { tail -30 /tmp/out.txt; exit 1; }
