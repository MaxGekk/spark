from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
r = s.sql("SELECT hll_sketch_estimate(hll_sketch_agg(col)) FROM VALUES (1), (2) t(col)").collect()
print("ESTIMATE", r[0][0])
