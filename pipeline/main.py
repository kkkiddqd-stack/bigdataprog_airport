import os, sys, json, platform, subprocess, time
from pathlib import Path
from datetime import datetime, timezone
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark import StorageLevel

ROOT = Path(__file__).resolve().parent.parent
assert (ROOT / "data/raw/flights").exists()
INPUT_PATH = (ROOT / "data" / "raw" / "flights" / "*" / "*" / "*.json.gz")
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
RESULT = ROOT / "results" / RUN_ID
RESULT.mkdir(parents=True, exist_ok=False)
 
spark = (SparkSession.builder.master("local[2]")
    .appName("Project_flights")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "Asia/Seoul")
    .config("spark.sql.ansi.enabled", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

bron = spark.read.json(INPUT_PATH.as_posix())
bron.printSchema()

sel1 = bron.select(
    F.col("meta.collected_at"),
    F.col("meta.direction"),
    F.col("meta.search_date"),
    F.col("meta.mode"),
    F.col("meta.total_count"),
    F.explode("items").alias("flight"),
)

sel2 = sel1.select(
    F.col("collected_at"),
    F.col("direction"),
    F.col("search_date"),
    F.col("mode"),
    F.col("total_count"),
    F.col("flight.*")
)

sel2.printSchema()
sel2.show(3, truncate=False)

row = sel2.agg(
    F.count("*").alias("rows"),                                
    F.count(F.when(F.col("remark").isNull(), 1)).alias("remark_null"), 
    F.count(F.when(F.col("tmp1").isNull(), 1)).alias("tmp1_null"), 
    F.count(F.when(F.col("tmp2").isNull(), 1)).alias("tmp2_null"),  
    F.count(F.when(F.col("scheduleDatetime").isNull(), 1)).alias("scheduleDt_null"),
    F.count(F.when(F.col("estimatedDatetime").isNull(), 1)).alias("estimatedDt_null"),
    F.count(F.when(F.length(F.col("scheduleDatetime")) != 12, 1)).alias("sche_12"), 
    F.count(F.when(F.length(F.col("estimatedDatetime")) != 12, 1)).alias("est_12"), 
).first()
print(row)
sel2.groupBy("remark").count().orderBy("remark").show()
sel2.groupBy("codeshare").count().orderBy("codeshare").show()
sel2.groupBy("direction", "fid").count().groupBy("count").count().show()
sel2.groupBy("search_date", "remark").count().orderBy("search_date", "remark").show(50)

t= (sel2
    .drop("tmp1" , "tmp2")
    .withColumn("sche_ts", F.to_timestamp("scheduleDatetime" , "yyyyMMddHHmm"))
     .withColumn("est_ts",F.to_timestamp("estimatedDatetime", "yyyyMMddHHmm"))
    .withColumn("coll_ts", F.to_timestamp("collected_at"))
    .withColumn("flight_date", F.to_date("search_date","yyyyMMdd")))
print(t)
row2 = t.agg(                               
    F.count(F.when((F.col("scheduleDatetime").isNotNull())&(F.col("sche_ts").isNull()), 1)), 
    F.count(F.when((F.col("estimatedDatetime").isNotNull())&(F.col("est_ts").isNull()), 1)), 
    F.count(F.when((F.col("collected_at").isNotNull())&(F.col("coll_ts").isNull()), 1)),
    F.count(F.when((F.col("search_date").isNotNull())&(F.col("flight_date").isNull()), 1))  
).first()
print(row2)
t.select("scheduleDatetime", "sche_ts", "estimatedDatetime", "est_ts").show(3, truncate=False)