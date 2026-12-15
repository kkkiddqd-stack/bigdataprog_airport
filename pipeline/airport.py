import os, sys, json, platform, subprocess, time
from pathlib import Path
from datetime import datetime, timezone
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark import StorageLevel
ROOT = Path.cwd().resolve()
INPUT_PATH = (ROOT / "data" / "raw" / "flights" / "*" / "*" / "*.json.gz")
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
RESULT = ROOT / "results" / RUN_ID
RESULT.mkdir(parents=True, exist_ok=False)
 
spark = (SparkSession.builder.master("local[2]")
    .appName("flights")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "Asia/Seoul")
    .config("spark.sql.ansi.enabled", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

bron = spark.read.json(str(INPUT_PATH))
bron.printSchema()

sel1 = bron.select(
    F.col("meta.collected_at"),F.col("meta.direction"),F.col("meta.search_date"),F.col("meta.mode"), F.col("meta.total_count"), F.explode("items").alias("flight"),
)

sel2 = sel1.select(
    F.col("collected_at"), F.col("direction"), F.col("search_date"),
    F.col("flight.fid"), F.col("flight.flightId"),F.col("flight.airline"),F.col("flight.airport"),
    F.col("flight.airportCode"),F.col("flight.terminalId"),F.col("flight.typeOfFlight"),F.col("flight.aircraftRegNo"),
    F.col("flight.aircraftSubtype"),F.col("flight.codeshare"), F.col("flight.masterFlightId"),F.col("flight.remark"),
    F.col("flight.scheduleDatetime"),F.col("flight.estimatedDatetime"),
)

sel2.printSchema()
sel2.show(3, truncate=False)

row = sel2.agg(
    F.count("*").alias("rows"),                                
    F.count(F.when(F.col("remark").isNull(), 1)).alias("remark_null"), 
    F.count(F.when(F.col("scheduleDatetime").isNull(), 1)).alias("scheDt_null"),
    F.count(F.when(F.col("estimatedDatetime").isNull(), 1)).alias("estDt_null"),
).first()
print(row)
sel2.groupBy("remark").count().orderBy("remark").show()
sel2.groupBy("codeshare").count().orderBy("codeshare").show()
sel2.groupBy("direction" ,"fid").count().groupBy("count").count().show()
sel2.groupBy("search_date", "remark").count().orderBy("search_date", "remark").show(50)

t= (sel2
    .withColumn("sche_ts", F.to_timestamp("scheduleDatetime" , "yyyyMMddHHmm"))
     .withColumn("est_ts",F.to_timestamp("estimatedDatetime", "yyyyMMddHHmm"))
    .withColumn("coll_ts", F.to_timestamp("collected_at"))
     .withColumn("flight_date", F.to_date("search_date","yyyyMMdd")))
row2 = t.agg(                               
    F.count(F.when((F.col("scheduleDatetime").isNotNull())&(F.col("sche_ts").isNull()), 1)), 
    F.count(F.when((F.col("estimatedDatetime").isNotNull())&(F.col("est_ts").isNull()), 1)), 
    F.count(F.when((F.col("collected_at").isNotNull())&(F.col("coll_ts").isNull()), 1)),
    F.count(F.when((F.col("search_date").isNotNull())&(F.col("flight_date").isNull()), 1))  
).first()
print(row2)
t.select("scheduleDatetime", "sche_ts", "estimatedDatetime", "est_ts").show(3, truncate=False)

master = (t.filter(F.col("codeshare") == 'Master'))

slave = (t.filter(F.col("codeshare") == 'Slave'))
master.createOrReplaceTempView("master")
slave.createOrReplaceTempView("slave")
orp = spark.sql(""" SELECT * FROM slave s LEFT ANTI JOIN master m ON (s.masterFlightId == m.flightId) AND (s.direction == m.direction) AND (s.sche_ts == m.sche_ts) AND (s.coll_ts == m.coll_ts)""")
print(orp.count())
print(master.count())
print(slave.count())

from pyspark.sql import Window
latest_window = Window.partitionBy("direction", "fid").orderBy(F.desc("coll_ts"))
latest =master.withColumn("rn", F.row_number().over(latest_window)).filter(F.col("rn") == 1).drop("rn")
print(master.groupBy("direction", "flightId", "sche_ts").agg(F.countDistinct("fid").alias("n_fid")).filter(F.col("n_fid") > 1).count())
print(latest.count())
print(master.select("direction", "fid").distinct().count())
final  = (latest.filter(F.to_date("coll_ts") > F.col("flight_date")))
final.groupBy("remark").count().orderBy("remark").show()

val = (final.withColumn("delay_min", F.expr("timestampdiff(MICROSECOND, sche_ts, est_ts) / 60000000.0").cast("double"))
    .withColumn("status", F.when(F.col("remark") =="결항","취소").when((F.col("remark") == "출발") | (F.col("remark") == "도착"), "완료").otherwise("other"))
    .withColumn("is_delayed", F.when(F.col("status")=="완료",F.col("delay_min")>=15).otherwise(F.lit(None))))
print(val.count())
row = val.agg(
    F.min("delay_min").alias("min"),
    F.max("delay_min").alias("max"),
    F.avg("delay_min").alias("avg"),
    F.count(F.when(F.col("delay_min") >= 300, 1)).alias("over_300"),
    F.count(F.when(F.col("delay_min") <= -60, 1)).alias("under_-60"),
).first()
print(row)
val.filter((F.col("delay_min") >= 300)|(F.col("delay_min") <= -60)).show()

check = val.withColumn("reason", F.when((F.col("delay_min") < -180)| (F.col("delay_min") > 1440),"지연 범위밖").when(F.col("status") =="other", "처리 규칙에 x").otherwise(F.lit(None)))
clean = (check.filter(F.col("reason").isNull())).drop("reason")
quarantine = (check.filter(F.col("reason").isNotNull()))
print(clean.count() )
print(quarantine.count())

clean = clean.drop("codeshare", "masterFlightId", "scheduleDatetime", "estimatedDatetime", "collected_at", "search_date")
clean.write.mode("overwrite").partitionBy("flight_date").parquet(str(ROOT / "data" / "clean" / "flights"))
quarantine.write.mode("overwrite").parquet(str(ROOT / "data" / "quarantine" / "flights"))

reloaded = spark.read.parquet(str( ROOT / "data" / "clean" / "flights")).select(*clean.columns)

final_n = final.count()                                
clean_n = clean.count()                                
quarantine_n = quarantine.count()                      
reloaded_n = reloaded.count()                          
clean_minus = clean.exceptAll(reloaded).count()        
reloaded_minus = reloaded.exceptAll(clean).count()     
print(reloaded_n)
print(clean_n)
print(clean_minus)
print(reloaded_minus)
POLICY = {"version": "airport_1","key": "direction,fid ","codeshare": "only master",
          "snapshot": "latest coll_ts","final_rule": "수집 날짜 > 운항날짜","delay_min": "est_ts-sche_ts",
          "delay_threshold_min": 15,"허용 딜레이 레인지": [-180, 1440],"cancelled": "is_delayed null값","국내선": "포함","극단값": "극단값 유지"}
validation = {"row_conservation": final_n == clean_n + quarantine_n,"roundtrip_rows": reloaded_n == clean_n,                               
              "roundtrip_multiset": clean_minus == 0 and reloaded_minus == 0}       
metrics = {"run_id": RUN_ID,"raw_n": bron.count(), "sel2": sel2.count(), "master": master.count(),
           "latest": latest.count(), "final": final_n, "clean": clean_n, "quarantine": quarantine_n}
for name, obj in (("flights_metrics.json", metrics), ("flights_policy.json", POLICY),("flights_validation.json", validation)):
    (RESULT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(validation, ensure_ascii=False, indent=2))
print(RESULT)