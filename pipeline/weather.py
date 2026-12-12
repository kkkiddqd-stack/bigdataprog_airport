import os, sys, json, platform, subprocess, time
from pathlib import Path
from datetime import datetime, timezone
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark import StorageLevel

ROOT = Path(__file__).resolve().parent.parent
assert (ROOT / "data/raw/weather_asos").exists()
INPUT_PATH = (ROOT / "data" / "raw" / "weather_asos" / "*" / "*.json.gz")
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
RESULT = ROOT / "results" / RUN_ID
RESULT.mkdir(parents=True, exist_ok=False)
 
spark = (SparkSession.builder.master("local[2]")
    .appName("weather")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "Asia/Seoul")
    .config("spark.sql.ansi.enabled", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
bron = spark.read.json(INPUT_PATH.as_posix())
bron.printSchema()
print(bron.count())
print(len(list((ROOT / "data/raw/weather_asos").rglob("*.json.gz"))))

sel1 = bron.select(
    F.col("meta.collected_at"),
    F.col("meta.date"),
    F.explode("items").alias("w"),
)

sel2 = sel1.select(
    F.col("collected_at"),
    F.col("date"),
    
    F.col("w.*")
)
print(sel2.count())

row = sel2.agg(
    F.count("*").alias("rows"),                                
    F.count(F.when(F.col("ta").isNull() | (F.col("ta") == ""), 1)).alias("ta_null"), 
    F.count(F.when(F.col("rn").isNull() | (F.col("rn") == ""), 1)).alias("rn_null"), 
    F.count(F.when(F.col("ws").isNull() | (F.col("ws") == ""), 1)).alias("ws_null"), 
    F.count(F.when(F.col("vs").isNull() | (F.col("vs") == ""), 1)).alias("vs_null"), 
    F.count(F.when(F.col("hm").isNull() | (F.col("hm") == ""), 1)).alias("hm_null"), 
    F.count(F.when(F.col("dsnw").isNull() | (F.col("dsnw") == ""), 1)).alias("dsnw_null"), 
    F.count(F.when(F.length(F.col("tm")) != 16, 1)).alias("rmnot_16"), 
).first()
print(row)
sel2.groupBy("taQcflg").count().orderBy("taQcflg").show()
sel2.groupBy("rnQcflg").count().orderBy("rnQcflg").show()
sel2.groupBy("wsQcflg").count().orderBy("wsQcflg").show()
sel2.groupBy("hmQcflg").count().orderBy("hmQcflg").show()
sel2.groupBy("tm").count().groupBy("count").count().show()

sel2.filter(F.col("rnQcflg") == "9").select("tm", "rn", "rnQcflg").orderBy("tm").show(40)
sel2.filter(F.col("rn") != "").select("tm", "rn", "rnQcflg").orderBy("tm").show()
w= (sel2
    .drop("dsnw")
    .withColumn("obs_ts", F.to_timestamp("tm", "yyyy-MM-dd HH:mm"))
    .withColumn("ta",F.col("ta").cast("double"))
    .withColumn("ws",F.col("ws").cast("double"))
    .withColumn("vs",F.col("vs").cast("double"))
    .withColumn("hm",F.col("hm").cast("double"))
    .withColumn("coll_ts", F.to_timestamp("collected_at"))
    .withColumn("rn", F.when(F.col("rnQcflg") == "9",None).when(F.col("rn") == "", 0.0).otherwise(F.col("rn").cast("double"))))
print(w)
fail = w.filter(F.col("tm").isNotNull() & F.col("obs_ts").isNull()).count()
print(fail)
w.groupBy(F.col("rn").isNull()).count().show()
from pyspark.sql import Window
w_window = Window.partitionBy("obs_ts").orderBy(F.desc("coll_ts"))
latest = w.withColumn("row_no", F.row_number().over(w_window)).filter(F.col("row_no") == 1).drop("row_no")

w_flag = (latest
    .withColumn("vis_km", F.col("vs") / 100)
    .withColumn("low_vis", F.col("vis_km") < 5)
    .withColumn("freezing",F.col("ta") <= 0)
    .withColumn("strong_wind",F.col("ws") >= 10)
    .withColumn("precip",F.col("rn") > 0)
    .withColumn("rain_p",(F.coalesce(F.col("precip"), F.lit(False))) | (F.col("rn").isNull() ))
    .withColumn("bad_weather",(F.col("low_vis"))| (F.col("freezing")) | (F.col("strong_wind")) |(F.col("rain_p"))))

flag = w_flag.agg(
    F.count("*").alias("hours"),
    F.sum(F.col("low_vis").cast("int")).alias("f_low_vis"),
    F.sum(F.col("freezing").cast("int")).alias("f_freezing"),
    F.sum(F.col("strong_wind").cast("int")).alias("f_strong_wind"),
    F.sum(F.col("precip").cast("int")).alias("f_precip"),
    F.sum(F.col("bad_weather").cast("int")).alias("bad_weather"),
).first()
print(flag)
w_flag = w_flag.select("obs_ts","ta","rn","ws","hm","vis_km","low_vis","freezing","strong_wind","precip","rain_p","bad_weather")

w_flag.write.mode("errorifexists").parquet(str(RESULT / "clean" / "weather"))

reloaded = spark.read.parquet(str(RESULT / "clean" / "weather")).select(*w_flag.columns)
clean_n = w_flag.count()
distinct_hours = w_flag.select("obs_ts").distinct().count()
days = w_flag.select(F.to_date("obs_ts")).distinct().count()
reloaded_n = reloaded.count()
clean_minus = w_flag.exceptAll(reloaded).count()
reloaded_minus = reloaded.exceptAll(w_flag).count()
print("reloaded 행수:", reloaded_n, "/ clean_n:", clean_n, "/ 날짜:", days)
POLICY = {"version": "weather_1","source": "기상청 ASOS 시간자료","key": "obs_ts",
          "dedup": "같은 시각은 coll_ts가 가장 늦은 1건","rn": "플래그 9 → NULL(결측), 빈 값 → 0, 그 외 숫자",
          "dsnw": "삭제","vis_km": "vs/100","flags": {"low_vis": "vis_km<5", "freezing": "ta <= 0","strong_wind": "ws >= 10", "precip": "rn > 0"},
          "rain_p": "rn>0 또는 rn 결측","bad_weather": "low_vis or freezing or strong_wind"}
validation = {"one_row_per_hour": clean_n == distinct_hours,"full_days": clean_n == days * 24,                 
              "roundtrip_rows": reloaded_n == clean_n,"roundtrip_multiset": clean_minus == 0 and reloaded_minus == 0}
metrics = {"run_id": RUN_ID, "raw_files": bron.count(), "exploded": sel2.count(),
           "clean_hours": clean_n, "days": days,"flag_hours": flag.asDict()}
for name, obj in (("weather_metrics.json", metrics), ("weather_policy.json", POLICY),("weather_validation.json", validation)):
    (RESULT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(validation, ensure_ascii=False, indent=2))
print("결과 폴더:", RESULT)