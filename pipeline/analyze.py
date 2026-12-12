import os, sys, json, platform, subprocess, time
from pathlib import Path
from datetime import datetime, timezone
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ["PYSPARK_PYTHON"] = sys.executable
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark import StorageLevel

ROOT = Path(__file__).resolve().parent.parent
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
RESULT = ROOT / "results" / RUN_ID
RESULT.mkdir(parents=True, exist_ok=False)
 
spark = (SparkSession.builder.master("local[2]")
    .appName("analyze")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "Asia/Seoul")
    .config("spark.sql.ansi.enabled", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

fw = spark.read.parquet(str(ROOT / "data" / "curated" / "flight_weather"))
ta = spark.read.parquet(str(ROOT / "data" / "curated" / "turnaround"))
done = (fw.filter(F.col("status") == "완료").withColumn("sched_hour", F.hour("sche_ts")))
ta_done = (ta.filter(F.col("status") == "완료").withColumn("sched_hour", F.hour("sche_ts")))
print(fw.count())
print(done.count())
print(fw.count()-done.count())
print(ta.count())
print(ta_done.count())
fw.printSchema()
q1_hour = done.groupBy("direction", "sched_hour").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)
q1_hour.orderBy("direction", "sched_hour").show(48)
n = done.count()
q1_sum = q1_hour.agg(F.sum("flights")).first()[0]
print(n , q1_sum)
summary = done.groupby("direction").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)
summary.show(truncate=False)
ta2 = ta_done.withColumn("pre_delayed", F.col("prev_delay_min") >= 15).withColumn("turn_bin", F.when(F.col("plan_min") < 60, "1) 60분 미만").when(F.col("plan_min") < 120, "2) 60~120분").otherwise("3) 120분 이상"))

q2_prop = ta2.groupBy("pre_delayed").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)
q2_turn = ta2.groupBy("turn_bin", "pre_delayed").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)
share = (ta2
         .filter(F.col("is_delayed"))                                        
         .agg(F.count("*").alias("delayed_dep"),
              F.sum(F.col("pre_delayed").cast("int")).alias("from"))
              .first())
print(share["delayed_dep"], share["from"],f"({share['from'] / share['delayed_dep']:.1%})")
q2_prop.show(truncate=False)
q2_turn.orderBy("turn_bin", "pre_delayed").show(truncate=False)

done = done.withColumn("hour_band", F.when(F.col("sched_hour") < 6, "1)0~5시").when(F.col("sched_hour") < 12, "2)6~11시").when(F.col("sched_hour") < 17, "3)12~16시").when(F.col("sched_hour") < 22, "4)17~21시").otherwise("5)22~23"))
q1_band = done.groupBy("direction", "hour_band").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)
q1_band.orderBy("direction", "hour_band").show(48)
n2 = done.count()
q1_sum2 = q1_band.agg(F.sum("flights")).first()[0]
print(n2 , q1_sum2)

done.groupBy("bad_weather", "low_vis", "freezing", "strong_wind","rain_p").count().show()

(done.filter(F.col("bad_weather"))
     .groupBy("low_vis", "freezing")
     .agg(F.count("*").alias("flights"),
          F.countDistinct("flight_date").alias("days"),
          F.countDistinct("w_hour").alias("hours"))
     .show())

(done.filter(F.col("low_vis"))
     .groupBy("flight_date")
     .agg(F.count("*").alias("flights"),
          F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"))
     .orderBy("flight_date")
     .show())
q3 = done.groupBy("direction", "rain_p", "low_vis").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)
q3_band = done.groupBy("direction", "hour_band", "rain_p").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay")

)

q3.orderBy("direction", "rain_p", "low_vis").show()
q3_band.orderBy("direction", "hour_band", "rain_p").show(30)
q4 = done.filter(F.col("flight_date") != "2026-12-05").groupBy("direction", "low_vis", "freezing").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay"))
q4.orderBy("direction", "low_vis", "freezing").show()

precip = done.groupBy("direction", "precip").agg(
    F.count("*").alias("flights"),
    F.avg(F.col("is_delayed").cast("int")).alias("delay_rate"),
    F.avg("delay_min").alias("avg_delay"),
    F.percentile_approx("delay_min", 0.5).alias("median_delay"),
    F.max("delay_min").alias("max_delay"))
precip.orderBy("direction", "precip").show()
done.filter(F.col("precip")).agg(F.countDistinct("flight_date").alias("days"),
                                 F.countDistinct("w_hour").alias("hours")).show()
done.filter(F.col("precip").isNull()).groupBy("flight_date").count().orderBy("flight_date").show()
GOLD = ROOT / "data" / "gold"
tables = {"summary": summary, "q1_hour": q1_hour, "q1_band": q1_band,
          "q2_prop": q2_prop, "q2_turn": q2_turn, "q3": q3, "q3_band": q3_band}

for name, df in tables.items():
    df.write.mode("overwrite").parquet(str(GOLD / name))

n_done, n_pairs = done.count(), ta2.count()
expect = {"summary": n_done, "q1_hour": n_done, "q1_band": n_done,
          "q2_prop": n_pairs, "q2_turn": n_pairs, "q3": n_done, "q3_band": n_done}

validation = {}
for name, df in tables.items():
    back = spark.read.parquet(str(GOLD / name))
    validation[name] = (back.count() == df.count()
                        and back.agg(F.sum("flights")).first()[0] == expect[name])

POLICY = {"version": "analyze_1", "target": "status == 완료", "delay_threshold_min": 15,
          "pre_delayed": "prev_delay_min >= 15","turn_bin": "<60 / 60~120 / >=120",
          "hour_band": "0~5 / 6~11 / 12~16 / 17~21 / 22~23","weather": "strong_wind 제외, freezing 1일 사례",
          "median": "percentile_approx","gold_check": "실수 집계값 재계산 차이 때문"}
metrics = {"run_id": RUN_ID, "done": n_done, "pairs": n_pairs,"delayed_dep": share["delayed_dep"], "from": share["from"], "share": round(share["from"] / share["delayed_dep"], 4)}

for name, obj in (("analysis_metrics.json", metrics), ("analysis_policy.json", POLICY),("analysis_validation.json", validation)):
    (RESULT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(metrics, ensure_ascii=False, indent=2))
print(json.dumps(validation, ensure_ascii=False, indent=2))