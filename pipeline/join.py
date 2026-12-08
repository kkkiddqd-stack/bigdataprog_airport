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
    .appName("join")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "Asia/Seoul")
    .config("spark.sql.ansi.enabled", "true")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

def latest_result(sub):
    runs = sorted(p for p in (ROOT / "results").iterdir() if (p / sub).exists())
    return runs[-1]

FLIGHTS_RUN = latest_result("clean/flights")
WEATHER_RUN = latest_result("clean/weather")
print(FLIGHTS_RUN.name, WEATHER_RUN.name)
flights = spark.read.parquet(str(FLIGHTS_RUN / "clean" / "flights"))
weather = spark.read.parquet(str(WEATHER_RUN / "clean" / "weather"))

flights = flights.withColumn("w_hour", F.date_trunc("hour", "sche_ts"))
weather = weather.drop("coll_ts")

no_match = flights.join(weather, flights.w_hour == weather.obs_ts, "left_anti").count()
null = flights.filter(F.col("w_hour").isNull()).count()
dup = weather.groupBy("obs_ts").count().filter(F.col("count") > 1).count()
print(no_match)
print(null)
print(dup)
fw = flights.join(F.broadcast(weather), flights.w_hour == weather.obs_ts, "left")
f_count = flights.count()
join_count = fw.count()
match_count = fw.filter(F.col("obs_ts").isNotNull()).count()
print(f_count)
print(join_count)
print(match_count)
from pyspark.sql import Window
ac = (fw.filter(F.col("aircraftRegNo").isNotNull()))
prev_flight = Window.partitionBy("aircraftRegNo").orderBy("sche_ts", "direction")
turn = (ac
        .withColumn("prev_direction", F.lag("direction").over(prev_flight))
        .withColumn("prev_flightId", F.lag("flightId").over(prev_flight))
        .withColumn("prev_sche_ts", F.lag("sche_ts").over(prev_flight))
        .withColumn("prev_delay_min", F.lag("delay_min").over(prev_flight))
        .withColumn("prev_status", F.lag("status").over(prev_flight))
        .withColumn("plan_min", F.expr("timestampdiff(MICROSECOND, prev_sche_ts, sche_ts)") / 60_000_000))
turnaround = (turn.filter((F.col("direction") == "departure")&(F.col("prev_direction") == "arrival")&(F.col("plan_min") > 0) & (F.col("plan_min") <= 720)& (F.col("prev_status") == "완료")))

dep = ac.filter(F.col("direction") == "departure").count()
pair = turnaround.count()
print(dep)
print(pair)
fw.write.mode("overwrite").partitionBy("flight_date").parquet(str(ROOT / "data" / "curated" / "flight_weather"))
turnaround.write.mode("overwrite").parquet(str(ROOT / "data" / "curated" / "turnaround"))
CURATED = ROOT / "data" / "curated"        

fw_back = spark.read.parquet(str(CURATED / "flight_weather")).select(*fw.columns)
ta_back = spark.read.parquet(str(CURATED / "turnaround")).select(*turnaround.columns)

validation = {
    "join_rows": join_count == f_count, "weather_match_all": match_count == join_count,                         
    "fw": fw_back.count() == join_count and fw.exceptAll(fw_back).count() == 0 and fw_back.exceptAll(fw).count() == 0,
    "turnaround": ta_back.count() == pair and turnaround.exceptAll(ta_back).count() == 0 and ta_back.exceptAll(turnaround).count() == 0,
}

POLICY = {"version": "join_1","weather_key": "obs_ts", "join": "flight left join weather)",
          "pre_join_check": {"no_match": 0, "null": 0, "dup": 0},"turnaround": "같은 기체에서 직전 편이 도착, 직전 도착 결항 제외",
          "turnaround_null_aircraft": "aircraftRegNo NULL 제외"}
metrics = {"run_id": RUN_ID, "flight": f_count, "join_count": join_count, "weather_matched": match_count,
           "departures": dep, "pair": pair,"pair_rate": round(pair / dep, 4)}
for name, obj in (("join_metrics.json", metrics), ("join_policy.json", POLICY),("join_validation.json", validation)):
    (RESULT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(metrics, ensure_ascii=False, indent=2))
print(json.dumps(validation, ensure_ascii=False, indent=2))
fw.filter(F.col("obs_ts").isNull()).groupBy("flight_date").count().orderBy("flight_date").show()
print("기상 최대 시각:", weather.agg(F.max("obs_ts")).first()[0])
print("항공편 날짜 범위:", fw.agg(F.min("flight_date"), F.max("flight_date")).first())