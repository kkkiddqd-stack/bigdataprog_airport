from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parent.parent
FW = (str(ROOT / "data" / "curated" / "flight_weather" / "*" / "*.parquet"))
TA = (str(ROOT / "data" / "curated" / "turnaround" / "*.parquet"))
GOLD = (ROOT / "data" / "gold")
con = duckdb.connect(str(ROOT / "data" / "airport.duckdb"))
con.sql(f"""
CREATE OR REPLACE TABLE dim_w_hour AS
SELECT DISTINCT obs_ts,ta, rn, ws, hm,vis_km, low_vis,freezing,strong_wind, precip, rain_p, bad_weather
FROM read_parquet('{FW}', hive_partitioning=true);

CREATE TABLE IF NOT EXISTS fact_flight (
    flight_date DATE,
    direction VARCHAR, 
    fid VARCHAR,
    flightId VARCHAR,
    airline	VARCHAR,
	airport	VARCHAR,
	airportCode	VARCHAR,
    terminalId	VARCHAR,
    typeOfFlight VARCHAR,
	aircraftRegNo VARCHAR,
	aircraftSubtype	VARCHAR,
	sche_ts	TIMESTAMP,
	est_ts	TIMESTAMP,
	delay_min DOUBLE,
	status VARCHAR,
	is_delayed	BOOLEAN,
	w_hour	TIMESTAMP,
    PRIMARY KEY (direction, fid)
);
CREATE TABLE IF NOT EXISTS fact_turnaround (
	flight_date	DATE,
	fid	VARCHAR,
	flightId VARCHAR,
	aircraftRegNo VARCHAR,
	prev_flightId VARCHAR,
	prev_sche_ts TIMESTAMP,
	sche_ts	TIMESTAMP,
	plan_min DOUBLE,
	prev_delay_min	DOUBLE,
	delay_min DOUBLE,
	is_delayed BOOLEAN,
	w_hour TIMESTAMP,
    PRIMARY KEY (fid)
);
CREATE TABLE IF NOT EXISTS etl_log (
	run_id VARCHAR,
	table_name VARCHAR,
	rows_in	INTEGER,
	loaded INTEGER,
	loaded_at TIMESTAMP,
    PRIMARY KEY (run_id, table_name)
);
""")
from datetime import datetime, timezone
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
dates = [r[0] for r in con.execute(f"SELECT DISTINCT flight_date FROM read_parquet('{FW}', hive_partitioning=true) ORDER BY 1").fetchall()]
def load_idempotent(dt):
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM fact_flight WHERE flight_date = ?", [dt])          
        con.execute(f"""INSERT INTO fact_flight
                        SELECT flight_date ,direction ,fid ,flightId ,airline,airport,airportCode,terminalId,typeOfFlight,aircraftRegNo ,aircraftSubtype,sche_ts	,est_ts,delay_min,status,is_delayed,w_hour	
                        FROM read_parquet('{FW}', hive_partitioning=true)
                        WHERE flight_date = ?""", [dt])                             
        con.execute("DELETE FROM fact_turnaround WHERE flight_date = ?", [dt])      
        con.execute(f"""INSERT INTO fact_turnaround
                        SELECT flight_date,fid,flightId,aircraftRegNo,prev_flightId,prev_sche_ts,sche_ts,plan_min,prev_delay_min,delay_min,is_delayed,w_hour,
                        FROM read_parquet('{TA}')
                        WHERE flight_date = ?""", [dt])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise

for dt in dates:
    load_idempotent(dt)
for name in ["summary", "q1_hour", "q1_band", "q2_prop", "q2_turn", "q3", "q3_band"]:
    path = str(GOLD / name / "*.parquet")
    con.execute(f"CREATE OR REPLACE TABLE gold_{name} AS SELECT * FROM read_parquet('{path}')")
    n = dict(zip(["rows_in", "loaded"], con.execute(f"""
        SELECT (SELECT count(*) FROM read_parquet('{path}')),
               (SELECT count(*) FROM gold_{name})""").fetchall()[0]))
    con.execute("INSERT INTO etl_log VALUES (?, ?, ?, ?, now())",
                [RUN_ID, f"gold_{name}", n["rows_in"], n["loaded"]])
con.sql("""
CREATE OR REPLACE VIEW v_flight AS
SELECT f.*, w.ta, w.rn, w.vis_km, w.low_vis, w.rain_p
FROM fact_flight f
JOIN dim_w_hour w ON f.w_hour = w.obs_ts
WHERE f.status = '완료'
""")
print(con.execute("SELECT count(*) FROM v_flight").fetchall())
n = dict(zip(["rows_in", "loaded"], con.execute(f"""
    SELECT (SELECT count(*) FROM read_parquet('{FW}', hive_partitioning=true)),
           (SELECT count(*) FROM fact_flight)""").fetchall()[0]))
con.execute("INSERT INTO etl_log VALUES (?, ?, ?, ?, now())",
            [RUN_ID, "fact_flight", n["rows_in"], n["loaded"]])
n = dict(zip(["rows_in", "loaded"], con.execute(f"""
    SELECT (SELECT count(*) FROM read_parquet('{TA}')),
           (SELECT count(*) FROM fact_turnaround)""").fetchall()[0]))
con.execute("INSERT INTO etl_log VALUES (?, ?, ?, ?, now())",
            [RUN_ID, "fact_turnaround", n["rows_in"], n["loaded"]])
n = dict(zip(["rows_in", "loaded"], con.execute(f"""
    SELECT (SELECT count(*) FROM (SELECT DISTINCT obs_ts FROM read_parquet('{FW}', hive_partitioning=true))),
           (SELECT count(*) FROM dim_w_hour)""").fetchall()[0]))
con.execute("INSERT INTO etl_log VALUES (?, ?, ?, ?, now())",
            [RUN_ID, "dim_w_hour", n["rows_in"], n["loaded"]])

con.sql("SELECT * FROM etl_log ORDER BY loaded_at").show(max_rows=30)
log = {t: (r, l) for t, r, l in con.execute(
    "SELECT table_name, rows_in, loaded FROM etl_log WHERE run_id = ?", [RUN_ID]).fetchall()}
runs = con.execute("SELECT count(DISTINCT run_id) FROM etl_log").fetchall()[0][0]
print(runs)
validation = {
    "rows_match": len(log) == 10 and all(r == l for r, l in log.values()),
    "no_duplicate": log["fact_flight"][1] == log["fact_flight"][0]
                    and log["fact_turnaround"][1] == log["fact_turnaround"][0],
}
print(validation)