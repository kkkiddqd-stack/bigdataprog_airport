HOURLY = """
SELECT * FROM gold_q1_hour
WHERE direction = ?
ORDER BY sched_hour
"""
SUMMARY = """
SELECT * FROM gold_summary
ORDER BY direction
"""
PROP = """
SELECT * FROM gold_q2_turn
ORDER BY turn_bin, pre_delayed
"""
WEATHER = """
SELECT * FROM gold_q3_band
WHERE direction = ?
ORDER BY hour_band, rain_p
"""

DAILY = """
SELECT flight_date,
       count(*) AS flights,
       avg(is_delayed::INT) AS delay_rate,
       avg(rain_p::INT) AS rain_share
FROM v_flight
WHERE direction = ?
GROUP BY flight_date
ORDER BY flight_date
"""
TOP_AIR = """
SELECT airline,
       count(*) AS flights,
       avg(is_delayed::INT) AS delay_rate,
       rank() OVER (ORDER BY avg(is_delayed::INT) DESC) AS rk
FROM v_flight
WHERE direction = ?
GROUP BY airline
HAVING count(*) >= 30
QUALIFY rk <= ?
ORDER BY rk
"""
if __name__ == "__main__":
    from pathlib import Path
    import duckdb
    con = duckdb.connect(str(Path(__file__).resolve().parent.parent / "data" / "airport.duckdb"), read_only=True)
    print(con.execute(SUMMARY).df())
    print(con.execute(HOURLY, ["departure"]).df().head())
    print(con.execute(PROP).df())
    print(con.execute(WEATHER, ["departure"]).df().head())
    print(con.execute(DAILY, ["departure"]).df())
    print(con.execute(TOP_AIR, ["departure", 5]).df())