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
       avg(CAST(is_delayed AS INTEGER)) AS delay_rate,
       avg(CAST(rain_p AS INTEGER)) AS rain_share
FROM v_flight
WHERE direction = ?
GROUP BY flight_date
ORDER BY flight_date
"""
TOP_AIR = """
SELECT airline,
       count(*) AS flights,
       avg(CAST(is_delayed AS INTEGER)) AS delay_rate,
       rank() OVER (ORDER BY avg(CAST(is_delayed AS INTEGER)) DESC) AS rk
FROM v_flight
WHERE direction = ?
GROUP BY airline
HAVING count(*) >= 30
QUALIFY rk <= ?
ORDER BY rk
"""