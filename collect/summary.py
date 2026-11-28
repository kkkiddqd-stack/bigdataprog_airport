# [AI 작성] 생성형 AI(Claude)로 작성한 수집(API 호출) 코드 — 프로젝트 가이드라인상 AI 허용 범위
"""수집 기록(manifest) 요약: 출처, 수집 일시·범위, 누락 사항을 JSON으로 정리.

python -m collect.summary   →  data/manifest/collection_summary.json

데이터 내용(운항·기상 값)은 읽지 않고, 수집 실행 기록만 집계함.
(가이드라인: "데이터의 출처, 수집 일시, 기준 시점, 수집 범위와 누락 사항을 기록")
"""
import json
from collections import defaultdict
from datetime import datetime, timedelta

from collect.common import MANIFEST, now_kst

SOURCES = [
    {"name": "flights", "provider": "인천국제공항공사",
     "dataset": "인천국제공항공사_항공기 운항 현황 상세 조회",
     "url": "https://www.data.go.kr/data/15140153/openapi.do",
     "endpoint": "https://apis.data.go.kr/B551177/statusOfAllFltDeOdp/{getFltArrivalsDeOdp|getFltDeparturesDeOdp}",
     "params": {"searchdtCode": "S (예정시간 기준)", "searchFrom": "0000", "searchTo": "2400",
                "passengerOrCargo": "P (여객)", "numOfRows": 1000},
     "reference_time": "searchDate = 운항 예정일 (KST)",
     "note": "조회일 기준 D-3~D+6만 제공 → 누적 수집"},
    {"name": "weather_asos", "provider": "기상청",
     "dataset": "기상청_지상(종관, ASOS) 시간자료 조회서비스",
     "url": "https://www.data.go.kr/data/15057210/openapi.do",
     "endpoint": "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList",
     "params": {"dataCd": "ASOS", "dateCd": "HR", "stnIds": "112 (인천)"},
     "reference_time": "tm = 관측 시각 (KST, 매 정시)",
     "note": "전날까지 과거 자료 조회 가능 → 누락 시 재수집 가능"},
]


def read_jsonl(name: str) -> list[dict]:
    p = MANIFEST / f"{name}.jsonl"
    if not p.exists():
        return []
    return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]


def summarize_flights(recs: list[dict]) -> dict:
    if not recs:
        return {"runs": 0}
    by_date = defaultdict(lambda: defaultdict(lambda: {"snapshots_ok": 0, "last_collected_at": None,
                                                        "last_total_count": None, "last_n_items": None}))
    hourly_ok = defaultdict(set)  # 'YYYY-MM-DDTHH' -> {arrival, departure}
    errors = []
    for r in recs:
        if r.get("status") == "ok":
            d = by_date[r["search_date"]][r["direction"]]
            d["snapshots_ok"] += 1
            if not d["last_collected_at"] or r["collected_at"] > d["last_collected_at"]:
                d.update(last_collected_at=r["collected_at"], last_total_count=r.get("total_count"),
                         last_n_items=r.get("n_items"))
            if r.get("mode") == "hourly":
                hourly_ok[r["collected_at"][:13]].add(r["direction"])
        else:
            errors.append({k: r.get(k) for k in ("collected_at", "mode", "direction", "search_date", "status", "error")})

    # 매시간 스냅샷 누락: 첫 hourly ~ 마지막 hourly 사이에서 도착·출발 둘 다 성공하지 못한 시각
    missing_hours = []
    hours = sorted(hourly_ok)
    if hours:
        t, end = datetime.fromisoformat(hours[0]), datetime.fromisoformat(hours[-1])
        while t <= end:
            k = t.strftime("%Y-%m-%dT%H")
            if hourly_ok.get(k, set()) != {"arrival", "departure"}:
                missing_hours.append(k)
            t += timedelta(hours=1)

    # 확정본(daily/backfill/manual) 기준 운항일 누락
    final_dates = sorted({r["search_date"] for r in recs
                          if r.get("status") == "ok" and r.get("mode") in ("daily", "backfill", "manual")})
    missing_dates = []
    if final_dates:
        t = datetime.strptime(final_dates[0], "%Y%m%d")
        end = datetime.strptime(final_dates[-1], "%Y%m%d")
        while t <= end:
            if t.strftime("%Y%m%d") not in final_dates:
                missing_dates.append(t.strftime("%Y%m%d"))
            t += timedelta(days=1)

    times = sorted(r["collected_at"] for r in recs)
    return {
        "runs": len(recs),
        "ok": sum(r.get("status") == "ok" for r in recs),
        "first_collected_at": times[0], "last_collected_at": times[-1],
        "flight_date_range": [min(by_date), max(by_date)] if by_date else None,
        "final_dates": final_dates,
        "missing_final_dates": missing_dates,
        "hourly_snapshot_hours": len(hours),
        "missing_hourly_snapshots": missing_hours,
        "by_search_date": {k: dict(v) for k, v in sorted(by_date.items())},
        "errors": errors,
    }


def summarize_weather(recs: list[dict]) -> dict:
    ok = sorted({r["date"] for r in recs if r.get("status") == "ok"})
    missing = []
    if ok:
        t, end = datetime.strptime(ok[0], "%Y%m%d"), datetime.strptime(ok[-1], "%Y%m%d")
        while t <= end:
            if t.strftime("%Y%m%d") not in ok:
                missing.append(t.strftime("%Y%m%d"))
            t += timedelta(days=1)
    partial = sorted({r["date"] for r in recs if r.get("status") == "ok" and r.get("n_items") != 24})
    return {"runs": len(recs), "date_range": [ok[0], ok[-1]] if ok else None,
            "dates_ok": len(ok), "missing_dates": missing, "dates_not_24_hours": partial,
            "errors": [r for r in recs if r.get("status") != "ok"]}


def main() -> None:
    out = {"generated_at": now_kst().isoformat(), "timezone": "Asia/Seoul",
           "sources": SOURCES,
           "flights": summarize_flights(read_jsonl("flights")),
           "weather_asos": summarize_weather(read_jsonl("weather_asos"))}
    MANIFEST.mkdir(parents=True, exist_ok=True)
    p = MANIFEST / "collection_summary.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    f, w = out["flights"], out["weather_asos"]
    print(f"[flights] 실행 {f.get('runs', 0)}건, 운항일 {f.get('flight_date_range')}, "
          f"확정본 누락 {f.get('missing_final_dates', [])}, 시간 스냅샷 누락 {len(f.get('missing_hourly_snapshots', []))}개")
    print(f"[weather] 기간 {w['date_range']}, 누락 {w['missing_dates']}")
    print(f"저장: {p}")


if __name__ == "__main__":
    main()
