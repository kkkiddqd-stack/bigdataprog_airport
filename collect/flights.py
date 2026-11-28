# [AI 작성] 생성형 AI(Claude)로 작성한 수집(API 호출) 코드 — 프로젝트 가이드라인상 AI 허용 범위
"""인천공항 항공기 운항 현황 상세 조회 API 수집.

API 페이지: https://www.data.go.kr/data/15140153/openapi.do
- 조회일 기준 D-3 ~ D+6 만 제공 → 지난 데이터는 다시 받을 수 없으므로 반드시 누적 수집
- 개발계정 일 500회 제한 → DAILY_LIMIT(기본 450)에서 멈춤
- 2026-11-28 점검: 한 페이지 최대 1000건, 하루 도착 약 1,170 / 출발 약 1,200건(방향당 2페이지),
  터미널 P01·P02·P03 포함(제2터미널 포함)

사용법:
  python -m collect.flights --mode hourly     # 오늘 운항편 스냅샷 (매시간)
  python -m collect.flights --mode daily      # 어제·그제 확정본 (하루 1회)
  python -m collect.flights --mode backfill   # 아직 받을 수 있는 D-3 ~ D-1 (첫 실행 시 1회)
  python -m collect.flights --dates 20261127 20261128   # 특정 날짜 수동 수집

저장: data/raw/flights/{arrival|departure}/search_date=YYYYMMDD/collected_at=YYYYMMDDTHHMM.json.gz
기록: data/manifest/flights.jsonl (실행마다 날짜·방향별 상태, 건수, 오류 한 줄씩)
원본은 덮어쓰지 않고 추가만 함(append-only). 중복 제거·확정본 선택은 pipeline/에서 수행.
"""
import argparse
import os
import sys
import uuid
from datetime import timedelta

from collect.common import (BudgetExceeded, ApiError, env, extract_items, get_json,
                            load_dotenv, log_manifest, now_kst, save_raw)

API = "flights"


def fetch_direction(direction: str, op: str, search_date: str, key: str, base: str,
                    rows: int, limit: int, session=None) -> tuple[list, int, int]:
    """한 방향(도착/출발)·한 날짜를 페이지 끝까지 받아 items 전체를 반환."""
    items_all, page, total = [], 1, None
    while True:
        params = {
            "serviceKey": key,
            "pageNo": page,
            "numOfRows": rows,
            "searchdtCode": "S",      # 예정시간 기준 → 그날 예정된 모든 편
            "searchDate": search_date,
            "searchFrom": "0000",
            "searchTo": "2400",
            "passengerOrCargo": "P",  # 여객기
            "type": "json",
        }
        data = get_json(f"{base}/{op}", params, api=API, limit=limit, session=session)
        items, total = extract_items(data)
        items_all.extend(items)
        if not items or len(items_all) >= total:
            break
        page += 1
    return items_all, total or 0, page


def run(dates: list[str], mode: str, session=None) -> int:
    load_dotenv()
    key = env("DATA_GO_KR_KEY")
    base = env("FLIGHT_BASE_URL", "https://apis.data.go.kr/B551177/statusOfAllFltDeOdp")
    ops = {
        "arrival": env("FLIGHT_ARR_OP", "getFltArrivalsDeOdp"),
        "departure": env("FLIGHT_DEP_OP", "getFltDeparturesDeOdp"),
    }
    rows = int(os.environ.get("NUM_OF_ROWS", "1000"))
    limit = int(os.environ.get("DAILY_LIMIT", "450"))

    run_id = uuid.uuid4().hex[:8]
    collected = now_kst()
    ts = collected.strftime("%Y%m%dT%H%M")
    failures = 0

    for d in dates:
        for direction, op in ops.items():
            rec = {"run_id": run_id, "mode": mode, "collected_at": collected.isoformat(),
                   "direction": direction, "search_date": d}
            try:
                items, total, pages = fetch_direction(direction, op, d, key, base, rows, limit, session)
                path = save_raw(
                    f"flights/{direction}/search_date={d}/collected_at={ts}.json.gz",
                    {"meta": {**rec, "total_count": total, "pages": pages,
                              "params": {"searchdtCode": "S", "passengerOrCargo": "P", "numOfRows": rows}},
                     "items": items})
                rec.update(status="ok", total_count=total, n_items=len(items), pages=pages, file=str(path))
                if total and len(items) != total:
                    rec["warning"] = f"수집 건수 {len(items)} != totalCount {total}"
                print(f"[OK] {direction} {d}: {len(items)}/{total}건 ({pages}페이지)")
            except BudgetExceeded as e:
                rec.update(status="budget_exceeded", error=str(e))
                failures += 1
                print(f"[STOP] {e}")
                log_manifest("flights", rec)
                return failures
            except ApiError as e:
                rec.update(status="error", error=str(e))
                failures += 1
                print(f"[ERR] {direction} {d}: {e}")
            log_manifest("flights", rec)
    return failures


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["hourly", "daily", "backfill"], default="hourly")
    ap.add_argument("--dates", nargs="*", help="YYYYMMDD (지정 시 mode 무시)")
    a = ap.parse_args()

    today = now_kst().date()
    if a.dates:
        dates, mode = a.dates, "manual"
    elif a.mode == "hourly":
        dates, mode = [today.strftime("%Y%m%d")], "hourly"
    elif a.mode == "backfill":
        dates = [(today - timedelta(days=i)).strftime("%Y%m%d") for i in (3, 2, 1)]
        mode = "backfill"
    else:
        # 확정본: 어제와 그제(늦게 반영되는 상태 변경까지 잡기 위해)
        dates = [(today - timedelta(days=i)).strftime("%Y%m%d") for i in (1, 2)]
        mode = "daily"
    sys.exit(1 if run(dates, mode) else 0)


if __name__ == "__main__":
    main()
