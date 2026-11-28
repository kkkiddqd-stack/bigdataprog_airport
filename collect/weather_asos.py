# [AI 작성] 생성형 AI(Claude)로 작성한 수집(API 호출) 코드 — 프로젝트 가이드라인상 AI 허용 범위
"""기상청 지상(종관, ASOS) 시간자료 수집.

API 페이지: https://www.data.go.kr/data/15057210/openapi.do
- 과거 자료 조회 가능(전날까지) → 빠진 날은 --start/--end 로 나중에 다시 받을 수 있음
- 기본 지점 112(인천). 공항 활주로 관측값(AMOS)은 기상자료개방포털에서 CSV로 별도 내려받기

사용법:
  python -m collect.weather_asos                      # 어제 하루치
  python -m collect.weather_asos --start 20261101 --end 20261127   # 기간 백필
"""
import argparse
import os
import sys
import uuid
from datetime import datetime, timedelta

from collect.common import (ApiError, BudgetExceeded, env, extract_items, get_json,
                            load_dotenv, log_manifest, now_kst, save_raw)

API = "asos"
URL = "https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList"


def fetch_day(day: str, key: str, stn: str, limit: int, session=None) -> list:
    params = {
        "serviceKey": key, "pageNo": 1, "numOfRows": 24, "dataType": "JSON",
        "dataCd": "ASOS", "dateCd": "HR",
        "startDt": day, "startHh": "00", "endDt": day, "endHh": "23",
        "stnIds": stn,
    }
    data = get_json(URL, params, api=API, limit=limit, session=session)
    items, _ = extract_items(data)
    return items


def run(days: list[str], session=None) -> int:
    load_dotenv()
    key = env("DATA_GO_KR_KEY")
    stn = os.environ.get("ASOS_STN", "112")
    limit = int(os.environ.get("ASOS_DAILY_LIMIT", "9000"))
    run_id, collected = uuid.uuid4().hex[:8], now_kst()
    failures = 0
    for d in days:
        rec = {"run_id": run_id, "collected_at": collected.isoformat(), "stn": stn, "date": d}
        try:
            items = fetch_day(d, key, stn, limit, session)
            path = save_raw(f"weather_asos/stn={stn}/date={d}.json.gz",
                            {"meta": rec, "items": items})
            rec.update(status="ok", n_items=len(items), file=str(path))
            if len(items) != 24:
                rec["warning"] = f"시간자료 {len(items)}건 (24건 아님)"
            print(f"[OK] ASOS {stn} {d}: {len(items)}건")
        except BudgetExceeded as e:
            rec.update(status="budget_exceeded", error=str(e))
            log_manifest("weather_asos", rec)
            return failures + 1
        except ApiError as e:
            rec.update(status="error", error=str(e))
            failures += 1
            print(f"[ERR] ASOS {d}: {e}")
        log_manifest("weather_asos", rec)
    return failures


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start")
    ap.add_argument("--end")
    a = ap.parse_args()
    if a.start:
        s = datetime.strptime(a.start, "%Y%m%d").date()
        e = datetime.strptime(a.end or a.start, "%Y%m%d").date()
        days = [(s + timedelta(days=i)).strftime("%Y%m%d") for i in range((e - s).days + 1)]
    else:
        days = [(now_kst().date() - timedelta(days=1)).strftime("%Y%m%d")]
    sys.exit(1 if run(days) else 0)


if __name__ == "__main__":
    main()
