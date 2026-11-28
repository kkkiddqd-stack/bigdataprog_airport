# [AI 작성] 생성형 AI(Claude)로 작성한 수집(API 호출) 코드 — 프로젝트 가이드라인상 AI 허용 범위
"""수집 공통 유틸: 설정, 시간, HTTP 재시도, 원본 저장, 수집 기록(manifest), 일일 호출 예산."""
import gzip
import json
import os
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests

KST = ZoneInfo("Asia/Seoul")
ROOT = Path(os.environ.get("DATA_ROOT", Path(__file__).resolve().parent.parent / "data"))
RAW = ROOT / "raw"
MANIFEST = ROOT / "manifest"


def load_dotenv(path: Path = Path(__file__).resolve().parent.parent / ".env") -> None:
    """간단한 .env 로더 (python-dotenv 없이). 이미 설정된 환경변수는 덮어쓰지 않음."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None or v == "":
        raise SystemExit(f"[설정 오류] 환경변수 {name} 가 비어 있습니다 (.env 또는 GitHub Secrets 확인)")
    return v


def now_kst() -> datetime:
    return datetime.now(KST)


# ---------------- 일일 호출 예산 ----------------
def add_call(api: str) -> None:
    """API별로 하루 호출 수를 기록 (인천공항 API는 개발계정 일 500회)."""
    day = now_kst().strftime("%Y%m%d")
    f = MANIFEST / "calls" / f"{day}_{api}.txt"
    f.parent.mkdir(parents=True, exist_ok=True)
    n = int(f.read_text()) if f.exists() else 0
    f.write_text(str(n + 1))


def calls_used_api(api: str) -> int:
    f = MANIFEST / "calls" / f"{now_kst().strftime('%Y%m%d')}_{api}.txt"
    return int(f.read_text()) if f.exists() else 0


class BudgetExceeded(Exception):
    pass


class ApiError(Exception):
    pass


# ---------------- HTTP ----------------
def get_json(url: str, params: dict, api: str, limit: int, retries: int = 3,
             session: requests.Session | None = None) -> dict:
    """GET + JSON 파싱. 실패 시 지수 백오프 재시도. 호출마다 예산 차감."""
    s = session or requests
    last = None
    for attempt in range(1, retries + 1):
        if calls_used_api(api) >= limit:
            raise BudgetExceeded(f"{api} 오늘 호출 한도({limit}) 도달")
        add_call(api)
        try:
            r = s.get(url, params=params, timeout=30)
            text = r.text
            if r.status_code >= 500:
                raise ApiError(f"HTTP {r.status_code}")
            try:
                data = r.json()
            except ValueError:
                # 공공데이터포털은 인증키 오류 등을 type=json이어도 XML로 돌려줌
                raise ApiError(f"JSON 아님 (HTTP {r.status_code}): {text[:300]}")
            header = (data.get("response") or {}).get("header") or {}
            code = str(header.get("resultCode", "00"))
            if code not in ("00", "0", "0000"):
                msg = header.get("resultMsg", "")
                # 데이터 없음(03)은 정상 종료로 취급
                if code == "03":
                    return data
                raise ApiError(f"resultCode={code} {msg}")
            return data
        except (requests.RequestException, ApiError) as e:
            # 오류 메시지의 URL에 인증키가 들어가므로 로그·커밋 전에 가림
            last = ApiError(str(e).replace(str(params.get("serviceKey", "")), "***") if params.get("serviceKey") else str(e))
            if "SERVICE_KEY" in str(e) or "resultCode=30" in str(e):
                break  # 인증키 문제는 재시도해도 소용없음
            time.sleep(2 ** attempt)
    raise ApiError(str(last))


def extract_items(data: dict) -> tuple[list, int]:
    """공공데이터포털 응답에서 items 리스트와 totalCount 추출 (item이 dict/list/빈 문자열인 경우 모두 처리)."""
    body = (data.get("response") or {}).get("body") or {}
    total = int(body.get("totalCount") or 0)
    items = body.get("items")
    if isinstance(items, dict):
        items = items.get("item", [])
    if isinstance(items, dict):
        items = [items]
    if not isinstance(items, list):
        items = []
    return items, total


# ---------------- 저장 ----------------
def save_raw(rel: str, payload: dict) -> Path:
    """원본은 수정하지 않고 gzip JSON으로 저장. 같은 경로가 있으면 덮어쓰지 않음."""
    p = RAW / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    if p.exists():
        p = p.with_name(p.stem.replace(".json", "") + f"_{int(time.time())}.json.gz")
    with gzip.open(p, "wt", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False)
    return p


def log_manifest(name: str, record: dict) -> None:
    MANIFEST.mkdir(parents=True, exist_ok=True)
    with open(MANIFEST / f"{name}.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")
