# [AI 작성] 생성형 AI(Claude)로 작성한 수집(API 호출) 코드 — 프로젝트 가이드라인상 AI 허용 범위
"""실제 API 없이 가짜 응답으로 수집 로직(페이지네이션, 저장, 예산, 오류 처리)을 검증."""
import gzip
import importlib
import json
import os
import tempfile
from pathlib import Path


class FakeResp:
    def __init__(self, payload=None, text=None, status=200):
        self._p, self.status_code = payload, status
        self.text = text if text is not None else json.dumps(payload)

    def json(self):
        if self._p is None:
            raise ValueError("not json")
        return self._p


def page(items, total):
    return {"response": {"header": {"resultCode": "00", "resultMsg": "NORMAL"},
                         "body": {"items": {"item": items}, "totalCount": total}}}


class FakeSession:
    """numOfRows씩 잘라서 총 total건을 돌려주는 가짜 서버."""
    def __init__(self, total=25):
        self.total, self.calls = total, []

    def get(self, url, params, timeout):
        self.calls.append((url, dict(params)))
        if "Asos" in url:
            return FakeResp(page([{"tm": f"{params['startDt']} {h:02d}:00", "ta": "1.0"} for h in range(24)], 24))
        n, p = int(params["numOfRows"]), int(params["pageNo"])
        start = (p - 1) * n
        items = [{"flightId": f"KE{i}", "dir": url.rsplit('/', 1)[-1]} for i in range(start, min(start + n, self.total))]
        return FakeResp(page(items, self.total))


def setup(tmp, **extra):
    os.environ.update({"DATA_ROOT": tmp, "DATA_GO_KR_KEY": "TEST", "NUM_OF_ROWS": "10", **extra})
    import collect.common, collect.flights, collect.weather_asos
    for m in (collect.common, collect.flights, collect.weather_asos):
        importlib.reload(m)
    return collect.flights, collect.weather_asos


def read_gz(p):
    with gzip.open(p, "rt", encoding="utf-8") as f:
        return json.load(f)


def test_pagination_and_save():
    with tempfile.TemporaryDirectory() as tmp:
        flights, _ = setup(tmp, DAILY_LIMIT="450")
        s = FakeSession(total=25)
        assert flights.run(["20261128"], "hourly", session=s) == 0
        assert len(s.calls) == 6  # 25건/10건 = 3페이지 x 도착·출발
        files = sorted(Path(tmp, "raw/flights").rglob("*.json.gz"))
        assert len(files) == 2
        for f in files:
            d = read_gz(f)
            assert len(d["items"]) == 25 and d["meta"]["total_count"] == 25
        recs = [json.loads(l) for l in Path(tmp, "manifest/flights.jsonl").read_text().splitlines()]
        assert all(r["status"] == "ok" for r in recs)
        print("pagination/save OK")


def test_budget_stop():
    with tempfile.TemporaryDirectory() as tmp:
        flights, _ = setup(tmp, DAILY_LIMIT="2")
        s = FakeSession(total=25)
        assert flights.run(["20261128"], "hourly", session=s) == 1
        assert len(s.calls) == 2
        recs = [json.loads(l) for l in Path(tmp, "manifest/flights.jsonl").read_text().splitlines()]
        assert recs[-1]["status"] == "budget_exceeded"
        print("budget stop OK")


def test_key_error_xml():
    class XmlSession:
        calls = 0
        def get(self, url, params, timeout):
            XmlSession.calls += 1
            return FakeResp(text="<OpenAPI_ServiceResponse><returnAuthMsg>SERVICE_KEY_IS_NOT_REGISTERED_ERROR</returnAuthMsg></OpenAPI_ServiceResponse>")
    with tempfile.TemporaryDirectory() as tmp:
        flights, _ = setup(tmp, DAILY_LIMIT="450")
        assert flights.run(["20261128"], "hourly", session=XmlSession()) == 2
        assert XmlSession.calls == 2  # 키 오류는 재시도 없이 즉시 중단
        recs = [json.loads(l) for l in Path(tmp, "manifest/flights.jsonl").read_text().splitlines()]
        assert "SERVICE_KEY" in recs[0]["error"]
        print("key error OK")


def test_key_redacted():
    import requests as rq
    class DownSession:
        def get(self, url, params, timeout):
            raise rq.ConnectionError(f"failed url {url}?serviceKey={params['serviceKey']}")
    with tempfile.TemporaryDirectory() as tmp:
        flights, _ = setup(tmp, DAILY_LIMIT="450", DATA_GO_KR_KEY="SECRETKEY123")
        import collect.common as c; c.time.sleep = lambda s: None
        flights.run(["20261128"], "hourly", session=DownSession())
        log = Path(tmp, "manifest/flights.jsonl").read_text()
        assert "SECRETKEY123" not in log and "***" in log
        print("key redaction OK")


def test_weather():
    with tempfile.TemporaryDirectory() as tmp:
        _, w = setup(tmp)
        assert w.run(["20261127", "20261128"], session=FakeSession()) == 0
        assert len(list(Path(tmp, "raw/weather_asos").rglob("*.json.gz"))) == 2
        print("weather OK")


def test_backfill_and_summary():
    import subprocess, sys
    with tempfile.TemporaryDirectory() as tmp:
        flights, w = setup(tmp, DAILY_LIMIT="450")
        s = FakeSession(total=25)
        flights.run(["20261125", "20261127"], "backfill", session=s)   # 26일 빠짐
        flights.run(["20261128"], "hourly", session=s)
        w.run(["20261125", "20261127"], session=FakeSession())
        import collect.summary as sm; importlib.reload(sm); sm.main()
        out = json.loads(Path(tmp, "manifest/collection_summary.json").read_text())
        assert out["flights"]["missing_final_dates"] == ["20261126"]
        assert out["weather_asos"]["missing_dates"] == ["20261126"]
        assert out["flights"]["hourly_snapshot_hours"] == 1
        print("backfill/summary OK")


if __name__ == "__main__":
    test_pagination_and_save(); test_budget_stop(); test_key_error_xml(); test_key_redacted(); test_weather(); test_backfill_and_summary()
    print("ALL PASSED")
