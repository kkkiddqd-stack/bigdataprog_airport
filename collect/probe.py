import json
from collections import Counter
from datetime import timedelta

from collect.common import ROOT, ApiError, env, extract_items, get_json, load_dotenv, now_kst


def main() -> None:
    load_dotenv()
    key = env("DATA_GO_KR_KEY")
    base = env("FLIGHT_BASE_URL", "https://apis.data.go.kr/B551177/statusOfAllFltDeOdp")
    out = ROOT / "probe"
    out.mkdir(parents=True, exist_ok=True)
    today = now_kst().strftime("%Y%m%d")
    report = {}

    for direction, op in (("arrival", env("FLIGHT_ARR_OP", "getFltArrivalsDeOdp")),
                          ("departure", env("FLIGHT_DEP_OP", "getFltDeparturesDeOdp"))):
        try:
            data = get_json(f"{base}/{op}", {
                "serviceKey": key, "pageNo": 1, "numOfRows": 1000, "searchdtCode": "S",
                "searchDate": today, "searchFrom": "0000", "searchTo": "2400",
                "passengerOrCargo": "P", "type": "json"}, api="flights", limit=450, retries=1)
        except ApiError as e:
            print(f"[실패] {direction}: {e}")
            print("  → 키 발급 직후라면 1~2시간 뒤 재시도, 오퍼레이션 이름(FLIGHT_*_OP)도 확인")
            continue
        items, total = extract_items(data)
        (out / f"{direction}_sample.json").write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
        keys = sorted({k for it in items for k in it})
        r = {"totalCount": total, "returned": len(items), "fields": keys}
        if total > len(items):
            r["numOfRows_note"] = f"1000 요청에 {len(items)}건만 옴 → 최대 numOfRows는 {len(items)}로 보임"
        # 값 종류가 적은 필드(상태·터미널·코드쉐어 등) 분포
        r["categorical"] = {}
        for k in keys:
            c = Counter(str(it.get(k)) for it in items)
            if 1 < len(c) <= 15:
                r["categorical"][k] = dict(c.most_common())
        report[direction] = r
        print(f"\n=== {direction}: totalCount={total}, 받은 건수={len(items)}")
        print("필드:", ", ".join(keys))
        for k, v in r["categorical"].items():
            print(f"  {k}: {v}")

    y = (now_kst().date() - timedelta(days=1)).strftime("%Y%m%d")
    try:
        data = get_json("https://apis.data.go.kr/1360000/AsosHourlyInfoService/getWthrDataList", {
            "serviceKey": key, "pageNo": 1, "numOfRows": 24, "dataType": "JSON", "dataCd": "ASOS",
            "dateCd": "HR", "startDt": y, "startHh": "00", "endDt": y, "endHh": "23", "stnIds": "112"},
            api="asos", limit=9000, retries=1)
        items, _ = extract_items(data)
        (out / "asos_sample.json").write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
        report["asos"] = {"returned": len(items), "fields": sorted(items[0]) if items else []}
        print(f"\n=== ASOS {y}: {len(items)}건, 필드 {len(report['asos']['fields'])}개")
    except ApiError as e:
        print(f"[실패] ASOS: {e} (ASOS 활용신청 여부 확인)")

    (out / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\n저장: {out}/report.json  ← 이 파일과 *_sample.json 을 보내주세요")


if __name__ == "__main__":
    main()
