# 인천공항 지연 × 기상 — 수집기 (collect/)

> 이 폴더(collect/, .github/workflows/, tests/)는 **수집 코드**입니다. 프로젝트 규칙상 AI 사용이 허용되는 구간이며 Claude가 작성했습니다.
> 정제·결합·분석(pipeline/)은 직접 작성해야 합니다.

## 폴더 구조
```
collect/
  common.py         공통: 재시도, 일일 호출 예산, 원본 gzip 저장, manifest 기록
  flights.py        인천공항 운항 현황 (hourly 스냅샷 / daily 확정본)
  weather_asos.py   기상청 ASOS 시간자료 (어제 하루 / 기간 백필)
  probe.py          키 발급 직후 1회: 응답 필드·상태값·최대 건수 확인
.github/workflows/collect.yml   GitHub Actions 예약 실행 (매시간 + 매일 06:23 KST)
data/
  raw/flights/{arrival|departure}/search_date=YYYYMMDD/collected_at=YYYYMMDDTHHMM.json.gz
  raw/weather_asos/stn=112/date=YYYYMMDD.json.gz
  manifest/flights.jsonl, weather_asos.jsonl   ← 언제 무엇을 몇 건 받았는지 (재현성)
  manifest/calls/YYYYMMDD_<api>.txt            ← 하루 호출 수
pipeline/   (직접 작성: Spark 정제·결합·분석)
viz/        (시각화)
```

## 호출 예산 (개발계정 일 500회)
| 작업 | 주기 | 1회 호출 수 (1페이지=1000건 가정) | 하루 합계 |
|---|---|---|---|
| 오늘 스냅샷 (도착+출발) | 매시간 | 2 | 48 |
| 어제·그제 확정본 | 매일 1회 | 4 | 4 |
| **합계** | | | **약 52회** |

최대 건수가 100건이라면 페이지가 늘어 하루 약 350회가 됩니다. `DAILY_LIMIT=450`에서 자동으로 멈춥니다.

## 로컬 실행
```bash
pip install -r requirements.txt
cp .env.example .env          # DATA_GO_KR_KEY 채우기
python -m collect.probe       # 1) 키·응답 확인
python -m collect.flights --mode hourly
python -m collect.flights --mode daily
python -m collect.weather_asos --start 20261101 --end 20261127   # 날씨 백필
python -m tests.test_collect  # 가짜 응답으로 로직 테스트
```
