# kospi-daily

코스피 시총 상위 100 종목(연초 고정, 보통주, 리츠·스팩·인프라펀드·ETF 제외) 수정주가 일봉을 GitHub Actions로 매일 수집한다.

- `collect.py` → `data/prices.parquet`, `data/index.parquet`(코스피 지수), `data/universe.json`, `data/meta.json`
- 수집: 평일 18:07 KST, 예비 다음 날 05:37 KST (`.github/workflows/collect.yml`)
- `collect_history.py`: 백테스트용 코스피·코스닥 상장 보통주 전체 2015년~ 일봉과 지수 → `history` 브랜치 (`.github/workflows/history.yml`, 매월 2일·수동)
- `collect_kosdaq.py`: 코스닥 보통주 전체 최근 약 14개월 일봉과 코스닥 지수 → `kosdaq-daily` 브랜치 (매일 수집에 포함)
