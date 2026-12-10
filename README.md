# kospi-daily

코스피 시총 상위 100 종목(연초 고정, 보통주, 리츠·스팩·인프라펀드·ETF 제외) 수정주가 일봉을 GitHub Actions로 매일 수집한다.

- `collect.py` → `data/prices.parquet`, `data/universe.json`, `data/meta.json`
- 수집: 평일 18:07 KST, 예비 다음 날 05:37 KST (`.github/workflows/collect.yml`)
