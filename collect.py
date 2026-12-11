"""코스피 시총 상위 100 종목 일봉(수정주가) 수집.

- 유니버스: 해당 연도 첫 실행 때의 코스피 시가총액 상위 100(보통주, 리츠·스팩·인프라펀드 제외)으로 고정해
  data/universe.json 에 연도별로 저장한다. 해가 바뀌면 새로 뽑는다.
- 지수: 코스피(KS11) 종가 → data/index.parquet
- 가격: FinanceDataReader(기본 소스 NAVER, 수정주가)로 전년 1월 1일부터 받아
  data/prices.parquet 에 통째로 덮어쓴다(액면분할 등으로 과거 수정주가가 바뀌므로 매번 전체 갱신).
"""
import datetime as dt
import json
import os
import sys
import time

import pandas as pd
import requests
import FinanceDataReader as fdr

N = 100
KST = dt.timezone(dt.timedelta(hours=9))
NOW = dt.datetime.now(KST)
Y = NOW.year
ROOT = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(ROOT, "data")
UNI = os.path.join(DATA, "universe.json")
PRICES = os.path.join(DATA, "prices.parquet")
META = os.path.join(DATA, "meta.json")
INDEX = os.path.join(DATA, "index.parquet")
UA = {"User-Agent": "Mozilla/5.0"}
ETF_PREFIX = (r"^(KODEX|TIGER|RISE|KBSTAR|ACE|SOL|HANARO|KOSEF|ARIRANG|PLUS|KIWOOM|TIMEFOLIO|"
              r"1Q|BNK|WOORI|UNICORN|마이티|에셋플러스|파워|히어로즈|TRUSTON|FOCUS|DAISHIN343|ITF|VITA|TREX|"
              r"KoAct|WON|BITX|마이다스|더제이|N2|신한|미래에셋|삼성|KB|한투|하나|키움|대신|메리츠|NH|"
              r"QV|TRUE)\s.*(ETN|ETF|선물|레버리지|인버스|TR|커버드콜|채권|합성|액티브)|"
              r"^(KODEX|TIGER|RISE|KBSTAR|ACE|SOL|HANARO|KOSEF|ARIRANG|PLUS|KIWOOM|TIMEFOLIO|1Q)\s")


def listing_fdr():
    df = fdr.StockListing("KOSPI")
    return df[["Code", "Name", "Marcap"]], "fdr:KOSPI"


def listing_naver():
    rows = []
    for page in (1, 2, 3):
        r = requests.get("https://m.stock.naver.com/api/stocks/marketValue/KOSPI",
                         params={"page": page, "pageSize": 100}, headers=UA, timeout=20)
        r.raise_for_status()
        js = r.json()["stocks"]
        if page == 1:
            print("naver 필드:", sorted(js[0].keys()), js[0].get("stockEndType"))
        for s in js:
            if s.get("stockEndType", "stock") != "stock":   # ETF·ETN 등 제외
                continue
            mv = str(s.get("marketValueRaw") or s.get("marketValue") or "0").replace(",", "")
            rows.append({"Code": s["itemCode"], "Name": s["stockName"], "Marcap": float(mv)})
    return pd.DataFrame(rows), "naver:marketValue"


def build_universe():
    last_err = None
    for fn in (listing_fdr, listing_naver):
        try:
            df, src = fn()
            df = df.dropna(subset=["Marcap"])
            df["Code"] = df["Code"].astype(str).str.zfill(6)
            df = df[df.Code.str.fullmatch(r"\d{5}0")]          # 보통주만
            df = df[~df.Name.str.contains("리츠|스팩|인프라$")]     # 인프라 펀드(맥쿼리인프라 등) 제외
            df = df[~df.Name.str.match(ETF_PREFIX)]           # 혹시 남은 ETF·ETN 제외
            df = df.sort_values("Marcap", ascending=False).head(N)
            if len(df) < N * 0.9:
                raise RuntimeError(f"{src}: 종목 {len(df)}개뿐")
            print(f"유니버스 {len(df)}종목 ({src})")
            return {"asof": NOW.strftime("%Y-%m-%d"), "source": src,
                    "stocks": [{"Code": c, "Name": n} for c, n in zip(df.Code, df.Name)]}
        except Exception as e:  # noqa: BLE001
            print(f"[경고] {fn.__name__} 실패: {e!r}")
            last_err = e
    raise SystemExit(f"유니버스 생성 실패: {last_err!r}")


def fetch(code):
    for i in range(3):
        try:
            d = fdr.DataReader(code, f"{Y - 1}-01-01")
            if len(d):
                return d
        except Exception as e:  # noqa: BLE001
            print(f"  {code} 재시도 {i + 1}: {e!r}")
        time.sleep(2 * (i + 1))
    return None


def main():
    os.makedirs(DATA, exist_ok=True)
    uni = json.load(open(UNI, encoding="utf-8")) if os.path.exists(UNI) else {}
    if str(Y) not in uni:
        uni[str(Y)] = build_universe()
    stocks = uni[str(Y)]["stocks"]

    frames, failed = [], []
    for s in stocks:
        d = fetch(s["Code"])
        if d is None:
            failed.append(s["Name"])
            continue
        d = d.reset_index().rename(columns={"index": "Date"})
        d = d[["Date", "Open", "High", "Low", "Close", "Volume"]]
        d.insert(1, "Code", s["Code"])
        frames.append(d)
        time.sleep(0.2)
    if len(frames) < len(stocks) * 0.9:
        sys.exit(f"가격 수집 실패가 많음({len(failed)}건): {failed}")

    px = pd.concat(frames, ignore_index=True)
    px["Date"] = pd.to_datetime(px.Date).dt.tz_localize(None).astype("datetime64[ns]")
    if NOW.time() < dt.time(16, 0):                         # 장중 실행이면 오늘 미완성 봉 제외
        px = px[px.Date.dt.date < NOW.date()]
    px = px.sort_values(["Code", "Date"]).reset_index(drop=True)
    last = px.Date.max().strftime("%Y-%m-%d")

    idx = fdr.DataReader("KS11", f"{Y - 1}-01-01").reset_index().rename(columns={"index": "Date"})
    idx = idx[["Date", "Close"]].assign(Index="KS11")
    idx["Date"] = pd.to_datetime(idx.Date).dt.tz_localize(None).astype("datetime64[ns]")
    if NOW.time() < dt.time(16, 0):
        idx = idx[idx.Date.dt.date < NOW.date()]

    px.to_parquet(PRICES, index=False)
    idx.to_parquet(INDEX, index=False)
    json.dump(uni, open(UNI, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    json.dump({"last_date": last, "index_last": str(idx.Date.max().date()), "rows": len(px), "stocks": len(frames), "failed": failed},
              open(META, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"완료: 기준일 {last}, {len(frames)}종목, {len(px)}행, 실패 {failed}")


if __name__ == "__main__":
    main()
