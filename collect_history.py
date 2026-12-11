"""백테스트용 장기 데이터: 현재 코스피·코스닥 상장 보통주 전체의 2015년~ 일봉(수정주가)과 지수.

- out/listing.json : 시장·종목코드·이름·현재 시총·현재 종가·추정 상장주식수(시총/종가)
- out/prices_KOSPI.parquet, out/prices_KOSDAQ.parquet : Date, Code, Open, High, Low, Close, Volume
- out/index.parquet : Date, Index(KS11/KQ11), Close
결과는 워크플로가 history 브랜치에 단일 커밋으로 올린다(저장소 용량이 쌓이지 않게 매번 덮어씀).
현재 상장 종목만 들어가므로 그 사이 상장폐지된 종목은 빠진다(생존편향 한계).
"""
import datetime as dt
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests
import FinanceDataReader as fdr

START = os.environ.get("HIST_START", "2015-01-01")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
UA = {"User-Agent": "Mozilla/5.0"}
KST = dt.timezone(dt.timedelta(hours=9))


def listing(market):
    rows, page = [], 1
    while True:
        r = requests.get(f"https://m.stock.naver.com/api/stocks/marketValue/{market}",
                         params={"page": page, "pageSize": 100}, headers=UA, timeout=20)
        r.raise_for_status()
        js = r.json().get("stocks") or []
        if not js:
            break
        for s in js:
            if s.get("stockEndType", "stock") != "stock":
                continue
            mv = float(str(s.get("marketValueRaw") or s.get("marketValue") or 0).replace(",", ""))
            cp = float(str(s.get("closePriceRaw") or s.get("closePrice") or 0).replace(",", ""))
            rows.append({"Market": market, "Code": s["itemCode"], "Name": s["stockName"], "marcap_now": mv,
                         "close_now": cp, "shares_est": mv / cp if cp else None})
        page += 1
        if page > 40:
            break
    df = pd.DataFrame(rows).drop_duplicates("Code")
    df = df[df.Code.str.fullmatch(r"\d{5}0")]
    print(f"{market} 상장 보통주 {len(df)}개")
    return df


def fetch(code):
    for i in range(3):
        try:
            d = fdr.DataReader(code, START)
            if len(d):
                d = d.reset_index().rename(columns={"index": "Date"})[["Date", "Open", "High", "Low", "Close", "Volume"]]
                d.insert(1, "Code", code)
                return d
        except Exception as e:  # noqa: BLE001
            print(f"  {code} 재시도 {i + 1}: {e!r}")
        time.sleep(2 * (i + 1))
    return None


def index_data():
    out = []
    for sym in ("KS11", "KQ11"):
        try:
            d = fdr.DataReader(sym, START).reset_index().rename(columns={"index": "Date"})
            d = d[["Date", "Close"]].assign(Index=sym)
            out.append(d)
            print(f"{sym} {len(d)}행 {d.Date.min().date()}~{d.Date.max().date()}")
        except Exception as e:  # noqa: BLE001
            print(f"[경고] 지수 {sym} 실패: {e!r}")
    return pd.concat(out, ignore_index=True) if out else None


def main():
    os.makedirs(OUT, exist_ok=True)
    now = dt.datetime.now(KST)
    lists, meta = [], {"start": START, "generated": now.isoformat()}
    for market in ("KOSPI", "KOSDAQ"):
        lst = listing(market)
        lists.append(lst)
        with ThreadPoolExecutor(4) as ex:
            res = list(ex.map(fetch, lst.Code))
        frames = [r for r in res if r is not None]
        failed = [c for c, r in zip(lst.Code, res) if r is None]
        if len(frames) < len(lst) * 0.9:
            sys.exit(f"{market} 실패가 많음 {len(failed)}")
        px = pd.concat(frames, ignore_index=True)
        px["Date"] = pd.to_datetime(px.Date).dt.tz_localize(None).astype("datetime64[ns]")
        if now.time() < dt.time(16, 0):
            px = px[px.Date.dt.date < now.date()]
        for col in ("Open", "High", "Low", "Close"):
            px[col] = px[col].astype("float32")
        px["Code"] = px.Code.astype("category")
        px = px.sort_values(["Code", "Date"]).reset_index(drop=True)
        f = f"{OUT}/prices_{market}.parquet"
        px.to_parquet(f, index=False, compression="zstd")
        meta[market] = {"last_date": str(px.Date.max().date()), "stocks": len(frames), "rows": len(px), "failed": failed}
        print(f"{market} 완료 {len(frames)}종목 {len(px)}행, {px.Date.min().date()}~{px.Date.max().date()}, "
              f"{os.path.getsize(f) / 1e6:.1f}MB, 실패 {len(failed)}")
    pd.concat(lists).to_json(f"{OUT}/listing.json", orient="records", force_ascii=False, indent=0)
    idx = index_data()
    if idx is not None:
        idx["Date"] = pd.to_datetime(idx.Date).dt.tz_localize(None).astype("datetime64[ns]")
        idx.to_parquet(f"{OUT}/index.parquet", index=False)
    meta["last_date"] = meta["KOSPI"]["last_date"]
    json.dump(meta, open(f"{OUT}/meta.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
