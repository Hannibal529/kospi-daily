"""코스닥 상장 보통주 전체의 최근 약 14개월 일봉(수정주가)과 코스닥 지수.

- out_kq/prices.parquet : Date, Code, Open, High, Low, Close, Volume
- out_kq/listing.json   : Code, Name, Marcap(현재)
- out_kq/index.parquet  : Date, Close (KQ11)
워크플로가 kosdaq-daily 브랜치에 단일 커밋으로 덮어쓴다(저장소 용량이 쌓이지 않게).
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

KST = dt.timezone(dt.timedelta(hours=9))
NOW = dt.datetime.now(KST)
START = (NOW - dt.timedelta(days=430)).strftime("%Y-%m-%d")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_kq")
UA = {"User-Agent": "Mozilla/5.0"}


def listing():
    rows, page = [], 1
    while page <= 40:
        r = requests.get("https://m.stock.naver.com/api/stocks/marketValue/KOSDAQ",
                         params={"page": page, "pageSize": 100}, headers=UA, timeout=20)
        r.raise_for_status()
        js = r.json().get("stocks") or []
        if not js:
            break
        for s in js:
            if s.get("stockEndType", "stock") != "stock":
                continue
            mv = float(str(s.get("marketValueRaw") or s.get("marketValue") or 0).replace(",", ""))
            rows.append({"Code": s["itemCode"], "Name": s["stockName"], "Marcap": mv})
        page += 1
    df = pd.DataFrame(rows).drop_duplicates("Code")
    df = df[df.Code.str.fullmatch(r"\d{5}0") & ~df.Name.str.contains("스팩|리츠")]
    print(f"코스닥 보통주 {len(df)}개")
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


def main():
    os.makedirs(OUT, exist_ok=True)
    lst = listing()
    with ThreadPoolExecutor(4) as ex:
        res = list(ex.map(fetch, lst.Code))
    frames = [r for r in res if r is not None]
    failed = [c for c, r in zip(lst.Code, res) if r is None]
    if len(frames) < len(lst) * 0.9:
        sys.exit(f"실패가 많음 {len(failed)}")
    px = pd.concat(frames, ignore_index=True)
    px["Date"] = pd.to_datetime(px.Date).dt.tz_localize(None).astype("datetime64[ns]")
    if NOW.time() < dt.time(16, 0):
        px = px[px.Date.dt.date < NOW.date()]
    for col in ("Open", "High", "Low", "Close"):
        px[col] = px[col].astype("float32")
    px["Code"] = px.Code.astype("category")
    px = px.sort_values(["Code", "Date"]).reset_index(drop=True)
    px.to_parquet(f"{OUT}/prices.parquet", index=False, compression="zstd")
    lst.to_json(f"{OUT}/listing.json", orient="records", force_ascii=False, indent=0)

    idx = fdr.DataReader("KQ11", START).reset_index().rename(columns={"index": "Date"})[["Date", "Close"]]
    idx["Date"] = pd.to_datetime(idx.Date).dt.tz_localize(None).astype("datetime64[ns]")
    if NOW.time() < dt.time(16, 0):
        idx = idx[idx.Date.dt.date < NOW.date()]
    idx.to_parquet(f"{OUT}/index.parquet", index=False)

    last = str(px.Date.max().date())
    json.dump({"last_date": last, "stocks": len(frames), "rows": len(px), "failed": failed, "generated": NOW.isoformat()},
              open(f"{OUT}/meta.json", "w"), ensure_ascii=False, indent=1)
    print(f"완료 {len(frames)}종목 {len(px)}행, {px.Date.min().date()}~{last}, "
          f"{os.path.getsize(f'{OUT}/prices.parquet') / 1e6:.1f}MB, 실패 {len(failed)}")


if __name__ == "__main__":
    main()
