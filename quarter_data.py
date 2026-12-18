"""분기 실적 신호용 입력 데이터 (공개 데이터만 — 종목 선정 규칙은 여기 없음).

신호일 = 분기 보고서 제출기한(3/31·5/15·8/14·11/14) 다음 첫 거래일.
그날 장 마감 뒤 코스피 시총 상위 300 종목에 대해:
  - 방금 끝난 분기 영업이익과 전년 동기 영업이익 (OpenDART 다중회사 주요계정, 연결 우선)
  - 분기말·신호일 종가, 신호일까지 20거래일 평균 거래대금, 추정 시총
  - 코스피 지수(분기말·신호일)
→ out_q/quarter/<신호일>.parquet, out_q/quarter/latest.json  (quarter 브랜치, 기존 파일은 유지)

python quarter_data.py                 # 오늘이 신호일(또는 3일 이내 놓친 신호일)이면 만들고, 아니면 아무것도 안 함
python quarter_data.py 2026-11-16      # 지정한 신호일로 만들기(지난 신호 채우기)
"""
import datetime as dt
import json
import os
import sys
import time

import pandas as pd
import requests
import FinanceDataReader as fdr

KEY = os.environ.get("DART_API_KEY", "").strip()
API = "https://opendart.fss.or.kr/api"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_q", "quarter")
KST = dt.timezone(dt.timedelta(hours=9))
NOW = dt.datetime.now(KST)
UA = {"User-Agent": "Mozilla/5.0"}
N_UNIV = 300
RC = {"Q1": "11013", "H1": "11012", "Q3": "11014", "FY": "11011"}


def deadlines(y):
    """(제출기한, 실적 분기말, 분기 표기)"""
    return [(dt.date(y, 3, 31), dt.date(y - 1, 12, 31), f"{y - 1}Q4"), (dt.date(y, 5, 15), dt.date(y, 3, 31), f"{y}Q1"),
            (dt.date(y, 8, 14), dt.date(y, 6, 30), f"{y}Q2"), (dt.date(y, 11, 14), dt.date(y, 9, 30), f"{y}Q3")]


def trading_days(start, end):
    ix = fdr.DataReader("KS11", str(start), str(end))["Close"]
    ix.index = pd.to_datetime(ix.index).tz_localize(None)
    return ix


def signal_for(day, ix):
    """day 이전·당일의 가장 최근 신호일과 그 분기 정보."""
    days = [d.date() for d in ix.index]
    best = None
    for y in (day.year - 1, day.year):
        for dl, qe, ql in deadlines(y):
            after = [d for d in days if d > dl]
            if after and after[0] <= day:
                best = (after[0], qe, ql)
    return best


def kospi_listing():
    rows = []
    for page in range(1, 11):
        r = requests.get("https://m.stock.naver.com/api/stocks/marketValue/KOSPI",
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
            rows.append({"code": s["itemCode"], "name": s["stockName"], "marcap_now": mv, "close_now": cp})
    df = pd.DataFrame(rows).drop_duplicates("code")
    df = df[df.code.str.fullmatch(r"\d{5}0") & (df.close_now > 0)]
    df["shares"] = df.marcap_now / df.close_now
    return df.sort_values("marcap_now", ascending=False).head(N_UNIV + 100)   # 신호일 시총 순위가 바뀔 여유분


def dart_get(path, **p):
    for i in range(3):
        try:
            r = requests.get(f"{API}/{path}", params={"crtfc_key": KEY, **p}, timeout=(20, 180))
            return r.json() if path.endswith(".json") else r.content
        except Exception:  # noqa: BLE001
            time.sleep(3 * (i + 1))
    raise RuntimeError(path)


def corp_map():
    import io
    import xml.etree.ElementTree as ET
    import zipfile
    z = zipfile.ZipFile(io.BytesIO(dart_get("corpCode.xml")))
    root = ET.fromstring(z.read(z.namelist()[0]))
    return {e.findtext("stock_code").strip(): e.findtext("corp_code").strip()
            for e in root.iter("list") if (e.findtext("stock_code") or "").strip()}


def num(s):
    s = str(s or "").replace(",", "").strip()
    try:
        return float(s) if s not in ("", "-") else None
    except ValueError:
        return None


def op_table(codes, periods):
    """{(code, y, rep): (3개월, 누적)} — 영업이익, 연결 우선."""
    cmap = corp_map()
    cc = [cmap[c] for c in codes if c in cmap]
    out = {}
    from concurrent.futures import ThreadPoolExecutor
    jobs = [(y, rep, cc[i:i + 100]) for (y, rep) in periods for i in range(0, len(cc), 100)]
    fetch = lambda j: (j[0], j[1], dart_get("fnlttMultiAcnt.json", corp_code=",".join(j[2]), bsns_year=j[0], reprt_code=RC[j[1]]))
    with ThreadPoolExecutor(8) as ex:
        results = list(ex.map(fetch, jobs))
    for y, rep, js in results:
        for x in js.get("list") or []:
            if x.get("account_nm", "").strip() != "영업이익" or not x.get("stock_code"):
                continue
            k = (x["stock_code"].strip(), y, rep)
            a, b = num(x.get("thstrm_amount")), num(x.get("thstrm_add_amount"))
            v = (a if rep != "FY" else None, b if (b is not None and rep in ("H1", "Q3")) else a)
            if x.get("fs_div") == "CFS" or k not in out:
                out[k] = v
    return out


def quarter_op(t, code, qe):
    """분기말 qe 의 3개월 영업이익."""
    y, m = qe.year, qe.month
    g = lambda rep: t.get((code, y, rep))
    if m == 3:
        v = g("Q1")
        return v[1] if v else None
    if m == 6:
        v, p = g("H1"), g("Q1")
        return v[0] if (v and v[0] is not None) else (v[1] - p[1] if (v and p and v[1] is not None and p[1] is not None) else None)
    if m == 9:
        v, p = g("Q3"), g("H1")
        return v[0] if (v and v[0] is not None) else (v[1] - p[1] if (v and p and v[1] is not None and p[1] is not None) else None)
    fy, q3 = g("FY"), g("Q3")
    return fy[1] - q3[1] if (fy and q3 and fy[1] is not None and q3[1] is not None) else None


def build(td, qe, ql, ix):
    qe_ts = pd.Timestamp(qe)
    rep = {3: ["Q1"], 6: ["H1", "Q1"], 9: ["Q3", "H1"], 12: ["FY", "Q3"]}[qe.month]
    periods = [(qe.year, r) for r in rep] + [(qe.year - 1, r) for r in rep]
    lst = kospi_listing()
    t = op_table(list(lst.code), periods)
    qe_prev = (qe_ts - pd.DateOffset(years=1)).date()
    start = (qe_ts - pd.Timedelta(days=45)).date()

    def one(s):
        try:
            d = fdr.DataReader(s.code, str(start), str(td))
        except Exception:  # noqa: BLE001
            return None
        if d is None or d.empty:
            return None
        d.index = pd.to_datetime(d.index).tz_localize(None)
        if pd.Timestamp(td) not in d.index:
            return None
        before_qe = d[d.index <= qe_ts]
        if before_qe.empty:
            return None
        c_td = float(d.Close.loc[pd.Timestamp(td)])
        return {"code": s.code, "name": s.name, "close_qe": float(before_qe.Close.iloc[-1]), "close_td": c_td,
                "marcap": c_td * s.shares, "tv20": float((d.Close * d.Volume).loc[:pd.Timestamp(td)].tail(20).mean()),
                "op_q": quarter_op(t, s.code, qe), "op_q4": quarter_op(t, s.code, qe_prev)}

    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(6) as ex:
        rows = [r for r in ex.map(one, list(lst.itertuples())) if r]
    df = pd.DataFrame(rows)
    ix_qe = float(ix[ix.index <= qe_ts].iloc[-1])
    ix_td = float(ix.loc[pd.Timestamp(td)])
    df["kospi_qe"], df["kospi_td"] = ix_qe, ix_td
    df["signal_date"], df["quarter"], df["quarter_end"] = str(td), ql, str(qe)
    return df


def main():
    if not KEY:
        sys.exit("DART_API_KEY 없음")
    os.makedirs(OUT, exist_ok=True)
    ix = trading_days((NOW - dt.timedelta(days=500)).date(), NOW.date())
    if len(sys.argv) > 1:
        td = dt.date.fromisoformat(sys.argv[1])
        sig = signal_for(td, ix)
        if not sig or sig[0] != td:
            sys.exit(f"{td} 는 신호일이 아님 (가장 가까운 신호일: {sig})")
    else:
        today = NOW.date() if NOW.hour >= 16 else NOW.date() - dt.timedelta(days=1)
        sig = signal_for(today, ix)
        if not sig or (today - sig[0]).days > 3:
            print(f"오늘({today})은 신호일이 아님 — 할 일 없음")
            return
    td, qe, ql = sig
    path = os.path.join(OUT, f"{td}.parquet")
    if os.path.exists(path):
        print(f"{td} 이미 있음 — 건너뜀")
        return
    df = build(td, qe, ql, ix)
    ok = df.op_q.notna().sum()
    print(f"{td} ({ql}): {len(df)}종목, 이번 분기 영업이익 있음 {ok}, 전년 동기 있음 {df.op_q4.notna().sum()}")
    if ok < len(df) * 0.5:
        sys.exit("영업이익이 절반 이상 비어 있음 — 저장하지 않음(공시 지연·API 문제 확인)")
    df.to_parquet(path, index=False)
    meta_path = os.path.join(OUT, "latest.json")
    meta = json.load(open(meta_path, encoding="utf-8")) if os.path.exists(meta_path) else {"built": {}}
    meta["built"][str(td)] = NOW.isoformat(timespec="seconds")        # 신호일별 생성 시각(아침 리포트가 '새로 생겼는지' 판단)
    files = sorted(f[:-8] for f in os.listdir(OUT) if f.endswith(".parquet"))
    meta.update({"latest": files[-1], "signals": files})
    json.dump(meta, open(meta_path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
