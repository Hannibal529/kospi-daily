"""백테스트용 분기 재무 — OpenDART Open API (비밀값 DART_API_KEY).

- 손익(매출·영업이익·순이익): fnlttMultiAcnt(다중회사 주요계정, 100개사씩) — 2015~ 전 분기, 호출 수 적음
- 현금흐름(영업현금흐름·유형자산 취득): fnlttSinglAcntAll(단일회사 전체 재무제표) — 사업보고서(연간)만,
  과거 코스피 추정 시총 상위 200 안에 든 적 있는 종목만(금융 제외), 2015~2025 사업연도 (호출 수 절약)
- 하루 사용 한도는 IPO 사이트와 공유하므로 MAX_CALLS(기본 6,000)까지만 쓰고, 받은 조각은 out_fin/api/ 에 남겨 다음 실행이 이어받는다.
출력: out_fin/fin.parquet — code, period_end, report(Q1/H1/Q3/FY), fs(연결/별도), item, v3m, vcum, rcept_dt
"""
import io
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
import zipfile

import pandas as pd
import requests

KEY = os.environ.get("DART_API_KEY", "").strip()
API = "https://opendart.fss.or.kr/api"
ROOT = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(ROOT, "out_fin")
PART = os.path.join(OUT, "api")
HIST = os.path.join(ROOT, "hist")                       # 워크플로가 history 브랜치에서 풀어 둠
MAX_CALLS = int(os.environ.get("MAX_CALLS", "6000"))
T0, BUDGET = time.time(), float(os.environ.get("FIN_BUDGET_MIN", "70")) * 60   # 워크플로 90분 제한 전에 저장하고 끝내기
YEARS = range(2015, 2027)
REPORTS = {"11013": ("Q1", "03-31"), "11012": ("H1", "06-30"), "11014": ("Q3", "09-30"), "11011": ("FY", "12-31")}
MULTI_ITEM = {"매출액": "rev", "영업이익": "op", "당기순이익": "ni", "당기순이익(손실)": "ni"}
CF_ID = {"ifrs-full_CashFlowsFromUsedInOperatingActivities": "ocf", "ifrs_CashFlowsFromUsedInOperatingActivities": "ocf",
         "ifrs-full_PurchaseOfPropertyPlantAndEquipment": "capex", "ifrs_PurchaseOfPropertyPlantAndEquipment": "capex"}
CF_NM = [(re.compile(r"^영업활동(으로\s*인한|으로부터의)?\s*현금\s*흐름"), "ocf"), (re.compile(r"^유형자산의?\s*취득"), "capex")]
FIN_RE = r"은행|증권|보험|화재|생명|캐피탈|카드|금융|리츠|투자|스팩"
calls = 0


class Quota(Exception):
    pass


import threading
LOCK = threading.Lock()


def get(path, **params):
    global calls
    with LOCK:
        if calls >= MAX_CALLS:
            raise Quota(f"이번 실행 한도 {MAX_CALLS}회 도달")
        if time.time() - T0 > BUDGET:
            raise Quota(f"실행 시간 {BUDGET / 60:.0f}분 도달")
        calls += 1
    err = None
    for i in range(3):
        try:
            r = requests.get(f"{API}/{path}", params={"crtfc_key": KEY, **params}, timeout=(20, 180))
            if path.endswith(".json"):
                js = r.json()
                st = js.get("status")
                if st in ("020", "021"):
                    raise Quota(f"DART 사용한도 초과({st}) {js.get('message')}")
                if st == "010":
                    raise SystemExit("DART_API_KEY 가 등록되지 않았거나 잘못됨")
                return js
            return r.content
        except (Quota, SystemExit):
            raise
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(3 * (i + 1))
    raise RuntimeError(f"{path} 실패: {err!r}")


def num(s):
    s = str(s or "").replace(",", "").strip()
    if s in ("", "-"):
        return None
    neg = s.startswith("(") and s.endswith(")")
    try:
        v = float(s.strip("()"))
    except ValueError:
        return None
    return -v if neg else v


def corp_map():
    z = zipfile.ZipFile(io.BytesIO(get("corpCode.xml")))
    root = ET.fromstring(z.read(z.namelist()[0]))
    return {e.findtext("stock_code").strip(): e.findtext("corp_code").strip()
            for e in root.iter("list") if (e.findtext("stock_code") or "").strip()}


def targets():
    lst = pd.DataFrame(json.load(open(f"{HIST}/listing.json", encoding="utf-8")))
    ks = lst[lst.Market == "KOSPI"].set_index("Code")
    px = pd.read_parquet(f"{HIST}/prices_KOSPI.parquet", columns=["Date", "Code", "Close"])
    px["Date"] = pd.to_datetime(px.Date)
    q = px[px.Date.dt.month.isin([3, 6, 9, 12])]
    q = q[q.groupby(q.Date.dt.to_period("Q")).Date.transform("max") == q.Date]
    q = q.assign(mc=q.Close * q.Code.map(ks.shares_est))
    top = q.sort_values("mc", ascending=False).groupby("Date").head(200)
    cf_codes = sorted(set(top.Code) - set(ks.index[ks.Name.str.contains(FIN_RE)]))
    return sorted(ks.index), cf_codes


def save(name, rows):
    pd.DataFrame(rows).to_parquet(os.path.join(PART, name), index=False)


def multi_task(y, rc, bi, cc):
    """손익 주요계정: 100개사 묶음 하나 → multi_<연도>_<보고서>_<묶음>.parquet"""
    rep, md = REPORTS[rc]
    name = f"multi_{y}_{rep}_{bi}.parquet"
    if os.path.exists(os.path.join(PART, name)):
        return name, "있음"
    js = get("fnlttMultiAcnt.json", corp_code=",".join(cc), bsns_year=y, reprt_code=rc)
    rows = []
    for x in js.get("list") or []:
        item = MULTI_ITEM.get(x.get("account_nm", "").strip())
        if not item or not x.get("stock_code"):
            continue
        a, b = num(x.get("thstrm_amount")), num(x.get("thstrm_add_amount"))
        rows.append({"code": x["stock_code"].strip(), "period_end": f"{y}-{md}", "report": rep,
                     "fs": "연결" if x.get("fs_div") == "CFS" else "별도", "item": item,
                     "v3m": a if rep != "FY" else None, "vcum": b if (b is not None and rep in ("H1", "Q3")) else a,
                     "rcept_dt": str(x.get("rcept_no", ""))[:8]})
    save(name, rows)
    return name, f"{len(rows)}행"


def cf_task(y, codes, cmap):
    """현금흐름(사업보고서) 한 해 치: 종목별(연결 우선, 없으면 별도). 시간·한도에 걸리면 받은 데까지 저장."""
    name = f"cf_{y}_FY.parquet"
    if os.path.exists(os.path.join(PART, name)):
        return name, "있음"
    prev = os.path.join(PART, name + ".partial")
    rows, done = [], set()
    if os.path.exists(prev + ".done"):
        done = set(json.load(open(prev + ".done")))
        if os.path.exists(prev) and os.path.getsize(prev) > 0:
            rows = pd.read_parquet(prev).to_dict("records")
    try:
        for c in codes:
            if c in done or c not in cmap:
                continue
            got = []
            for fs in ("CFS", "OFS"):
                js = get("fnlttSinglAcntAll.json", corp_code=cmap[c], bsns_year=y, reprt_code="11011", fs_div=fs)
                for x in js.get("list") or []:
                    if x.get("sj_div") != "CF":
                        continue
                    item = CF_ID.get(x.get("account_id", "").strip())
                    if not item:
                        nm = x.get("account_nm", "").strip()
                        item = next((it for rx, it in CF_NM if rx.match(nm)), None)
                    if item and not any(g["item"] == item for g in got):
                        got.append({"code": c, "period_end": f"{y}-12-31", "report": "FY",
                                    "fs": "연결" if fs == "CFS" else "별도", "item": item, "v3m": None,
                                    "vcum": num(x.get("thstrm_amount")), "rcept_dt": str(x.get("rcept_no", ""))[:8]})
                if got:
                    break
            rows += got
            done.add(c)
    except Quota:
        pd.DataFrame(rows).to_parquet(prev, index=False)
        json.dump(sorted(done), open(prev + ".done", "w"))
        return name, f"중단 {len(done)}/{len(codes)}종목"
    save(name, rows)
    for f in (prev, prev + ".done"):
        if os.path.exists(f):
            os.remove(f)
    return name, f"{len(rows)}행"


def run_all(pl_codes, cf_codes, cmap):
    from concurrent.futures import ThreadPoolExecutor, as_completed
    cc = [cmap[c] for c in pl_codes if c in cmap]
    batches = [cc[i:i + 100] for i in range(0, len(cc), 100)]
    jobs = []
    with ThreadPoolExecutor(int(os.environ.get("FIN_WORKERS", "10"))) as ex:
        for y in YEARS:                                   # 손익(핵심)을 먼저 큐에 넣는다
            for rc, (rep, _) in REPORTS.items():
                if y == 2015 and rep != "FY":   # 2015 1~3분기는 제공 안 됨
                    continue
                for bi, b in enumerate(batches):
                    jobs.append(ex.submit(lambda y=y, rc=rc, bi=bi, b=b: _safe(multi_task, y, rc, bi, b)))
        for y in YEARS:                                   # 현금흐름은 연도별 1작업(작업 안에서 종목 순서대로)
            if y <= 2025:
                jobs.append(ex.submit(cf_task, y, cf_codes, cmap))
        incomplete = 0
        for fu in as_completed(jobs):
            name, msg = fu.result()
            incomplete += ("중단" in msg) or ("건너뜀" in msg)
            print(f"{name}: {msg} (누적 호출 {calls}, {(time.time() - T0) / 60:.0f}분)", flush=True)
    return incomplete


def _safe(fn, *a):
    try:
        return fn(*a)
    except Quota as e:
        return f"{fn.__name__}{a[:3]}", f"건너뜀({e})"


def combine():
    parts = [os.path.join(PART, p) for p in sorted(os.listdir(PART)) if p.endswith(".parquet")]
    frames = [pd.read_parquet(p) for p in parts]
    frames = [f for f in frames if len(f)]
    if not frames:
        return pd.DataFrame(columns=["code"]), parts
    fin = pd.concat(frames, ignore_index=True)
    fin = fin.drop_duplicates(["code", "fs", "period_end", "report", "item"], keep="last")
    fin["fy_month"] = "12"
    fin.to_parquet(os.path.join(OUT, "fin.parquet"), index=False)
    return fin, parts


def main():
    if not KEY:
        sys.exit("DART_API_KEY 비밀값이 없음 — 저장소 Settings → Secrets → Actions 에 등록 필요")
    os.makedirs(PART, exist_ok=True)
    status = "완료"
    try:
        cmap = corp_map()
        all_codes, cf_codes = targets()
        print(f"corp_code {len(cmap)}개, 대상 {len(cf_codes)}종목", flush=True)
        if run_all(cf_codes, cf_codes, cmap):      # 손익도 백테스트 대상(과거 시총 상위 200, 비금융)만
            status = "일부만 받음(다음 실행에 이어받음)"
    except Quota as e:
        status = f"중단(다음 실행에 이어받음): {e}"
        print(status, flush=True)
    fin, parts = combine()
    n_multi = sum(1 for p in parts if "multi_" in p)
    json.dump({"status": status, "calls": calls, "multi_parts": n_multi, "parts": len(parts), "rows": len(fin), "codes": int(fin.code.nunique())},
              open(os.path.join(OUT, "meta.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"{status} — 호출 {calls}, 조각 {len(parts)}, {len(fin)}행", flush=True)


if __name__ == "__main__":
    main()
