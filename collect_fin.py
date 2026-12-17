"""백테스트용 분기 재무: OpenDART '재무정보 일괄다운로드'(키 불필요, 공공데이터 이용 제한 없음)의 손익·현금흐름표.

python collect_fin.py probe   → out_fin/probe/ 에 다운로드 페이지 구조 저장
python collect_fin.py         → out_fin/fin.parquet, out_fin/files.json, out_fin/meta.json
  fin.parquet (long): code, name, market, fs(연결/별도), fy_month, period_end, report(Q1/H1/Q3/FY),
                      item(rev/op/ni/ni_own/ocf/capex), v3m(3개월), vcum(누적 또는 연간) — 원 단위
워크플로 fin.yml 이 out_fin 을 fin 브랜치에 단일 커밋으로 덮어쓴다.
"""
import io
import json
import os
import re
import sys
import time
import zipfile

import pandas as pd
import requests

BASE = "https://opendart.fss.or.kr"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_fin")
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Accept-Language": "ko-KR,ko;q=0.9",
      "Referer": f"{BASE}/disclosureinfo/fnltt/dwld/main.do", "X-Requested-With": "XMLHttpRequest"}
S = requests.Session()
S.headers.update(UA)
START_YEAR = int(os.environ.get("FIN_START", "2015"))

CODES = {
    "rev": {"ifrs-full_Revenue", "ifrs_Revenue"},
    "op": {"dart_OperatingIncomeLoss"},
    "ni": {"ifrs-full_ProfitLoss", "ifrs_ProfitLoss"},
    "ni_own": {"ifrs-full_ProfitLossAttributableToOwnersOfParent", "ifrs_ProfitLossAttributableToOwnersOfParent"},
    "ocf": {"ifrs-full_CashFlowsFromUsedInOperatingActivities", "ifrs_CashFlowsFromUsedInOperatingActivities"},
    "capex": {"ifrs-full_PurchaseOfPropertyPlantAndEquipment", "ifrs_PurchaseOfPropertyPlantAndEquipment"},
}
NAMES = {  # 회사 고유 항목코드를 쓰는 경우 항목명으로 보완
    "rev": re.compile(r"^(매출액|수익\(매출액\)|영업수익|매출)$"),
    "op": re.compile(r"^영업이익(\(손실\))?$|^영업손익$"),
    "ocf": re.compile(r"^영업활동(으로\s*인한|으로부터의)?\s*현금\s*흐름"),
    "capex": re.compile(r"^유형자산의?\s*취득"),
}
REPORT = {"1분기보고서": "Q1", "반기보고서": "H1", "3분기보고서": "Q3", "사업보고서": "FY"}


def probe():
    d = os.path.join(OUT, "probe")
    os.makedirs(d, exist_ok=True)
    r = S.get(f"{BASE}/disclosureinfo/fnltt/dwld/main.do", timeout=30)
    open(f"{d}/main.html", "w", encoding="utf-8").write(f"STATUS {r.status_code}\n" + r.text)


def probe2():
    """다운로드 요청 방식 점검: 첫 PL 파일로 여러 방식을 시도해 응답을 출력."""
    files = file_list()
    f = next(x for x in files if x["role"] == "PL")
    fl = f["fl"]
    variants = []
    for method in ("get", "post"):
        for with_cookie in (True, False):
            for ref in (True, False):
                variants.append((method, with_cookie, ref))
    for method, with_cookie, ref in variants:
        ss = requests.Session()
        h = {"User-Agent": UA["User-Agent"], "Accept-Language": UA["Accept-Language"]}
        if ref:
            h["Referer"] = f"{BASE}/disclosureinfo/fnltt/dwld/main.do"
        ss.headers.update(h)
        if with_cookie:
            ss.get(f"{BASE}/disclosureinfo/fnltt/dwld/main.do", timeout=30)
            ss.post(f"{BASE}/disclosureinfo/fnltt/dwld/list.do", timeout=30)
        url = f"{BASE}/cmm/downloadFnlttZip.do"
        try:
            if method == "get":
                r = ss.get(url, params={"fl_nm": fl}, timeout=(20, 60), stream=True)
            else:
                r = ss.post(url, data={"fl_nm": fl}, timeout=(20, 60), stream=True)
            head = r.raw.read(1200)
            body = head.decode("utf-8", errors="replace")
            body = re.sub(r"\s+", " ", body[body.find("</head>"):] if "</head>" in body else body)
            print(f"[{method} cookie={with_cookie} ref={ref}] {r.status_code} {r.headers.get('content-type')} body={body[:700]}", flush=True)
            if method == "get" and with_cookie and ref:
                print("FULL:", re.sub(r"\s+", " ", head.decode("utf-8", errors="replace")), flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"[{method} cookie={with_cookie} ref={ref}] 오류 {e!r}", flush=True)
    print("list.html 안 download_ext002 예:", re.findall(r"download_ext002\([^)]*\)", open(os.path.join(OUT, "probe", "list.html"), encoding="utf-8").read())[:3], flush=True)


def file_list():
    S.get(f"{BASE}/disclosureinfo/fnltt/dwld/main.do", timeout=30)
    r = None
    for method in ("post", "get"):
        r = getattr(S, method)(f"{BASE}/disclosureinfo/fnltt/dwld/list.do", timeout=30)
        if r.status_code == 200 and "download_ext002" in r.text:
            break
    os.makedirs(os.path.join(OUT, "probe"), exist_ok=True)
    open(os.path.join(OUT, "probe", "list.html"), "w", encoding="utf-8").write(r.text)
    calls = re.findall(r"download_ext002\(\s*'?([^,']*)'?\s*,\s*'?([^,']*)'?\s*,\s*'?([^,']*)'?\s*,\s*'([^']+)'\s*\)", r.text)
    files = [{"yr": a, "docu": b, "role": c, "fl": f} for a, b, c, f in calls]
    print(f"목록 {len(files)}개 (예: {files[:3]})")
    return files


def kind_of(f):
    s = " ".join(f.values()).upper()
    if re.search(r"(^|_)CF(_|\.|$)", f["fl"].upper()) or "CF" == f["role"].upper() or "현금흐름" in s:
        return "CF"
    if re.search(r"(^|_)(PL|CI|IS)(_|\.|$)", f["fl"].upper()) or f["role"].upper() in ("PL", "CI", "IS") or "손익" in s:
        return "PL"
    return None


def num(s):
    s = str(s).strip().replace(",", "")
    if s in ("", "nan", "-"):
        return None
    neg = s.startswith("(") and s.endswith(")")
    s = s.strip("()")
    try:
        v = float(s)
    except ValueError:
        return None
    return -v if neg else v


def parse_txt(raw, fname):
    txt = raw.decode("cp949", errors="replace")
    df = pd.read_csv(io.StringIO(txt), sep="\t", dtype=str, on_bad_lines="skip", quoting=3)
    df.columns = [str(c).strip() for c in df.columns]
    need = {"종목코드", "항목코드", "항목명", "보고서종류", "결산기준일"}
    if not need <= set(df.columns):
        return []
    cur = [c for c in df.columns if c.startswith("당기")]
    c3 = next((c for c in cur if "3개월" in c), None)
    cc = next((c for c in cur if "누적" in c), None) or next((c for c in cur if "3개월" not in c), None)
    if cc is None and c3 is None:
        return []
    fs = "연결" if ("연결" in fname or "연결" in str(df.get("재무제표종류", pd.Series([""])).iloc[0])) else "별도"
    df["항목코드"] = df["항목코드"].astype(str).str.strip()
    df["항목명"] = df["항목명"].astype(str).str.strip()
    out = []
    for item, codes in CODES.items():
        m = df["항목코드"].isin(codes)
        if item in NAMES:
            m |= df["항목명"].str.match(NAMES[item])
        sub = df[m]
        if sub.empty:
            continue
        # 종목별 첫 행(표준코드 우선)
        sub = sub.assign(_std=~sub["항목코드"].isin(codes)).sort_values("_std").drop_duplicates("종목코드")
        for r in sub.itertuples(index=False):
            row = dict(zip(sub.columns, r))
            out.append({
                "code": str(row["종목코드"]).strip("[] "), "name": row.get("회사명"), "market": row.get("시장구분"),
                "fs": fs, "fy_month": str(row.get("결산월", "")).strip(), "period_end": str(row["결산기준일"]).strip(),
                "report": REPORT.get(str(row["보고서종류"]).strip()), "item": item,
                "v3m": num(row[c3]) if c3 else None, "vcum": num(row[cc]) if cc else None,
            })
    return out


def fetch_one(f):
    """zip 하나 받아 파싱 → parts/<파일명>.parquet. 실패하면 None."""
    part = os.path.join(OUT, "parts", re.sub(r"[^A-Za-z0-9_.-]", "_", f["fl"]) + ".parquet")
    if os.path.exists(part):
        return f["fl"], "이미 있음"
    t0 = time.time()
    err = None
    ss = requests.Session()
    ss.headers.update({k: v for k, v in UA.items() if k != "X-Requested-With"})
    for i in range(3):
        try:
            ss.get(f"{BASE}/disclosureinfo/fnltt/dwld/main.do", timeout=30)      # 세션 쿠키
            z = ss.get(f"{BASE}/cmm/downloadFnlttZip.do?fl_nm={f['fl']}", timeout=(20, 600))
            zf = zipfile.ZipFile(io.BytesIO(z.content))
            break
        except zipfile.BadZipFile as e:
            err = f"{e!r} status={z.status_code} type={z.headers.get('content-type')} len={len(z.content)}"
            os.makedirs(os.path.join(OUT, "probe"), exist_ok=True)
            open(os.path.join(OUT, "probe", "bad_" + f["fl"] + ".txt"), "wb").write(z.content[:3000])
            time.sleep(5 * (i + 1))
        except Exception as e:  # noqa: BLE001
            err = repr(e)
            time.sleep(5 * (i + 1))
    else:
        return f["fl"], f"실패 {err}"
    size = len(z.content) / 1e6
    rows = []
    for name in zf.namelist():
        if name.lower().endswith(".txt"):
            rows += parse_txt(zf.read(name), name)
    pd.DataFrame(rows).to_parquet(part, index=False)
    return f["fl"], f"{size:.1f}MB {time.time() - t0:.0f}초 {len(rows)}행"


def main():
    t_start = time.time()
    budget = float(os.environ.get("FIN_BUDGET_MIN", "70")) * 60
    files = file_list()
    os.makedirs(os.path.join(OUT, "parts"), exist_ok=True)
    json.dump(files, open(os.path.join(OUT, "files.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=0)
    yr = lambda f: int(re.search(r"(\d{4})", f["yr"] or f["fl"])[1])
    picks = [f for f in files if kind_of(f) and re.search(r"(\d{4})", f["yr"] or f["fl"]) and yr(f) >= START_YEAR]
    picks.sort(key=yr)
    print(f"받을 파일 {len(picks)}개: " + ", ".join(f["fl"] for f in picks[:6]) + " ...", flush=True)
    if not picks:
        sys.exit("손익·현금흐름 파일을 못 찾음 — probe/list.html 확인")
    log = []
    from concurrent.futures import ThreadPoolExecutor, as_completed
    with ThreadPoolExecutor(int(os.environ.get("FIN_WORKERS", "6"))) as ex:
        futs = {}
        for f in picks:
            futs[ex.submit(lambda f=f: fetch_one(f) if time.time() - t_start < budget else (f["fl"], "시간 초과로 건너뜀"))] = f
        for fu in as_completed(futs):
            fl, msg = fu.result()
            log.append(f"{fl}: {msg}")
            print(log[-1], flush=True)
    parts = [os.path.join(OUT, "parts", p) for p in sorted(os.listdir(os.path.join(OUT, "parts")))]
    fin = pd.concat([pd.read_parquet(p) for p in parts if os.path.getsize(p) > 0], ignore_index=True)
    fin = fin[fin.report.notna() & fin.code.astype(str).str.fullmatch(r"\d{6}")]
    fin = fin.drop_duplicates(["code", "fs", "period_end", "report", "item"], keep="last")
    fin.to_parquet(os.path.join(OUT, "fin.parquet"), index=False)
    done = sum(1 for p in parts)
    json.dump({"files": len(picks), "done": done, "rows": len(fin), "codes": int(fin.code.nunique()),
               "periods": sorted(fin.period_end.unique().tolist()), "log": log},
              open(os.path.join(OUT, "meta.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"완료: 파일 {done}/{len(picks)}, {len(fin)}행, {fin.code.nunique()}종목", flush=True)


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    if len(sys.argv) > 1 and sys.argv[1] == "probe":
        probe()
    elif len(sys.argv) > 1 and sys.argv[1] == "probe2":
        probe2()
    else:
        main()
