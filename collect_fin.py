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
    df = pd.read_csv(io.StringIO(txt), sep="\t", dtype=str, on_bad_lines="skip", engine="python", quoting=3)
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


def main():
    files = file_list()
    os.makedirs(OUT, exist_ok=True)
    json.dump(files, open(os.path.join(OUT, "files.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=0)
    picks = [f for f in files if kind_of(f) and re.search(r"(\d{4})", f["yr"] or f["fl"]) and int(re.search(r"(\d{4})", f["yr"] or f["fl"])[1]) >= START_YEAR]
    print(f"받을 파일 {len(picks)}개: " + ", ".join(f["fl"] for f in picks[:6]) + " ...")
    if not picks:
        sys.exit("손익·현금흐름 파일을 못 찾음 — probe/list.html 확인")
    rows, log = [], []
    for f in picks:
        for i in range(3):
            try:
                z = S.get(f"{BASE}/cmm/downloadFnlttZip.do", params={"fl_nm": f["fl"]}, timeout=180)
                zf = zipfile.ZipFile(io.BytesIO(z.content))
                break
            except Exception as e:  # noqa: BLE001
                err = e
                time.sleep(5 * (i + 1))
        else:
            log.append(f"실패 {f['fl']}: {err!r}")
            continue
        n0 = len(rows)
        for name in zf.namelist():
            if name.lower().endswith(".txt"):
                rows += parse_txt(zf.read(name), name)
        log.append(f"{f['fl']}: {len(zf.namelist())}개 txt, {len(rows) - n0}행")
        print(log[-1])
        time.sleep(1)
    fin = pd.DataFrame(rows)
    fin = fin[fin.report.notna() & fin.code.str.fullmatch(r"\d{6}")]
    fin = fin.drop_duplicates(["code", "fs", "period_end", "report", "item"], keep="last")
    fin.to_parquet(os.path.join(OUT, "fin.parquet"), index=False)
    json.dump({"files": len(picks), "rows": len(fin), "codes": int(fin.code.nunique()),
               "periods": sorted(fin.period_end.unique().tolist())[-8:], "log": log},
              open(os.path.join(OUT, "meta.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(f"완료: {len(fin)}행, {fin.code.nunique()}종목")


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    if len(sys.argv) > 1 and sys.argv[1] == "probe":
        probe()
    else:
        main()
