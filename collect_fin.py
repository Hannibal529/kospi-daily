"""백테스트용 분기 재무: OpenDART '재무정보 일괄다운로드'(키 불필요, 공공데이터 이용 제한 없음) 손익·현금흐름표.

python collect_fin.py probe   → out_fin/probe/ 에 다운로드 페이지 구조 저장(링크 형식 확인용)
python collect_fin.py         → out_fin/fin.parquet (종목·분기별 주요 계정), out_fin/meta.json
워크플로 fin.yml 이 out_fin 을 fin 브랜치에 단일 커밋으로 덮어쓴다.
"""
import io
import json
import os
import re
import sys
import zipfile

import requests

BASE = "https://opendart.fss.or.kr"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_fin")
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Accept-Language": "ko-KR,ko;q=0.9"}
S = requests.Session()
S.headers.update(UA)


def probe():
    d = os.path.join(OUT, "probe")
    os.makedirs(d, exist_ok=True)
    r = S.get(f"{BASE}/disclosureinfo/fnltt/dwld/main.do", timeout=30)
    open(f"{d}/main.html", "w", encoding="utf-8").write(f"STATUS {r.status_code}\n" + r.text)
    print("main", r.status_code, len(r.text))
    for src in set(re.findall(r'src="([^"]+\.js[^"]*)"', r.text)):
        if any(k in src.lower() for k in ("fnltt", "dwld", "disclosure", "common", "ui")):
            u = src if src.startswith("http") else BASE + src
            try:
                j = S.get(u, timeout=30)
                open(f"{d}/{re.sub(r'[^A-Za-z0-9_.-]', '_', src)[-80:]}", "w", encoding="utf-8").write(j.text)
                print("js", src, j.status_code, len(j.text))
            except Exception as e:  # noqa: BLE001
                print("js 실패", src, e)
    hits = sorted(set(re.findall(r"[^\s\"'<>]*(?:zip|down|Down|dwld)[^\s\"'<>]*", r.text)))
    open(f"{d}/hits.txt", "w", encoding="utf-8").write("\n".join(hits))
    print("\n".join(hits[:80]))


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    if len(sys.argv) > 1 and sys.argv[1] == "probe":
        probe()
    else:
        sys.exit("수집 모드는 아직 없음 — probe 결과를 보고 작성")
