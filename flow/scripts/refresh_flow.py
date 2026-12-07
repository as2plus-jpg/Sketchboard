#!/usr/bin/env python3
"""코스피 수급 보드 — 정적 스냅샷 수집기 (GitHub Actions 전용).

원천 (전부 인증 불필요, JSON)
  stock.naver.com/api/domestic/market/trend/daily   일자별 투자자 순매수
  stock.naver.com/api/domestic/market/trend/time    장중 시간별 누적 스냅샷(최근 200개)
  stock.naver.com/api/stockSecurity/exchanges/market-status   장(세션) 상태

miniapps/kospi-flow-board/app.py 의 조회·집계 로직을 그대로 옮긴 것(수치 동일):
  단위    KOSPI·KOSDAQ 원 → 억원(소수 2자리), FUT 계약 수
  집계    개인 8000 / 외국인 9000+9001 / 기관계 1000~6000 /
          투신(사모) 3000+3100 / 기타법인 7100
  통합(ALL)은 KRX·NXT 를 항목별로 단순 합산(네이버에 ALL 원천이 없음)

출력: <repo>/data.json  (index.html 이 그대로 읽는 정적 파일)
  - 모든 조합(KOSPI/KOSDAQ × KRX/NXT/ALL, FUT × KRX/ALL)의 최신 스냅샷과
    최근 20거래일 일자별 이력, 오늘 장중 추이를 한 파일에 담는다.
  - 기존 data.json 에 오늘 날짜로 쌓인 장중 포인트가 있으면 합쳐서
    네이버 /time 의 최근 200개 제한 너머로도 그날 기록이 이어진다.
  - snapshot_asof: 수집 완료 시각(KST ISO).

실행: python3 scripts/refresh_flow.py
값이 하나도 안 바뀌면 파일을 다시 쓰지 않는다(종료코드 0 유지).
"""

import json
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
# flow/scripts/refresh_flow.py 로 두면 저장 위치는 flow/, 리포 루트에 두면 리포 루트.
ROOT = os.path.dirname(HERE) if os.path.basename(HERE) == "scripts" else HERE
DATA_PATH = os.environ.get("FLOW_DATA") or os.path.join(ROOT, "data.json")

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36")
BASE = "https://stock.naver.com/api/domestic/market/trend/"
STATUS_URL = ("https://stock.naver.com/api/stockSecurity/exchanges/market-status"
              "?exchanges=krx&exchanges=nxt")
HEADERS = {
    "User-Agent": UA,
    "Referer": "https://stock.naver.com/market/stock/kr/trend/trader",
    "Accept": "application/json",
}

# 화면 열 순서 (이 순서를 페이지도 그대로 쓴다)
CATS = ["ind", "frgn", "inst", "fin", "ins", "trust", "bank", "othfin", "pension", "corp"]
INST_CODES = ["1000", "2000", "3000", "3100", "4000", "5000", "6000"]
MARKETS = ["KOSPI", "KOSDAQ", "FUT"]
TRADES = ("KRX", "NXT", "ALL")
DAY_COMBOS = [("KRX", "KOSPI"), ("KRX", "KOSDAQ"), ("KRX", "FUT"),
              ("NXT", "KOSPI"), ("NXT", "KOSDAQ")]
DAYS = 26          # 20거래일 + 여유(한쪽 거래소에 빠진 날이 있어도 20개가 찬다)
MAX_POINTS = 300   # data.json 에 보관하는 장중 포인트 상한(차트 해상도와 파일 크기 절충)
RETRY = 3


# ---------------------------------------------------------------- 시간
def now_kst():
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Seoul"))
    except Exception:
        return datetime.now(timezone.utc) + timedelta(hours=9)


# ---------------------------------------------------------------- 원천 호출
def _get(url, timeout=8.0, tries=RETRY):
    """짧은 재시도 — Actions 한 번이 실패해도 다음 15분에 다시 시도된다."""
    last = None
    for i in range(tries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=timeout)
            r.raise_for_status()
            return r.json(), None
        except Exception as e:  # noqa: BLE001
            last = e
            if i + 1 < tries:
                time.sleep(0.8 * (i + 1))
    return None, str(last)[:120]


def parse_amounts(net_amounts, unit):
    raw = {}
    for n in net_amounts or []:
        try:
            raw[str(n.get("investorGubun"))] = float(n.get("diffValue") or 0)
        except Exception:
            continue
    if not raw:
        return None
    g = lambda c: raw.get(c, 0.0)
    v = {
        "ind": g("8000"),
        "frgn": g("9000") + g("9001"),
        "inst": sum(g(c) for c in INST_CODES),
        "fin": g("1000"),
        "ins": g("2000"),
        "trust": g("3000") + g("3100"),
        "bank": g("4000"),
        "othfin": g("5000"),
        "pension": g("6000"),
        "corp": g("7100"),
    }
    if unit == "eok":
        return {k: round(x / 1e8, 2) for k, x in v.items()}
    return {k: int(round(x)) for k, x in v.items()}


def unit_of(market):
    return "contract" if market == "FUT" else "eok"


def fetch_daily(trade, market):
    """일자별(최신순) — {'rows': [{'d':..,'v':{..}}], 'error': ..}"""
    url = f"{BASE}daily?tradeType={trade}&marketType={market}&startIdx=0&pageSize={DAYS}"
    d, err = _get(url)
    out = {"rows": [], "error": err}
    if not d:
        return out
    unit = unit_of(market)
    for c in d.get("content") or []:
        bd = c.get("bizdate")
        v = parse_amounts(c.get("netAmounts"), unit)
        if bd and v:
            out["rows"].append({"d": bd, "v": v})
    if not out["rows"]:
        out["error"] = out["error"] or "일자별 값 없음"
    return out


def fetch_time(trade, market, date):
    """오늘 장중 스냅샷 — {'rows': {HHMMSS: {cat: v}}, 'error': ..}"""
    url = (f"{BASE}time?tradeType={trade}&marketType={market}"
           f"&bizdate={date}&startIdx=0&pageSize=200")
    d, err = _get(url)
    rows = {}
    if not d:
        return {"rows": rows, "error": err}
    unit = unit_of(market)
    for c in d.get("content") or []:
        if c.get("bizdate") != date:
            continue
        v = parse_amounts(c.get("netAmounts"), unit)
        if v and c.get("time"):
            rows[str(c["time"])] = v
    return {"rows": rows, "error": err}


def fetch_status():
    """장 세션 상태 — KRX·NXT 각 시장. 실패하면 sessions 비고 error."""
    d, err = _get(STATUS_URL, timeout=8.0)
    out = {"sessions": {}, "error": err, "server": None}
    if not d:
        return out
    out["server"] = d.get("serverTime")
    for ex in d.get("exchanges") or []:
        for s in ex.get("statuses") or []:
            if (s.get("stockType") or "") != "stock":
                continue
            latest = (s.get("latest") or {}).get("session") or {}
            today = s.get("today") or {}
            out["sessions"][f"{ex.get('exchange')}:{s.get('marketType')}"] = {
                "trading": bool(today.get("isTradingDay")),
                "detail": latest.get("marketStatusDetailType"),
                "label": latest.get("displayLabel"),
                "open": latest.get("openAt"),
                "close": latest.get("closeAt"),
                "delay": s.get("delayMinutes"),
            }
    return out


# ---------------------------------------------------------------- 장 상태 판정
def _phase_one(s, latest_date, today):
    if not s:
        if latest_date and latest_date != today:
            return {"code": "closed", "label": "직전 거래일 확정"}
        return {"code": "unknown", "label": "상태 미확인"}
    if not s.get("trading"):
        return {"code": "closed", "label": "휴장 · 최근 거래일 확정"}
    if latest_date and latest_date != today:
        return {"code": "closed", "label": "직전 거래일 확정"}
    if s.get("detail") == "open":
        return {"code": "open", "label": "장중 잠정"}
    if s.get("detail") in ("pre", "before", "preOpen", "beforeOpen"):
        return {"code": "pre", "label": "개장 전 · 직전 값"}
    return {"code": "closed", "label": "마감 후 확정"}


def phase_of(trade, market, status, latest_date, today):
    sessions = status.get("sessions") or {}
    if market == "FUT":
        keys = ["krx:KOSPI"]          # 선물 세션 상태는 코스피 정규장 시각을 따른다
    elif trade == "ALL":
        keys = ["krx:" + market, "nxt:" + market]
    elif trade == "NXT":
        keys = ["nxt:" + market]
    else:
        keys = ["krx:" + market]
    parts = [_phase_one(sessions.get(k), latest_date, today) for k in keys]
    if len(parts) == 1:
        return parts[0]
    for code in ("open", "pre"):      # 둘 중 하나라도 열려 있으면 장중
        for p in parts:
            if p["code"] == code:
                return p
    return parts[0]


# ---------------------------------------------------------------- 병합·압축
def thin(times, n=MAX_POINTS):
    if len(times) <= n:
        return times
    step = math.ceil(len(times) / n)
    kept = times[::step]
    if kept[-1] != times[-1]:
        kept.append(times[-1])
    return kept


def old_map(old_node, date):
    """직전 data.json 의 오늘 장중 포인트 → {HHMM: {cat: v}} (날짜 다르면 버린다)."""
    out = {}
    if not old_node or old_node.get("date") != date:
        return out
    for r in old_node.get("rows") or []:
        try:
            t = int(r[0])
            out[t] = {c: r[1 + i] for i, c in enumerate(CATS)}
        except Exception:
            continue
    return out


def merged_map(naver_rows, old_node, date):
    """저장돼 있던 오늘 포인트 + 이번에 받은 포인트(같은 시각은 새 값 우선)."""
    m = old_map(old_node, date)
    for t, v in (naver_rows or {}).items():
        try:
            m[int(str(t)[:4])] = v
        except Exception:
            continue
    return m


def node_from(m, date, live):
    if not m:
        return {"date": date, "rows": [], "error": None, "live": False,
                "partial": False, "points": 0, "empty": "none"}
    times = sorted(m)
    picked = thin(times)
    rows = [[t] + [m[t].get(c) for c in CATS] for t in picked]
    return {
        "date": date,
        "rows": rows,
        "error": None,
        "live": live,
        "partial": f"{picked[0]:04d}" > "0905",
        "from": f"{picked[0]:04d}",
        "to": f"{picked[-1]:04d}",
        "points": len(times),
    }


def combine_all(a, b, date, live):
    """KRX·NXT 두 장중 맵 → 통합(ALL). 한쪽만 있으면 있는 쪽, 시각 사이는 직전 값 유지."""
    if not a and not b:
        return node_from({}, date, False)
    times = sorted(set(a) | set(b))
    merged, last_a, last_b = {}, None, None
    for t in times:
        if t in a:
            last_a = a[t]
        if t in b:
            last_b = b[t]
        base, extra = last_a or {}, last_b or {}
        merged[t] = {c: round(base.get(c, 0) + extra.get(c, 0), 2) for c in CATS}
    return node_from(merged, date, live)


def merge_daily_all(krx_rows, nxt_rows):
    """KRX·NXT 일자별 → 통합. 한쪽에 없는 날은 있는 쪽 값만(화면 병합 규칙과 동일)."""
    by_date, order = {}, []
    for r in krx_rows or []:
        by_date.setdefault(r["d"], {})["a"] = r["v"]
        order.append(r["d"])
    for r in nxt_rows or []:
        e = by_date.setdefault(r["d"], {})
        if "a" not in e:
            order.append(r["d"])
        e["b"] = r["v"]
    out = []
    for d in sorted(set(order), reverse=True):
        e = by_date[d]
        av, bv = e.get("a"), e.get("b")
        v = {}
        for c in CATS:
            x = av.get(c) if av else None
            y = bv.get(c) if bv else None
            v[c] = None if (x is None and y is None) else round((x or 0) + (y or 0), 2)
        out.append({"d": d, "v": v})
    return out


# ---------------------------------------------------------------- 조립
def load_old():
    try:
        with open(DATA_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def log(*a):
    print(*a, flush=True)


def build():
    kst = now_kst()
    today = kst.strftime("%Y%m%d")
    old = load_old() or {}
    old_days = old.get("days") or {}
    old_intraday = old.get("intraday") or {}

    results = {}
    with ThreadPoolExecutor(max_workers=8) as pool:
        fut = {}
        for trade, market in DAY_COMBOS:
            fut[pool.submit(fetch_daily, trade, market)] = ("daily", trade, market)
            fut[pool.submit(fetch_time, trade, market, today)] = ("time", trade, market)
        fut[pool.submit(fetch_status)] = ("status", "", "")
        for f in fut:
            kind, tr, mk = fut[f]
            try:
                results[(kind, tr, mk)] = f.result()
            except Exception as e:  # noqa: BLE001
                results[(kind, tr, mk)] = {"error": str(e)[:120]}

    errs = []

    # 일자별 — 실패한 조합은 직전 data.json 값을 그대로 쓴다(빈 표로 덮지 않음)
    days = {m: {} for m in MARKETS}
    for trade, market in DAY_COMBOS:
        r = results.get(("daily", trade, market)) or {}
        rows = r.get("rows") or []
        if not rows:
            rows = ((old_days.get(market) or {}).get(trade) or [])
            if r.get("error"):
                errs.append(f"{market}/{trade} 일자별: {r['error']}")
        days[market][trade] = rows
    for market in ("KOSPI", "KOSDAQ"):
        days[market]["ALL"] = merge_daily_all(days[market]["KRX"], days[market]["NXT"])
    days["FUT"]["ALL"] = days["FUT"]["KRX"]

    # 오늘 장중 — 거래소별로 받은 값을 저장분과 합친 뒤, 통합을 계산
    intraday = {}
    for market in MARKETS:
        trades = ("KRX", "ALL") if market == "FUT" else TRADES
        intraday[market] = {}
        maps = {}
        for trade in ("KRX", "NXT"):
            if (trade, market) not in DAY_COMBOS:
                continue
            r = results.get(("time", trade, market)) or {}
            if r.get("error"):
                errs.append(f"{market}/{trade} 장중: {r['error']}")
            o = (old_intraday.get(market) or {}).get(trade)
            maps[trade] = merged_map(r.get("rows") or {}, o, today)
        for trade in trades:
            if trade == "ALL":
                if market == "FUT":
                    base = maps.get("KRX") or {}
                    node = node_from(dict(base), today, bool(base))
                    node["note"] = "선물은 NXT에 없어 KRX 코스피200 선물 값을 그대로 쓴다."
                else:
                    node = combine_all(maps.get("KRX") or {}, maps.get("NXT") or {}, today,
                                       bool(maps.get("KRX")) or bool(maps.get("NXT")))
            else:
                m = maps.get(trade) or {}
                node = node_from(m, today, bool(m))
            intraday[market][trade] = node

    status = results.get(("status", "", "")) or {"sessions": {}, "error": None}
    if status.get("error"):
        errs.append(f"장 상태: {status['error']}")

    phases = {}
    for market in MARKETS:
        for trade in ("KRX", "NXT", "ALL"):
            if trade == "NXT" and market == "FUT":
                continue
            rows = days[market].get(trade) or []
            latest = rows[0]["d"] if rows else None
            phases[f"{market}:{trade}"] = phase_of(trade, market, status, latest, today)

    latest_any = None
    for market in MARKETS:
        rows = days[market].get("KRX") or []
        if rows:
            latest_any = max(latest_any or "", rows[0]["d"])

    # 화면이 그대로 쓰는 payload + 정적 보드용 필드
    payload = {
        "schema": 1,
        "snapshot_asof": kst.isoformat(timespec="seconds"),
        "today": today,
        "server": kst.strftime("%H:%M"),
        "server_date": kst.strftime("%Y-%m-%d"),
        "latest_date": latest_any,
        "unit": {m: unit_of(m) for m in MARKETS},
        "cats": CATS,
        "days": days,
        "phases": phases,
        "status_ok": bool(status.get("sessions")),
        "errors": errs[:4],
        "sources": [
            {"name": "네이버 증권 투자자별 매매동향", "ok": not any("일자별" in e for e in errs),
             "error": next((e for e in errs if "일자별" in e), None)},
            {"name": "네이버 장 상태", "ok": bool(status.get("sessions")), "error": status.get("error")},
        ],
        "intraday": intraday,
    }

    # 화면이 읽기 쉽게 정리한 요약 로그
    for market in MARKETS:
        for trade in sorted(intraday[market]):
            n = intraday[market][trade]
            log(f"  장중 {market}/{trade}: {len(n['rows'])}점 "
                f"{n.get('from', '-')}~{n.get('to', '-')} (총 {n.get('points', 0)})")
    for market in MARKETS:
        for trade in sorted(days[market]):
            log(f"  일자별 {market}/{trade}: {len(days[market][trade])}일"
                + (f" (최신 {days[market][trade][0]['d']})" if days[market][trade] else ""))
    if errs:
        log("  경고: " + " / ".join(errs[:4]))
    return payload


def dump(payload):
    txt = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    old_txt = None
    if os.path.exists(DATA_PATH):
        with open(DATA_PATH, encoding="utf-8") as f:
            old_txt = f.read()
    if old_txt == txt:
        return False
    tmp = DATA_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(txt)
    os.replace(tmp, DATA_PATH)
    return True


def main():
    started = time.time()
    try:
        payload = build()
    except Exception as e:  # noqa: BLE001
        log(f"수집 실패: {e}")
        return 1
    changed = dump(payload)
    size = os.path.getsize(DATA_PATH) if os.path.exists(DATA_PATH) else 0
    log(f"data.json {'갱신' if changed else '변경 없음'} — {size / 1024:.1f} KB, "
        f"{time.time() - started:.1f}s, asof {payload['snapshot_asof']}")
    # 오늘 값이 하나도 없고 오류까지 있으면 워크플로가 알아채도록 실패로 끝낸다
    if not payload.get("latest_date") and payload.get("errors"):
        log("값 없음 + 오류 — 실패 처리")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
