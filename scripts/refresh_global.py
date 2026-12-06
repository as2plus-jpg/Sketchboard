"""global/ 정적 스냅샷 갱신 — GitHub Actions 에서 15분마다 실행.

- global/data.json : 매 실행마다 수집해 갱신(실패한 항목은 직전 값 유지 + 로그)
- global/detail/*.json : 1시간에 한 번만 갱신(차트·뉴스는 분 단위로 볼 필요가 없음)
- 값이 하나도 안 바뀌면 커밋하지 않는다.
"""
import concurrent.futures
import datetime as dt
import json
import os
import sys
import tempfile

os.environ.setdefault("DATA_DIR", os.path.join(tempfile.gettempdir(), "perpboard-cache"))
os.makedirs(os.environ["DATA_DIR"], exist_ok=True)

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, HERE)

import board_data as b  # noqa: E402

KST = b.KST
DATA_PATH = os.path.join(REPO, "global", "data.json")
DETAIL_DIR = os.path.join(REPO, "global", "detail")
STATE_PATH = os.path.join(HERE, "state.json")
DETAIL_INTERVAL = 60 * 60  # 초


def log(*a):
    print(*a, flush=True)


def load_json(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def dump_json(p, obj):
    txt = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    old = None
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            old = f.read()
    if old == txt:
        return False
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        f.write(txt)
    return True


def is_empty(v):
    return v is None or v == "" or v == {} or v == []


def merge_into_new(new_board, old_board):
    """새 수집에서 비어 있는 필드는 직전 스냅샷 값으로 채운다(추측값 생성 금지)."""
    old_by = {it.get("id"): it for s in (old_board or {}).get("sections", []) for it in s.get("items", [])}
    kept = []
    for sec in new_board.get("sections", []):
        for it in sec.get("items", []):
            o = old_by.get(it.get("id")) or {}
            filled = []
            for k, v in o.items():
                if k in ("id",):
                    continue
                if is_empty(it.get(k)) and not is_empty(v):
                    it[k] = v
                    filled.append(k)
            if filled:
                kept.append({"id": it.get("id"), "fields": filled})
    fx = new_board.get("fx") or {}
    ofx = (old_board or {}).get("fx") or {}
    if is_empty(fx.get("usdkrw")) and not is_empty(ofx.get("usdkrw")):
        new_board["fx"] = dict(ofx)
        kept.append({"id": "fx", "fields": ["usdkrw"]})
    return kept


def card_ids(board):
    return [it["id"] for s in board.get("sections", []) for it in s.get("items", []) if it.get("id")]


# ---------------------------------------------------------------- 상세(차트·뉴스)
def build_detail(sym, board):
    """app.py 의 /api/detail 과 같은 응답 모양으로 만든다."""
    quote = None
    for s in board.get("sections", []):
        for it in s.get("items", []):
            if it.get("id") == sym:
                quote = it
                break
        if quote:
            break
    spec = b.CHARTS.get(sym)
    if not spec:
        return None

    base_pts, ranges = [], []
    try:
        base_pts, ranges = b.chart_for(sym, "1m")
    except Exception as e:
        log("  chart 실패 %s: %s" % (sym, type(e).__name__))
    try:
        news = b.news_for(sym)
    except Exception as e:
        log("  news 실패 %s: %s" % (sym, type(e).__name__))
        news = []
    if not ranges:
        ranges = ["1w", "1m", "3m"]

    unit = (quote or {}).get("unit") or spec.get("unit")
    name = (quote or {}).get("name") or sym
    note = spec.get("note") or ((quote or {}).get("note"))
    if sym in ("nqf", "esf"):
        note = "카드 값은 CME 선물 시세, 차트는 기초지수 현물 추이입니다."

    out = {"ranges": {}, "ranges_order": ranges, "name": name, "unit": unit}
    for rng in ranges:
        rng = b.valid_range(sym, rng)
        try:
            pts = base_pts if rng == "1m" else b.chart_for(sym, rng)[0]
        except Exception:
            pts = []
        stats = None
        if pts:
            closes = [p["c"] for p in pts]
            first, last = closes[0], closes[-1]
            stats = {"first": first, "last": last, "high": max(closes), "low": min(closes),
                     "pct": ((last - first) / first * 100.0) if first else None}
        out["ranges"][rng] = {
            "ok": True, "symbol": sym, "name": name, "unit": unit, "range": rng,
            "ranges": ranges, "points": pts, "stats": stats, "news": news,
            "note": note, "quote": quote,
        }
    return out


def main():
    state = load_json(STATE_PATH, {}) or {}
    prev = load_json(DATA_PATH, {}) or {}
    old_board = prev.get("board") or {}

    log("== global 스냅샷 갱신", b.now_kst().isoformat())
    try:
        board = b.build()
    except Exception as e:
        log("!! build() 실패:", type(e).__name__, e)
        log("   이번 실행은 data.json 을 변경하지 않습니다.")
        return 1

    errs = board.get("errors") or {}
    log("수집 오류(소스):", json.dumps(errs, ensure_ascii=False))

    kept = merge_into_new(board, old_board)
    if kept:
        log("직전 값 유지:", json.dumps(kept, ensure_ascii=False)[:2000])

    filled = 0
    for s in board.get("sections", []):
        for it in s.get("items", []):
            if not (is_empty(it.get("value")) and is_empty(it.get("krw_price")) and is_empty(it.get("usd"))):
                filled += 1
    log("값이 있는 카드:", filled, "/", len(card_ids(board)))

    asof = b.now_kst().isoformat()
    payload = {
        "snapshot_asof": asof,
        "generated_at": asof,
        "kept_from_previous": [k["id"] for k in kept],
        "board": board,
    }
    changed = dump_json(DATA_PATH, payload)
    log("data.json", "변경됨" if changed else "변경 없음")

    # ---- 상세는 1시간에 한 번만
    now = dt.datetime.now(dt.timezone.utc)
    last = state.get("detail_updated_at")
    need_detail = True
    if last:
        try:
            last_dt = dt.datetime.fromisoformat(last)
            need_detail = (now - last_dt).total_seconds() >= DETAIL_INTERVAL
        except Exception:
            need_detail = True
    if not os.path.isdir(DETAIL_DIR) or not os.listdir(DETAIL_DIR):
        need_detail = True

    if not need_detail:
        log("detail 갱신 생략 (마지막 %s)" % last)
    else:
        ids = [i for i in card_ids(board) if i in b.CHARTS]
        done, fail = 0, []
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
            futs = {ex.submit(build_detail, sym, board): sym for sym in ids}
            for f in concurrent.futures.as_completed(futs):
                sym = futs[f]
                try:
                    pack = f.result()
                    if not pack:
                        fail.append(sym)
                        continue
                    if dump_json(os.path.join(DETAIL_DIR, sym + ".json"), pack):
                        done += 1
                except Exception as e:
                    fail.append(sym)
                    log("  detail 예외 %s: %s" % (sym, type(e).__name__))
        log("detail 갱신: 파일 %d개 기록, 실패 %s" % (done, fail))
        state["detail_updated_at"] = now.isoformat()
        dump_json(STATE_PATH, state)

    # ---- 요약(워크플로 로그용)
    log("---- 카드별 값 ----")
    for s in board.get("sections", []):
        for it in s.get("items", []):
            log("  %-10s value=%s krw=%s src=%s" % (it.get("id"), it.get("value"),
                                                   None if it.get("krw_price") is None else round(it["krw_price"], 2),
                                                   it.get("source") or (it.get("perp") or {}).get("source")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
