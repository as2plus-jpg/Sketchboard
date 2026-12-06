"""퍼페추얼 × 글로벌 시황 보드 — 수집 함수 (GitHub Actions 용 vendored copy).

원본: miniapps/perp-krx-board/app.py (Pickle 미니앱 백엔드) 에서 Flask 라우트만 제거.
수집 소스·계산 로직은 원본과 같다. 원본이 바뀌면 이 파일도 다시 만들어야 한다.
"""
"""퍼페추얼 × 글로벌 시황 보드 — backend.

페이지가 부르는 경로
  GET /api/load                       진입용 스냅샷(짧은 파일 캐시)
  GET /api/refresh                    최신 시세로 갱신 (예전 페이지 호환용 /api/live 별칭)
  GET /api/detail?symbol=&range=      카드 상세: 가격 시계열 + 관련 뉴스

외부 조회는 ThreadPoolExecutor 로 병렬, 요청당 timeout 4.5초 이내.
Yahoo Finance 는 이 환경에서 429 로 막혀 있어 쓰지 않는다. 대신
  · 국내 주식·지수·세계 지수   네이버 증권 JSON
  · 미국 선물·야간선물·VIX·달러인덱스·원유·구리  stock-manager.co.kr 공개 API
  · 미국채 10년물·금·환율      네이버 증권 marketindex JSON
  · CNN Fear & Greed          production.dataviz.cnn.io JSON
  · 퍼페추얼·비트코인          Gate.io futures REST (Bitget·MEXC 보조)
  · 뉴스                      구글뉴스 RSS(한국어) + 네이버 증권 종목 뉴스
를 쓴다. 결과는 DATA_DIR 의 SQLite 캐시에 TTL 로 저장한다.
"""

import concurrent.futures
import datetime as dt
import email.utils
import html as htmllib
import json
import os
import re
import sqlite3
import time
import xml.etree.ElementTree as ET

import requests


KST = dt.timezone(dt.timedelta(hours=9))
DATA_DIR = os.environ.get("DATA_DIR") or "."
DB_PATH = os.path.join(DATA_DIR, "cache.db")

SNAP_TTL = 20          # 스냅샷 캐시(초)
SNAP_STALE = 1800      # 조회 실패 시 옛 스냅샷 허용(초)
DETAIL_TTL = 240       # 상세 차트 캐시(초)
NEWS_TTL = 600         # 뉴스 캐시(초)

UA = {
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36"),
    "Accept": "application/json,text/plain,*/*",
    "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
}
NAVER_H = dict(UA, Referer="https://m.stock.naver.com/")

PAIRS = [
    {"id": "samsung", "name": "삼성전자", "code": "005930",
     "gate": "SAMSUNG_USDT", "bitget": "SAMSUNGUSDT", "mexc": "SAMSUNGEMSTOCK_USDT"},
    {"id": "hynix", "name": "SK하이닉스", "code": "000660",
     "gate": "SKHYNIX_USDT", "bitget": "SKHYNIXUSDT", "mexc": None},
    {"id": "samsungem", "name": "삼성전기", "code": "009150",
     "gate": "SAMSUNGEM_USDT", "bitget": "SAMSUNGEMUSDT", "mexc": "SAMSUNGEMSTOCK_USDT"},
    {"id": "kodex200", "name": "KODEX 200", "code": "069500",
     "gate": "KODEX200_USDT", "bitget": None, "mexc": "KODEX200_USDT"},
]

# 상세 차트·뉴스를 붙일 카드 정의. (카드 id → 조회 방법)
CHARTS = {
    "samsung":   {"kind": "kr_stock", "code": "005930", "unit": "원", "news": ("google", "삼성전자")},
    "hynix":     {"kind": "kr_stock", "code": "000660", "unit": "원", "news": ("google", "SK하이닉스")},
    "samsungem": {"kind": "kr_stock", "code": "009150", "unit": "원", "news": ("google", "삼성전기")},
    "kodex200":  {"kind": "kr_stock", "code": "069500", "unit": "원", "news": ("google", "KODEX 200")},
    "btc":       {"kind": "gate", "contract": "BTC_USDT", "unit": "$", "news": ("google", "비트코인")},
    "ixic":      {"kind": "world", "sym": ".IXIC", "unit": "pt", "news": ("google", "나스닥 지수")},
    "spx":       {"kind": "world", "sym": ".INX", "unit": "pt", "news": ("google", "S&P500 지수")},
    "dji":       {"kind": "world", "sym": ".DJI", "unit": "pt", "news": ("google", "다우존스 지수")},
    "ndx":       {"kind": "world", "sym": ".NDX", "unit": "pt", "news": ("google", "나스닥100")},
    "nqf":       {"kind": "world", "sym": ".NDX", "unit": "pt", "news": ("google", "나스닥 선물")},
    "esf":       {"kind": "world", "sym": ".INX", "unit": "pt", "news": ("google", "S&P500 선물")},
    "vix":       {"kind": "world", "sym": ".VIX", "unit": "pt", "news": ("google", "VIX 지수")},
    "fng":       {"kind": "fng", "unit": "pt", "news": ("google", "공포탐욕지수")},
    "us10y":     {"kind": "mi", "cat": "bond", "code": "US10YT=RR", "unit": "%", "news": ("google", "미국 국채 10년물 금리")},
    "dxy":       {"kind": "mi", "cat": "exchange", "code": ".DXY", "unit": "pt", "news": ("google", "달러 인덱스")},
    "usdkrw":    {"kind": "mi", "cat": "exchange", "code": "FX_USDKRW", "unit": "원", "news": ("google", "원달러 환율")},
    "usdjpy":    {"kind": "mi", "cat": "exchangeWorld", "code": "USDJPY", "unit": "엔", "news": ("google", "엔달러 환율")},
    "wti":       {"kind": "gate", "contract": "CL_USDT", "unit": "$", "news": ("google", "WTI 국제유가")},
    "brent":     {"kind": "gate", "contract": "BZ_USDT", "unit": "$", "news": ("google", "브렌트유")},
    "gold":      {"kind": "gate", "contract": "XAU_USDT", "unit": "$", "news": ("google", "국제 금 시세")},
    "copper":    {"kind": "gate", "contract": "XCU_USDT", "unit": "$", "news": ("google", "구리 가격")},
    "n225":      {"kind": "world", "sym": ".N225", "unit": "pt", "news": ("google", "니케이225")},
    "n225perp":  {"kind": "bitget", "symbol": "JP225USDT", "unit": "pt", "news": ("google", "니케이225")},
    "kospi":     {"kind": "kr_index", "code": "KOSPI", "unit": "pt", "news": ("google", "코스피")},
    "kosdaq":    {"kind": "kr_index", "code": "KOSDAQ", "unit": "pt", "news": ("google", "코스닥")},
    "kospi200":  {"kind": "kr_index", "code": "KPI200", "unit": "pt", "news": ("google", "코스피200")},
    "krnight":   {"kind": "kr_index", "code": "KPI200", "unit": "pt", "news": ("google", "코스피 야간선물"),
                  "note": "야간선물 시계열은 공개 경로가 없어 코스피200 현물 추이를 참고로 보여줍니다."},
    "kqnight":   {"kind": "kr_index", "code": "KOSDAQ", "unit": "pt", "news": ("google", "코스닥150 선물"),
                  "note": "야간선물 시계열은 공개 경로가 없어 코스닥 현물 추이를 참고로 보여줍니다."},
}

NEWS_QUERY_EN = {
    "btc": "bitcoin price",
    "ixic": "nasdaq",
    "spx": "S&P 500",
    "dji": "dow jones",
    "ndx": "nasdaq 100",
    "nqf": "nasdaq futures",
    "esf": "S&P 500 futures",
    "vix": "VIX volatility",
    "fng": "CNN fear and greed index",
    "us10y": "US 10-year treasury yield",
    "dxy": "dollar index",
    "wti": "WTI crude oil",
    "brent": "brent crude",
    "gold": "gold price",
    "copper": "copper price",
    "n225": "nikkei 225",
}


# ---------------------------------------------------------------- cache
def _db():
    conn = sqlite3.connect(DB_PATH, timeout=6)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, ts REAL, v TEXT)")
    return conn


def cache_get(key, ttl):
    try:
        conn = _db()
        try:
            row = conn.execute("SELECT ts, v FROM kv WHERE k=?", (key,)).fetchone()
        finally:
            conn.close()
        if row and (time.time() - row[0]) < ttl:
            return json.loads(row[1])
    except Exception:
        pass
    return None


def cache_set(key, val):
    try:
        conn = _db()
        try:
            conn.execute("INSERT OR REPLACE INTO kv(k,ts,v) VALUES(?,?,?)",
                         (key, time.time(), json.dumps(val, ensure_ascii=False)))
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


# ---------------------------------------------------------------- http
def now_kst():
    return dt.datetime.now(KST)


def get_json(url, params=None, headers=None, timeout=4.5):
    h = dict(UA)
    if headers:
        h.update(headers)
    r = requests.get(url, params=params, headers=h, timeout=timeout)
    r.raise_for_status()
    return r.json()


def get_text(url, params=None, headers=None, timeout=4.5):
    h = dict(UA)
    if headers:
        h.update(headers)
    r = requests.get(url, params=params, headers=h, timeout=timeout)
    r.raise_for_status()
    return r.text


def num(x):
    if x is None:
        return None
    try:
        return float(str(x).replace(",", "").replace("$", "").replace("%", "").replace("+", ""))
    except (TypeError, ValueError):
        return None


def pct_of(s):
    return num(s)


# ---------------------------------------------------------------- 시세 소스
def naver_stock(code):
    d = get_json("https://polling.finance.naver.com/api/realtime/domestic/stock/" + code,
                 headers={"Referer": "https://m.stock.naver.com/"}, timeout=4.0)
    datas = d.get("datas") or []
    if not datas:
        return None
    x = datas[0]
    out = {
        "code": code,
        "name": x.get("stockName"),
        "price": num(x.get("closePrice")),
        "change_pct": num(x.get("fluctuationsRatio")),
        "time": x.get("localTradedAt"),
        "market_status": x.get("marketStatus"),
        "nxt": None,
    }
    o = x.get("overMarketPriceInfo") or {}
    if o.get("overPrice") and o.get("tradingSessionType") == "AFTER_MARKET":
        out["nxt"] = {"price": num(o.get("overPrice")),
                      "change_pct": num(o.get("fluctuationsRatio")),
                      "time": o.get("localTradedAt")}
    return out


def naver_dom_index(code):
    d = get_json("https://m.stock.naver.com/api/index/" + code + "/basic",
                 headers={"Referer": "https://m.stock.naver.com/"}, timeout=4.0)
    return {"price": num(d.get("closePrice")), "change_pct": num(d.get("fluctuationsRatio")),
            "time": d.get("localTradedAt"), "name": d.get("stockName")}


def naver_world(sym):
    d = get_json("https://api.stock.naver.com/index/" + requests.utils.quote(sym, safe="") + "/basic",
                 headers={"Referer": "https://m.stock.naver.com/"}, timeout=4.0)
    return {"price": num(d.get("closePriceRaw", d.get("closePrice"))),
            "change_pct": num(d.get("fluctuationsRatioRaw", d.get("fluctuationsRatio"))),
            "change": num(d.get("compareToPreviousClosePriceRaw")),
            "time": d.get("localTradedAt"), "name": d.get("indexName"),
            "status": d.get("marketStatus")}


def naver_mi(cat, code, pages=1):
    """네이버 증권 marketindex 일별 시세(최신순). pages × 10일을 병렬로 받는다."""
    if pages <= 1:
        try:
            d = get_json("https://m.stock.naver.com/front-api/marketIndex/prices",
                         params={"category": cat, "reutersCode": code, "page": "1"},
                         headers={"Referer": "https://m.stock.naver.com/"}, timeout=4.0)
            return d.get("result") or []
        except Exception:
            return []

    def one(p):
        try:
            d = get_json("https://m.stock.naver.com/front-api/marketIndex/prices",
                         params={"category": cat, "reutersCode": code, "page": str(p)},
                         headers={"Referer": "https://m.stock.naver.com/"}, timeout=4.5)
            return d.get("result") or []
        except Exception:
            return []

    with concurrent.futures.ThreadPoolExecutor(max_workers=pages) as ex:
        chunks = list(ex.map(one, range(1, pages + 1)))
    out = []
    for rows in chunks:
        out.extend(rows)
    return out


def sm_futures():
    """주식매니저 공개 선물 시세 (나스닥/S&P/다우 선물, VIX, 달러인덱스, 원유, 구리, 니케이, 야간선물)."""
    d = get_json("https://stock-manager.co.kr/api/market/futures",
                 headers={"Referer": "https://stock-manager.co.kr/futures/"}, timeout=4.5)
    out = {}
    for it in d or []:
        if isinstance(it, dict) and it.get("key"):
            out[it["key"]] = {"value": num(it.get("value")), "pct": pct_of(it.get("pct")),
                              "name": it.get("name"), "session": it.get("session")}
    return out


def gate_ticker(contract):
    d = get_json("https://api.gateio.ws/api/v4/futures/usdt/tickers",
                 params={"contract": contract}, timeout=4.0)
    if not isinstance(d, list) or not d:
        return None
    t = d[0]
    last = num(t.get("last"))
    if not last:
        return None
    mult = num(t.get("quanto_multiplier")) or 1.0
    size = num(t.get("total_size"))
    return {
        "usd": last, "source": "Gate.io",
        "funding_pct": (num(t.get("funding_rate_indicative")) or 0) * 100.0,
        "oi_usd": (size * mult * last) if (size and last) else None,
        "vol24_usd": num(t.get("volume_24h_quote")) or num(t.get("volume_24h_settle")),
        "change24h_pct": num(t.get("change_percentage")),
        "high24": num(t.get("high_24h")), "low24": num(t.get("low_24h")),
    }


def bitget_ticker(sym):
    """Bitget 퍼페추얼 티커.

    change24h·changeUtc24h 는 퍼센트가 아니라 비율(0.00602 = 0.602%)이라
    ×100 해서 퍼센트로 돌려준다. holdingAmount 는 기초자산 수량이므로 ×last 로 USD 환산한다.
    """
    d = get_json("https://api.bitget.com/api/v2/mix/market/ticker",
                 params={"symbol": sym, "productType": "usdt-futures"}, timeout=4.0)
    rows = (d or {}).get("data") or []
    if not rows:
        return None
    t = rows[0]
    last = num(t.get("lastPr"))
    if not last:
        return None
    hold = num(t.get("holdingAmount"))
    chg = num(t.get("change24h"))
    return {"usd": last, "source": "Bitget",
            "funding_pct": (num(t.get("fundingRate")) or 0) * 100.0,
            "oi_usd": (hold * last) if (hold and last) else None,
            "vol24_usd": num(t.get("quoteVolume")),
            "change24h_pct": (chg * 100.0) if chg is not None else None}


def bitget_n225():
    """비트겟 JP225USDT 퍼페추얼. 가격은 USDT지만 지수 포인트와 1:1로 표시된다.

    change24h 는 비율(0.00111 = +0.111%)이라 open24h 로 직접 계산한다.
    """
    d = get_json("https://api.bitget.com/api/v2/mix/market/ticker",
                 params={"symbol": "JP225USDT", "productType": "usdt-futures"}, timeout=4.0)
    rows = (d or {}).get("data") or []
    if not rows:
        return None
    t = rows[0]
    last = num(t.get("lastPr"))
    if not last:
        return None
    hold = num(t.get("holdingAmount"))
    open24 = num(t.get("open24h"))
    ts = num(t.get("ts"))
    return {
        "value": last, "source": "Bitget",
        "funding_pct": (num(t.get("fundingRate")) or 0) * 100.0,
        "oi_usd": (hold * last) if hold else None,
        "vol24_usd": num(t.get("quoteVolume")),
        "change24h_pct": ((last - open24) / open24 * 100.0) if open24 else None,
        "high24": num(t.get("high24h")), "low24": num(t.get("low24h")),
        "index_price": num(t.get("indexPrice")),
        "as_of": dt.datetime.fromtimestamp(ts / 1000, KST).isoformat() if ts else None,
    }


def mexc_ticker(sym):
    d = get_json("https://contract.mexc.com/api/v1/contract/ticker", params={"symbol": sym}, timeout=4.0)
    t = (d or {}).get("data") or {}
    last = num(t.get("lastPrice"))
    if not last:
        return None
    return {"usd": last, "source": "MEXC",
            "funding_pct": (num(t.get("fundingRate")) or 0) * 100.0,
            "oi_usd": None, "vol24_usd": num(t.get("amount24")),
            "change24h_pct": (num(t.get("riseFallRate")) or 0) * 100.0}


def perp_any(pair):
    for src, sym in (("gate", pair.get("gate")), ("bitget", pair.get("bitget")), ("mexc", pair.get("mexc"))):
        if not sym:
            continue
        try:
            if src == "gate":
                v = gate_ticker(sym)
            elif src == "bitget":
                v = bitget_ticker(sym)
            else:
                v = mexc_ticker(sym)
            if v and v.get("usd"):
                return v
        except Exception:
            continue
    return None


def cnn_fng():
    d = get_json("https://production.dataviz.cnn.io/index/fearandgreed/graphdata", timeout=4.5)
    fg = d.get("fear_and_greed") or {}
    hist = ((d.get("fear_and_greed_historical") or {}).get("data") or [])
    return {"score": num(fg.get("score")), "rating": fg.get("rating"),
            "previous_close": num(fg.get("previous_close")),
            "previous_1_week": num(fg.get("previous_1_week")),
            "previous_1_month": num(fg.get("previous_1_month")),
            "time": fg.get("timestamp"),
            "history": [{"t": int(x.get("x") or 0), "c": num(x.get("y"))} for x in hist if x.get("y") is not None]}


def er_fx():
    d = get_json("https://open.er-api.com/v6/latest/USD", timeout=4.0)
    krw = (d.get("rates") or {}).get("KRW")
    return float(krw) if krw else None


# ---------------------------------------------------------------- build
RATING_KR = {"extreme fear": "극단 공포", "fear": "공포", "neutral": "중립",
             "greed": "탐욕", "extreme greed": "극단 탐욕"}


def _card(cid, name, code, value, unit, change=None, change_pct=None,
          source=None, as_of=None, extra=None, note=None, **kw):
    c = {"id": cid, "name": name, "code": code, "value": value, "unit": unit,
         "change": change, "change_pct": change_pct, "source": source,
         "as_of": as_of, "extra": extra, "note": note}
    c.update(kw)
    return c


def build():
    state = {"errors": {}}

    with concurrent.futures.ThreadPoolExecutor(max_workers=18) as ex:
        f_sm = ex.submit(sm_futures)
        f_fng = ex.submit(cnn_fng)
        world_syms = (".IXIC", ".INX", ".DJI", ".NDX", ".VIX", ".N225")
        f_world = {s: ex.submit(naver_world, s) for s in world_syms}
        f_domidx = {c: ex.submit(naver_dom_index, c) for c in ("KOSPI", "KOSDAQ", "KPI200")}
        f_stock = {p["id"]: ex.submit(naver_stock, p["code"]) for p in PAIRS}
        f_perp = {p["id"]: ex.submit(perp_any, p) for p in PAIRS}
        f_btc = ex.submit(gate_ticker, "BTC_USDT")
        f_n225p = ex.submit(bitget_n225)
        f_mi_fx = ex.submit(naver_mi, "exchange", "FX_USDKRW", 1)
        f_mi_jpy = ex.submit(naver_mi, "exchangeWorld", "USDJPY", 1)
        f_mi_10y = ex.submit(naver_mi, "bond", "US10YT=RR", 1)
        f_mi_gold = ex.submit(naver_mi, "metals", "GCcv1", 1)
        f_alt_fx = ex.submit(er_fx)

        def res(f, tag, default=None):
            try:
                return f.result(timeout=5.0)
            except Exception as e:
                state["errors"][tag] = type(e).__name__
                return default

        sm = res(f_sm, "sm") or {}
        fng = res(f_fng, "fng") or {}
        world = {s: res(f, "world" + s) for s, f in f_world.items()}
        domidx = {c: res(f, "domidx" + c) for c, f in f_domidx.items()}
        stocks = {k: res(f, "stock" + k) for k, f in f_stock.items()}
        perps = {k: res(f, "perp" + k) for k, f in f_perp.items()}
        btc = res(f_btc, "btc")
        n225p = res(f_n225p, "n225perp") or {}
        mi_fx = res(f_mi_fx, "fx") or []
        mi_jpy = res(f_mi_jpy, "jpy") or []
        mi_10y = res(f_mi_10y, "us10y") or []
        mi_gold = res(f_mi_gold, "gold") or []
        alt_fx = res(f_alt_fx, "altfx")

    # ---- 환율
    usdkrw = usdjpy = usdjpy_pct = None
    fx_time = None
    if mi_fx:
        usdkrw = num(mi_fx[0].get("closePrice"))
        fx_time = mi_fx[0].get("localTradedAt")
    if usdkrw is None and alt_fx:
        usdkrw = alt_fx
    if mi_jpy:
        usdjpy = num(mi_jpy[0].get("closePrice"))
        usdjpy_pct = num(mi_jpy[0].get("fluctuationsRatio"))
    elif (sm.get("usdjpy") or {}).get("value"):
        usdjpy = sm["usdjpy"]["value"]
        usdjpy_pct = sm["usdjpy"]["pct"]
    dxy = (sm.get("dxy") or {})

    # ---- 퍼페추얼 vs 한국장
    pairs = []
    for p in PAIRS:
        st = stocks.get(p["id"]) or {}
        pp = perps.get(p["id"]) or {}
        usd = pp.get("usd")
        krw_price = (usd * usdkrw) if (usd and usdkrw) else None
        krx = st.get("price")
        nxt = st.get("nxt")
        gap = gap_base = None
        if krw_price and krx:
            gap, gap_base = (krw_price - krx) / krx * 100.0, "KRX"
        elif krw_price and nxt and nxt.get("price"):
            gap, gap_base = (krw_price - nxt["price"]) / nxt["price"] * 100.0, "NXT"
        pairs.append({
            "id": p["id"], "name": st.get("name") or p["name"], "code": p["code"],
            "perp": pp or None, "usd": usd, "krw_price": krw_price,
            "gap_pct": gap, "gap_base": gap_base,
            "krx": {"price": krx, "change_pct": st.get("change_pct"), "time": st.get("time")} if krx else None,
            "nxt": nxt, "market_status": st.get("market_status"),
            "error": None if pp else "no-perp",
        })

    # ---- 미국 지수
    def w_card(cid, name, code, sym):
        d = world.get(sym) or {}
        return _card(cid, name, code, d.get("price"), "pt",
                     change=d.get("change"), change_pct=d.get("change_pct"),
                     source="네이버 증권" if d.get("price") else None,
                     as_of=d.get("time"))

    def sm_card(cid, name, code, key, unit="pt", extra=None):
        d = sm.get(key) or {}
        return _card(cid, name, code, d.get("value"), unit, change_pct=d.get("pct"),
                     source="주식매니저" if d.get("value") is not None else None,
                     extra=extra, session=d.get("session"))

    us = [
        w_card("ixic", "나스닥 종합", "IXIC", ".IXIC"),
        w_card("spx", "S&P 500", "SPX", ".INX"),
        w_card("dji", "다우존스", "DJI", ".DJI"),
        w_card("ndx", "나스닥 100", "NDX", ".NDX"),
        sm_card("nqf", "나스닥 선물", "NQ", "nq", extra="CME"),
        sm_card("esf", "S&P500 선물", "ES", "es", extra="CME"),
    ]

    # ---- 비트코인·심리
    btc_card = _card("btc", "비트코인", "BTC",
                     (btc or {}).get("usd"), "$",
                     change_pct=(btc or {}).get("change24h_pct"),
                     source=(btc or {}).get("source"),
                     extra="24시간",
                     krw=((btc or {}).get("usd") * usdkrw) if ((btc or {}).get("usd") and usdkrw) else None,
                     high24=(btc or {}).get("high24"), low24=(btc or {}).get("low24"))

    fng_card = _card("fng", "CNN 공포·탐욕", "F&G", fng.get("score"), "pt",
                     change=(fng.get("score") - fng["previous_close"])
                     if (fng.get("score") is not None and fng.get("previous_close") is not None) else None,
                     change_pct=None, source="CNN Business", as_of=fng.get("time"),
                     rating=RATING_KR.get((fng.get("rating") or "").lower(), fng.get("rating")),
                     rating_en=(fng.get("rating") or "").lower(),
                     previous_close=fng.get("previous_close"),
                     previous_1_week=fng.get("previous_1_week"),
                     gauge=True)

    # ---- 금리·환율
    def mi_card(cid, name, code, rows, unit, bp=False, source="네이버 증권"):
        if not rows:
            return _card(cid, name, code, None, unit, source=None)
        r = rows[0]
        v = num(r.get("closePrice"))
        ratio = num(r.get("fluctuationsRatio"))
        diff = num(r.get("fluctuations"))
        return _card(cid, name, code, v, unit,
                     change=(diff * 100.0) if (bp and diff is not None) else diff,
                     change_pct=None if bp else ratio,
                     change_bp=(diff * 100.0) if (bp and diff is not None) else None,
                     source=source, as_of=r.get("localTradedAt"))

    rates = [
        mi_card("us10y", "미 10년물 금리", "US10Y", mi_10y, "%", bp=True),
        mi_card("dxy", "달러 인덱스", "DXY",
                [{"closePrice": dxy.get("value"), "fluctuationsRatio": dxy.get("pct")}] if dxy.get("value") else [],
                "pt", source="주식매니저"),
        mi_card("usdkrw", "원/달러", "USDKRW", mi_fx, "원"),
        _card("usdjpy", "달러/엔", "USDJPY", usdjpy, "엔", change_pct=usdjpy_pct,
              source="네이버 증권" if mi_jpy else ("주식매니저" if usdjpy else None),
              as_of=(mi_jpy[0].get("localTradedAt") if mi_jpy else None)),
    ]

    # ---- 원자재
    commodities = [
        sm_card("wti", "WTI 원유", "WTI", "oil", "$"),
        sm_card("brent", "브렌트유", "BRENT", "brent", "$"),
        mi_card("gold", "금 (선물)", "GOLD", mi_gold, "$"),
        sm_card("copper", "구리", "COPPER", "copper", "$", extra="USD/lb"),
    ]

    # ---- 아시아·국내
    def kr_idx_card(cid, name, code_key, naver_code):
        d = domidx.get(naver_code) or {}
        return _card(cid, name, code_key, d.get("price"), "pt", change_pct=d.get("change_pct"),
                     source="네이버 증권" if d.get("price") else None, as_of=d.get("time"))

    # 니케이225 퍼페추얼(비트겟) — 현물 종가 대비 괴리를 미터로 보여준다.
    n225_spot = world.get(".N225") or {}
    n225_spot_px = n225_spot.get("price")
    n225_gap = None
    if n225p.get("value") and n225_spot_px:
        n225_gap = (n225p["value"] - n225_spot_px) / n225_spot_px * 100.0
    jn = now_kst()
    if jn.weekday() >= 5 or (jn.weekday() == 0 and jn.hour < 9):
        gap_label, gap_note = "금요일 종가 대비", "주말 휴장 중이라 금요일 종가 대비입니다."
    elif jn.hour < 9:
        gap_label, gap_note = "전일 종가 대비", "니케이 개장 전이라 전일 종가 대비입니다."
    elif jn.hour < 15 or (jn.hour == 15 and jn.minute < 30):
        gap_label, gap_note = "니케이 지수 대비", "니케이 장중이라 현재 지수와 비교한 값입니다."
    else:
        gap_label, gap_note = "오늘 종가 대비", "니케이 장 마감 후라 오늘 종가 대비입니다."
    if n225_gap is None and n225p.get("value"):
        gap_note = "니케이 현물 지수를 조회하지 못해 괴리를 계산하지 못했습니다."
    if not n225p.get("value"):
        gap_label = "시세 없음"
        gap_note = "Bitget JP225USDT 시세를 불러오지 못했습니다. 다른 거래소 값으로 대체하지 않습니다."
    n225perp_card = _card(
        "n225perp", "니케이225 퍼페추얼", "JP225", n225p.get("value"), "pt",
        change_pct=n225p.get("change24h_pct"), source=n225p.get("source"),
        as_of=n225p.get("as_of"), extra="24시간" if n225p.get("value") else "Bitget 조회 실패",
        gap_pct=n225_gap, gap_base="니케이", gap_label=gap_label,
        funding_pct=n225p.get("funding_pct"), oi_usd=n225p.get("oi_usd"),
        vol24_usd=n225p.get("vol24_usd"), high24=n225p.get("high24"), low24=n225p.get("low24"),
        nikkei_spot=n225_spot_px, nikkei_time=n225_spot.get("time"),
        perp_symbol="JP225USDT", kind="perp_index",
        note=gap_note + " 거래대금이 얇아 큰 주문은 슬리피지가 큽니다. 24시간 거래되며 주말에도 움직입니다.")

    asia = [
        n225perp_card,
        w_card("n225", "니케이 225", "N225", ".N225"),
        kr_idx_card("kospi", "코스피", "KOSPI", "KOSPI"),
        kr_idx_card("kosdaq", "코스닥", "KOSDAQ", "KOSDAQ"),
        kr_idx_card("kospi200", "코스피 200", "KPI200", "KPI200"),
        sm_card("krnight", "코스피200 야간선물", "K200N", "krnight", extra="06:00 마감"),
        sm_card("kqnight", "코스닥150 야간선물", "KQ150N", "kqnight", extra="06:00 마감"),
    ]

    n = now_kst()
    mstat = next((s.get("market_status") for s in stocks.values() if s and s.get("market_status")), None)
    if n.weekday() >= 5:
        session = {"code": "weekend", "label": "주말 휴장"}
    elif mstat == "OPEN":
        session = {"code": "open", "label": "정규장 진행"}
    else:
        session = {"code": "close", "label": "정규장 마감"}

    sections = [
        {"id": "perp", "title": "퍼페추얼 × 한국장", "hint": "환산가 vs KRX 종가", "type": "pairs",
         "items": pairs},
        {"id": "crypto", "title": "비트코인 · 심리", "hint": "24시간 · CNN 지수", "type": "cards",
         "layout": "hero", "items": [btc_card, fng_card]},
        {"id": "us", "title": "미국 지수", "hint": "종가 · 선물", "type": "cards", "items": us},
        {"id": "rates", "title": "금리 · 환율", "hint": "미 국채 · 달러", "type": "cards", "items": rates},
        {"id": "commodity", "title": "원자재", "hint": "에너지 · 금속", "type": "cards", "items": commodities},
        {"id": "asia", "title": "아시아 · 국내", "hint": "니케이 · 야간선물", "type": "cards", "items": asia},
    ]

    errors = {k: v for k, v in state["errors"].items() if v}
    data = {
        "asof": n.isoformat(),
        "session": session,
        "fx": {"usdkrw": usdkrw, "time": fx_time, "source": "하나은행 고시" if mi_fx else None},
        "sections": sections,
        "errors": errors,
        "sources": "네이버 증권 · 주식매니저 · Gate.io · Bitget · CNN Business",
    }
    return data


def snapshot(force=False):
    snap = cache_get("snapshot", SNAP_TTL if not force else 0)
    if snap:
        return snap, "cache"
    old = cache_get("snapshot", SNAP_STALE)
    try:
        data = build()
    except Exception as e:
        if old:
            return old, "stale"
        raise
    filled = sum(1 for s in data["sections"] for it in s["items"]
                 if (it.get("value") is not None or it.get("krw_price") is not None or it.get("usd") is not None))
    if filled < 6 and old:
        return old, "stale"
    cache_set("snapshot", data)
    return data, "live"


# ---------------------------------------------------------------- 상세: 차트
def _downsample(points, limit=240):
    if len(points) <= limit:
        return points
    step = len(points) / float(limit)
    out = [points[int(i * step)] for i in range(limit)]
    if out[-1] != points[-1]:
        out.append(points[-1])
    return out


def chart_gate(contract, rng):
    cfg = {"1d": ("1h", 25), "1w": ("1h", 168), "1m": ("4h", 180), "3m": ("1d", 92)}.get(rng, ("1d", 25))
    d = get_json("https://api.gateio.ws/api/v4/futures/usdt/candlesticks",
                 params={"contract": contract, "interval": cfg[0], "limit": str(cfg[1])}, timeout=5.0)
    pts = []
    for x in d or []:
        c = num(x.get("c"))
        t = num(x.get("t"))
        if c is not None and t:
            pts.append({"t": int(t) * 1000, "c": c})
    pts.sort(key=lambda p: p["t"])
    return pts


_KR_RE = re.compile(r'data="([^"]+)"')


def _kr_minute(code, count=900):
    txt = get_text("https://fchart.stock.naver.com/sise.nhn",
                   params={"symbol": code, "timeframe": "minute", "count": str(count), "requestType": "0"},
                   headers={"Referer": "https://m.stock.naver.com/"}, timeout=5.5)
    pts = []
    for m in _KR_RE.finditer(txt):
        parts = m.group(1).split("|")
        if len(parts) < 5 or not parts[4]:
            continue
        try:
            t = dt.datetime.strptime(parts[0], "%Y%m%d%H%M").replace(tzinfo=KST)
            c = float(parts[4])
        except (ValueError, IndexError):
            continue
        pts.append({"t": int(t.timestamp() * 1000), "c": c})
    pts.sort(key=lambda p: p["t"])
    return pts


def _kr_daily(code, kind="item"):
    end = now_kst().strftime("%Y%m%d")
    start = (now_kst() - dt.timedelta(days=140)).strftime("%Y%m%d")
    url = ("https://api.stock.naver.com/chart/domestic/%s/%s" % (kind, code))
    d = get_json(url, params={"periodType": "dayCandle", "startDate": start, "endDate": end},
                 headers={"Referer": "https://m.stock.naver.com/"}, timeout=5.0)
    pts = []
    for x in d.get("priceInfos") or []:
        c = num(x.get("closePrice"))
        if c is None:
            continue
        try:
            t = dt.datetime.strptime(str(x.get("localDate")), "%Y%m%d").replace(hour=15, minute=30, tzinfo=KST)
        except ValueError:
            continue
        pts.append({"t": int(t.timestamp() * 1000), "c": c})
    pts.sort(key=lambda p: p["t"])
    return pts


def _slice_daily(pts, rng):
    n = {"1w": 8, "1m": 24, "3m": 70, "1y": 260}.get(rng, 24)
    return pts[-n:] if pts else pts


def _world_daily(sym):
    end = now_kst().strftime("%Y%m%d")
    start = (now_kst() - dt.timedelta(days=200)).strftime("%Y%m%d")
    d = get_json("https://api.stock.naver.com/chart/foreign/index/" + requests.utils.quote(sym, safe=""),
                 params={"periodType": "dayCandle", "startDate": start, "endDate": end},
                 headers={"Referer": "https://m.stock.naver.com/"}, timeout=5.0)
    pts = []
    for x in d.get("priceInfos") or []:
        c = num(x.get("closePrice"))
        if c is None:
            continue
        try:
            t = dt.datetime.strptime(str(x.get("localDate")), "%Y%m%d").replace(hour=16, tzinfo=KST)
        except ValueError:
            continue
        pts.append({"t": int(t.timestamp() * 1000), "c": c})
    pts.sort(key=lambda p: p["t"])
    return pts


def _mi_daily(cat, code, pages=3):
    rows = naver_mi(cat, code, pages=pages)
    pts = []
    for r in rows:
        v = num(r.get("closePrice"))
        s = r.get("localTradedAt") or ""
        if v is None or not s:
            continue
        try:
            t = dt.datetime.fromisoformat(s)
        except ValueError:
            continue
        pts.append({"t": int(t.timestamp() * 1000), "c": v})
    pts.sort(key=lambda p: p["t"])
    return pts


def _bitget_candles(sym, granularity, need):
    """비트겟 퍼페추얼 캔들(현물 대체 아님). 응답은 최신순 [ts,o,h,l,c,baseVol,quoteVol].

    limit 이 200 이라 1H 장기 구간은 endTime 으로 뒤로 이어 받는다.
    """
    close_by_ts = {}
    end = None
    for _ in range(6):
        params = {"symbol": sym, "productType": "usdt-futures",
                  "granularity": granularity, "limit": "200"}
        if end:
            params["endTime"] = str(int(end))
        d = get_json("https://api.bitget.com/api/v2/mix/market/history-candles",
                     params=params, timeout=5.0)
        batch = (d or {}).get("data") or []
        for r in batch:
            try:
                ts = int(float(r[0]))
                c = float(r[4])
            except (TypeError, ValueError, IndexError):
                continue
            close_by_ts[ts] = c
        if len(batch) < 200 or len(close_by_ts) >= need:
            break
        end = min(close_by_ts) - 1
    pts = [{"t": ts, "c": c} for ts, c in sorted(close_by_ts.items())]
    return pts[-need:] if pts else pts


def chart_for(sym, rng):
    spec = CHARTS.get(sym)
    if not spec:
        return [], []
    kind = spec["kind"]
    if kind == "kr_stock":
        if rng in ("1d", "1w"):
            pts = _kr_minute(spec["code"], 900 if rng == "1d" else 2200)
            if rng == "1d" and pts:
                last_day = dt.datetime.fromtimestamp(pts[-1]["t"] / 1000, KST).date()
                pts = [p for p in pts if dt.datetime.fromtimestamp(p["t"] / 1000, KST).date() == last_day]
            return _downsample(pts), ["1d", "1w", "1m", "3m"]
        return _downsample(_slice_daily(_kr_daily(spec["code"], "item"), rng)), ["1d", "1w", "1m", "3m"]
    if kind == "kr_index":
        return _downsample(_slice_daily(_kr_daily(spec["code"], "index"), rng)), ["1w", "1m", "3m"]
    if kind == "world":
        return _downsample(_slice_daily(_world_daily(spec["sym"]), rng)), ["1w", "1m", "3m"]
    if kind == "mi":
        n = {"1w": 1, "1m": 3, "3m": 6}.get(rng, 3)
        return _downsample(_slice_daily(_mi_daily(spec["cat"], spec["code"], n), rng)), ["1w", "1m", "3m"]
    if kind == "gate":
        return _downsample(chart_gate(spec["contract"], rng)), ["1d", "1w", "1m", "3m"]
    if kind == "bitget":
        cfg = {"1d": ("1H", 24), "1w": ("1H", 168), "1m": ("1D", 30), "3m": ("1D", 90)}.get(rng, ("1D", 30))
        return _downsample(_bitget_candles(spec["symbol"], cfg[0], cfg[1])), ["1d", "1w", "1m", "3m"]
    if kind == "fng":
        hist = (cnn_fng().get("history") or [])
        pts = [{"t": h["t"], "c": h["c"]} for h in hist if h.get("c") is not None and h.get("t")]
        pts.sort(key=lambda p: p["t"])
        if rng == "1y":
            return _downsample(pts), ["1w", "1m", "3m", "1y"]
        return _downsample(_slice_daily(pts, rng)), ["1w", "1m", "3m", "1y"]
    return [], []


# ---------------------------------------------------------------- 상세: 뉴스
def _parse_rss(xml_text, limit=8):
    out = []
    try:
        root = ET.fromstring(xml_text.encode("utf-8") if isinstance(xml_text, str) else xml_text)
    except ET.ParseError:
        return out
    for it in root.findall(".//item"):
        title = htmllib.unescape((it.findtext("title") or "").strip())
        link = (it.findtext("link") or "").strip()
        pub = (it.findtext("pubDate") or "").strip()
        src_el = it.find("source")
        src = htmllib.unescape((src_el.text if src_el is not None else "") or "")
        if src and title.endswith(" - " + src):
            title = title[: -(len(src) + 3)].strip()
        iso = None
        if pub:
            try:
                iso = email.utils.parsedate_to_datetime(pub).astimezone(KST).isoformat()
            except Exception:
                iso = None
        if title and link:
            out.append({"title": title, "url": link, "source": src or "Google News", "time": iso})
        if len(out) >= limit:
            break
    return out


def _dedupe_news(items):
    """같은 사건을 다른 매체가 쓴 기사를 제목 앞부분으로 걸러낸다."""
    def norm(s):
        return re.sub(r"[^0-9A-Za-z가-힣]", "", s or "").lower()

    out = []
    for it in items:
        n = norm(it.get("title"))
        dup = False
        for o in out:
            m = norm(o.get("title"))
            k = 14
            if len(n) >= k and len(m) >= k and n[:k] == m[:k]:
                dup = True
                break
        if not dup:
            out.append(it)
    return out


def _google_news(query, lang="ko", limit=8):
    params = {"q": query, "hl": "ko", "gl": "KR", "ceid": "KR:ko"} if lang == "ko" else \
             {"q": query, "hl": "en-US", "gl": "US", "ceid": "US:en"}
    txt = get_text("https://news.google.com/rss/search", params=params,
                   headers={"Accept": "application/rss+xml,application/xml,text/xml,*/*"}, timeout=5.5)
    items = _parse_rss(txt, 24)
    items.sort(key=lambda x: x.get("time") or "", reverse=True)
    return _dedupe_news(items)[:limit]


def _naver_stock_news(code, limit=8):
    d = get_json("https://m.stock.naver.com/api/news/stock/" + code,
                 params={"pageSize": str(limit), "page": "1"},
                 headers={"Referer": "https://m.stock.naver.com/"}, timeout=5.0)
    out = []
    for grp in d or []:
        for it in (grp.get("items") or []):
            title = htmllib.unescape((it.get("titleFull") or it.get("title") or "").strip())
            url = it.get("mobileNewsUrl") or ""
            when = it.get("datetime") or ""
            iso = None
            try:
                iso = dt.datetime.strptime(when, "%Y%m%d%H%M").replace(tzinfo=KST).isoformat()
            except ValueError:
                pass
            if title and url:
                out.append({"title": title, "url": url, "source": it.get("officeName") or "네이버 뉴스", "time": iso})
            if len(out) >= limit:
                return _dedupe_news(out)
    return _dedupe_news(out)


def news_for(sym):
    spec = CHARTS.get(sym) or {}
    how = spec.get("news")
    if not how:
        return []
    key = "news:" + sym
    hit = cache_get(key, NEWS_TTL)
    if hit is not None:
        return hit
    items = []
    try:
        if how[0] == "naver":
            items = _naver_stock_news(how[1])
        else:
            items = _google_news(how[1])
            if len(items) < 3 and sym in NEWS_QUERY_EN:
                items = items + _google_news(NEWS_QUERY_EN[sym], lang="en", limit=8 - len(items))
    except Exception:
        items = []
    if items:
        cache_set(key, items)
    return items


# ---------------------------------------------------------------- 상세: 조합
def quote_of(sym):
    """스냅샷에서 카드 하나를 꺼낸다(상세 상단 요약용)."""
    try:
        data, _ = snapshot()
    except Exception:
        return None
    for s in data.get("sections", []):
        for it in s.get("items", []):
            if it.get("id") == sym:
                return it
    return None


def valid_range(sym, rng):
    if rng not in ("1d", "1w", "1m", "3m", "1y"):
        rng = "1m"
    if sym in ("ixic", "spx", "dji", "ndx", "vix", "n225"):
        return "1m" if rng == "1d" else rng
    if sym in ("fng",) and rng == "1d":
        return "1w"
    if rng == "1w" and sym in ("kospi", "kosdaq", "kospi200", "krnight", "kqnight"):
        return "1w"
    if rng == "1y" and sym != "fng":
        return "3m"
    return rng


def chart_cached(sym, rng):
    hit = cache_get("chart:%s:%s" % (sym, rng), DETAIL_TTL)
    if hit is not None:
        return hit.get("points") or [], hit.get("ranges") or []
    try:
        pts, ranges = chart_for(sym, rng)
    except Exception:
        pts, ranges = [], []
    if pts:
        cache_set("chart:%s:%s" % (sym, rng), {"points": pts, "ranges": ranges})
    return pts, ranges

