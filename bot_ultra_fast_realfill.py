#!/usr/bin/env python3
"""
Ultra-fast, real-fill BTC/USDT futures bot with:
 • single-stream 5m WebSocket
 • piercing pattern entry
 • safe fill-price extraction with IOC→market fallback
 • health endpoint for 24/7 hosting
 • detailed entry/skip logging at INFO
"""

import os, math, hmac, hashlib, logging, asyncio, threading, time
from datetime import datetime, timedelta
from urllib.parse import urlencode

import pandas as pd
import pytz
import aiohttp
import uvicorn
from binance import AsyncClient, BinanceSocketManager
from binance.enums import *
from binance.exceptions import BinanceAPIException

# ─── CONFIG ──────────────────────────────────────────────────────────────────
SYMBOL       = "BTCUSDT"
LEVERAGE     = 100
TRADE_MARGIN = 5.0        # USDT per trade
ATR_MULT     = 0.5
MAX_BARS     = 10
LOOKBACK_5   = 500

# will be fetched from exchange info at startup
QTY_PREC     = 3
PRICE_PREC   = 1

BAL_HOURS    = 3          # cache balance every 3h
TZ_UTC       = pytz.UTC
BASE_FAPI    = "https://fapi.binance.com"

API_KEY      = os.getenv("BINANCE_API_KEY")
API_SECRET   = os.getenv("BINANCE_API_SECRET")
if not API_KEY or not API_SECRET:
    raise RuntimeError("Set BINANCE_API_KEY and BINANCE_API_SECRET")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger()

# ─── STATE ───────────────────────────────────────────────────────────────────
bot_state = {
    "in_position":      False,
    "entry_price_theo": None,
    "entry_price_act":  None,
    "take_profit":      None,
    "atr_at_entry":     None,
    "bars_held":        0,
    "quantity":         0.0,
    "equity":           None,
}

df5 = pd.DataFrame(
    columns=["open","high","low","close","volume"],
    index=pd.DatetimeIndex([], tz=TZ_UTC)
)

balance_cache = {"last": None, "value": None}
pivot_cache   = {"day":  None, "value": None}

_client = None
_bsm    = None

# ─── HELPERS ─────────────────────────────────────────────────────────────────
def floor_qty(q: float) -> float:
    return math.floor(q * 10**QTY_PREC) / 10**QTY_PREC

def floor_price(p: float) -> float:
    return math.floor(p * 10**PRICE_PREC) / 10**PRICE_PREC

# ─── BALANCE CACHE ────────────────────────────────────────────────────────────
async def get_cached_balance() -> float:
    now = datetime.now(TZ_UTC)
    if not balance_cache["last"] or (now - balance_cache["last"]) > timedelta(hours=BAL_HOURS):
        try:
            ts  = int(time.time()*1000)
            qs  = urlencode({"timestamp": ts})
            sig = hmac.new(API_SECRET.encode(), qs.encode(), hashlib.sha256).hexdigest()
            url = f"{BASE_FAPI}/fapi/v2/balance?{qs}&signature={sig}"
            headers = {"X-MBX-APIKEY": API_KEY}
            async with aiohttp.ClientSession() as sess:
                async with sess.get(url, headers=headers) as resp:
                    data = await resp.json()
            val = next((float(x["balance"]) for x in data if x["asset"]=="USDT"), 0.0)
            balance_cache["value"] = val if val>0 else 1000.0
        except Exception as e:
            logger.error(f"get_cached_balance error: {e}")
            if balance_cache["value"] is None:
                balance_cache["value"] = 1000.0
        balance_cache["last"] = now
    return balance_cache["value"]

# ─── PIVOT CACHE ──────────────────────────────────────────────────────────────
async def get_cached_pivot() -> float:
    today = datetime.now(TZ_UTC).replace(hour=0,minute=0,second=0,microsecond=0)
    yest  = today - timedelta(days=1)
    if pivot_cache["day"] == yest:
        return pivot_cache["value"]
    try:
        raw = await _client.futures_klines(symbol=SYMBOL, interval="1d", limit=3)
        df1d= pd.DataFrame(raw, columns=[
            "open_time","open","high","low","close","volume",
            "close_time","qav","nTrades","tbav","tbqv","ignore"
        ])
        for c in ("high","low","close"):
            df1d[c] = df1d[c].astype(float)
        df1d["ts"] = pd.to_datetime(df1d["open_time"],unit="ms",utc=True).dt.floor("D")
        row = df1d[df1d["ts"]==yest].iloc[0]
        pv  = (row["high"] + row["low"] + row["close"]) / 3
        pivot_cache.update(day=yest, value=pv)
        return pv
    except Exception as e:
        logger.error(f"get_cached_pivot error: {e}")
        return pivot_cache.get("value", 0.0)

# ─── MARGIN CHECK ─────────────────────────────────────────────────────────────
async def can_open_position(qty: float, price: float) -> bool:
    bal = await get_cached_balance()
    req = qty * price / LEVERAGE
    if req <= bal:
        return True
    logger.warning(f"Insufficient margin: need {req:.2f}, have {bal:.2f}")
    return False

# ─── IOC→MARKET ORDER HELPERS ─────────────────────────────────────────────────
async def place_ioc_buy(qty: float, price: float) -> float:
    q = floor_qty(qty); p = floor_price(price)
    filled = 0.0
    if q > 0:
        try:
            res = await _client.futures_create_order(
                symbol=SYMBOL, side=SIDE_BUY,
                type=ORDER_TYPE_LIMIT, timeInForce=TIME_IN_FORCE_IOC,
                quantity=q, price=f"{p:.{PRICE_PREC}f}",
                newOrderRespType="RESULT"
            )
            filled = float(res.get("executedQty",0))
        except BinanceAPIException:
            filled = 0.0
        rem = q - filled
        if rem > 1e-8:
            logger.warning(f"IOC buy filled {filled:.6f}, market-buy rem {rem:.6f}")
            await _client.futures_create_order(
                symbol=SYMBOL, side=SIDE_BUY,
                type=ORDER_TYPE_MARKET,
                quantity=floor_qty(rem)
            )
            filled = q
    return filled

async def place_ioc_sell(qty: float, price: float) -> float:
    q = floor_qty(qty); p = floor_price(price)
    filled = 0.0
    if q > 0:
        try:
            res = await _client.futures_create_order(
                symbol=SYMBOL, side=SIDE_SELL,
                type=ORDER_TYPE_LIMIT, timeInForce=TIME_IN_FORCE_IOC,
                quantity=q, price=f"{p:.{PRICE_PREC}f}",
                newOrderRespType="RESULT"
            )
            filled = float(res.get("executedQty",0))
        except BinanceAPIException:
            filled = 0.0
        rem = q - filled
        if rem > 1e-8:
            logger.warning(f"IOC sell filled {filled:.6f}, market-sell rem {rem:.6f}")
            await _client.futures_create_order(
                symbol=SYMBOL, side=SIDE_SELL,
                type=ORDER_TYPE_MARKET,
                quantity=floor_qty(rem)
            )
            filled = q
    return filled

async def get_orderbook_edge(side: str) -> float:
    try:
        ob = await _client.futures_order_book(symbol=SYMBOL, limit=5)
        return float(ob["bids"][0][0]) if side=="bid" else float(ob["asks"][0][0])
    except:
        return float(df5["close"].iloc[-1])

# ─── INDICATORS + PIERCING ─────────────────────────────────────────────────────
def compute_all_indicators(df5_loc, df15_loc, pivot):
    df = df5_loc.sort_index().copy()

    # EMAs
    df["ema9"]  = df["close"].ewm(span=9, adjust=False).mean()
    df["ema21"] = df["close"].ewm(span=21,adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50,adjust=False).mean()

    # RSI14
    Δ = df["close"].diff()
    g, l = Δ.clip(lower=0), (-Δ).clip(lower=0)
    ag = g.ewm(alpha=1/14,adjust=False).mean()
    al = l.ewm(alpha=1/14,adjust=False).mean()
    df["rsi14"] = 100 - 100/(1 + ag/al)

    # ATR14
    prev = df["close"].shift(1)
    tr   = pd.concat([
        df["high"]-df["low"],
        (df["high"]-prev).abs(),
        (df["low"]-prev).abs()
    ],axis=1).max(axis=1)
    df["atr14"] = tr.ewm(alpha=1/14,adjust=False).mean()

    # ADX14
    up = df["high"].diff(); dn = -df["low"].diff()
    pdm = up.where((up>dn)&(up>0),0).ewm(alpha=1/14,adjust=False).mean()
    ndm = dn.where((dn>up)&(dn>0),0).ewm(alpha=1/14,adjust=False).mean()
    df["adx14"] = ((pdm-ndm).abs()/(pdm+ndm)*100).ewm(alpha=1/14,adjust=False).mean()

    # VWAP
    tp = (df["high"]+df["low"]+df["close"]) / 3
    df["cum_vp"]  = (tp*df["volume"]).groupby(df.index.date).cumsum()
    df["cum_vol"] = df["volume"].groupby(df.index.date).cumsum()
    df["vwap"]    = df["cum_vp"]/df["cum_vol"]

    # 15m EMA50
    df15_loc["ema50_15"] = df15_loc["close"].ewm(span=50,adjust=False).mean()
    df["ema50_15"] = df15_loc["ema50_15"].reindex(df.index,method="ffill")

    # Piercing
    o2, c2 = df["open"].shift(1), df["close"].shift(1)
    o1, c1 = df["open"], df["close"]
    mid    = c2 + 0.5*(o2-c2)
    df["pierce"] = (c2<o2)&(o1<c2)&(c1>=mid)

    return df.dropna(subset=[
        "ema9","ema21","ema50","rsi14","adx14","atr14",
        "vwap","ema50_15","pierce"
    ])

# ─── RUN STRATEGY ─────────────────────────────────────────────────────────────
async def run_strategy():
    global df5, bot_state
    if len(df5) < LOOKBACK_5:
        return

    pivot = await get_cached_pivot()
    df15  = pd.DataFrame({
        "open":   df5["open"].resample("15min").first(),
        "high":   df5["high"].resample("15min").max(),
        "low":    df5["low"].resample("15min").min(),
        "close":  df5["close"].resample("15min").last(),
        "volume": df5["volume"].resample("15min").sum()
    }).dropna()

    df_ind = compute_all_indicators(df5, df15, pivot)
    if df_ind.empty:
        return

    row        = df_ind.iloc[-1]
    price      = row["close"]
    high_price = row["high"]
    atr        = row["atr14"]

    # EXIT
    if bot_state["in_position"]:
        bot_state["bars_held"] += 1
        ep_th = bot_state["entry_price_theo"]
        ep_ac = bot_state["entry_price_act"]
        tp    = bot_state["take_profit"]
        qty   = bot_state["quantity"]

        # Take-profit
        if high_price >= tp:
            filled = await place_ioc_sell(qty, min(tp, await get_orderbook_edge("ask")))
            pnl    = bot_state["equity"] * LEVERAGE * ((tp-ep_ac)/ep_ac)
            bot_state["equity"] += pnl
            logger.info(f"SELL TP {filled:.3f}@{tp:.1f}, P/L +{pnl:.2f}, EQ={bot_state['equity']:.2f}")
            bot_state["in_position"] = False
            return

        # Breakeven
        if bot_state["bars_held"] >= MAX_BARS:
            filled = await place_ioc_sell(qty, ep_th)
            logger.info(f"SELL BE {filled:.3f}@{ep_th:.1f}, P/L +0.00, EQ={bot_state['equity']:.2f}")
            bot_state["in_position"] = False
            return

        return

    # ENTRY
    flags = {
        "EMA_stack"   : row["ema9"]>row["ema21"]>row["ema50"],
        "ADX_RSI"     : (row["adx14"]>20) and (row["rsi14"]>55),
        "15min_trend" : price>row["ema50_15"],
        "VWAP"        : price>row["vwap"],
        "Pivot"       : price>pivot,
        "Pierce"      : bool(row["pierce"])
    }

    if all(flags.values()) and atr>0:
        ep_th = price
        tp    = ep_th + ATR_MULT*atr
        raw_q = (TRADE_MARGIN * LEVERAGE) / ep_th
        qty   = floor_qty(raw_q)
        if qty>0 and await can_open_position(qty, ep_th):
            filled = await place_ioc_buy(qty, await get_orderbook_edge("bid"))
            if filled>0:
                bot_state.update({
                    "in_position":      True,
                    "entry_price_theo": ep_th,
                    "entry_price_act":  ep_th,
                    "take_profit":      tp,
                    "atr_at_entry":     atr,
                    "bars_held":        0,
                    "quantity":         filled,
                    "equity":           bot_state["equity"]
                })
                logger.info(f"BUY {filled:.3f}@{ep_th:.1f}, TP@{tp:.1f}")
                return

    failed = [k for k,v in flags.items() if not v]
    logger.info(f"Entry fail → {failed}")

# ─── 5m WEBSOCKET ─────────────────────────────────────────────────────────────
async def handle_5m_stream():
    global df5
    logger.info("→ Entering 5m-stream handler")

    # seed with REST history
    raw = await _client.futures_klines(symbol=SYMBOL, interval="5m", limit=LOOKBACK_5)
    tmp = pd.DataFrame(raw, columns=[
        "t","o","h","l","c","v","ct","qav","n","tbav","tbqv","ig"
    ])
    tmp[["o","h","l","c","v"]] = tmp[["o","h","l","c","v"]].astype(float)
    tmp.index = pd.to_datetime(tmp["t"], unit="ms", utc=True)
    df5 = tmp[["o","h","l","c","v"]].rename(
        columns={"o":"open","h":"high","l":"low","c":"close","v":"volume"}
    ).tz_convert(TZ_UTC).copy()
    logger.info("→ Seeded df5 with REST data, now opening WS")

    # open the websocket
    ws = _bsm.kline_socket(SYMBOL, "5m")
    try:
        async with ws as stream:
            logger.info("→ WebSocket context entered, now listening")
            while True:
                msg = await stream.recv()
                # support both { "data": {...} } or the raw dict
                data = msg.get("data", msg)
                k    = data.get("k", {})
                if not k.get("x", False):
                    continue

                t0 = pd.to_datetime(k["t"], unit="ms", utc=True).tz_convert(TZ_UTC)
                df5.loc[t0] = [
                    float(k["o"]), float(k["h"]),
                    float(k["l"]), float(k["c"]),
                    float(k["v"])
                ]
                if len(df5) > LOOKBACK_5:
                    df5 = df5.iloc[-LOOKBACK_5:]
                await run_strategy()

    except AttributeError as e:
        if "fail_connection" in str(e):
            logger.debug("Ignored missing fail_connection on socket close")
        else:
            raise

# ─── HEALTH ENDPOINT ──────────────────────────────────────────────────────────
async def health_app(scope, receive, send):
    if (scope["type"]=="http"
        and scope["method"] in ("GET","HEAD")
        and scope["path"] in ("/","/health")):
        await send({"type":"http.response.start","status":200,
                    "headers":[(b"content-type",b"application/json")]})
        await send({"type":"http.response.body","body":b'{"status":"ok"}'})
    else:
        await send({"type":"http.response.start","status":404,
                    "headers":[(b"content-type",b"text/plain")]})
        await send({"type":"http.response.body","body":b"Not Found"})

# ─── MAIN ─────────────────────────────────────────────────────────────────────
async def main():
    global _client, _bsm, QTY_PREC, PRICE_PREC

    _client = await AsyncClient.create(API_KEY, API_SECRET, {"timeout":20})
    _bsm    = BinanceSocketManager(_client)

    # fetch exchange precision
    info = await _client.futures_exchange_info()
    sym  = next(s for s in info["symbols"] if s["symbol"]==SYMBOL)
    f    = {filt["filterType"]: filt for filt in sym["filters"]}
    QTY_PREC   = int(-math.log10(float(f["LOT_SIZE"]["stepSize"])))
    PRICE_PREC = int(-math.log10(float(f["PRICE_FILTER"]["tickSize"])))
    logger.info(f"Precision QTY={QTY_PREC}, PRICE={PRICE_PREC}")

    # initial equity
    bal0 = await get_cached_balance()
    bot_state["equity"] = bal0
    logger.info(f"Starting equity: {bal0:.2f} USDT")

    # leverage
    try:
        await _client.futures_change_leverage(symbol=SYMBOL, leverage=LEVERAGE)
        logger.info(f"Leverage set to {LEVERAGE}×")
    except Exception as e:
        logger.error(f"Leverage error: {e}")

    # health server
    port = int(os.getenv("PORT","8000"))
    threading.Thread(
        target=lambda: uvicorn.run(health_app, host="0.0.0.0", port=port, log_level="error"),
        daemon=True
    ).start()
    logger.info(f"Health endpoint running on port {port}")

    # start listening
    await handle_5m_stream()
    await _client.close_connection()

if __name__ == "__main__":
    asyncio.run(main())
