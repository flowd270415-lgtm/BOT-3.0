# bot_bybit_no_tp.py
"""
Bot Bybit - Operaciones sin TP, solo SL y trailing ajustable.
- SL por defecto: 2% (configurable)
- Trailing inicial: 2% (igual que SL)
- Si la operación avanza 1% desde entry, el trailing se reduce a 0.5% (protege 0.5%)
- No se colocan TP en ninguna operación.
- Mantiene resiliencia, notificaciones (Bot API / Saved Messages), y modo simulación.
- Requiere apis_bybit.py en la misma carpeta con:
    BYBIT_API_KEY = ""
    BYBIT_API_SECRET = ""
    TELEGRAM_BOT_TOKEN = ""  # opcional
    TELEGRAM_CHAT_ID = None  # opcional
"""
import re
import csv
import math
import asyncio
import logging
import sys
import io
import inspect
import argparse
from logging.handlers import RotatingFileHandler
from datetime import datetime
from typing import Optional, Tuple, Dict, Any

import requests

# Import user private config (local file)
try:
    from apis_bybit import BYBIT_API_KEY, BYBIT_API_SECRET, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
except Exception:
    BYBIT_API_KEY = ""
    BYBIT_API_SECRET = ""
    TELEGRAM_BOT_TOKEN = None
    TELEGRAM_CHAT_ID = None

# optional libs
try:
    from telethon import TelegramClient, events
except Exception:
    TelegramClient = None
    events = None

try:
    from pybit.unified_trading import HTTP as BybitHTTP
except Exception:
    BybitHTTP = None

# -------------------------
# Configuracion principal
# -------------------------
TELEGRAM_API_ID = 24711916
TELEGRAM_API_HASH = "ec929bded5886252868fc59d6b44a10c"
SESSION_NAME = "BybitBOTSession"

CHANNEL_ID = -1001440020103
ORACULO_TOPIC_ID = 2533908

# Trading core params
TRADE_SIZE_USDT = 7.0       # notional by default
LEVERAGE_FIXED = 5
MIN_PROFIT_USDT = 2.0
MAX_DAILY_LOSS = 5.0
WAIT_BEFORE_MONITOR = 30
LOG_FILE = "operaciones_log.csv"
EXCLUDED_MIN_NOTIONAL = {"1000PEPEUSDT", "PAXGUSDT", "XAUTUSDT", "YFIUSDT", "MKRUSDT", "BTCUSDT"}

# SL / Trailing configuration (requested)
DEFAULT_SL_PCT = 0.02                # 2% stop loss by default (expressed as decimal)
TRAILING_INITIAL_PCT = DEFAULT_SL_PCT  # initial trailing distance = SL distance
TRAILING_TIGHTEN_TRIGGER_PCT = 0.015  # if price moves 1.5% in favor, tighten trailing
TRAILING_TIGHTEN_PCT = 0.005         # tightened trailing = 0.5%

# Resilience / logging
API_ERROR_THRESHOLD = 3
RECONNECT_BASE_DELAY = 5
MAX_RECONNECT_DELAY = 300
LOG_ROTATE_BYTES = 5 * 1024 * 1024
LOG_BACKUP_COUNT = 3

# State
bybit_client = None
tg_client: Optional[TelegramClient] = None
operaciones_abiertas: Dict[str, Dict[str, Any]] = {}
monitor_tasks: Dict[str, asyncio.Task] = {}
daily_loss = 0.0
bot_active = True

api_error_count = 0
api_alert_sent = False

QUIET = False

# -------------------------
# Logging seguro
# -------------------------
def _make_safe_stdout():
    try:
        return io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace', line_buffering=True)
    except Exception:
        return sys.stdout

safe_stdout = _make_safe_stdout()
log_handler = RotatingFileHandler("bot.log", maxBytes=LOG_ROTATE_BYTES, backupCount=LOG_BACKUP_COUNT, encoding="utf-8")
stream_handler = logging.StreamHandler(stream=safe_stdout)
logging.basicConfig(level=logging.INFO, handlers=[log_handler, stream_handler],
                    format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def _p(msg: str):
    if not QUIET:
        print(msg)

# -------------------------
# CSV helpers
# -------------------------
def create_log_file():
    try:
        with open(LOG_FILE, "x", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["Fecha", "Símbolo", "Tipo", "Entrada", "Cierre", "Qty", "SL", "Evento", "Resultado"])
    except FileExistsError:
        pass

def log_operation_row(data: list) -> None:
    try:
        conv = []
        for item in data:
            if isinstance(item, datetime):
                conv.append(item.isoformat(sep=" ", timespec="seconds"))
            else:
                conv.append(item)
        with open(LOG_FILE, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(conv)
    except Exception as e:
        logger.error(f"Error escribiendo CSV: {e}")

# -------------------------
# Safe API wrapper
# -------------------------
async def safe_api_call(func, *args, **kwargs) -> Optional[Any]:
    global api_error_count, api_alert_sent
    try:
        if inspect.iscoroutinefunction(func):
            res = await func(*args, **kwargs)
        else:
            res = func(*args, **kwargs)
            if inspect.isawaitable(res):
                res = await res
        # reset error counter on success
        if api_error_count > 0:
            api_error_count = 0
            if api_alert_sent:
                api_alert_sent = False
                try:
                    await enviar_notificacion("✅ Bybit API BACK ONLINE. Reanudando operaciones reales.")
                except Exception:
                    logger.warning("No se pudo notificar recuperación API.")
        return res
    except Exception as e:
        api_error_count += 1
        logger.error(f"Error en API call {getattr(func,'__name__',str(func))}: {e} (consec={api_error_count})")
        if api_error_count >= API_ERROR_THRESHOLD and not api_alert_sent:
            api_alert_sent = True
            try:
                await enviar_notificacion(f"🚨 ALERTA: Bybit API con {api_error_count} errores consecutivos. Entrando en modo SIMULACIÓN.")
            except Exception:
                logger.error("No se pudo enviar alerta API.")
        return None

# -------------------------
# Notificaciones
# -------------------------
async def enviar_notificacion(texto: str) -> bool:
    global tg_client, TELEGRAM_CHAT_ID
    if TELEGRAM_BOT_TOKEN:
        if TELEGRAM_CHAT_ID is None and tg_client:
            try:
                me = await tg_client.get_me()
                TELEGRAM_CHAT_ID = me.id
                logger.info(f"Autodetected TELEGRAM_CHAT_ID = {TELEGRAM_CHAT_ID}")
            except Exception:
                pass
        if TELEGRAM_CHAT_ID is not None:
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
            payload = {"chat_id": TELEGRAM_CHAT_ID, "text": texto}
            try:
                def do_post():
                    r = requests.post(url, data=payload, timeout=10)
                    try:
                        r.raise_for_status()
                    except Exception:
                        return r
                    return r
                r = await asyncio.to_thread(do_post)
                if hasattr(r, "status_code") and r.status_code != 200:
                    try:
                        body = r.json()
                    except Exception:
                        body = r.text
                    logger.error(f"Error enviando notificación por BOT: HTTP {r.status_code} - {body}")
                    if tg_client:
                        try:
                            await tg_client.send_message("me", f"(fallback) {texto}")
                            _p("[NOTIF->Saved-Fallback] " + (texto.splitlines()[0] if texto else ""))
                            return True
                        except Exception as e2:
                            logger.error(f"Fallback Telethon falló: {e2}")
                            return False
                    return False
                _p("[NOTIF->BOT] " + (texto.splitlines()[0] if texto else ""))
                return True
            except requests.exceptions.RequestException as e:
                logger.error(f"Error enviando notificación por BOT (exception): {e}")
                if tg_client:
                    try:
                        await tg_client.send_message("me", f"(fallback) {texto}")
                        _p("[NOTIF->Saved-Fallback] " + (texto.splitlines()[0] if texto else ""))
                        return True
                    except Exception as e2:
                        logger.error(f"Fallback Telethon falló: {e2}")
                        return False
                return False
    if tg_client:
        try:
            await tg_client.send_message("me", texto)
            _p("[NOTIF->Saved] " + (texto.splitlines()[0] if texto else ""))
            return True
        except Exception as e:
            logger.error(f"Error enviando notificación por Telethon: {e}")
            return False
    logger.warning("No hay método de notificación disponible.")
    return False

# -------------------------
# Bybit helpers
# -------------------------
def initialize_bybit(testnet: bool = False):
    global bybit_client
    if BYBIT_API_KEY and BYBIT_API_SECRET:
        if BybitHTTP is None:
            logger.error("pybit no instalado. Instala pybit si vas a operar.")
            return False
        bybit_client = BybitHTTP(testnet=testnet, api_key=BYBIT_API_KEY, api_secret=BYBIT_API_SECRET)
        logger.info("Bybit client inicializado (testnet=%s)", testnet)
        return True
    logger.info("Bybit no configurado: modo SIMULACIÓN.")
    return False

def get_usdt_balance() -> float:
    if bybit_client is None:
        return 0.0
    try:
        bal = bybit_client.get_wallet_balance(accountType="UNIFIED")
        result = bal.get("result") if isinstance(bal, dict) else None
        if not result:
            return 0.0
        lists = result.get("list") or []
        for group in lists:
            coins = group.get("coin") or []
            for c in coins:
                if c.get("coin") == "USDT":
                    return float(c.get("walletBalance", 0.0))
    except Exception as e:
        logger.error(f"Error obteniendo balance: {e}")
    return 0.0

def validate_symbol(symbol: str) -> bool:
    if bybit_client is None:
        return True
    try:
        info = bybit_client.get_instruments_info(category="linear", symbol=symbol)
        lst = info.get("result", {}).get("list") or []
        return bool(lst and lst[0].get("status") == "Trading")
    except Exception as e:
        logger.error(f"Error validando símbolo {symbol}: {e}")
        return False

def allocation_and_leverage(symbol: str) -> Tuple[int, float]:
    if bybit_client is None:
        return LEVERAGE_FIXED, 0.0
    try:
        tick = bybit_client.get_tickers(category="linear", symbol=symbol)
        lst = tick.get("result", {}).get("list") or []
        if not lst:
            return LEVERAGE_FIXED, 0.0
        mark = float(lst[0].get("markPrice", lst[0].get("lastPrice", 0.0)))
        qty = TRADE_SIZE_USDT / mark if mark > 0 else 0.0
        return LEVERAGE_FIXED, qty
    except Exception as e:
        logger.error(f"Error allocation for {symbol}: {e}")
        return LEVERAGE_FIXED, 0.0

# -------------------------
# Trading: close / monitor
# -------------------------
def calculate_stoploss(volatility: float) -> float:
    return min(max(volatility, 1.0), 3.0) / 100

def calculate_trail_levels(entry_price: float) -> Tuple[float, float]:
    # return trigger_level, after_pct (after_pct is fraction e.g., 0.02 for 2%)
    trigger_level = entry_price * (1 + TRAILING_TIGHTEN_TRIGGER_PCT)  # for LONG; for SHORT logic will invert
    return trigger_level, TRAILING_INITIAL_PCT

async def close_position(symbol: str, side: str, qty: float, reason: str) -> bool:
    global operaciones_abiertas, monitor_tasks, daily_loss
    opp_side = "Sell" if side == "Buy" else "Buy"
    current_price = 0.0
    if bybit_client:
        ticker = await safe_api_call(bybit_client.get_tickers, category="linear", symbol=symbol)
        if ticker:
            lst = ticker.get("result", {}).get("list") or []
            if lst:
                current_price = float(lst[0].get("lastPrice", 0.0))
        res = await safe_api_call(
            bybit_client.place_order,
            category="linear",
            symbol=symbol,
            side=opp_side,
            orderType="Market",
            qty=str(qty),
            reduceOnly=True
        )
        if not res and bybit_client:
            logger.error(f"Fallo al cerrar posición {symbol} via API.")
            await enviar_notificacion(f"⚠️ Falló cierre en {symbol} (razón: {reason})")
            return False

    log_operation_row([datetime.now(), symbol, side, "", current_price, qty, operaciones_abiertas.get(symbol, {}).get("sl", ""), "CLOSE", reason])
    await enviar_notificacion(f"❌ CIERRE: {symbol} | {reason}\nPrecio cierre: {current_price}\nQty: {qty}")
    _p(f"[CLOSE] {symbol} | reason={reason} | price={current_price} | qty={qty}")
    operaciones_abiertas.pop(symbol, None)
    task = monitor_tasks.pop(symbol, None)
    if task and not task.done():
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    return True

async def monitor_trade(symbol: str, side: str, entry_price: float, qty: float, sl_price: float, trigger_level: float, trailing_pct: float):
    """
    trailing_pct: current trailing distance as decimal (0.02 or 0.005)
    trigger_level: the price at which we will tighten trailing (for LONG it's entry * 1.01)
    """
    global daily_loss, bot_active, monitor_tasks
    _p(f"[MONITOR START] {symbol} side={side} entry={entry_price} qty={qty} sl={sl_price} trailing_pct={trailing_pct}")
    await asyncio.sleep(WAIT_BEFORE_MONITOR)
    peak = entry_price
    tightened = False  # whether we've tightened to 0.5%
    try:
        while symbol in operaciones_abiertas and bot_active:
            try:
                if bybit_client is None:
                    # simulation mode: no live updates; just wait
                    await asyncio.sleep(2)
                    continue

                ticker = await safe_api_call(bybit_client.get_tickers, category="linear", symbol=symbol)
                if not ticker:
                    await asyncio.sleep(5)
                    continue
                lst = ticker.get("result", {}).get("list") or []
                if not lst:
                    await asyncio.sleep(5)
                    continue
                price = float(lst[0].get("lastPrice", 0.0))

                # calculate unreal / net for logging and daily loss
                unreal = (price - entry_price) * qty * (1 if side == "Buy" else -1)
                fee = price * qty * 0.00075
                net = unreal - fee

                # daily loss cap
                if daily_loss >= MAX_DAILY_LOSS:
                    await enviar_notificacion(f"🚨 LÍMITE DIARIO ALCANZADO: ${daily_loss:.2f}")
                    await close_position(symbol, side, qty, "Límite diario")
                    bot_active = False
                    break

                # update peak / trough and trailing logic
                if side == "Buy":
                    # LONG
                    if price > peak:
                        peak = price
                    # if price reaches trigger and not yet tightened => tighten trailing_pct
                    if (not tightened) and (peak >= trigger_level):
                        tightened = True
                        trailing_pct = TRAILING_TIGHTEN_PCT
                        _p(f"[TRAIL TIGHTENED] {symbol} trailing_pct -> {trailing_pct:.4f}")
                        # compute new_sl based on current peak and tightened trailing_pct
                        new_sl = peak * (1 - trailing_pct)
                        if new_sl > sl_price:
                            sl_price = new_sl
                            # update on exchange
                            try:
                                await safe_api_call(bybit_client.set_trading_stop, category="linear", symbol=symbol, tpslMode="Full", stopLoss=str(round(sl_price,8)))
                                _p(f"[TRAIL] updated SL to {sl_price:.8f} for {symbol}")
                            except Exception as e:
                                logger.warning(f"No se pudo actualizar SL trailing: {e}")
                    else:
                        # regular trailing (if peak moved up maintain trailing distance)
                        if peak >= entry_price * (1 + 1e-9):  # if moved at all
                            new_sl = peak * (1 - trailing_pct)
                            if new_sl > sl_price:
                                sl_price = new_sl
                                try:
                                    await safe_api_call(bybit_client.set_trading_stop, category="linear", symbol=symbol, tpslMode="Full", stopLoss=str(round(sl_price,8)))
                                    _p(f"[TRAIL] updated SL to {sl_price:.8f} for {symbol}")
                                except Exception as e:
                                    logger.warning(f"No se pudo actualizar SL trailing: {e}")
                else:
                    # SHORT
                    if price < peak or peak == entry_price:
                        # for shorts, peak variable holds the minimum seen (trough)
                        peak = price if (peak == entry_price) else min(peak, price)
                    # trigger to tighten when price moves 1% in favor (short profit means price drops)
                    trigger_level_short = entry_price * (1 - TRAILING_TIGHTEN_TRIGGER_PCT)
                    if (not tightened) and (peak <= trigger_level_short):
                        tightened = True
                        trailing_pct = TRAILING_TIGHTEN_PCT
                        _p(f"[TRAIL TIGHTENED] {symbol} trailing_pct -> {trailing_pct:.4f}")
                        new_sl = peak * (1 + trailing_pct)
                        if sl_price == 0 or new_sl < sl_price:
                            sl_price = new_sl
                            try:
                                await safe_api_call(bybit_client.set_trading_stop, category="linear", symbol=symbol, tpslMode="Full", stopLoss=str(round(sl_price,8)))
                                _p(f"[TRAIL] updated SL to {sl_price:.8f} for {symbol}")
                            except Exception as e:
                                logger.warning(f"No se pudo actualizar SL trailing: {e}")
                    else:
                        # regular trailing: keep sl at peak*(1+trailing_pct) if moves further down
                        new_sl = peak * (1 + trailing_pct)
                        if sl_price == 0 or new_sl < sl_price:
                            sl_price = new_sl
                            try:
                                await safe_api_call(bybit_client.set_trading_stop, category="linear", symbol=symbol, tpslMode="Full", stopLoss=str(round(sl_price,8)))
                                _p(f"[TRAIL] updated SL to {sl_price:.8f} for {symbol}")
                            except Exception as e:
                                logger.warning(f"No se pudo actualizar SL trailing: {e}")

                # check hit SL
                hit_sl = (side == "Buy" and price <= sl_price and sl_price > 0) or (side == "Sell" and price >= sl_price and sl_price > 0)
                if hit_sl:
                    if net < 0:
                        daily_loss += abs(net)
                    await enviar_notificacion(f"❌ STOP LOSS {symbol}\nPrecio: {price:.4f}\nP&L: ${net:.2f}")
                    await close_position(symbol, side, qty, "Stop Loss")
                    break

            except asyncio.CancelledError:
                logger.info(f"Monitoreo cancelado: {symbol}")
                break
            except Exception as e:
                logger.error(f"Error en monitor {symbol}: {e}")

            await asyncio.sleep(2)
    finally:
        monitor_tasks.pop(symbol, None)
        _p(f"[MONITOR END] {symbol}")

# -------------------------
# Parser and procesar_senal (no TP logic)
# -------------------------
def parse_oracle_signal(text: str) -> Optional[Dict[str, Any]]:
    if not text or not isinstance(text, str):
        return None
    t = text.replace("\r", "\n")
    m = re.search(r"\b(LONG|SHORT)\b\s*[:\s]*([A-Z0-9]{3,12})", re.sub(r"[^\w:\$\.\n% -]", " ", t), re.IGNORECASE)
    if not m:
        return None
    side = m.group(1).upper()
    symbol = m.group(2).upper()
    shock = None
    sh = re.search(r"SHOCK[:\s]*\$?([\d,]+\.\d+|\d+\.?\d*)", t, re.IGNORECASE)
    if sh:
        try:
            shock = float(sh.group(1).replace(",", ""))
        except Exception:
            shock = None
    return {"side": side, "symbol": symbol, "shock": shock, "raw": text}

async def procesar_senal(msg: str) -> bool:
    global operaciones_abiertas, monitor_tasks
    parsed = parse_oracle_signal(msg)
    if not parsed:
        logger.debug("No es señal válida del oráculo.")
        return False

    side = parsed["side"]
    symbol = parsed["symbol"]
    shock = parsed.get("shock")
    _p(f"[SIGNAL] {side} {symbol} | shock={shock}")

    if symbol in EXCLUDED_MIN_NOTIONAL:
        logger.info(f"Símbolo excluido: {symbol}")
        return False

    if not validate_symbol(symbol):
        logger.warning(f"Símbolo no activo en Bybit: {symbol}")
        return False

    # balance check improved
    if bybit_client:
        try:
            available_balance = get_usdt_balance()
        except Exception as e:
            logger.error(f"No se pudo obtener balance: {e}")
            await enviar_notificacion("⚠️ No se pudo verificar saldo antes de abrir operación. Señal ignorada.")
            return False

        notional = float(TRADE_SIZE_USDT)
        leverage = float(LEVERAGE_FIXED) if LEVERAGE_FIXED else 1.0
        required_margin = notional / max(leverage, 1.0)
        FEE_ESTIMATE_PCT = 0.00075
        estimated_fee = notional * FEE_ESTIMATE_PCT
        safety_buffer = max(1.0, required_margin * 0.20)
        total_needed = required_margin + estimated_fee + safety_buffer
        logger.info(f"Balance disponible: ${available_balance:.2f} | Necesario aprox: ${total_needed:.2f}")

        if available_balance < total_needed:
            await enviar_notificacion(
                f"⚠️ Balance insuficiente para abrir {symbol}.\n"
                f"Disponible: ${available_balance:.2f} | Requerido aprox: ${total_needed:.2f}\n"
                f"(Margin estimado: ${required_margin:.2f}, Fee aprox: ${estimated_fee:.2f}, Buffer: ${safety_buffer:.2f})"
            )
            return False

    if symbol in operaciones_abiertas:
        logger.info(f"Ya hay operación abierta en {symbol}")
        return False

    # calculate qty and entry price (use shock if in sim)
    lev, qty = LEVERAGE_FIXED, 0.0
    entry_price = 0.0
    if bybit_client:
        lev, qty = allocation_and_leverage(symbol)
        try:
            info = bybit_client.get_instruments_info(category="linear", symbol=symbol)
            filt = info.get("result", {}).get("list", [])[0].get("lotSizeFilter", {})
            min_q = float(filt.get("minOrderQty", 0.0))
            step_q = float(filt.get("qtyStep", 0.0))
        except Exception:
            min_q, step_q = 0.0, 0.0
        if step_q > 0 and qty:
            qty = math.floor(qty / step_q) * step_q
        if qty <= 0 or (min_q and qty < min_q):
            logger.warning(f"Qty inválida {qty} para {symbol}. Señal ignorada.")
            return False
        tck = await safe_api_call(bybit_client.get_tickers, category="linear", symbol=symbol)
        if not tck:
            logger.error("No ticker disponible.")
            return False
        lst = tck.get("result", {}).get("list") or []
        if not lst:
            return False
        entry_price = float(lst[0].get("lastPrice", 0.0))
    else:
        if shock:
            entry_price = float(shock)
        else:
            entry_price = max(1.0, TRADE_SIZE_USDT)
        qty = TRADE_SIZE_USDT / entry_price
        qty = math.floor(qty * 1_000000) / 1_000000

    # SL calculation (fixed 2% default)
    sl_pct = DEFAULT_SL_PCT
    if entry_price:
        sl_price = round(entry_price * (1 - sl_pct) if side == "LONG" else entry_price * (1 + sl_pct), 8)
    else:
        sl_price = 0.0

    # trailing initial settings
    trailing_pct = TRAILING_INITIAL_PCT
    # trigger level for tightening (when price moves 1% in favor)
    trigger_level = entry_price * (1 + TRAILING_TIGHTEN_TRIGGER_PCT) if side == "LONG" else entry_price * (1 - TRAILING_TIGHTEN_TRIGGER_PCT)

    # Execute order (real or simulated)
    opened = False
    if bybit_client:
        try:
            await safe_api_call(bybit_client.set_leverage, category="linear", symbol=symbol, buyLeverage=lev, sellLeverage=lev)
        except Exception:
            pass
        res = await safe_api_call(
            bybit_client.place_order,
            category="linear",
            symbol=symbol,
            side="Buy" if side == "LONG" else "Sell",
            orderType="Market",
            qty=str(qty),
            timeInForce="GoodTillCancel",
            reduceOnly=False
        )
        if not res:
            logger.error(f"No se pudo abrir orden en {symbol}")
            await enviar_notificacion(f"⚠️ Falló apertura en {symbol}")
            return False
        opened = True
    else:
        opened = True

    if opened:
        # set initial SL on exchange if possible
        if bybit_client and sl_price:
            try:
                await safe_api_call(bybit_client.set_trading_stop, category="linear", symbol=symbol, tpslMode="Full", stopLoss=str(sl_price))
            except Exception:
                logger.warning("No se pudo configurar SL inicial en exchange.")

        operaciones_abiertas[symbol] = {
            "side": side,
            "qty": qty,
            "entry_price": entry_price,
            "sl": sl_price,
            "trailing_pct": trailing_pct,
            "tightened": False,
            "trigger_level": trigger_level,
            "leverage": lev,
            "opened_at": datetime.now().isoformat(sep=" ", timespec="seconds")
        }
        log_operation_row([datetime.now(), symbol, side, entry_price, "", qty, sl_price, "OPEN", "SIM" if bybit_client is None else "OK"])
        await enviar_notificacion(f"🚀 ORDEN ABIERTA: {side} {symbol}\nEntrada: {entry_price}\nQty: {qty}\nSL inicial: {sl_price}\nTrailing inicial: {trailing_pct*100:.2f}%\n(Se ajustará a {TRAILING_TIGHTEN_PCT*100:.2f}% cuando suba {TRAILING_TIGHTEN_TRIGGER_PCT*100:.2f}% a favor)")
        _p(f"[OPEN] {symbol} side={side} entry={entry_price} qty={qty} sl={sl_price} trailing_pct={trailing_pct} lev={lev}x")
        # start monitor
        task = asyncio.create_task(monitor_trade(symbol, "Buy" if side == "LONG" else "Sell", entry_price, qty, sl_price, trigger_level, trailing_pct))
        monitor_tasks[symbol] = task
        return True

    return False

# -------------------------
# Telegram handler & run loop
# -------------------------
def _make_handler():
    async def handler(event):
        try:
            if not event.message:
                return
            text = event.message.message or ""
            if not text:
                return
            _p(f"[MSG RECEIVED] chat={event.chat_id} id={getattr(event.message,'id',None)}")
            await procesar_senal(text)
        except Exception as e:
            logger.error(f"Error en handler: {e}")
    return handler

async def run_forever():
    global tg_client
    create_log_file()

    # Inicializar cliente Bybit (real) si hay claves; si no, queda en modo SIMULACIÓN.
    if BYBIT_API_KEY and BYBIT_API_SECRET:
        # llama a la función initialize_bybit definida en el módulo
        initialize_bybit(testnet=False)
    else:
        logger.info("Bybit no configurado: modo SIMULACIÓN.")

    if TelegramClient is None:
        logger.error("Telethon no instalado. Instala: pip install telethon")
        return

    attempt = 0
    while True:
        attempt += 1
        try:
            tg_client = TelegramClient(SESSION_NAME, TELEGRAM_API_ID, TELEGRAM_API_HASH)
            tg_client.add_event_handler(_make_handler(), events.NewMessage(chats=CHANNEL_ID))
            await tg_client.start()
            logger.info("Telethon iniciado - conectado a Telegram")
            _p("✅ Bot conectado (modo usuario).")

            # show balance
            if bybit_client:
                try:
                    b = get_usdt_balance()
                    logger.info(f"Saldo USDT: {b:.2f}")
                    _p(f"Saldo USDT: {b:.2f}")
                except Exception:
                    pass
            else:
                _p("Bybit no configurado: modo SIMULACIÓN (no se ejecutarán órdenes reales).")

            try:
                await enviar_notificacion(f"🤖 BOT INICIADO - Esperando Señales del Oraculo")
            except Exception:
                pass

            attempt = 0
            await tg_client.run_until_disconnected()
        except Exception as e:
            logger.error(f"Error en run_forever loop: {e}")
            try:
                await enviar_notificacion(f"⚠️ Telethon error: {e}. Reintentando conexión...")
            except Exception:
                pass
            delay = min(RECONNECT_BASE_DELAY * (2 ** max(0, attempt-1)), MAX_RECONNECT_DELAY)
            _p(f"Reintentando en {delay}s...")
            await asyncio.sleep(delay)
        finally:
            try:
                if tg_client:
                    await tg_client.disconnect()
            except Exception:
                pass

# -------------------------
# CLI / simulate
# -------------------------
def main():
    parser = argparse.ArgumentParser(description="Bot Bybit (no TP) - listo para ejecutar")
    parser.add_argument("--simulate", "-s", type=str, help="Simula procesamiento de una señal (texto).")
    parser.add_argument("--verbose", "-v", action="store_true", help="Muestra logs en consola.")
    args = parser.parse_args()

    global QUIET
    if args.verbose:
        QUIET = False
    else:
        QUIET = False

    if args.simulate:
        text = args.simulate
        _p("Simulando señal...")
        ok = asyncio.run(procesar_senal(text))
        print("Resultado simulación:", "Procesada" if ok else "Rechazada")
        return

    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        print("\n🛑 Bot detenido por el usuario")
    except Exception as e:
        logger.error(f"Error crítico en main: {e}")
        print("Error crítico:", e)

if __name__ == "__main__":
    main()
