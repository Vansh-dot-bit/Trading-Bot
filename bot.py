import sys
import io

try:
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")
except AttributeError:
    pass

# ================================================================
#  1.  STANDARD LIBRARY IMPORTS
# ================================================================
import json
import os
import time
import uuid
import hmac
import hashlib
import logging
import logging.handlers
import math
import threading
import queue
import difflib
import statistics
import smtplib
import ssl
import traceback
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timezone
from collections import deque
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlencode
from dataclasses import dataclass, field
from enum import Enum

# ================================================================
#  2.  THIRD-PARTY IMPORTS
# ================================================================
import requests
import websocket

# Integrated companion services; trading strategy code below remains unchanged.
import fed_rate_detector
import tech_stock
import serede

# ================================================================
#  3.  LOGGING
# ================================================================
LOG_FORMAT = "%(asctime)s [%(levelname)-8s] %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def _build_logger() -> logging.Logger:
    log = logging.getLogger("DeltaBot")
    if log.handlers:
        return log
    log.setLevel(logging.DEBUG)
    log.propagate = False
    ch = logging.StreamHandler(sys.stdout)
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter(LOG_FORMAT, DATE_FORMAT))
    log.addHandler(ch)
    try:
        fh = logging.handlers.RotatingFileHandler(
            "bot.log", maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
        )
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(logging.Formatter(LOG_FORMAT, DATE_FORMAT))
        log.addHandler(fh)
    except Exception:
        pass
    return log


logger = _build_logger()


def _log(level: str, tag: str, msg: str) -> None:
    getattr(logger, level)(f"[{tag}] {msg}")


def _log_exc(tag: str, msg: str) -> None:
    logger.error(f"[{tag}] {msg}\n{traceback.format_exc()}")


# ================================================================
#  3b.  PRICE FORMATTING UTILITY
# ================================================================

def smart_fmt(price: float) -> str:
    if price is None:
        return "N/A"
    if price == 0:
        return "0"
    abs_p = abs(price)
    if abs_p >= 10_000:
        decimals = 2
    elif abs_p >= 1_000:
        decimals = 3
    elif abs_p >= 100:
        decimals = 4
    elif abs_p >= 10:
        decimals = 5
    elif abs_p >= 1:
        decimals = 6
    elif abs_p >= 0.1:
        decimals = 7
    elif abs_p >= 0.01:
        decimals = 8
    else:
        decimals = 10

    formatted = f"{price:.{decimals}f}"
    if "." in formatted:
        stripped = formatted.rstrip("0")
        if stripped.endswith("."):
            stripped += "00"
        elif len(stripped.split(".")[1]) < 2:
            stripped += "0" * (2 - len(stripped.split(".")[1]))
        return stripped
    return formatted


# ================================================================
#  3c.  TIMESTAMP NORMALIZATION
# ================================================================

def normalize_timestamp_to_seconds(raw_ts) -> Optional[int]:
    try:
        ts = float(raw_ts)
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    ts = int(ts)
    if ts >= 1_000_000_000_000_000_000:
        ts //= 1_000_000_000
    elif ts >= 1_000_000_000_000_000:
        ts //= 1_000_000
    elif ts >= 1_000_000_000_000:
        ts //= 1_000
    if ts <= 0:
        return None
    return ts


# ================================================================
#  4.  GMAIL NOTIFIER
# ================================================================

class GmailNotifier:
    def __init__(
        self,
        sender_email: str,
        gmail_app_password: str,
        recipient_emails: List[str],
        enabled: bool = True,
    ):
        self.sender_email = sender_email
        self.gmail_app_password = gmail_app_password
        self.recipient_emails = recipient_emails
        self.enabled = enabled
        self._consecutive_failures = 0
        self._disabled_until: float = 0.0
        self._max_consecutive_failures = 5
        self._backoff_seconds = 600
        self._failures_lock = threading.Lock()

    def _dispatch_async(self, subject: str, body: str) -> None:
        def _runner():
            try:
                self._send_email(subject, body)
            except Exception as e:
                _log_exc("GMAIL", f"Background email send raised unexpectedly: {e}")

        t = threading.Thread(target=_runner, daemon=True, name="GmailSendAsync")
        t.start()

    def _send_email(self, subject: str, body: str) -> bool:
        if not self.enabled:
            return False

        now = time.time()
        with self._failures_lock:
            disabled_until = self._disabled_until
        if disabled_until and now < disabled_until:
            _log("warning", "GMAIL",
                 f"Skipping send (in backoff after repeated failures) - "
                 f"will retry automatically in {int(disabled_until - now)}s")
            return False

        try:
            msg = MIMEMultipart()
            msg["From"] = self.sender_email
            msg["To"] = ", ".join(self.recipient_emails)
            msg["Subject"] = subject
            msg.attach(MIMEText(body, "plain", "utf-8"))
            context = ssl.create_default_context()
            with smtplib.SMTP_SSL("smtp.gmail.com", 465, context=context, timeout=20) as server:
                server.login(self.sender_email, self.gmail_app_password)
                server.send_message(msg)
            _log("info", "GMAIL", f"Email sent: {subject}")
            with self._failures_lock:
                self._consecutive_failures = 0
                self._disabled_until = 0.0
            return True
        except Exception as e:
            with self._failures_lock:
                self._consecutive_failures += 1
                failures = self._consecutive_failures
                if failures >= self._max_consecutive_failures:
                    self._disabled_until = now + self._backoff_seconds
            _log_exc("GMAIL", f"Failed to send email ({failures} consecutive failures): {e}")
            if failures >= self._max_consecutive_failures:
                _log("error", "GMAIL",
                     f"Too many consecutive Gmail failures - backing off for "
                     f"{self._backoff_seconds}s before trying again automatically.")
            return False

    def send_custom_alert(self, subject: str, body: str) -> bool:
        """Dispatch a custom-format alert through the same Gmail transport."""
        if not self.enabled:
            return False
        self._dispatch_async(subject, body)
        return True

    def send_signal(self, signal: dict) -> bool:
        if not self.enabled:
            return False
        direction = signal.get("direction", "UNKNOWN")
        symbol = signal.get("symbol", "UNKNOWN")
        strategy = signal.get("strategy", "UNKNOWN")
        timeframe = signal.get("timeframe", "UNKNOWN")
        entry = signal.get("entry", 0)
        stop_loss = signal.get("stop_loss", 0)
        take_profit = signal.get("take_profit", 0)
        rsi = signal.get("rsi", "N/A")
        mode = signal.get("mode", "PAPER")
        risk_usd = signal.get("risk_usd", 0)
        trading_capital = signal.get("trading_capital", 0)
        signal_time = signal.get("time", datetime.now(timezone.utc).isoformat())
        no_rsi = signal.get("no_rsi", False)

        direction_text = "SHORT" if direction == "SHORT" else "LONG"
        direction_emoji = "\U0001F534" if direction == "SHORT" else "\U0001F7E2"

        risk_dist = abs(entry - stop_loss)
        reward_dist = abs(take_profit - entry)
        rr = (reward_dist / risk_dist) if risk_dist > 0 else 0
        rsi_str = "N/A (no RSI)" if no_rsi else (f"{rsi:.2f}" if isinstance(rsi, float) else str(rsi))
        risk_pct = (risk_usd / trading_capital * 100) if trading_capital > 0 else 0

        subject = f"[{mode}] {direction_emoji} {symbol} {direction_text} - {strategy}"

        body = f"""TRADING SIGNAL ALERT
-----------------------------
Time       : {signal_time}
Mode       : {mode}
Symbol     : {symbol}
Direction  : {direction_text}
Strategy   : {strategy}
Timeframe  : {timeframe}
RSI(14)    : {rsi_str}

ENTRY & EXIT LEVELS
-----------------------------
Entry      : {smart_fmt(entry)}
Stop Loss  : {smart_fmt(stop_loss)}
Take Profit: {smart_fmt(take_profit)}
Risk Dist  : {smart_fmt(risk_dist)}
Reward Dist: {smart_fmt(reward_dist)}
Risk:Reward: {rr:.2f}:1

RISK MANAGEMENT
-----------------------------
Risk $     : ${risk_usd:.2f}
Capital    : ${trading_capital:,.2f}
Risk %     : {risk_pct:.2f}%

STRATEGY NOTES
-----------------------------
Stop Loss  : Triggers on CANDLE CLOSE (plus exchange-side emergency SL)
Take Profit: Triggers on PRICE TOUCH
SuperTrend : Monitored post-entry"""

        if no_rsi:
            body += "\nRSI Filter : DISABLED"
        if signal.get("breakout_level") is not None:
            body += f"\nBreakout Lvl: {smart_fmt(signal['breakout_level'])}"
        if signal.get("level_strength") is not None:
            body += f"\nLevel Strength: {signal['level_strength']}x"
        if signal.get("reversal_candle_close") is not None:
            body += f"\nReversal Close: {smart_fmt(signal['reversal_candle_close'])}"
        if signal.get("confirmation_close") is not None:
            body += f"\nConfirm Close: {smart_fmt(signal['confirmation_close'])}"

        self._dispatch_async(subject, body)
        return True

    def send_supertrend_strong(self, symbol: str, direction: str, entry: float,
                                new_tp: float, st1: float, st2: float,
                                timeframe: str, mode: str) -> bool:
        if not self.enabled:
            return False
        if direction == "SHORT":
            trend_emoji = "\U0001F534"
            trend_desc = "BEARISH - Both SuperTrends turned RED"
        else:
            trend_emoji = "\U0001F7E2"
            trend_desc = "BULLISH - Both SuperTrends turned GREEN"

        subject = f"[{mode}] {trend_emoji} {symbol} SuperTrend Confirmed - {direction}"

        body = f"""SUPERTREND STRONG TREND CONFIRMATION
-----------------------------
Symbol     : {symbol}
Direction  : {direction}
Trend      : {trend_desc}
Timeframe  : {timeframe}
Mode       : {mode}

TRADE DETAILS
-----------------------------
Entry Price: {smart_fmt(entry)}
Exit Mode  : SuperTrend-based (no fixed TP; exchange emergency SL stays armed)

SUPERTREND VALUES
-----------------------------
ST(14,2)   : {smart_fmt(st1)}
ST(21,1)   : {smart_fmt(st2)}

EXIT STRATEGY
-----------------------------
Will exit when BOTH SuperTrends reverse direction:
- {'Flip to GREEN for exit' if direction == 'SHORT' else 'Flip to RED for exit'}"""

        self._dispatch_async(subject, body)
        return True

    def send_supertrend_exit(self, symbol: str, direction: str, entry: float,
                              exit_price: float, realized_pnl: float,
                              timeframe: str, mode: str) -> bool:
        if not self.enabled:
            return False
        is_profit = realized_pnl > 0
        emoji = "\u2705" if is_profit else "\u274C"
        pnl_text = f"+${realized_pnl:.2f}" if is_profit else f"-${abs(realized_pnl):.2f}"
        result_text = "PROFIT" if is_profit else "LOSS"

        if direction == "SHORT":
            flip_desc = "Both SuperTrends flipped GREEN - bearish trend ended"
        else:
            flip_desc = "Both SuperTrends flipped RED - bullish trend ended"

        subject = f"[ST-EXIT] {emoji} {symbol} {direction} - {pnl_text}"

        body = f"""SUPERTREND EXIT - TREND REVERSAL
-----------------------------
Symbol      : {symbol}
Direction   : {direction}
Timeframe   : {timeframe}
Mode        : {mode}

EXIT DETAILS
-----------------------------
Exit Reason : {flip_desc}
Entry       : {smart_fmt(entry)}
Exit Price  : {smart_fmt(exit_price)}

RESULT
-----------------------------
Realized PnL: {pnl_text}
Result      : {result_text}"""

        self._dispatch_async(subject, body)
        return True

    def send_trade_executed(self, trade: dict) -> bool:
        if not self.enabled:
            return False
        direction = trade.get("direction", "UNKNOWN")
        symbol = trade.get("symbol", "UNKNOWN")
        entry = trade.get("entry", 0)
        stop_loss = trade.get("stop_loss", 0)
        take_profit = trade.get("take_profit", 0)
        size = trade.get("size", 0)
        strategy = trade.get("strategy", "UNKNOWN")
        no_rsi = trade.get("no_rsi", False)

        direction_emoji = "\U0001F534" if direction == "SHORT" else "\U0001F7E2"
        subject = f"[EXECUTED] {direction_emoji} {symbol} {direction} - {size} contracts"

        body = f"""TRADE EXECUTED SUCCESSFULLY
-----------------------------
Symbol     : {symbol}
Direction  : {direction}
Strategy   : {strategy}
Size       : {size} contracts

ENTRY & EXIT LEVELS
-----------------------------
Entry (fill): {smart_fmt(entry)}
Stop Loss  : {smart_fmt(stop_loss)}
Take Profit: {smart_fmt(take_profit)}
Exchange SL: {smart_fmt(trade.get('exchange_sl'))}

EXECUTION NOTES
-----------------------------
Stop Loss  : Triggers on CANDLE CLOSE (exchange emergency SL armed beyond it)
Take Profit: Triggers on PRICE TOUCH
SuperTrend : Monitoring post-entry"""

        if no_rsi:
            body += "\nRSI Filter : DISABLED"

        self._dispatch_async(subject, body)
        return True

    def send_trade_closed(self, trade: dict, close_reason: str, pnl_usd: float) -> bool:
        if not self.enabled:
            return False
        direction = trade.get("direction", "UNKNOWN")
        symbol = trade.get("symbol", "UNKNOWN")
        entry = trade.get("entry", 0)
        is_profit = pnl_usd > 0
        emoji = "\u2705" if is_profit else "\u274C"
        pnl_text = (f"+${pnl_usd:.2f}" if pnl_usd > 0 else
                    (f"-${abs(pnl_usd):.2f}" if pnl_usd < 0 else "$0.00 (flat / not tracked)"))
        result_label = "PROFIT" if pnl_usd > 0 else ("LOSS" if pnl_usd < 0 else "FLAT / NOT TRACKED")
        subject = f"[CLOSED] {emoji} {symbol} - {pnl_text} - {close_reason}"

        body = f"""TRADE CLOSED
-----------------------------
Symbol      : {symbol}
Direction   : {direction}
Close Reason: {close_reason}

TRADE DETAILS
-----------------------------
Entry       : {smart_fmt(entry)}
Exit Price  : {smart_fmt(trade.get('exit_price') or entry)}
Exit Source : {'ESTIMATED (not an exchange fill)' if trade.get('exit_estimated') else 'exchange fill'}

RESULT
-----------------------------
Realized PnL: {pnl_text}
Result      : {result_label}"""

        self._dispatch_async(subject, body)
        return True

    def send_daily_loss_warning(self, daily_loss_usd: float, daily_limit_usd: float) -> bool:
        if not self.enabled:
            return False
        percent = (daily_loss_usd / daily_limit_usd) * 100 if daily_limit_usd > 0 else 0
        subject = f"WARNING DAILY LOSS WARNING - {percent:.1f}% of limit"

        body = f"""DAILY LOSS LIMIT WARNING
-----------------------------
Current Loss : ${daily_loss_usd:.2f}
Daily Limit  : ${daily_limit_usd:.2f}
Percentage   : {percent:.1f}%
Status       : {'NEAR LIMIT - Caution!' if percent >= 80 else 'Monitoring'}"""

        self._dispatch_async(subject, body)
        return True

    def send_daily_limit_hit(self, daily_loss_usd: float, daily_limit_usd: float) -> bool:
        if not self.enabled:
            return False
        subject = "DAILY LOSS LIMIT HIT - TRADING STOPPED"

        body = f"""DAILY LOSS LIMIT REACHED - TRADING HALTED
-----------------------------
Current Loss : ${daily_loss_usd:.2f}
Daily Limit  : ${daily_limit_usd:.2f}
Status       : TRADING HALTED UNTIL TOMORROW (UTC)
Action       : No new trades will be placed"""

        self._dispatch_async(subject, body)
        return True

    def send_startup_report(self, config: dict, symbols: List[str],
                            sr_levels: Optional[Dict[str, Dict[str, List[dict]]]] = None) -> bool:
        if not self.enabled:
            return False
        mode = "LIVE TRADING" if not config.get("paper_mode") else "PAPER MODE"
        subject = f"TRADING BOT STARTED - {mode}"

        symbols_list = "\n".join([f"  - {sym}" for sym in symbols[:10]])
        if len(symbols) > 10:
            symbols_list += f"\n  - ... and {len(symbols) - 10} more"

        body = f"""TRADING BOT STARTED - {mode}
-----------------------------
Timeframe      : {config.get('timeframe', '1h')}
Leverage       : {config.get('leverage', 5)}x
Risk/Trade     : {config.get('risk_pct', 2)}%
Max Trades     : {config.get('max_concurrent_trades', 2)}
Daily Loss Cap : {config.get('daily_loss_limit_pct', 0.05) * 100:.0f}%
Capital        : ${config.get('trading_capital', 0):,.2f}

TRADE DIRECTIONS
-----------------------------
SHORT TRADES   : {'ENABLED' if config.get('enable_short', True) else 'DISABLED'}
LONG TRADES    : {'ENABLED' if config.get('enable_long', True) else 'DISABLED'}

MONITORED SYMBOLS ({len(symbols)})
-----------------------------
{symbols_list}"""

        if sr_levels:
            body += "\n\nFINAL FILTERED SUPPORT/RESISTANCE LEVELS"
            body += "\n============================="
            for sym in symbols:
                levels = sr_levels.get(sym)
                if not levels:
                    continue
                supports = sorted(levels.get("supports", []), key=lambda x: x["price"])
                resistances = sorted(levels.get("resistances", []), key=lambda x: x["price"])

                body += f"\n\n[{sym}]"
                body += "\n  Supports:"
                if supports:
                    for lv in supports:
                        stars = "*" * lv.get("strength", 1)
                        body += (f"\n    {smart_fmt(lv['price']):>18}  {stars:<5}  "
                                 f"Touches: {lv.get('touches', 0):>3}  Age: {lv.get('age', 0):>3}")
                else:
                    body += "\n    (none)"

                body += "\n  Resistances:"
                if resistances:
                    for lv in resistances:
                        stars = "*" * lv.get("strength", 1)
                        body += (f"\n    {smart_fmt(lv['price']):>18}  {stars:<5}  "
                                 f"Touches: {lv.get('touches', 0):>3}  Age: {lv.get('age', 0):>3}")
                else:
                    body += "\n    (none)"

        market = config.get("startup_market_data", {}) or {}
        fed = market.get("fed")
        if fed:
            body += "\n\nFEDERAL RESERVE POLICY RATE\n-----------------------------"
            body += (f"\nStatement date : {fed.get('statement_date', 'N/A')}"
                     f"\nTarget range   : {fed.get('target_lower', 0):.2f}% - {fed.get('target_upper', 0):.2f}%"
                     f"\nDecision       : {fed.get('direction', 'N/A')}"
                     f"\nOfficial text  : {fed.get('decision_sentence', 'N/A')}"
                     f"\nSource         : {fed.get('statement_url', 'N/A')}")
        elif market.get("fed_error"):
            body += f"\n\nFEDERAL RESERVE POLICY RATE\n-----------------------------\nUnavailable at startup: {market['fed_error']}"

        tech = market.get("tech")
        if tech:
            signal = tech.get("signal") or {}
            body += "\n\nUS TECH SYNTHETIC INDEX\n-----------------------------"
            body += (f"\nCompleted candle : {tech.get('date', 'N/A')}"
                     f"\nSynthetic close  : {tech.get('index_close', 0):.4f}"
                     f"\nOHLC             : {tech.get('index_open', 0):.4f} / {tech.get('index_high', 0):.4f} / "
                     f"{tech.get('index_low', 0):.4f} / {tech.get('index_close', 0):.4f}"
                     f"\nCandle range     : {tech.get('index_range', 0):.4f}"
                     f"\nIndex condition  : {signal.get('direction') or 'NO LONG/SHORT TRIGGER'}"
                     f"\nBaseline         : previous {tech.get('lookback', 100)} completed candles")
            body += "\n\nSTOCK WEIGHTS AND INDEX CONTRIBUTION"
            for item in tech.get("components", []):
                body += (f"\n  {item['symbol']}: close={item['close']:.4f} | weight={item['weight_percent']:.2f}%"
                         f" | daily={item['daily_return_percent']:+.2f}%"
                         f" | index contribution={item['index_contribution_percent']:+.3f}%")
        elif market.get("tech_error"):
            body += f"\n\nUS TECH SYNTHETIC INDEX\n-----------------------------\nUnavailable at startup: {market['tech_error']}"

        body += "\n\nStartup digest only. Subsequent alerts are sent only for new events/candles."
        self._dispatch_async(subject, body)
        return True

    def send_health_alert(self, issue_key: str, message: str, resolved: bool = False) -> bool:
        if not self.enabled:
            return False

        if resolved:
            subject = f"[BOT HEALTH] RESOLVED - {issue_key}"
            body = f"""BOT HEALTH - ISSUE RESOLVED
-----------------------------
Issue    : {issue_key}
Time     : {datetime.now(timezone.utc).isoformat()}
Details  : {message}

The bot has recovered from this condition and appears to be operating normally again."""
        else:
            subject = f"[BOT HEALTH] WARNING - {issue_key}"
            body = f"""BOT HEALTH WARNING - POSSIBLE SILENT FAILURE
-----------------------------
Issue    : {issue_key}
Time     : {datetime.now(timezone.utc).isoformat()}
Details  : {message}

This means the bot may be running without actually evaluating or executing
trades, even though no crash has occurred. Check the bot logs and dashboard
as soon as possible.

You will get a RESOLVED email automatically once this condition clears.
This alert will not repeat for the same ongoing issue for at least
{HEALTH_ALERT_COOLDOWN // 60} minutes."""

        self._dispatch_async(subject, body)
        return True

    def send_capital_update(self, old_balance: float, new_balance: float,
                             reason: str = "TRADE_CLOSED") -> bool:
        if not self.enabled:
            return False

        difference = new_balance - old_balance
        if difference > 0:
            direction_text = "INCREASED"
            direction_emoji = "\U0001F4C8"
            diff_str = f"+${difference:,.2f}"
            result_label = "PROFIT"
        elif difference < 0:
            direction_text = "DECREASED"
            direction_emoji = "\U0001F4C9"
            diff_str = f"-${abs(difference):,.2f}"
            result_label = "LOSS"
        else:
            direction_text = "UNCHANGED"
            direction_emoji = "\u27A1"
            diff_str = "$0.00"
            result_label = "NO CHANGE"

        subject = f"[TRADE P&L] {direction_emoji} Balance {direction_text} - {diff_str}"

        body = f"""TRADE P&L - CAPITAL UPDATE
-----------------------------
Time          : {datetime.now(timezone.utc).isoformat()}
Reason        : {reason}

BALANCE CHANGE
-----------------------------
OLD Capital   : ${old_balance:,.2f}
NEW Capital   : ${new_balance:,.2f}
DIFFERENCE    : {diff_str}

RESULT
-----------------------------
Classification: {result_label}

STATUS
-----------------------------
Balance       : {direction_text}
Note          : trading_capital has been updated. When no other trade is open it
                is re-synced to the Delta wallet balance; while other trades are
                open it is adjusted by this trade's fill-based P&L only."""

        self._dispatch_async(subject, body)
        return True


# ================================================================
#  5.  WEBSOCKET MANAGER
# ================================================================

class WSState(Enum):
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    STOPPED = "stopped"


@dataclass
class WSConfig:
    url: str = "wss://socket.india.delta.exchange"
    ping_interval: int = 20
    ping_timeout: int = 10
    max_reconnect_attempts: int = 10
    reconnect_base_delay: int = 5
    reconnect_max_delay: int = 30
    reconnect_backoff_multiplier: int = 2


UNHANDLED_WS_MSG_LOG_INTERVAL = 60


class DeltaWebSocket:
    def __init__(self, config: Optional[WSConfig] = None):
        self.config = config or WSConfig()
        self._state = WSState.DISCONNECTED
        self._ws: Optional[websocket.WebSocketApp] = None
        self._thread: Optional[threading.Thread] = None
        self._thread_lock = threading.Lock()
        self._subscriptions: Dict[str, List[str]] = {}
        self._subscription_lock = threading.Lock()
        self._reconnect_attempts = 0
        self._reconnect_delay = self.config.reconnect_base_delay
        self._should_stop = threading.Event()
        self._on_candle_callback: Optional[callable] = None
        self._on_connected_callback: Optional[callable] = None
        self._on_disconnected_callback: Optional[callable] = None
        self._on_error_callback: Optional[callable] = None
        self._on_reconnect_callback: Optional[callable] = None
        self._on_subscribed_callback: Optional[callable] = None

        self._unhandled_type_counts: Dict[str, int] = {}
        self._unhandled_type_last_log: Dict[str, float] = {}
        self._first_message_logged = False
        self._ever_connected = False
        self._long_outage_notified = False

    def set_candle_callback(self, cb: callable) -> None:
        self._on_candle_callback = cb

    def set_connected_callback(self, cb: callable) -> None:
        self._on_connected_callback = cb

    def set_disconnected_callback(self, cb: callable) -> None:
        self._on_disconnected_callback = cb

    def set_error_callback(self, cb: callable) -> None:
        self._on_error_callback = cb

    def set_reconnect_callback(self, cb: callable) -> None:
        self._on_reconnect_callback = cb

    def set_subscribed_callback(self, cb: callable) -> None:
        self._on_subscribed_callback = cb

    def subscribe(self, timeframe: str, symbols: List[str]) -> None:
        channel = self._get_channel_name(timeframe)
        with self._subscription_lock:
            self._subscriptions[channel] = list(set(symbols))
        _log("info", "WS", f"Subscription queued: channel={channel}, symbols={symbols}")
        if self._state == WSState.CONNECTED and self._ws:
            self._send_subscription(channel, symbols)

    def unsubscribe(self, timeframe: str) -> None:
        channel = self._get_channel_name(timeframe)
        with self._subscription_lock:
            self._subscriptions.pop(channel, None)

    def start(self) -> None:
        if self._state == WSState.STOPPED:
            _log("error", "WS", "Cannot restart stopped WebSocket. Create new instance.")
            return
        with self._thread_lock:
            if self._thread and self._thread.is_alive():
                return
            self._should_stop.clear()
            self._state = WSState.CONNECTING
            self._thread = threading.Thread(
                target=self._run_forever, daemon=True, name="DeltaWebSocket"
            )
            self._thread.start()

    def stop(self) -> None:
        self._should_stop.set()
        self._state = WSState.STOPPED
        if self._ws:
            try:
                self._ws.close()
            except Exception:
                pass
        with self._thread_lock:
            if self._thread and self._thread.is_alive():
                self._thread.join(timeout=5.0)

    def is_connected(self) -> bool:
        return self._state == WSState.CONNECTED

    def get_state(self) -> str:
        return self._state.value

    def is_thread_running(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    def _get_channel_name(self, timeframe: str) -> str:
        return {
            "1m": "candlestick_1m", "5m": "candlestick_5m",
            "15m": "candlestick_15m", "1h": "candlestick_1h",
        }.get(timeframe, f"candlestick_{timeframe}")

    def _run_forever(self) -> None:
        # Never gives up. Every closed/failed connection goes through _reconnect(),
        # which ALWAYS sleeps (capped exponential backoff) before the next attempt.
        while not self._should_stop.is_set():
            try:
                self._connect()
            except Exception as e:
                _log_exc("WS", f"Unexpected error in WS loop: {e}")
            if self._should_stop.is_set() or self._state == WSState.STOPPED:
                break
            self._reconnect()

    def _connect(self) -> None:
        self._state = WSState.CONNECTING
        self._first_message_logged = False
        _log("info", "WS", f"Connecting to {self.config.url} ...")
        self._ws = websocket.WebSocketApp(
            self.config.url,
            on_open=self._on_open, on_message=self._on_message,
            on_error=self._on_error, on_close=self._on_close,
        )
        self._ws.run_forever(
            ping_interval=self.config.ping_interval,
            ping_timeout=self.config.ping_timeout,
            reconnect=0,
        )

    def _reconnect(self) -> None:
        self._reconnect_attempts += 1
        self._state = WSState.RECONNECTING
        if (self._reconnect_attempts > self.config.max_reconnect_attempts
                and not self._long_outage_notified):
            self._long_outage_notified = True
            _log("error", "WS",
                 f"{self.config.max_reconnect_attempts} reconnect attempts failed - live candle "
                 f"feed is DOWN. Will KEEP retrying every {self.config.reconnect_max_delay}s "
                 f"until the connection returns.")
            if self._on_disconnected_callback:
                try:
                    self._on_disconnected_callback()
                except Exception as e:
                    _log_exc("WS", f"Disconnected callback error: {e}")
        _log("warning", "WS",
             f"Reconnecting in {self._reconnect_delay}s (attempt {self._reconnect_attempts})")
        for _ in range(self._reconnect_delay):
            if self._should_stop.is_set():
                return
            time.sleep(1)
        self._reconnect_delay = min(
            self._reconnect_delay * self.config.reconnect_backoff_multiplier,
            self.config.reconnect_max_delay,
        )

    def _on_open(self, ws) -> None:
        self._state = WSState.CONNECTED
        is_reconnect = self._ever_connected
        self._ever_connected = True
        self._reconnect_attempts = 0
        self._reconnect_delay = self.config.reconnect_base_delay
        self._long_outage_notified = False
        _log("info", "WS", f"CONNECTED to {self.config.url}")
        with self._subscription_lock:
            for channel, symbols in self._subscriptions.items():
                if symbols:
                    self._send_subscription(channel, symbols)
        if self._on_connected_callback:
            try:
                self._on_connected_callback()
            except Exception as e:
                _log_exc("WS", f"Connected callback error: {e}")
        # Backfill runs AFTER the socket is back (and in its own thread so the
        # WS receive loop is never blocked by slow REST calls).
        if is_reconnect and self._on_reconnect_callback:
            threading.Thread(
                target=self._run_reconnect_callback, daemon=True, name="WSReconnectBackfill"
            ).start()

    def _run_reconnect_callback(self) -> None:
        try:
            if self._on_reconnect_callback:
                self._on_reconnect_callback()
        except Exception as e:
            _log_exc("WS", f"Reconnect callback error: {e}")

    def _send_subscription(self, channel: str, symbols: List[str]) -> None:
        if not self._ws:
            _log("error", "WS", f"Cannot send subscription for channel={channel}, symbols={symbols} - no active connection")
            return
        msg = {"type": "subscribe", "payload": {"channels": [{"name": channel, "symbols": symbols}]}}
        try:
            self._ws.send(json.dumps(msg))
            _log("info", "WS", f"Subscription SENT: channel={channel}, symbols={symbols}, raw={json.dumps(msg)}")
        except Exception as e:
            _log_exc("WS", f"Failed to send subscription for channel={channel}, symbols={symbols}: {e}")

    def _on_message(self, ws, message: str) -> None:
        try:
            data = json.loads(message)
        except Exception as e:
            _log_exc("WS", f"Failed to parse WS message as JSON (ignored, feed continues). "
                            f"Raw (truncated to 200 chars): {str(message)[:200]!r}: {e}")
            return

        if not self._first_message_logged:
            self._first_message_logged = True
            _log("info", "WS", f"First message received after connect "
                                f"(type={data.get('type', '?')!r}) - feed is live")

        try:
            msg_type = str(data.get("type", ""))

            if msg_type in ("subscriptions", "success"):
                _log("info", "WS", f"Subscription CONFIRMED by server: {data}")
                if self._on_subscribed_callback:
                    try:
                        self._on_subscribed_callback()
                    except Exception as e:
                        _log_exc("WS", f"Subscribed callback error: {e}")
                return

            if msg_type == "error":
                _log("error", "WS", f"Server returned an ERROR message in response to our request: {data}")
                return

            if msg_type == "subscribe":
                _log("debug", "WS", f"Echo of subscribe request received: {data}")
                return

            candle_data = self._parse_candle_message(data)
            if candle_data is not None:
                symbol = candle_data.get("symbol")
                candle = candle_data.get("candle")
                if symbol and candle:
                    try:
                        self._on_candle_callback(symbol, candle) if self._on_candle_callback else None
                    except Exception as e:
                        _log_exc("WS", f"Candle callback error for {symbol}: {e}")
                return

            if "candlestick" in msg_type.lower():
                _log("error", "WS", f"Candlestick-type message received but could NOT be parsed - raw: {data}")
                return

            self._log_unhandled_type(msg_type, data)

        except Exception as e:
            _log_exc("WS", f"Unexpected error handling WS message (ignored, feed continues): {e}")

    def _log_unhandled_type(self, msg_type: str, data: dict) -> None:
        now = time.time()
        count = self._unhandled_type_counts.get(msg_type, 0) + 1
        self._unhandled_type_counts[msg_type] = count
        last_logged = self._unhandled_type_last_log.get(msg_type, 0.0)
        if count == 1 or (now - last_logged) >= UNHANDLED_WS_MSG_LOG_INTERVAL:
            _log("warning", "WS",
                 f"Unhandled WS message type {msg_type!r} (seen {count}x since connect) - "
                 f"raw sample: {data}")
            self._unhandled_type_last_log[msg_type] = now

    def _parse_candle_message(self, data: dict) -> Optional[dict]:
        msg_type = str(data.get("type", ""))
        if "candlestick" not in msg_type.lower():
            return None

        payload = data
        if isinstance(data.get("data"), dict):
            payload = data["data"]
        elif isinstance(data.get("payload"), dict):
            payload = data["payload"]

        ws_symbol = (
            payload.get("symbol") or data.get("symbol")
            or payload.get("s") or data.get("s") or ""
        )
        if not ws_symbol:
            _log("warning", "WS", f"Candlestick message missing a symbol field - raw: {data}")
            return None

        trading_symbol = ws_symbol if ws_symbol.endswith("_PERP") else ws_symbol + "_PERP"
        candle = self._normalize_candle_flat(payload)
        if candle is None:
            _log("warning", "WS", f"Candlestick message for {ws_symbol} failed OHLCV normalization - raw: {data}")
            return None
        return {"symbol": trading_symbol, "candle": candle}

    def _normalize_candle_flat(self, data: dict) -> Optional[dict]:
        try:
            ts_raw = data.get("candle_start_time")
            if ts_raw is None:
                for key in ("time", "start", "t", "timestamp"):
                    v = data.get(key)
                    if v is not None:
                        ts_raw = v
                        break
            ts = normalize_timestamp_to_seconds(ts_raw)
            if ts is None:
                return None

            o = data.get("open", data.get("o"))
            h = data.get("high", data.get("h"))
            l = data.get("low", data.get("l"))
            c = data.get("close", data.get("c"))
            v = data.get("volume", data.get("v", 0))

            if o is None or h is None or l is None or c is None:
                return None

            return {
                "time": ts,
                "open": float(o),
                "high": float(h),
                "low": float(l),
                "close": float(c),
                "volume": float(v or 0),
            }
        except (TypeError, ValueError):
            return None

    def _on_error(self, ws, error) -> None:
        error_msg = str(error)
        if "10054" not in error_msg and "Connection reset" not in error_msg:
            _log("error", "WS", f"Error: {error_msg}")
        else:
            _log("warning", "WS", f"Connection reset (benign, will reconnect): {error_msg}")

    def _on_close(self, ws, close_status_code, close_msg) -> None:
        self._state = WSState.DISCONNECTED
        _log("warning", "WS",
             f"CLOSED (code={close_status_code}, msg={close_msg!r}) - "
             f"will attempt automatic reconnect")


# ================================================================
#  6.  SYMBOL HANDLING
# ================================================================

def to_trading_symbol(symbol: str) -> str:
    s = symbol.upper().strip()
    if s.endswith("_PERP"):
        s = s[:-5]
    if s.endswith("USDT"):
        s = s[:-4] + "USD"
    return s + "_PERP"


def to_ws_symbol(symbol: str) -> str:
    s = symbol.upper().strip()
    if s.endswith("_PERP"):
        s = s[:-5]
    if s.endswith("USDT"):
        s = s[:-4] + "USD"
    return s


def to_candle_symbol(symbol: str) -> str:
    s = symbol.upper().strip()
    if s.endswith("_PERP"):
        s = s[:-5]
    if s.endswith("USDT"):
        s = s[:-4] + "USD"
    return s


# ================================================================
#  7.  CONSTANTS
# ================================================================
REST_BASE_INDIA = "https://api.india.delta.exchange"
REST_BASE_GLOBAL = "https://api.delta.exchange"

CANDLE_LIMIT = 500          # S/R analyses up to 500 closed candles
MAX_RETRIES = 3
RETRY_DELAYS = [5, 10, 15]
TIMEOUT = 30
CANDLE_SAFETY_SHIFT = 1

RSI_PERIOD = 14
RSI_OVERBOUGHT = 65.0
RSI_OVERSOLD = 35.0
RSI_MIN_CANDLES = RSI_PERIOD + 1

FILL_POLL_INTERVAL = 0.5
FILL_POLL_TIMEOUT = 15

TP_RR_RATIO = 2.0
TP_MAX_PCT = 0.05
DAILY_LOSS_LIMIT_PCT = 0.05

VOL_EXP_LOOKBACK = 21
VOL_EXP_TOLERANCE = 0.002   # CHANGED: 0.30% -> 0.20%

SR_LOOKBACK = 100
SR_SWING_SENSITIVITY = 5
SR_MIN_SCORE = 35.0         # minimum reaction-strength score for a level
SR_MAX_LEVEL_AGE = 100
SR_MIN_STRENGTH = 1
SR_PRICE_TOUCH_THRESHOLD = 0.002

# NEW: near-price exclusion zone (+/-1.5% around the current market price).
# Used only by SRLevelManager.get_levels_outside_near_price_zone().
SR_NEAR_PRICE_LOWER_MULT = 0.985
SR_NEAR_PRICE_UPPER_MULT = 1.015

# Retest proximity as a fraction of the marked S/R level (0.002 = 0.20%).
FALSE_BREAKOUT_PROXIMITY_PCT = 0.002
FALSE_BREAKOUT_LEVEL_MAX_AGE_CANDLES = SR_MAX_LEVEL_AGE


ST1_LENGTH = 14
ST1_FACTOR = 2.0
ST2_LENGTH = 21
ST2_FACTOR = 1.0

POST_EXIT_COOLDOWN_CANDLES = 2

TIMEFRAME_MAP: Dict[str, Dict] = {
    "1m": {"resolution": "1m", "api_resolution": "1m", "ws_channel": "candlestick_1m", "secs": 60},
    "5m": {"resolution": "5m", "api_resolution": "5m", "ws_channel": "candlestick_5m", "secs": 300},
    "15m": {"resolution": "15m", "api_resolution": "15m", "ws_channel": "candlestick_15m", "secs": 900},
    "1h": {"resolution": "1h", "api_resolution": "1h", "ws_channel": "candlestick_1h", "secs": 3600},
}

WATCHDOG_CHECK_INTERVAL = 300
STALE_CANDLE_MULTIPLIER = 3
EVAL_STALL_MULTIPLIER = 2
HEALTH_ALERT_COOLDOWN = 3600
WS_UPDATE_STALE_SECONDS = 180
CANDLE_CLOSE_GRACE_SECONDS = 90
SYMBOL_ERROR_RESET_THRESHOLD = 3
STALE_RECOVERY_COOLDOWN = 300
WS_DOWN_REBUILD_SECONDS = 300   # WS down this long -> watchdog rebuilds the socket
RECOVERY_SETTLE_SECONDS = 3
STARTUP_WS_CONNECT_TIMEOUT = 30
STARTUP_SUBSCRIBE_CONFIRM_TIMEOUT = 20
STARTUP_LIVE_DATA_TIMEOUT = 60

# ---------------- NEW in v15.0 (hardening) ----------------
CLIENT_ID_PREFIX = "dbot"
# Exchange-side emergency stop sits this many *stop distances* beyond the strategy
# stop. The strategy's own candle-close stop still fires first in normal conditions;
# the exchange stop only catches a dead bot / dropped feed / failed close.
EMERGENCY_SL_EXTRA_STOP_MULT = 0.5
# Reject a trade if the capped take-profit leaves reward < stop_distance * this value.
MIN_ACCEPTABLE_RR = 1.0
ORPHAN_SL_ATR_MULT = 2.0        # SL for a recovered/untracked position = entry -/+ 2*ATR(14)
STATE_FILE = "bot_state.json"
RECONCILE_INTERVAL = 30         # seconds between exchange-vs-local reconciliations
CLOSE_RETRY_BASE_DELAY = 10
CLOSE_RETRY_MAX_DELAY = 300
CLOSE_ALERT_AFTER_ATTEMPTS = 3
ORDER_VERIFY_ATTEMPTS = 4
ORDER_VERIFY_DELAY = 1.5
PROTECTION_MAX_ATTEMPTS = 3
FLAT_CONFIRM_STRIKES = 2        # consecutive "exchange is flat" observations before finalising
FLAT_MIN_TRADE_AGE = 15         # seconds a trade must exist before "flat" is believed
REST_VERIFY_CLOSED_CANDLES = True
REST_CANDLE_VERIFY_ATTEMPTS = 3
CRITICAL_ALERT_COOLDOWN = 900


# ================================================================
#  8.  CONNECTION WARM-UP
# ================================================================

def warm_up_connection() -> None:
    try:
        resp = requests.get(REST_BASE_INDIA, timeout=5)
        _log("info", "WARM-UP", f"Warmed up (status={resp.status_code})")
    except Exception as exc:
        _log("warning", "WARM-UP", f"Warm-up failed (non-critical): {exc}")


# ================================================================
#  9.  API REQUEST HANDLER
# ================================================================

class APIRequestHandler:
    def __init__(self, api_key: str = "", api_secret: str = ""):
        self.api_key = api_key
        self.api_secret = api_secret
        self.session = requests.Session()
        self.session.headers.update({
            "Content-Type": "application/json",
            "User-Agent": "python-DeltaBot/15.0",
            "Accept": "application/json",
            "Connection": "keep-alive",
        })
        self.session.mount("https://", requests.adapters.HTTPAdapter(
            pool_connections=20, pool_maxsize=40, max_retries=0, pool_block=False
        ))

    def _get_base_url(self, endpoint_type: str) -> str:
        return REST_BASE_INDIA

    def _sign_request(self, method: str, path: str,
                       params: dict = None, body: dict = None) -> dict:
        if not self.api_key or not self.api_secret:
            raise ValueError("API key/secret missing")
        timestamp = str(int(time.time()))
        query_string = ""
        if params:
            sorted_params = sorted(params.items())
            query_string = "?" + urlencode(sorted_params)
        body_string = ""
        if body and method.upper() != "GET":
            body_string = json.dumps(body)
        message = method.upper() + timestamp + path + query_string + body_string
        signature = hmac.new(
            self.api_secret.encode("utf-8"),
            message.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return {"api-key": self.api_key, "timestamp": timestamp, "signature": signature}

    def request(self, method: str, endpoint: str, endpoint_type: str = "public",
                params: dict = None, body: dict = None,
                retry_count: int = 0, retry_network: bool = True,
                return_errors: bool = False) -> Optional[Dict]:
        """retry_network=False: a timeout/connection error is NOT retried (the request may
        already have been executed) and is reported as {"unknown_outcome": True}.
        return_errors=True: HTTP errors are returned as a dict with an "error" key instead of
        None so callers can tell a rejection from an unknown outcome."""
        base_url = self._get_base_url(endpoint_type)
        url = base_url + endpoint
        headers = {}
        try:
            if endpoint_type == "private":
                headers = self._sign_request(method, endpoint, params, body)
        except ValueError as e:
            _log("error", "API-REQ", f"Cannot sign request: {e}")
            return {"error": "no_credentials"} if return_errors else None
        if body and method.upper() != "GET":
            headers["Content-Type"] = "application/json"
        try:
            if method == "GET":
                response = self.session.get(url, headers=headers, params=params, timeout=TIMEOUT)
            elif method == "POST":
                response = self.session.post(url, headers=headers, json=body, timeout=TIMEOUT)
            elif method == "PUT":
                response = self.session.put(url, headers=headers, json=body, timeout=TIMEOUT)
            elif method == "DELETE":
                response = self.session.delete(url, headers=headers, json=body, timeout=TIMEOUT)
            else:
                raise ValueError(f"Unsupported method: {method}")
            try:
                response_data = response.json()
            except Exception:
                response_data = {"error": response.text}
            if response.status_code == 401:
                _log("error", "AUTH", f"Authentication failed (401). Response: {response_data}")
                return ({"error": "auth_failed", "http_status": 401, "body": response_data}
                        if return_errors else None)
            response.raise_for_status()
            return response_data
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            if not retry_network:
                _log("error", "API-REQ",
                     f"{method} {endpoint} network error ({exc}); NOT retried - outcome UNKNOWN, "
                     f"caller must verify with the exchange.")
                return {"error": "network_unknown", "unknown_outcome": True, "detail": str(exc)}
            if retry_count < MAX_RETRIES - 1:
                _log("warning", "API-REQ",
                     f"{method} {endpoint} network error ({exc}); retrying "
                     f"({retry_count + 1}/{MAX_RETRIES - 1})...")
                time.sleep(RETRY_DELAYS[retry_count])
                return self.request(method, endpoint, endpoint_type, params, body,
                                    retry_count + 1, retry_network, return_errors)
            _log("error", "API-REQ", f"{method} {endpoint} failed after {MAX_RETRIES} attempts: {exc}")
            return None
        except requests.exceptions.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else 0
            if status == 429 and retry_count < MAX_RETRIES - 1:
                _log("warning", "API-REQ", f"{method} {endpoint} rate-limited (429); retrying...")
                time.sleep(RETRY_DELAYS[retry_count])
                return self.request(method, endpoint, endpoint_type, params, body,
                                    retry_count + 1, retry_network, return_errors)
            _log("error", "API-REQ", f"{method} {endpoint} HTTP error {status}: {exc}")
            if return_errors:
                try:
                    err_body = exc.response.json()
                except Exception:
                    err_body = {}
                return {"error": "http_error", "http_status": status, "body": err_body,
                        "unknown_outcome": status >= 500}
            return None
        except Exception as exc:
            _log_exc("API-REQ", f"Unexpected error on {method} {endpoint}: {exc}")
            return {"error": "exception", "detail": str(exc)} if return_errors else None


# ================================================================
#  10. TIMEFRAME SAFETY
# ================================================================

class TimeframeSafe:
    def __init__(self, key: str):
        k = key.strip().lower()
        if k not in TIMEFRAME_MAP:
            raise ValueError(f"[TIMEFRAME] '{k}' not valid. Choose from: {list(TIMEFRAME_MAP)}")
        entry = TIMEFRAME_MAP[k]
        self._key = k
        self._resolution = entry["resolution"]
        self._api_resolution = entry["api_resolution"]
        self._ws_channel = entry["ws_channel"]
        self._secs = entry["secs"]

    @property
    def key(self) -> str:
        return self._key

    @property
    def resolution(self) -> str:
        return self._resolution

    @property
    def api_resolution(self) -> str:
        return self._api_resolution

    @property
    def ws_channel(self) -> str:
        return self._ws_channel

    @property
    def secs(self) -> int:
        return self._secs


# ================================================================
#  11. CANDLE VALIDATOR
# ================================================================

_CANDLE_FIELDS = ("time", "open", "high", "low", "close", "volume")


def validate_candle(candle: dict, symbol: str = "") -> bool:
    for f in _CANDLE_FIELDS:
        if f not in candle or candle[f] is None:
            return False
    for f in ("open", "high", "low", "close", "volume"):
        try:
            v = float(candle[f])
        except (TypeError, ValueError):
            return False
        if math.isnan(v) or math.isinf(v):
            return False
    if candle["time"] <= 0:
        return False
    if candle["high"] < candle["low"]:
        return False
    for f in ("open", "high", "low", "close"):
        if candle[f] <= 0:
            return False
    return True


# ================================================================
#  12. RSI CALCULATION
# ================================================================

def compute_rsi(closed_candles: List[dict], period: int = RSI_PERIOD) -> Optional[float]:
    if len(closed_candles) < period + 1:
        return None
    closes = [float(c["close"]) for c in closed_candles]
    changes = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    seed = changes[:period]
    avg_gain = sum(max(ch, 0.0) for ch in seed) / period
    avg_loss = sum(abs(min(ch, 0.0)) for ch in seed) / period
    for ch in changes[period:]:
        avg_gain = (avg_gain * (period - 1) + max(ch, 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + abs(min(ch, 0.0))) / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return round(rsi, 2)


def check_rsi_filter(closed_candles: List[dict], symbol: str = "",
                      period: int = RSI_PERIOD,
                      threshold: float = RSI_OVERBOUGHT) -> Tuple[bool, Optional[float]]:
    rsi = compute_rsi(closed_candles, period)
    if rsi is None:
        _log("warning", f"RSI [{symbol}]",
             f"Insufficient candles for RSI({period}): have {len(closed_candles)}, "
             f"need {period + 1} - BLOCKING")
        return False, None
    _log("info", f"RSI [{symbol}]", f"RSI({period}) = {rsi:.2f}  (threshold >= {threshold})")
    return (rsi >= threshold), rsi


# ================================================================
#  12b. SUPERTREND CALCULATION
# ================================================================

def compute_atr(candles: List[dict], period: int) -> List[float]:
    n = len(candles)
    if n < 2:
        return [0.0] * n

    trs = [0.0]
    for i in range(1, n):
        h = candles[i]["high"]
        l = candles[i]["low"]
        pc = candles[i - 1]["close"]
        tr = max(h - l, abs(h - pc), abs(l - pc))
        trs.append(tr)

    atrs = [0.0] * n
    if n < period + 1:
        return atrs

    seed = sum(trs[1: period + 1]) / period
    atrs[period] = seed
    alpha = 1.0 / period
    for i in range(period + 1, n):
        atrs[i] = atrs[i - 1] * (1 - alpha) + trs[i] * alpha

    return atrs


def compute_supertrend(candles: List[dict],
                        length: int, factor: float) -> List[Optional[bool]]:
    n = len(candles)
    atrs = compute_atr(candles, length)

    directions: List[Optional[bool]] = [None] * n
    upper_bands = [0.0] * n
    lower_bands = [0.0] * n

    start = length

    for i in range(start, n):
        hl2 = (candles[i]["high"] + candles[i]["low"]) / 2.0
        atr = atrs[i]

        raw_upper = hl2 + factor * atr
        raw_lower = hl2 - factor * atr

        if i == start:
            upper_bands[i] = raw_upper
            lower_bands[i] = raw_lower
            directions[i] = candles[i]["close"] >= hl2
        else:
            prev_upper = upper_bands[i - 1]
            prev_lower = lower_bands[i - 1]
            prev_close = candles[i - 1]["close"]

            lower_bands[i] = (
                raw_lower if raw_lower > prev_lower or prev_close < prev_lower
                else prev_lower
            )
            upper_bands[i] = (
                raw_upper if raw_upper < prev_upper or prev_close > prev_upper
                else prev_upper
            )

            prev_dir = directions[i - 1]
            close = candles[i]["close"]

            if prev_dir is False:
                directions[i] = close > upper_bands[i]
            elif prev_dir is True:
                directions[i] = close >= lower_bands[i]
            else:
                directions[i] = close >= hl2

    return directions


def get_supertrend_state(candles: List[dict],
                          length: int, factor: float) -> Optional[bool]:
    if len(candles) < length + 2:
        return None
    dirs = compute_supertrend(candles, length, factor)
    for d in reversed(dirs):
        if d is not None:
            return d
    return None


def both_supertrends_bullish(candles: List[dict]) -> bool:
    st1 = get_supertrend_state(candles, ST1_LENGTH, ST1_FACTOR)
    st2 = get_supertrend_state(candles, ST2_LENGTH, ST2_FACTOR)
    return st1 is True and st2 is True


def both_supertrends_bearish(candles: List[dict]) -> bool:
    st1 = get_supertrend_state(candles, ST1_LENGTH, ST1_FACTOR)
    st2 = get_supertrend_state(candles, ST2_LENGTH, ST2_FACTOR)
    return st1 is False and st2 is False


def get_supertrend_values(candles: List[dict]) -> Tuple[Optional[float], Optional[float]]:
    def _get_last_band(cndls, length, factor):
        n = len(cndls)
        atrs = compute_atr(cndls, length)
        if n < length + 1:
            return None
        upper_bands = [0.0] * n
        lower_bands = [0.0] * n
        dirs: List[Optional[bool]] = [None] * n
        start = length
        for i in range(start, n):
            hl2 = (cndls[i]["high"] + cndls[i]["low"]) / 2.0
            atr = atrs[i]
            raw_upper = hl2 + factor * atr
            raw_lower = hl2 - factor * atr
            if i == start:
                upper_bands[i] = raw_upper
                lower_bands[i] = raw_lower
                dirs[i] = cndls[i]["close"] >= hl2
            else:
                prev_upper = upper_bands[i - 1]
                prev_lower = lower_bands[i - 1]
                prev_close = cndls[i - 1]["close"]
                lower_bands[i] = (
                    raw_lower if raw_lower > prev_lower or prev_close < prev_lower
                    else prev_lower
                )
                upper_bands[i] = (
                    raw_upper if raw_upper < prev_upper or prev_close > prev_upper
                    else prev_upper
                )
                prev_dir = dirs[i - 1]
                close = cndls[i]["close"]
                if prev_dir is False:
                    dirs[i] = close > upper_bands[i]
                elif prev_dir is True:
                    dirs[i] = close >= lower_bands[i]
                else:
                    dirs[i] = close >= hl2
        if dirs[n - 1] is True:
            return lower_bands[n - 1]
        elif dirs[n - 1] is False:
            return upper_bands[n - 1]
        return None

    v1 = _get_last_band(candles, ST1_LENGTH, ST1_FACTOR)
    v2 = _get_last_band(candles, ST2_LENGTH, ST2_FACTOR)
    return v1, v2


# ================================================================
#  13. STRATEGY HELPERS
# ================================================================

def candle_body(c: dict) -> float:
    return abs(c["close"] - c["open"])


def upper_wick(c: dict) -> float:
    return c["high"] - max(c["open"], c["close"])


def lower_wick(c: dict) -> float:
    return min(c["open"], c["close"]) - c["low"]


def candle_range(c: dict) -> float:
    return c["high"] - c["low"]


def is_bullish(c: dict) -> bool:
    return c["close"] > c["open"]


def is_bearish(c: dict) -> bool:
    return c["close"] < c["open"]


# ================================================================
#  13a. SHORT STRATEGIES
# ================================================================

def check_short_signal_strategy_1(candles: List[dict]) -> Tuple[bool, Optional[dict], str]:
    if len(candles) < 4:
        return False, None, ""

    signal = candles[-2]
    bearish_c = candles[-3]
    bullish_c = candles[-4]

    if not is_bullish(bullish_c):
        return False, None, ""
    if not is_bearish(bearish_c):
        return False, None, ""
    if not is_bearish(signal):
        return False, None, ""
    if signal["close"] >= bullish_c["low"]:
        return False, None, ""

    sc = signal.copy()
    sc["pattern_high"] = max(bullish_c["high"], bearish_c["high"], signal["high"])

    _log("info", "STRATEGY_1_SHORT",
         f"Signal close {signal['close']} < bullish low {bullish_c['low']}")
    return True, sc, "STRATEGY_1_SHORT"


def check_short_signal_vol_expansion(candles: List[dict]) -> Tuple[bool, Optional[dict], str]:
    """
    Volume Expansion SHORT:
      - Requires one extra closed confirmation candle after the breakout candle.
      - candles[-3] = breakout candle, candles[-2] = confirmation candle (must close BELOW
        breakout candle low), candles[-1] = currently forming candle (never used).
      - SL anchored to the breakout candle's HIGH.
    """
    lookback = VOL_EXP_LOOKBACK
    # Need: 21 prior + breakout + confirmation + forming = 24 candles
    if len(candles) < lookback + 3:
        return False, None, ""

    confirm_candle = candles[-2]
    breakout_candle = candles[-3]
    prev_candles = candles[-(lookback + 3):-3]
    if len(prev_candles) < lookback:
        return False, None, ""

    if not is_bearish(breakout_candle):
        return False, None, ""

    lows = [c["low"] for c in prev_candles]
    repeated_low = None
    for low in lows:
        count = sum(1 for other in lows if abs(other - low) / low <= VOL_EXP_TOLERANCE)
        if count >= 2:
            if repeated_low is None or low < repeated_low:
                repeated_low = low

    if repeated_low is None:
        return False, None, ""

    if breakout_candle["close"] >= repeated_low:
        return False, None, ""

    max_vol_prev = max(c["volume"] for c in prev_candles)
    if breakout_candle["volume"] <= max_vol_prev:
        return False, None, ""

    # confirmation candle must close BELOW the breakout candle's LOW
    if confirm_candle["close"] >= breakout_candle["low"]:
        return False, None, ""

    signal_candle = confirm_candle.copy()
    signal_candle["pattern_high"] = breakout_candle["high"]
    signal_candle["breakout_level"] = repeated_low
    signal_candle["breakout_candle_low"] = breakout_candle["low"]
    signal_candle["confirmation_close"] = confirm_candle["close"]

    _log("info", "VOL_EXPANSION_SHORT",
         f"Repeated low level at {smart_fmt(repeated_low)} (within {VOL_EXP_TOLERANCE*100:.2f}% tolerance) | "
         f"Break close {smart_fmt(breakout_candle['close'])} < repeated low | "
         f"Volume: {breakout_candle['volume']:.2f} > max prev vol {max_vol_prev:.2f} | "
         f"Confirm close {smart_fmt(confirm_candle['close'])} < breakout low {smart_fmt(breakout_candle['low'])} -> CONFIRMED")
    return True, signal_candle, "VOL_EXPANSION_SHORT"


def check_short_signal_support_resistance_manager(candles: List[dict], sr_manager: 'SRLevelManager') -> Tuple[bool, Optional[dict], str]:
    """Support breakdown: break candle closes below support, confirmation candle
    closes lower still. Candidates include supports that the break candle itself
    just pushed across price (they are reclassified to resistance right after the
    break candle closes, so SRLevelManager remembers them for one candle)."""
    if len(candles) < 4:
        return False, None, ""

    confirm_candle = candles[-2]
    break_candle = candles[-3]

    candidates = sr_manager.get_breakout_candidates("SUPPORT", break_candle["time"])
    if not candidates:
        return False, None, ""

    candidates.sort(key=lambda x: x["price"], reverse=True)

    current_price = candles[-1]["close"]

    for level_dict in candidates:
        support = level_dict["price"]

        if abs(support - current_price) > current_price * 0.50:
            continue

        if break_candle["close"] >= support:
            continue

        if not is_bearish(confirm_candle):
            continue

        if confirm_candle["close"] >= break_candle["close"]:
            continue

        signal_candle = confirm_candle.copy()
        signal_candle["pattern_high"] = break_candle["high"]
        signal_candle["breakout_level"] = support
        signal_candle["level_strength"] = level_dict.get("strength", 1)
        signal_candle["level_touches"] = level_dict.get("touches", 0)
        signal_candle["break_candle_close"] = break_candle["close"]
        signal_candle["confirmation_close"] = confirm_candle["close"]

        stars = "*" * level_dict.get("strength", 1)

        _log("info", "SUPPORT_BREAKDOWN_SHORT",
             f"SHORT: Support {smart_fmt(support)} broken (break close {smart_fmt(break_candle['close'])}) "
             f"CONFIRMED by bearish candle close {smart_fmt(confirm_candle['close'])} < break close "
             f"(Strength: {stars}, {level_dict.get('touches', 0)} touches) -> TRADE IMMEDIATE")

        return True, signal_candle, "SUPPORT_BREAKDOWN_SHORT"

    return False, None, ""


def check_short_signal_resistance_false_breakout(candles: List[dict], sr_manager: 'SRLevelManager') -> Tuple[bool, Optional[dict], str]:
    # candles[-2] is the latest completed candle; candles[-1] is still forming.
    if len(candles) < 3:
        return False, None, ""

    false_breakout_candle = candles[-2]
    resistances, _ = sr_manager.get_levels_near_price(false_breakout_candle["high"], tolerance=0.02)
    if not resistances:
        return False, None, ""

    for level_dict in resistances:
        resistance = float(level_dict["price"])
        if false_breakout_candle["high"] <= resistance:
            continue
        if false_breakout_candle["close"] >= resistance:
            continue

        signal_candle = false_breakout_candle.copy()
        signal_candle["pattern_high"] = false_breakout_candle["high"]
        signal_candle["breakout_level"] = resistance
        signal_candle["level_strength"] = level_dict["strength"]
        signal_candle["level_touches"] = level_dict["touches"]
        signal_candle["reversal_candle_close"] = false_breakout_candle["close"]
        signal_candle["confirmation_close"] = false_breakout_candle["close"]
        signal_candle["false_breakout_high"] = false_breakout_candle["high"]

        _log("info", "RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT",
             f"SHORT setup marked at {smart_fmt(resistance)}: candle high "
             f"{smart_fmt(false_breakout_candle['high'])} > resistance and close "
             f"{smart_fmt(false_breakout_candle['close'])} < resistance; waiting for retest.")
        return True, signal_candle, "RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT"

    return False, None, ""


# ================================================================
#  13b. LONG STRATEGIES
# ================================================================

def check_long_signal_strategy_1(candles: List[dict]) -> Tuple[bool, Optional[dict], str]:
    if len(candles) < 4:
        return False, None, ""

    signal = candles[-2]
    bullish_c = candles[-3]
    bearish_c = candles[-4]

    if not is_bearish(bearish_c):
        return False, None, ""
    if not is_bullish(bullish_c):
        return False, None, ""
    if not is_bullish(signal):
        return False, None, ""
    if signal["close"] <= bearish_c["high"]:
        return False, None, ""

    sc = signal.copy()
    sc["pattern_low"] = min(bearish_c["low"], bullish_c["low"], signal["low"])

    _log("info", "STRATEGY_1_LONG",
         f"Signal close {signal['close']} > bearish high {bearish_c['high']}")
    return True, sc, "STRATEGY_1_LONG"


def check_long_signal_vol_expansion(candles: List[dict]) -> Tuple[bool, Optional[dict], str]:
    """
    Volume Expansion LONG:
      - Requires one extra closed confirmation candle after the breakout candle.
      - candles[-3] = breakout candle, candles[-2] = confirmation candle (must close ABOVE
        breakout candle high), candles[-1] = currently forming candle (never used).
      - SL anchored to the breakout candle's LOW.
    """
    lookback = VOL_EXP_LOOKBACK
    # Need: 21 prior + breakout + confirmation + forming = 24 candles
    if len(candles) < lookback + 3:
        return False, None, ""

    confirm_candle = candles[-2]
    breakout_candle = candles[-3]
    prev_candles = candles[-(lookback + 3):-3]
    if len(prev_candles) < lookback:
        return False, None, ""

    if not is_bullish(breakout_candle):
        return False, None, ""

    highs = [c["high"] for c in prev_candles]
    repeated_high = None
    for high in highs:
        count = sum(1 for other in highs if abs(other - high) / high <= VOL_EXP_TOLERANCE)
        if count >= 2:
            if repeated_high is None or high > repeated_high:
                repeated_high = high

    if repeated_high is None:
        return False, None, ""

    if breakout_candle["close"] <= repeated_high:
        return False, None, ""

    max_vol_prev = max(c["volume"] for c in prev_candles)
    if breakout_candle["volume"] <= max_vol_prev:
        return False, None, ""

    # confirmation candle must close ABOVE the breakout candle's HIGH
    if confirm_candle["close"] <= breakout_candle["high"]:
        return False, None, ""

    signal_candle = confirm_candle.copy()
    signal_candle["pattern_low"] = breakout_candle["low"]
    signal_candle["breakout_level"] = repeated_high
    signal_candle["breakout_candle_high"] = breakout_candle["high"]
    signal_candle["confirmation_close"] = confirm_candle["close"]

    _log("info", "VOL_EXPANSION_LONG",
         f"Repeated high level at {smart_fmt(repeated_high)} (within {VOL_EXP_TOLERANCE*100:.2f}% tolerance) | "
         f"Break close {smart_fmt(breakout_candle['close'])} > repeated high | "
         f"Volume: {breakout_candle['volume']:.2f} > max prev vol {max_vol_prev:.2f} | "
         f"Confirm close {smart_fmt(confirm_candle['close'])} > breakout high {smart_fmt(breakout_candle['high'])} -> CONFIRMED")
    return True, signal_candle, "VOL_EXPANSION_LONG"


def check_long_signal_support_resistance_manager(candles: List[dict], sr_manager: 'SRLevelManager') -> Tuple[bool, Optional[dict], str]:
    """Resistance breakout: break candle closes above resistance, confirmation
    candle closes higher still (see the short version for the reclassify note)."""
    if len(candles) < 4:
        return False, None, ""

    confirm_candle = candles[-2]
    break_candle = candles[-3]

    candidates = sr_manager.get_breakout_candidates("RESISTANCE", break_candle["time"])
    if not candidates:
        return False, None, ""

    candidates.sort(key=lambda x: x["price"])

    current_price = candles[-1]["close"]

    for level_dict in candidates:
        resistance = level_dict["price"]

        if abs(resistance - current_price) > current_price * 0.50:
            continue

        if break_candle["close"] <= resistance:
            continue

        if not is_bullish(confirm_candle):
            continue

        if confirm_candle["close"] <= break_candle["close"]:
            continue

        signal_candle = confirm_candle.copy()
        signal_candle["pattern_low"] = break_candle["low"]
        signal_candle["breakout_level"] = resistance
        signal_candle["level_strength"] = level_dict.get("strength", 1)
        signal_candle["level_touches"] = level_dict.get("touches", 0)
        signal_candle["break_candle_close"] = break_candle["close"]
        signal_candle["confirmation_close"] = confirm_candle["close"]

        stars = "*" * level_dict.get("strength", 1)

        _log("info", "RESISTANCE_BREAKOUT_LONG",
             f"LONG: Resistance {smart_fmt(resistance)} broken (break close {smart_fmt(break_candle['close'])}) "
             f"CONFIRMED by bullish candle close {smart_fmt(confirm_candle['close'])} > break close "
             f"(Strength: {stars}, {level_dict.get('touches', 0)} touches) -> TRADE IMMEDIATE")

        return True, signal_candle, "RESISTANCE_BREAKOUT_LONG"

    return False, None, ""


def check_long_signal_support_false_breakout(candles: List[dict], sr_manager: 'SRLevelManager') -> Tuple[bool, Optional[dict], str]:
    # candles[-2] is the latest completed candle; candles[-1] is still forming.
    if len(candles) < 3:
        return False, None, ""

    false_breakout_candle = candles[-2]
    supports, _ = sr_manager.get_levels_near_price(false_breakout_candle["low"], tolerance=0.02)
    if not supports:
        return False, None, ""

    for level_dict in supports:
        support = float(level_dict["price"])
        if false_breakout_candle["low"] >= support:
            continue
        if false_breakout_candle["close"] <= support:
            continue

        signal_candle = false_breakout_candle.copy()
        signal_candle["pattern_low"] = false_breakout_candle["low"]
        signal_candle["breakout_level"] = support
        signal_candle["level_strength"] = level_dict["strength"]
        signal_candle["level_touches"] = level_dict["touches"]
        signal_candle["reversal_candle_close"] = false_breakout_candle["close"]
        signal_candle["confirmation_close"] = false_breakout_candle["close"]
        signal_candle["false_breakout_low"] = false_breakout_candle["low"]

        _log("info", "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG",
             f"LONG setup marked at {smart_fmt(support)}: candle low "
             f"{smart_fmt(false_breakout_candle['low'])} < support and close "
             f"{smart_fmt(false_breakout_candle['close'])} > support; waiting for retest.")
        return True, signal_candle, "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG"

    return False, None, ""


# ================================================================
#  13e. SIGNAL CHECKERS
# ================================================================

def check_short_signal(
    candles: List[dict], symbol: str = ""
) -> Tuple[bool, Optional[dict], str, Optional[float]]:
    closed_candles = candles[:-1]
    rsi_passes, rsi_value = check_rsi_filter(
        closed_candles, symbol=symbol, period=RSI_PERIOD, threshold=RSI_OVERBOUGHT
    )
    if not rsi_passes:
        return False, None, "", rsi_value

    triggered, signal_candle, strategy = check_short_signal_strategy_1(candles)
    if triggered:
        _log("info", "SIGNAL", f"[{symbol}] SHORT {strategy} | RSI={rsi_value:.2f} > {RSI_OVERBOUGHT} - CONFIRMED")
        return True, signal_candle, strategy, rsi_value

    return False, None, "", rsi_value


def check_short_signal_no_rsi(
    candles: List[dict], sr_manager: 'SRLevelManager', symbol: str = "",
    notifier: Optional[GmailNotifier] = None,
    enable_volume_expansion: bool = False,
    enable_false_breakout: bool = True
) -> Tuple[bool, Optional[dict], str, Optional[float]]:
    # S/R breakout and false-breakout strategies are handled centrally by
    # TradingBot._evaluate_sr_breakout_false_breakout() on each unique closed candle.
    # Keep this dispatcher for the unrelated optional volume-expansion strategy.
    if enable_volume_expansion:
        triggered, signal_candle, strategy = check_short_signal_vol_expansion(candles)
        if triggered:
            _log("info", "SIGNAL", f"[{symbol}] SHORT {strategy} | VOLUME EXPANSION ENABLED - CONFIRMED")
            return True, signal_candle, strategy, None

    return False, None, "", None


def check_long_signal(
    candles: List[dict], symbol: str = ""
) -> Tuple[bool, Optional[dict], str, Optional[float]]:
    closed_candles = candles[:-1]
    rsi = compute_rsi(closed_candles, RSI_PERIOD)
    if rsi is None:
        return False, None, "", None
    if rsi < Z_RSI_OVERSOLD_BLOCK:
        _log("warning", f"RSI [{symbol}]", f"RSI={rsi:.2f} < {Z_RSI_OVERSOLD_BLOCK} - BLOCKING LONG TRADE (extreme oversold)")
        return False, None, "", rsi
    if rsi > RSI_OVERSOLD:
        return False, None, "", rsi
    _log("info", f"RSI [{symbol}]", f"{Z_RSI_OVERSOLD_BLOCK} <= RSI={rsi:.2f} <= {RSI_OVERSOLD} - LONG filter passes")

    triggered, signal_candle, strategy = check_long_signal_strategy_1(candles)
    if triggered:
        _log("info", "SIGNAL", f"[{symbol}] LONG {strategy} | RSI={rsi:.2f} < {RSI_OVERSOLD} - CONFIRMED")
        return True, signal_candle, strategy, rsi

    return False, None, "", rsi


def check_long_signal_no_rsi(
    candles: List[dict], sr_manager: 'SRLevelManager', symbol: str = "",
    notifier: Optional[GmailNotifier] = None,
    enable_volume_expansion: bool = False,
    enable_false_breakout: bool = True
) -> Tuple[bool, Optional[dict], str, Optional[float]]:
    # S/R breakout and false-breakout strategies are handled centrally by
    # TradingBot._evaluate_sr_breakout_false_breakout() on each unique closed candle.
    # Keep this dispatcher for the unrelated optional volume-expansion strategy.
    if enable_volume_expansion:
        triggered, signal_candle, strategy = check_long_signal_vol_expansion(candles)
        if triggered:
            _log("info", "SIGNAL", f"[{symbol}] LONG {strategy} | VOLUME EXPANSION ENABLED - CONFIRMED")
            return True, signal_candle, strategy, None

    return False, None, "", None


# ================================================================
#  14. SUPPORT/RESISTANCE LEVEL MANAGER
# ================================================================

@dataclass
class SRConfig:
    sensitivity: int = SR_SWING_SENSITIVITY   # candles each side of a swing
    min_candles: int = SR_LOOKBACK            # minimum candles before levels exist
    history: int = 500              # candles analysed (bot deque maxlen)
    atr_period: int = 14
    touch_pct: float = SR_PRICE_TOUCH_THRESHOLD
    reaction_window: int = 10       # candles allowed for a reaction to develop
    success_atr: float = 1.0        # reversal needed to count as a rejection
    break_atr: float = 0.10         # close this far beyond = break (2 closes confirm)
    reversal_cap_atr: float = 4.0   # one huge reaction cannot dominate
    min_score: float = SR_MIN_SCORE           # score range is 0..150
    zone_overlap: float = 0.5       # shared-touch fraction => same reaction zone
    base_max_age: int = SR_MAX_LEVEL_AGE      # +15 candles per strength point
    max_breaks: int = 3             # confirmed breaks that invalidate a level


def atr_series(candles, period=14):
    """Wilder ATR; early values use the mean of the true ranges seen so far."""
    out, atr, prev_close = [], 0.0, None
    for i, c in enumerate(candles):
        tr = c["high"] - c["low"]
        if prev_close is not None:
            tr = max(tr, abs(c["high"] - prev_close), abs(c["low"] - prev_close))
        atr += (tr - atr) / min(i + 1, period)
        out.append(atr)
        prev_close = c["close"]
    return out


def find_swings(candles, s):
    """(index, price, side). side -1 = swing high, +1 = swing low.
    Equal highs/lows keep the FIRST candle of the plateau (old code dropped both)."""
    swings = []
    for i in range(s, len(candles) - s):
        left, right = candles[i - s:i], candles[i + 1:i + s + 1]
        h, l = candles[i]["high"], candles[i]["low"]
        if all(h > c["high"] for c in left) and all(h >= c["high"] for c in right):
            swings.append((i, h, -1))
        if all(l < c["low"] for c in left) and all(l <= c["low"] for c in right):
            swings.append((i, l, 1))
    return swings


def analyse_level(candles, atrs, start, price, side, cfg):
    """Walk forward from the formation swing and record every reaction.
    side +1: price is above the level (support); -1: below (resistance).
    v15: also records WHICH touches were successful rejections (success_idx) so the
    zone-merge logic can count independent rejections correctly."""
    n = len(candles)
    reactions, touches, successes, fails, breaks = [], [], 0, 0, 0
    success_idx = []
    last_good, i = start, start
    in_zone_lock = False
    while i < n:
        c = candles[i]
        atr = atrs[i] or price * cfg.touch_pct
        zone = price * cfg.touch_pct
        buf = atr * cfg.break_atr
        beyond = (price - c["close"]) * side > buf
        if beyond and i + 1 < n and (price - candles[i + 1]["close"]) * side > buf:
            breaks += 1
            side = -side                      # role reversal
            last_good, i, in_zone_lock = i + 1, i + 2, True
            continue
        near = c["low"] <= price + zone and c["high"] >= price - zone
        if in_zone_lock:                      # must leave the zone before re-testing
            in_zone_lock = near
            i += 1
            continue
        if not (near or i == start):
            i += 1
            continue
        best, j, broke = 0.0, i + 1, False
        end = min(n, i + 1 + cfg.reaction_window)
        while j < end:
            if (price - candles[j]["close"]) * side > buf:
                broke = True
                break
            move = (candles[j]["high"] - price) if side > 0 else (price - candles[j]["low"])
            best = max(best, move / atr)
            j += 1
        complete = broke or (i + 1 + cfg.reaction_window) <= n
        good = best >= cfg.success_atr
        if good or complete:                  # unresolved reactions are not judged
            touches.append(i)
            reactions.append(min(best, cfg.reversal_cap_atr))
            if good:
                successes, last_good = successes + 1, i
                success_idx.append(i)
            else:
                fails += 1
        in_zone_lock = True
        i += 1
    return {"reactions": reactions, "touch_idx": touches, "successes": successes,
            "fails": fails, "breaks": breaks, "last_good": last_good,
            "success_idx": success_idx}


def score_level(st, cfg):
    r = st["reactions"]
    if not r:
        return 0.0
    cap, n = cfg.reversal_cap_atr, len(r)
    confidence = n / (n + 1.0)
    magnitude = (0.35 * statistics.median(r) + 0.15 * statistics.fmean(r)) / cap
    rate = st["successes"] / (st["successes"] + st["fails"] + st["breaks"] + 1.0)
    count = min(st["successes"], 4) / 4.0
    # magnitude weight grows with evidence: x1.0 for one touch, towards x2.0
    return round(100.0 * (magnitude * 2 * confidence + 0.30 * rate + 0.20 * count), 2)


def same_zone(weak, strong, cfg):
    """Distance is judged against how far price actually reacts, then shared history.
    v15 FIX: 'own' independent rejections are now counted from the weak level's own
    successful-rejection candles that are NOT near any touch of the strong level.
    (Old code subtracted a shared-TOUCH count from a SUCCESS count - mixed units.)"""
    gap = abs(weak["price"] - strong["price"])
    if gap > strong["_reach"]:
        return False                          # a full reaction fits between them
    w = cfg.reaction_window
    shared = sum(any(abs(a - b) <= w for b in strong["_touch_idx"]) for a in weak["_touch_idx"])
    if shared / max(len(weak["_touch_idx"]), 1) >= cfg.zone_overlap:
        return True                           # same market events
    own = sum(1 for a in weak.get("_success_idx", [])
              if not any(abs(a - b) <= w for b in strong["_touch_idx"]))
    return own < 2                            # 2+ separate rejections = independent


def build_levels(candles, cfg=SRConfig()):
    """Return (supports, resistances) from closed candles only. Prices are real swing
    highs/lows and are never averaged or shifted."""
    candles = list(candles)[-cfg.history:]
    if len(candles) < cfg.min_candles:
        return [], []
    atrs = atr_series(candles, cfg.atr_period)
    close, n = candles[-1]["close"], len(candles)
    cands = {}
    for idx, price, side in find_swings(candles, cfg.sensitivity):
        st = analyse_level(candles, atrs, idx, price, side, cfg)
        score = score_level(st, cfg)
        strength = max(1, min(5, st["successes"]))
        age = n - 1 - st["last_good"]
        if (score < cfg.min_score or st["breaks"] >= cfg.max_breaks
                or age > cfg.base_max_age + 15 * strength):
            continue
        lv = {"price": price, "type": "SUPPORT" if (close - price or side) > 0 else "RESISTANCE",
              "strength": strength, "touches": len(st["touch_idx"]), "age": age,
              "index": int(candles[idx]["time"]), "score": score,
              "_touch_idx": st["touch_idx"], "_successes": st["successes"],
              "_success_idx": st["success_idx"],
              "_reach": statistics.median(st["reactions"]) * atrs[-1]}
        old = cands.get(price)
        if old is None or lv["score"] > old["score"]:
            cands[price] = lv
    out = []
    for kind in ("SUPPORT", "RESISTANCE"):
        kept = []
        pool = sorted((l for l in cands.values() if l["type"] == kind),
                      key=lambda l: (-l["score"], l["age"], l["price"]))
        for lv in pool:                       # compared with kept levels only: no chaining
            if not any(same_zone(lv, k, cfg) for k in kept):
                kept.append(lv)
        out.append(sorted(kept, key=lambda l: l["price"]))
    return out[0], out[1]


class SRLevelManager:
    """Holds the final S/R levels of one symbol. Every price is a real swing high/low.

    Levels are rebuilt from the closed candles on every update, so startup and
    live results are identical and nothing can drift through repeated merging.
    """

    def __init__(self, symbol: str, lookback: int = SR_LOOKBACK,
                 max_age: int = SR_MAX_LEVEL_AGE,
                 min_strength: int = SR_MIN_STRENGTH,
                 notifier: Optional[GmailNotifier] = None,
                 config: Optional[SRConfig] = None):
        self.symbol = symbol
        self.min_strength = min_strength
        self.notifier = notifier
        self.cfg = config or SRConfig(min_candles=lookback, base_max_age=max_age)
        self.support_levels: List[Dict] = []
        self.resistance_levels: List[Dict] = []
        # Levels the latest closed candle crossed (see get_breakout_candidates).
        self.recent_breaks: List[Dict] = []
        self._lock = threading.RLock()

    def update_levels(self, candles: List[dict], initializing: bool = False) -> None:
        candles = list(candles)
        if len(candles) < self.cfg.min_candles:
            logger.debug(f"[S/R-DEBUG][{self.symbol}] Not enough candles: "
                         f"{len(candles)} < {self.cfg.min_candles}")
            return
        with self._lock:
            old_levels = self.support_levels + self.resistance_levels
            supports, resistances = build_levels(candles, self.cfg)
            self.recent_breaks = []
            if not initializing and len(candles) >= 2:
                prev_close, close = candles[-2]["close"], candles[-1]["close"]
                for lv in old_levels:
                    p = lv["price"]
                    up = lv["type"] == "RESISTANCE" and prev_close <= p < close
                    down = lv["type"] == "SUPPORT" and prev_close >= p > close
                    if up or down:
                        self.recent_breaks.append(dict(lv, break_time=int(candles[-1]["time"])))
            self.support_levels, self.resistance_levels = supports, resistances
            before = {(l["type"], l["price"]) for l in old_levels}
            after = {(l["type"], l["price"]) for l in supports + resistances}
            if initializing or before != after:
                self._log_final_levels()

    def _log_final_levels(self) -> None:
        def _fmt(levels):
            return ", ".join(f"{smart_fmt(l['price'])} ({l['score']:.0f})" for l in levels) or "none"
        _log("info", "S/R", f"[{self.symbol}] FINAL | S: {_fmt(self.support_levels)} "
                            f"| R: {_fmt(self.resistance_levels)}")

    def _filter(self, levels: List[Dict], keep) -> List[Dict]:
        return [dict(l) for l in levels
                if l.get("strength", 1) >= self.min_strength and keep(l["price"])]

    def get_levels_near_price(self, current_price: float,
                              tolerance: float = 0.02) -> Tuple[List[Dict], List[Dict]]:
        with self._lock:
            def near(p):
                return abs(p - current_price) <= current_price * tolerance
            return (self._filter(self.support_levels, near),
                    self._filter(self.resistance_levels, near))

    def get_levels_outside_near_price_zone(self, current_price: float) -> Tuple[List[Dict], List[Dict]]:
        if current_price is None or current_price <= 0:
            return [], []
        with self._lock:
            def far(p):
                return (p < current_price * SR_NEAR_PRICE_LOWER_MULT
                        or p > current_price * SR_NEAR_PRICE_UPPER_MULT)
            return (self._filter(self.support_levels, far),
                    self._filter(self.resistance_levels, far))

    def get_breakout_candidates(self, from_type: str, break_time: int) -> List[Dict]:
        """Active levels of from_type, plus those the break candle itself crossed."""
        with self._lock:
            base = self.resistance_levels if from_type == "RESISTANCE" else self.support_levels
            out = self._filter(base, lambda p: True)
            for b in self.recent_breaks:
                if (b["type"] == from_type and b["break_time"] == break_time
                        and all(o["price"] != b["price"] for o in out)):
                    out.append(dict(b))
            return out

    def reset(self) -> None:
        with self._lock:
            self.support_levels = []
            self.resistance_levels = []
            self.recent_breaks = []
        _log("info", f"S/R [{self.symbol}]", "Levels reset")


# ================================================================
#  15. SYMBOL VALIDATOR
# ================================================================

class SymbolValidator:
    def __init__(self, product_map: Dict[str, int]):
        self.product_map = product_map
        self.known_symbols = list(product_map.keys())

    def validate_trading_symbol(self, symbol: str) -> Tuple[Optional[str], str]:
        trading_sym = to_trading_symbol(symbol)
        if trading_sym in self.product_map:
            return trading_sym, "OK"
        matches = difflib.get_close_matches(trading_sym, self.known_symbols, n=3, cutoff=0.5)
        if matches:
            best = matches[0]
            return best, f"CLOSEST MATCH {symbol} -> {best}"
        return None, f"NO MATCH for '{symbol}'"

    def validate_list(self, symbols: List[str]) -> List[str]:
        valid: List[str] = []
        seen: set = set()
        for raw in symbols:
            resolved, msg = self.validate_trading_symbol(raw)
            if resolved:
                _log("info", "SYMBOL", f"{raw} -> {resolved} | {msg}")
                if resolved not in seen:
                    valid.append(resolved)
                    seen.add(resolved)
            else:
                _log("warning", "SYMBOL", f"{raw}: {msg}")
        return valid


# ================================================================
#  16. TIME-RANGE HELPER
# ================================================================

def get_time_range(num_candles: int, timeframe_minutes: int) -> Tuple[int, int]:
    secs_per_candle = timeframe_minutes * 60
    now = int(time.time())
    aligned_now = (now // secs_per_candle) * secs_per_candle
    safe_end = aligned_now - (CANDLE_SAFETY_SHIFT * secs_per_candle)
    start = safe_end - (num_candles * secs_per_candle)
    start = max(1, start)
    safe_end = max(secs_per_candle * (CANDLE_SAFETY_SHIFT + 1), safe_end)
    if start >= safe_end:
        raise ValueError(f"start={start} >= end={safe_end}")
    return start, safe_end


def get_time_range_with_retry_shift(
    num_candles: int, timeframe_minutes: int, shift_candles: int = 0,
) -> Tuple[int, int]:
    start, end = get_time_range(num_candles, timeframe_minutes)
    if shift_candles > 0:
        secs = shift_candles * timeframe_minutes * 60
        start = max(1, start - secs)
        end = max(timeframe_minutes * 60, end - secs)
    return start, end


# ================================================================
#  17. CANDLE PARSING HELPERS
# ================================================================

def _extract_timestamp(src: dict):
    for key in ("start", "time", "open_time", "t", "timestamp"):
        v = src.get(key)
        if v is not None:
            return v
    return None


def _extract_price(src: dict, long_key: str, short_key: str) -> Optional[float]:
    for k in (long_key, short_key):
        v = src.get(k)
        if v is not None:
            try:
                return float(v)
            except (TypeError, ValueError):
                pass
    return None


def _parse_rest_candle_row(row: dict, symbol: str = "") -> Optional[dict]:
    ts = normalize_timestamp_to_seconds(_extract_timestamp(row))
    if ts is None:
        return None
    o = _extract_price(row, "open", "o")
    h = _extract_price(row, "high", "h")
    l = _extract_price(row, "low", "l")
    c = _extract_price(row, "close", "c")
    v = _extract_price(row, "volume", "v") or 0.0
    if any(x is None for x in (o, h, l, c)):
        return None
    return {"time": ts, "open": o, "high": h, "low": l, "close": c, "volume": v}


# ================================================================
#  18. TICK SIZE ROUNDING
# ================================================================

def round_to_tick(price: float, tick_size: float) -> float:
    if tick_size <= 0:
        return round(price, 8)
    rounded = round(price / tick_size) * tick_size
    tick_str = f"{tick_size:.10f}".rstrip("0")
    dp = len(tick_str.split(".")[-1]) if "." in tick_str else 0
    return round(rounded, max(dp, 2))


# ================================================================
#  19. DELTA REST CLIENT
# ================================================================

def _to_float(v) -> Optional[float]:
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


class DeltaREST:
    def __init__(self, api_key: str = "", api_secret: str = ""):
        self.api_key = api_key
        self.api_secret = api_secret
        self.request_handler = APIRequestHandler(api_key, api_secret)
        self._tick_sizes: Dict[str, float] = {}
        self._contract_values: Dict[str, float] = {}

    def verify_account(self) -> Optional[dict]:
        result = self.request_handler.request("GET", "/v2/profile", endpoint_type="private")
        if result and "result" in result:
            profile = result["result"]
            _log("info", "AUTH", f"Authenticated: {profile.get('email', '?')}")
            return profile
        return None

    def get_usd_balance(self) -> float:
        """AVAILABLE balance (free margin). Used for order-size capping only."""
        result = self.request_handler.request("GET", "/v2/wallet/balances", endpoint_type="private")
        if result and "result" in result:
            for asset in result.get("result", []):
                if asset.get("asset_symbol") in ("USDT", "USD"):
                    bal = float(asset.get("available_balance", 0))
                    _log("info", "BALANCE", f"Balance ({asset.get('asset_symbol')}) available: {bal:,.2f}")
                    return bal
        return 0.0

    def get_wallet_balance(self) -> Optional[float]:
        """TOTAL wallet balance (includes margin locked in open positions).
        None when it cannot be read (distinct from a real 0)."""
        result = self.request_handler.request("GET", "/v2/wallet/balances", endpoint_type="private")
        if result and "result" in result:
            for asset in result.get("result", []):
                if asset.get("asset_symbol") in ("USDT", "USD"):
                    val = _to_float(asset.get("balance", asset.get("available_balance")))
                    if val is not None:
                        return val
        return None

    def fetch_product_map(self) -> Dict[str, int]:
        result = self.request_handler.request("GET", "/v2/products", endpoint_type="public")
        pmap: Dict[str, int] = {}
        if result and "result" in result:
            for item in result.get("result", []):
                sym = item.get("symbol", "")
                pid = item.get("id")
                tick_raw = item.get("tick_size", "0.01")
                if sym and pid is not None:
                    pmap[sym] = int(pid)
                    try:
                        self._tick_sizes[sym] = float(tick_raw)
                    except (TypeError, ValueError):
                        self._tick_sizes[sym] = 0.01
                    cv = _to_float(item.get("contract_value"))
                    if cv and cv > 0:
                        self._contract_values[sym] = cv
        return pmap

    def get_tick_size(self, symbol: str) -> float:
        return self._tick_sizes.get(symbol, 0.01)

    def get_lot_size(self, symbol: str) -> Optional[float]:
        """Exchange contract value (coins per contract) for this symbol, if known."""
        cv = self._contract_values.get(symbol)
        return cv if cv and cv > 0 else None

    # ---------------- orders ----------------
    def get_order(self, order_id: int) -> Optional[dict]:
        result = self.request_handler.request(
            "GET", f"/v2/orders/{order_id}", endpoint_type="private"
        )
        if result and "result" in result:
            return result["result"]
        return None

    def get_order_by_client_id(self, client_order_id: str) -> Optional[dict]:
        result = self.request_handler.request(
            "GET", f"/v2/orders/client_order_id/{client_order_id}", endpoint_type="private"
        )
        if result and isinstance(result.get("result"), dict) and result["result"].get("id"):
            return result["result"]
        return None

    def get_open_orders(self, product_id: int) -> Optional[List[dict]]:
        result = self.request_handler.request(
            "GET", "/v2/orders", endpoint_type="private",
            params={"product_id": product_id, "states": "open,pending"},
        )
        if result and isinstance(result.get("result"), list):
            return result["result"]
        return None

    @staticmethod
    def _order_detail(order: Optional[dict], state: str = "") -> dict:
        if not order:
            return {"complete": False, "filled": 0, "avg_price": None, "state": state or "unknown"}
        size = int(float(order.get("size", 0) or 0))
        unfilled = int(float(order.get("unfilled_size", 0) or 0))
        return {
            "complete": order.get("state") == "closed" and unfilled == 0,
            "filled": max(0, size - unfilled),
            "avg_price": _to_float(order.get("average_fill_price")),
            "state": order.get("state", state),
        }

    def wait_for_fill_detail(self, order_id: int, symbol: str = "",
                              timeout: float = FILL_POLL_TIMEOUT) -> dict:
        """Returns {'complete','filled','avg_price','state'} - 'filled' is the ACTUAL filled
        quantity even when the order is partial/cancelled/timed out."""
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            order = self.get_order(order_id)
            if order is None:
                time.sleep(FILL_POLL_INTERVAL)
                continue
            last = order
            state = order.get("state", "")
            if state in ("closed", "cancelled", "rejected"):
                return self._order_detail(order)
            time.sleep(FILL_POLL_INTERVAL)
        det = self._order_detail(last, "timeout")
        det["complete"] = False
        det["state"] = "timeout"
        return det

    def wait_for_fill(self, order_id: int, symbol: str = "") -> Tuple[bool, int]:
        det = self.wait_for_fill_detail(order_id, symbol)
        return det["complete"], det["filled"]

    def cancel_and_settle(self, order_id: int, product_id: int, symbol: str = "") -> dict:
        """Cancel whatever is left of an order and return its FINAL fill state."""
        self.cancel_order(order_id, product_id)
        time.sleep(0.5)
        return self.wait_for_fill_detail(order_id, symbol, timeout=6.0)

    def place_order(self, product_id: int, side: str, size: int,
                     order_type: str = "market_order",
                     limit_price: Optional[float] = None,
                     reduce_only: bool = False,
                     client_order_id: Optional[str] = None) -> dict:
        """Single, NON-retrying order submission. A network timeout is reported as
        {'unknown_outcome': True} - the order may or may not exist."""
        if side not in ("buy", "sell"):
            return {"error": "invalid_side"}
        if size < 1:
            return {"error": "invalid_size"}
        body: Dict = {"product_id": product_id, "size": size,
                      "side": side, "order_type": order_type}
        if limit_price and order_type == "limit_order":
            body["limit_price"] = str(limit_price)
        if reduce_only:
            body["reduce_only"] = "true"
        if client_order_id:
            body["client_order_id"] = client_order_id
        result = self.request_handler.request(
            "POST", "/v2/orders", endpoint_type="private", body=body,
            retry_network=False, return_errors=True,
        )
        return result or {"error": "no_response"}

    def place_order_verified(self, product_id: int, side: str, size: int,
                              client_order_id: str, reduce_only: bool = False,
                              symbol: str = "") -> dict:
        """Idempotent submission. Returns {'status': 'placed'|'rejected'|'unknown',
        'order': dict|None, 'detail': ...}. On an unknown outcome the order is looked up by
        its client_order_id (never blindly re-sent)."""
        res = self.place_order(product_id, side, size, "market_order",
                               reduce_only=reduce_only, client_order_id=client_order_id)
        r = res.get("result") if isinstance(res, dict) else None
        if isinstance(r, dict) and r.get("id"):
            if r.get("state") == "rejected":
                return {"status": "rejected", "order": r, "detail": "state=rejected"}
            return {"status": "placed", "order": r, "detail": ""}
        if res.get("error") and not res.get("unknown_outcome"):
            return {"status": "rejected", "order": None, "detail": res}
        _log("warning", "ORDER-VERIFY",
             f"[{symbol}] order outcome UNKNOWN (client_order_id={client_order_id}); "
             f"looking it up instead of re-sending")
        for _ in range(ORDER_VERIFY_ATTEMPTS):
            time.sleep(ORDER_VERIFY_DELAY)
            o = self.get_order_by_client_id(client_order_id)
            if o:
                _log("info", "ORDER-VERIFY", f"[{symbol}] order FOUND by client id: id={o.get('id')} state={o.get('state')}")
                if o.get("state") == "rejected":
                    return {"status": "rejected", "order": o, "detail": "state=rejected"}
                return {"status": "placed", "order": o, "detail": "recovered_by_client_id"}
        return {"status": "unknown", "order": None, "detail": res}

    def place_bracket(self, product_id: int, symbol: str = "",
                       sl_price: Optional[float] = None,
                       tp_price: Optional[float] = None) -> Tuple[bool, dict]:
        """Exchange-side protective bracket for the open position (SL and/or TP)."""
        tick_size = self.get_tick_size(symbol) if symbol else 0.01
        body: Dict = {"product_id": product_id}
        if sl_price and sl_price > 0:
            body["stop_loss_order"] = {
                "order_type": "market_order",
                "stop_price": str(round_to_tick(sl_price, tick_size)),
            }
            body["bracket_stop_trigger_method"] = "last_traded_price"
        if tp_price and tp_price > 0:
            body["take_profit_order"] = {
                "order_type": "limit_order",
                "limit_price": str(round_to_tick(tp_price, tick_size)),
            }
            body["bracket_take_profit_trigger_method"] = "last_traded_price"
        if len(body) == 1:
            return False, {"error": "nothing_to_place"}
        _log("info", "BRACKET",
             f"Placing bracket: pid={product_id} sl={smart_fmt(sl_price) if sl_price else '-'} "
             f"tp={smart_fmt(tp_price) if tp_price else '-'}")
        result = self.request_handler.request(
            "POST", "/v2/orders/bracket", endpoint_type="private", body=body, return_errors=True
        ) or {"error": "no_response"}
        return ("error" not in result), result

    def place_take_profit_only(self, product_id: int, tp_price: float, symbol: str = "") -> dict:
        if tp_price <= 0:
            return {"error": "invalid_tp_price"}
        ok, res = self.place_bracket(product_id, symbol, tp_price=tp_price)
        return res

    def cancel_bracket_tp(self, product_id: int) -> bool:
        """Cancels the bracket orders (TP and SL) of this product's position."""
        try:
            result = self.request_handler.request(
                "DELETE", "/v2/orders/bracket",
                endpoint_type="private",
                body={"product_id": product_id},
            )
            if result and "error" not in result:
                _log("info", "BRACKET-CANCEL", f"Bracket cancelled for product_id={product_id}")
                return True
        except Exception as e:
            _log_exc("BRACKET-CANCEL", f"Failed to cancel bracket: {e}")
        return False

    def cancel_order(self, order_id: int, product_id: int) -> dict:
        body = {"id": order_id, "product_id": product_id}
        result = self.request_handler.request(
            "DELETE", "/v2/orders", endpoint_type="private", body=body
        )
        return result or {"error": "no_response"}

    # ---------------- positions ----------------
    def get_position(self, product_id: int) -> Optional[dict]:
        """{'size': signed int (+long/-short), 'entry_price': float|None}.
        Returns None when the position could NOT be read (never confuse with flat)."""
        result = self.request_handler.request(
            "GET", "/v2/positions", endpoint_type="private", params={"product_id": product_id}
        )
        if result is None or "result" not in result or "error" in result:
            return None
        r = result["result"]
        if not r:
            return {"size": 0, "entry_price": None}
        try:
            size = int(float(r.get("size", 0) or 0))
        except (TypeError, ValueError):
            return None
        return {"size": size, "entry_price": _to_float(r.get("entry_price")) or None}

    def get_all_positions(self) -> Optional[Dict[int, dict]]:
        """{product_id: {'size','entry_price','symbol'}} for all non-flat positions; None on failure."""
        result = self.request_handler.request(
            "GET", "/v2/positions/margined", endpoint_type="private"
        )
        if result is None or not isinstance(result.get("result"), list):
            return None
        out: Dict[int, dict] = {}
        for p in result["result"]:
            try:
                pid = int(p.get("product_id"))
                size = int(float(p.get("size", 0) or 0))
            except (TypeError, ValueError):
                continue
            if size != 0:
                out[pid] = {"size": size, "entry_price": _to_float(p.get("entry_price")) or None,
                            "symbol": p.get("product_symbol") or (p.get("product") or {}).get("symbol")}
        return out

    def get_top_symbols(self, product_map: Dict[str, int], mode: str = "volatile",
                         limit: int = 5, perp_only: bool = True) -> List[str]:
        result = self.request_handler.request("GET", "/v2/tickers", endpoint_type="public")
        tickers = result.get("result", []) if result else []
        ranked: List[Tuple[float, str]] = []
        for t in tickers:
            sym = t.get("symbol", "")
            if perp_only and "_PERP" not in sym:
                continue
            if sym not in product_map:
                continue
            try:
                score = (abs(float(t.get("change", 0) or 0)) if mode == "volatile"
                         else float(t.get("volume", 0) or 0))
                ranked.append((score, sym))
            except (TypeError, ValueError):
                continue
        ranked.sort(reverse=True)
        return [s for _, s in ranked[:limit]]

    # ---------------- candles ----------------
    def get_candles_with_retry(self, symbol: str, resolution: str = "1h",
                                limit: int = CANDLE_LIMIT) -> List[dict]:
        candles = self.get_candles(symbol, resolution, limit, shift_candles=0)
        if not candles:
            for shift in range(1, MAX_RETRIES + 1):
                time.sleep(RETRY_DELAYS[shift - 1])
                candles = self.get_candles(symbol, resolution, limit, shift_candles=shift)
                if candles:
                    break
        return candles

    def _parse_history(self, result, candle_symbol: str) -> List[dict]:
        if not result:
            return []
        try:
            raw_result = result.get("result", [])
            if isinstance(raw_result, dict):
                for key in ("candles", "data", "ohlcv"):
                    if key in raw_result:
                        raw_result = raw_result[key]
                        break
            if not isinstance(raw_result, list) or not raw_result:
                return []
            candles = []
            for row in raw_result:
                candle = _parse_rest_candle_row(row, candle_symbol)
                if candle and validate_candle(candle, candle_symbol):
                    candles.append(candle)
            dedup: Dict[int, dict] = {}
            for c in candles:
                dedup[c["time"]] = c
            return sorted(dedup.values(), key=lambda x: x["time"])
        except Exception as e:
            _log_exc("CANDLES", f"Failed to parse candle response for {candle_symbol}: {e}")
            return []

    def get_candles(self, symbol: str, resolution: str = "1h",
                     limit: int = CANDLE_LIMIT, shift_candles: int = 0) -> List[dict]:
        candle_symbol = to_candle_symbol(symbol)
        tf_entry = next(
            (tf for tf in TIMEFRAME_MAP.values()
             if tf["api_resolution"] == resolution or tf["resolution"] == resolution),
            TIMEFRAME_MAP["1h"],
        )
        timeframe_minutes = tf_entry["secs"] // 60
        api_resolution = tf_entry["api_resolution"]
        safe_limit = min(limit, 500)
        try:
            start, end = get_time_range_with_retry_shift(
                safe_limit, timeframe_minutes, shift_candles
            )
        except ValueError as exc:
            _log("error", "CANDLES", f"Timestamp validation failed: {exc}")
            return []
        params = {
            "resolution": api_resolution, "symbol": candle_symbol,
            "start": start, "end": end,
        }
        result = self.request_handler.request(
            "GET", "/v2/history/candles", endpoint_type="public", params=params
        )
        candles = self._parse_history(result, candle_symbol)
        if candles:
            _log("info", "CANDLES", f"Loaded {len(candles)} candles for {candle_symbol}")
        return candles

    def get_candles_range(self, symbol: str, resolution: str, start: int, end: int) -> List[dict]:
        """Explicit [start, end] window (used to re-fetch one just-closed candle)."""
        candle_symbol = to_candle_symbol(symbol)
        params = {"resolution": resolution, "symbol": candle_symbol,
                  "start": int(start), "end": int(end)}
        result = self.request_handler.request(
            "GET", "/v2/history/candles", endpoint_type="public", params=params
        )
        return self._parse_history(result, candle_symbol)

    def set_leverage(self, product_id: int, leverage: int) -> bool:
        body = {"leverage": str(leverage)}
        result = self.request_handler.request(
            "POST", f"/v2/products/{product_id}/orders/leverage",
            endpoint_type="private", body=body,
        )
        return bool(result and "result" in result)

    def close_position(self, product_id: int, size: int, side: str = "buy",
                        client_order_id: Optional[str] = None, symbol: str = "") -> dict:
        """ALWAYS reduce-only: a close can never open or flip a position."""
        cid = client_order_id or f"{CLIENT_ID_PREFIX}-close-{uuid.uuid4().hex[:16]}"
        return self.place_order_verified(product_id, side, size, cid,
                                         reduce_only=True, symbol=symbol)


# ================================================================
#  20. POSITION SIZER  (symbol-specific lot size passed by the caller)
# ================================================================

def compute_position_size(entry_price: float, stop_loss_price: float,
                           account_balance: float, risk_pct: float,
                           leverage: int, user_lot_size: float) -> Tuple[int, dict]:
    if user_lot_size <= 0:
        return 0, {"error": "invalid_lot_size", "user_lot_size": user_lot_size}

    risk_amount = account_balance * risk_pct
    stop_distance = abs(entry_price - stop_loss_price)
    if stop_distance <= 0:
        return 0, {"error": "zero_stop_distance"}

    risk_size = risk_amount / stop_distance
    max_by_margin = (account_balance * leverage) / entry_price
    calc_coin_qty = min(risk_size, max_by_margin)

    contracts = int(calc_coin_qty / user_lot_size)

    if contracts < 1:
        diag = {
            "account_balance": round(account_balance, 2),
            "risk_pct": round(risk_pct * 100, 2),
            "risk_amount": round(risk_amount, 2),
            "entry_price": entry_price,
            "stop_loss_price": stop_loss_price,
            "stop_distance": stop_distance,
            "risk_size_raw": round(risk_size, 8),
            "max_by_margin": round(max_by_margin, 8),
            "calc_coin_qty": round(calc_coin_qty, 8),
            "user_lot_size": user_lot_size,
            "contracts": 0,
            "margin_used": 0.0,
            "max_loss_est": 0.0,
            "leverage": leverage,
            "rejected": True,
            "reject_reason": "contracts_less_than_1",
        }
        return 0, diag

    effective_coin_qty = contracts * user_lot_size
    margin_used = (effective_coin_qty * entry_price) / leverage
    max_loss_est = effective_coin_qty * stop_distance

    diag = {
        "account_balance": round(account_balance, 2),
        "risk_pct": round(risk_pct * 100, 2),
        "risk_amount": round(risk_amount, 2),
        "entry_price": entry_price,
        "stop_loss_price": stop_loss_price,
        "stop_distance": stop_distance,
        "risk_size_raw": round(risk_size, 8),
        "max_by_margin": round(max_by_margin, 8),
        "calc_coin_qty": round(calc_coin_qty, 8),
        "user_lot_size": user_lot_size,
        "contracts": contracts,
        "effective_coin_qty": round(effective_coin_qty, 8),
        "margin_used": round(margin_used, 2),
        "max_loss_est": round(max_loss_est, 2),
        "leverage": leverage,
        "rejected": False,
    }
    return contracts, diag


def compute_take_profit(entry_price: float, stop_loss_price: float,
                         direction: str = "SHORT") -> float:
    stop_distance = abs(entry_price - stop_loss_price)
    raw_tp_distance = stop_distance * TP_RR_RATIO
    max_tp_distance = entry_price * TP_MAX_PCT
    tp_distance = min(raw_tp_distance, max_tp_distance)
    if direction == "SHORT":
        tp = entry_price - tp_distance
    else:
        tp = entry_price + tp_distance
    return tp


# ================================================================
#  21. DAILY LOSS TRACKER
# ================================================================

class DailyLossTracker:
    """Realised daily loss + (optionally) current open-position loss vs a limit that is
    fixed from the day's STARTING capital (it no longer drifts as capital changes)."""

    def __init__(self, trading_capital: float, limit_pct: float,
                 notifier: Optional[GmailNotifier] = None):
        self.trading_capital = trading_capital
        self.limit_pct = limit_pct
        self.daily_loss_usd = 0.0
        self.day_start_capital = trading_capital
        self._day = datetime.now(timezone.utc).date()
        self._lock = threading.Lock()
        self.notifier = notifier
        # callable() -> current unrealised LOSS (positive USD) of all open trades
        self.open_loss_provider = None
        self._warned = False
        self._limit_notified = False

    def _check_day_rollover(self) -> None:
        today = datetime.now(timezone.utc).date()
        if today != self._day:
            _log("info", "DAILY-LOSS", f"New day {today} - resetting daily loss counter")
            self.daily_loss_usd = 0.0
            self._day = today
            self.day_start_capital = self.trading_capital
            self._warned = False
            self._limit_notified = False

    def _limit(self) -> float:
        return self.day_start_capital * self.limit_pct

    def _open_loss(self) -> float:
        if self.open_loss_provider is None:
            return 0.0
        try:
            return max(0.0, float(self.open_loss_provider()))
        except Exception as e:
            _log("warning", "DAILY-LOSS", f"open-loss provider failed (ignored): {e}")
            return 0.0

    def update_capital(self, new_capital: float) -> None:
        with self._lock:
            old_capital = self.trading_capital
            self.trading_capital = new_capital
            if self.day_start_capital <= 0:
                self.day_start_capital = new_capital
            _log("info", "DAILY-LOSS",
                 f"Trading capital reference updated: ${old_capital:,.2f} -> ${new_capital:,.2f} "
                 f"(today's limit stays based on day-start capital ${self.day_start_capital:,.2f})")

    def update_with_realized_pnl(self, realized_pnl: float) -> None:
        with self._lock:
            self._check_day_rollover()
            limit = self._limit()
            if realized_pnl < 0:
                loss_amount = abs(realized_pnl)
                self.daily_loss_usd += loss_amount
                _log("warning", "DAILY-LOSS",
                     f"Trade-derived loss: ${loss_amount:.2f} | Daily loss total: ${self.daily_loss_usd:.2f} / ${limit:.2f}")
            else:
                profit_amount = realized_pnl
                self.daily_loss_usd = max(0.0, self.daily_loss_usd - profit_amount)
                _log("info", "DAILY-LOSS",
                     f"Trade-derived profit: ${profit_amount:.2f} | Daily loss total reduced to: ${self.daily_loss_usd:.2f} / ${limit:.2f}")
            if limit > 0 and self.notifier:
                if self.daily_loss_usd >= limit and not self._limit_notified:
                    self._limit_notified = True
                    self.notifier.send_daily_limit_hit(self.daily_loss_usd, limit)
                elif self.daily_loss_usd >= limit * 0.8 and not self._warned:
                    self._warned = True
                    self.notifier.send_daily_loss_warning(self.daily_loss_usd, limit)

    def is_limit_reached(self) -> bool:
        with self._lock:
            self._check_day_rollover()
            limit = self._limit()
            if limit <= 0:
                return False
            open_loss = self._open_loss()
            total = self.daily_loss_usd + open_loss
            if total >= limit:
                _log("error", "DAILY-LOSS",
                     f"DAILY LOSS LIMIT REACHED: realised ${self.daily_loss_usd:.2f} + open "
                     f"${open_loss:.2f} = ${total:.2f} >= ${limit:.2f}")
                if self.notifier and not self._limit_notified:
                    self._limit_notified = True
                    self.notifier.send_daily_limit_hit(total, limit)
                return True
            return False

    def status(self) -> str:
        with self._lock:
            self._check_day_rollover()
            limit = self._limit()
            open_loss = self._open_loss()
            total = self.daily_loss_usd + open_loss
            pct = (total / limit * 100) if limit > 0 else 0
            return (f"Daily loss: ${total:.2f} / ${limit:.2f} ({pct:.1f}%) "
                    f"[realised ${self.daily_loss_usd:.2f} + open ${open_loss:.2f}]")

    def export_state(self) -> dict:
        with self._lock:
            return {"day": self._day.isoformat(), "daily_loss_usd": self.daily_loss_usd,
                    "day_start_capital": self.day_start_capital}

    def import_state(self, data: dict) -> None:
        with self._lock:
            try:
                if data.get("day") == datetime.now(timezone.utc).date().isoformat():
                    self.daily_loss_usd = float(data.get("daily_loss_usd", 0.0))
                    dsc = float(data.get("day_start_capital", 0.0))
                    if dsc > 0:
                        self.day_start_capital = dsc
                    _log("info", "DAILY-LOSS",
                         f"Restored today's counters after restart: loss=${self.daily_loss_usd:.2f}, "
                         f"day-start capital=${self.day_start_capital:,.2f}")
            except Exception as e:
                _log("warning", "DAILY-LOSS", f"Could not restore daily-loss state: {e}")


# ================================================================
#  SINGLE-COIN MEAN-REVERSION STRATEGY (OPTIONAL)
#  Uses the main bot's symbols, candles, risk sizing, orders, exits,
#  notifications, daily-loss guard, cooldown, and recovery pipeline.
# ================================================================

Z_LOOKBACK = 200
Z_ENTRY_THRESHOLD = 6.0
Z_MEAN_EXIT_BAND = 0.25
Z_HARD_STOP = 11.0
# Price stop distance (in sigma, measured from the ENTRY price, fixed at entry):
#   (Z_HARD_STOP - |Z at entry|) clamped to [Z_STOP_MIN_SIGMA, Z_STOP_MAX_SIGMA].
# Set Z_STOP_MAX_SIGMA = 99 to get the old (very wide) distance back.
Z_STOP_MIN_SIGMA = 1.0
Z_STOP_MAX_SIGMA = 3.0
Z_RSI_UPPER = RSI_OVERBOUGHT  # Same upper RSI threshold as main RSI strategies
Z_RSI_LOWER = RSI_OVERSOLD    # Same lower RSI threshold as main RSI strategies
Z_RSI_OVERSOLD_BLOCK = 24.0   # No RSI-based LONG entries below this level
Z_STRATEGY_NAME = "SINGLE_COIN_MEAN_REVERSION"
RECOVERED_STRATEGY_NAME = "RECOVERED_POSITION"


def calculate_price_zscore(candles: List[dict], lookback: int = Z_LOOKBACK) -> Optional[dict]:
    """Calculate latest completed close's Z-score against a rolling close-price window."""
    valid = [c for c in candles if isinstance(c, dict)
             and isinstance(c.get("close"), (int, float))
             and math.isfinite(float(c["close"])) and float(c["close"]) > 0]
    if len(valid) < lookback:
        return None
    window = valid[-lookback:]
    closes = [float(c["close"]) for c in window]
    mean = sum(closes) / len(closes)
    variance = sum((x - mean) ** 2 for x in closes) / len(closes)
    std = math.sqrt(variance)
    if std <= 1e-12 or not math.isfinite(std):
        return None
    latest = closes[-1]
    z = (latest - mean) / std
    if not math.isfinite(z):
        return None
    # Price-based stop, FIXED at entry from the entry-time mean/std.
    # Distance beyond the entry price is (Z_HARD_STOP - |Z|) sigma, clamped to
    # [Z_STOP_MIN_SIGMA, Z_STOP_MAX_SIGMA]. The exit logic compares the candle
    # CLOSE with this price; it no longer re-computes Z (Z saturates near ~14).
    dist_sigma = min(max(Z_HARD_STOP - abs(z), Z_STOP_MIN_SIGMA), Z_STOP_MAX_SIGMA)
    return {"timestamp": int(window[-1]["time"]), "close": latest,
            "mean": mean, "std": std, "z": z,
            "stop_high": latest + dist_sigma * std,
            "stop_low": latest - dist_sigma * std,
            "stop_sigma": dist_sigma, "count": len(closes)}


# ================================================================
#  22. TRADING BOT
# ================================================================

class TradingBot:
    def __init__(self, config: dict, notifier: Optional[GmailNotifier] = None):
        self.config = config
        self.notifier = notifier
        self.paper = config["paper_mode"]
        self.leverage = config["leverage"]
        self.max_trades = config.get("max_concurrent_trades", 2)
        self.api_key = config.get("api_key", "")
        self.api_secret = config.get("api_secret", "")
        self.trading_capital = float(config.get("trading_capital", 0.0))
        self.risk_pct = config["risk_pct"] / 100.0
        self.daily_loss_limit_pct = config.get("daily_loss_limit_pct", DAILY_LOSS_LIMIT_PCT)
        self.enable_short = config.get("enable_short", True)
        self.enable_long = config.get("enable_long", True)
        self.enable_mean_reversion = bool(config.get("enable_mean_reversion", False))
        self.enable_volume_expansion = bool(config.get("enable_volume_expansion", False))
        self.enable_false_breakout = bool(config.get("enable_false_breakout", False))
        self.state_file = config.get("state_file", STATE_FILE)
        self._z_last_eval_time: Dict[str, int] = {}
        self.false_breakout_proximity_pct = max(
            0.0, float(config.get("false_breakout_proximity_pct", FALSE_BREAKOUT_PROXIMITY_PCT))
        )
        self.false_breakout_level_max_age = max(
            1, int(config.get("false_breakout_level_max_age_candles", FALSE_BREAKOUT_LEVEL_MAX_AGE_CANDLES))
        )
        self._pending_false_breakouts: Dict[Tuple[str, str, str], dict] = {}
        self._used_false_breakout_levels: set = set()
        self._seen_false_breakout_levels: set = set()
        self._false_breakout_lock = threading.RLock()

        # Pending breakout confirmation is independent for each symbol / S/R side / level.
        self._pending_sr_breakouts: Dict[Tuple[str, str, str], dict] = {}
        self._sr_breakout_lock = threading.RLock()

        self.user_lot_size = float(config.get("user_lot_size", 0.0))
        if self.user_lot_size <= 0:
            _log("error", "STARTUP",
                 "user_lot_size is 0 or missing in config - the bot will not be "
                 "able to size any trade and will be halted at start(). Fix your config.")

        if self.trading_capital <= 0:
            _log("error", "STARTUP",
                 "trading_capital is 0 or missing in config - the bot will not be "
                 "able to size any trade and will be halted at start(). Fix your config.")

        self._tf = TimeframeSafe(config.get("timeframe", "1h"))
        self.timeframe = self._tf.key
        self.resolution = self._tf.resolution
        self.api_resolution = self._tf.api_resolution
        self.ws_channel = self._tf.ws_channel

        self.rest = DeltaREST(self.api_key, self.api_secret)

        self.symbols: List[str] = []
        self.product_map: Dict[str, int] = {}
        self.candle_store: Dict[str, deque] = {}

        self._forming_candle: Dict[str, Optional[dict]] = {}
        self._last_closed_time: Dict[str, int] = {}
        self._candle_locks: Dict[str, threading.Lock] = {}

        self._post_exit_cooldown: Dict[str, int] = {}
        # closed-candle time at which the exit happened; that candle never counts as cooldown
        self._cooldown_start_time: Dict[str, int] = {}

        self._trade_lock = threading.Lock()
        self.active_trades: Dict[str, dict] = {}

        self._capital_lock = threading.Lock()
        self.mean_reversion_capital_pct = float(config.get("mean_reversion_capital_pct", 0.0))

        self.signals: List[dict] = []
        self.sl_events: List[dict] = []
        self.tp_events: List[dict] = []
        self._signal_dedupe: Dict[Tuple, float] = {}
        self._lot_warned: set = set()

        self.daily_loss_tracker = DailyLossTracker(
            trading_capital=self.trading_capital,
            limit_pct=self.daily_loss_limit_pct,
            notifier=notifier,
        )
        self.daily_loss_tracker.open_loss_provider = self._open_loss_usd

        self.running = False
        self.ws_manager: Optional[DeltaWebSocket] = None
        self.sr_managers: Dict[str, SRLevelManager] = {}

        self._start_time: float = time.time()
        self.last_candle_time: Dict[str, float] = {}
        self.last_eval_time: Dict[str, float] = {}
        self.last_ws_update_time: Dict[str, float] = {}
        self._active_watchdog_issues: Dict[str, float] = {}
        self._watchdog_thread: Optional[threading.Thread] = None
        self._watchdog_stop = threading.Event()
        self._reconcile_thread: Optional[threading.Thread] = None

        self._symbol_error_counts: Dict[str, int] = {}

        # --- threading additions: per-symbol candle workers, locks, WS watchdog state ---
        self._candle_queues: Dict[str, "queue.Queue"] = {}
        self._worker_threads: Dict[str, threading.Thread] = {}
        self._workers_stop = threading.Event()
        self._symbol_proc_locks: Dict[str, threading.RLock] = {}
        self._backfill_running: set = set()
        self._backfill_flag_lock = threading.Lock()
        self._ws_down_since: Optional[float] = None

        self._recovery_state_lock = threading.Lock()
        self._recovery_in_progress = False
        self._last_recovery_attempt: float = 0.0
        self._recovery_issue_baseline: Dict[str, Tuple[int, Optional[int]]] = {}

        self._ws_connected_event = threading.Event()
        self._ws_subscribed_event = threading.Event()
        self._first_live_data_event = threading.Event()
        self._pipeline_ready = threading.Event()
        self._symbols_with_live_data: set = set()
        self._readiness_lock = threading.Lock()

        self._critical_alert_times: Dict[str, float] = {}
        self._state_lock = threading.Lock()

        self.on_signal_callback = None
        self.on_trade_callback = None
        self.on_log_callback = None

    # ================================================================
    #  HELPERS: ids, lot size, alerts, open-loss
    # ================================================================
    def _new_client_id(self, kind: str) -> str:
        return f"{CLIENT_ID_PREFIX}-{kind}-{uuid.uuid4().hex[:16]}"

    def _lot_for(self, symbol: str) -> float:
        """Coins per contract for THIS symbol. The exchange contract value wins (the single
        global user lot size is only correct for one symbol); user value is the fallback."""
        ex = self.rest.get_lot_size(symbol)
        if ex and ex > 0:
            if (self.user_lot_size > 0 and abs(ex - self.user_lot_size) > 1e-12
                    and symbol not in self._lot_warned):
                self._lot_warned.add(symbol)
                self._log("warning", "LOT-SIZE",
                          f"[{symbol}] exchange contract_value={ex} differs from the configured "
                          f"lot size {self.user_lot_size}; using the exchange value for this symbol.")
            return ex
        return self.user_lot_size

    def _critical_alert(self, key: str, subject: str, body: str) -> None:
        """Log at ERROR and email (de-duplicated per key) - used for manual-intervention events."""
        self._log("error", "CRITICAL", f"{subject} | {body.replace(chr(10), ' | ')}")
        now = time.time()
        last = self._critical_alert_times.get(key, 0.0)
        if now - last < CRITICAL_ALERT_COOLDOWN:
            return
        self._critical_alert_times[key] = now
        if self.notifier:
            try:
                self.notifier.send_custom_alert(f"[CRITICAL] {subject}", body)
            except Exception as e:
                _log_exc("CRITICAL", f"alert send failed: {e}")

    def _last_price(self, symbol: str) -> Optional[float]:
        forming = self._forming_candle.get(symbol)
        if forming:
            return float(forming["close"])
        store = self.candle_store.get(symbol)
        if store:
            try:
                return float(store[-1]["close"])
            except Exception:
                return None
        return None

    def _open_loss_usd(self) -> float:
        """Current unrealised LOSS (positive USD) summed over open trades. Open profits are not
        netted (conservative)."""
        total = 0.0
        for sym, t in list(self.active_trades.items()):
            if not isinstance(t, dict) or t.get("_reserved"):
                continue
            px = self._last_price(sym)
            entry = t.get("entry")
            size = t.get("size") or 0
            if px is None or not entry or size <= 0:
                continue
            lot = float(t.get("lot_size") or self.user_lot_size or 0.0)
            sign = 1.0 if t.get("direction") == "LONG" else -1.0
            pnl = (px - float(entry)) * sign * size * lot
            if pnl < 0:
                total += -pnl
        return total

    # ================================================================
    #  STATE PERSISTENCE (restart recovery)
    # ================================================================
    @staticmethod
    def _jsonable_trade(trade: dict) -> dict:
        return {k: v for k, v in trade.items() if not k.startswith("_")}

    def _save_state(self) -> None:
        try:
            with self._state_lock:
                with self._trade_lock:
                    trades = {s: self._jsonable_trade(t) for s, t in self.active_trades.items()
                              if isinstance(t, dict) and not t.get("_reserved")}
                with self._sr_breakout_lock:
                    pending_sr = [[list(k), dict(v)] for k, v in self._pending_sr_breakouts.items()]
                with self._false_breakout_lock:
                    pending_fb = [[list(k), dict(v)] for k, v in self._pending_false_breakouts.items()]
                    used_fb = [list(k) for k in self._used_false_breakout_levels]
                    seen_fb = [list(k) for k in self._seen_false_breakout_levels]
                state = {
                    "version": 2, "paper": self.paper,
                    "saved_at": datetime.now(timezone.utc).isoformat(),
                    "timeframe": self.timeframe,
                    "active_trades": trades,
                    "cooldowns": dict(self._post_exit_cooldown),
                    "cooldown_start": dict(self._cooldown_start_time),
                    "pending_sr": pending_sr, "pending_fb": pending_fb,
                    "used_fb": used_fb, "seen_fb": seen_fb,
                    "daily": self.daily_loss_tracker.export_state(),
                }
                tmp = self.state_file + ".tmp"
                with open(tmp, "w", encoding="utf-8") as fh:
                    json.dump(state, fh, default=str)
                os.replace(tmp, self.state_file)
        except Exception as e:
            _log_exc("STATE", f"could not persist state (bot continues): {e}")

    def _load_state(self) -> None:
        try:
            if not os.path.exists(self.state_file):
                return
            with open(self.state_file, "r", encoding="utf-8") as fh:
                st = json.load(fh)
        except Exception as e:
            self._log("error", "STATE", f"state file unreadable ({e}); starting without it")
            return
        if st.get("paper") != self.paper or st.get("timeframe") != self.timeframe:
            self._log("warning", "STATE",
                      "state file belongs to a different mode/timeframe - ignored "
                      "(exchange reconciliation still runs in live mode).")
            return
        restored = 0
        with self._trade_lock:
            for sym, t in (st.get("active_trades") or {}).items():
                if sym in self.symbols and sym not in self.active_trades and isinstance(t, dict):
                    t["flat_strikes"] = 0
                    # Brackets may have been lost/changed while offline: never trust the saved
                    # flag - the reconcile step must re-arm the exchange stop-loss.
                    t["protected"] = bool(self.paper)
                    t.pop("_closing", None)
                    self.active_trades[sym] = t
                    restored += 1
        for sym, v in (st.get("cooldowns") or {}).items():
            if sym in self.symbols:
                self._post_exit_cooldown[sym] = int(v)
        for sym, v in (st.get("cooldown_start") or {}).items():
            if sym in self.symbols:
                self._cooldown_start_time[sym] = int(v)
        with self._sr_breakout_lock:
            for k, v in (st.get("pending_sr") or []):
                if k and k[0] in self.symbols:
                    self._pending_sr_breakouts[tuple(k)] = v
        with self._false_breakout_lock:
            for k, v in (st.get("pending_fb") or []):
                if k and k[0] in self.symbols:
                    self._pending_false_breakouts[tuple(k)] = v
            self._used_false_breakout_levels |= {tuple(k) for k in st.get("used_fb", [])}
            self._seen_false_breakout_levels |= {tuple(k) for k in st.get("seen_fb", [])}
        self.daily_loss_tracker.import_state(st.get("daily") or {})
        self._log("info", "STATE",
                  f"state restored: {restored} trade record(s), "
                  f"{len(self._pending_sr_breakouts)} pending S/R breakout(s), "
                  f"{len(self._pending_false_breakouts)} pending false-breakout(s); "
                  f"saved_at={st.get('saved_at')}")

    def _register_false_breakout_level(self, symbol: str, signal_candle: dict,
                                       strategy_name: str, direction: str) -> None:
        """Mark a false-breakout level; validation begins on the next closed candle."""
        if not self.enable_false_breakout:
            return
        level = float(signal_candle.get("breakout_level", 0.0))
        confirm_time = int(signal_candle.get("time", 0) or 0)
        if level <= 0 or confirm_time <= 0:
            self._log("warning", "FALSE-BREAKOUT",
                      f"[{symbol}] invalid marked level/timestamp; setup ignored safely.")
            return

        level_key = (symbol, strategy_name, f"{level:.10f}")
        with self._false_breakout_lock:
            if (level_key in self._seen_false_breakout_levels
                    or level_key in self._used_false_breakout_levels
                    or level_key in self._pending_false_breakouts):
                return
            self._seen_false_breakout_levels.add(level_key)
            self._pending_false_breakouts[level_key] = {
                "symbol": symbol, "strategy": strategy_name, "direction": direction,
                "level": level, "marked_time": confirm_time,
                "last_processed_candle_time": confirm_time,
                "validation_count": 0, "validated": False,
                # Close of the previous validation candle, tracked separately per pending
                # setup (None until validation candle #1 has been accepted).
                "prev_validation_close": None,
                "post_validation_count": 0, "armed": False,
                "pattern_low": float(signal_candle.get("pattern_low", signal_candle.get("low", level))),
                "pattern_high": float(signal_candle.get("pattern_high", signal_candle.get("high", level))),
                "level_strength": signal_candle.get("level_strength", 1),
                "level_touches": signal_candle.get("level_touches", 0),
                "reversal_candle_close": signal_candle.get("reversal_candle_close"),
                "confirmation_close": signal_candle.get("confirmation_close"),
            }

        self._log("info", "FALSE-BREAKOUT",
                  f"[{symbol}] {strategy_name}: marked {direction} level {smart_fmt(level)}; "
                  "progressive validation requires 3 consecutive closed candles: the 1st beyond the level, "
                  f"each next one {'higher' if direction == 'LONG' else 'lower'} than the previous close.")
        self._save_state()
        if self.notifier:
            self.notifier.send_custom_alert(
                f"[FALSE-BREAKOUT MARKED] {symbol} {direction} - {smart_fmt(level)}",
                "FALSE-BREAKOUT LEVEL MARKED\n"
                f"Symbol       : {symbol}\nStrategy     : {strategy_name}\n"
                f"Direction    : {direction}\nMarked level : {smart_fmt(level)}\n"
                f"Validation   : 3 consecutive candle closes - 1st {'above support' if direction == 'LONG' else 'below resistance'}, "
                f"2nd {'higher' if direction == 'LONG' else 'lower'} than the 1st close, "
                f"3rd {'higher' if direction == 'LONG' else 'lower'} than the 2nd close\n"
                f"Retest zone  : {self.false_breakout_proximity_pct * 100:.3f}%\n\n"
                "No trade is entered yet."
            )

    def _evaluate_sr_breakout_false_breakout(
        self, symbol: str, candle: dict,
        allow_detection: bool = False, allow_entry: bool = False
    ) -> bool:
        """Process pending S/R breakouts and detect all four S/R setup types."""
        try:
            candle_time = int(candle.get("time", 0) or 0)
            close = float(candle.get("close", 0.0))
            high = float(candle.get("high", 0.0))
            low = float(candle.get("low", 0.0))
            if candle_time <= 0 or min(close, high, low) <= 0:
                return False

            handled = False
            resolved_breakout_keys = set()

            # Resolve pending breakout confirmations first. A setup can only use
            # the next processed closed candle, and is consumed exactly once.
            with self._sr_breakout_lock:
                pending = [
                    (key, dict(item))
                    for key, item in self._pending_sr_breakouts.items()
                    if item.get("symbol") == symbol
                    and candle_time > int(item.get("detection_time", 0))
                ]

            for key, item in pending:
                with self._sr_breakout_lock:
                    current = self._pending_sr_breakouts.get(key)
                    if current is None or candle_time <= int(current.get("detection_time", 0)):
                        continue
                    self._pending_sr_breakouts.pop(key, None)
                    resolved_breakout_keys.add(key)

                level = float(item["level"])
                side = item["level_type"]
                direction = item["direction"]
                break_close = float(item.get("break_close", level))

                # v15: the confirmation must be the ADJACENT candle. If candles were missed
                # (gap/outage) the setup is stale and must not trade on a later candle.
                if candle_time - int(item.get("detection_time", 0)) > int(self._tf.secs * 1.5):
                    self._log("warning", "S/R-BREAKOUT",
                              f"[{symbol}] pending {item['strategy']} at {smart_fmt(level)} expired: "
                              f"confirmation candle t={candle_time} is not adjacent to break candle "
                              f"t={item.get('detection_time')} (missed candles).")
                    continue

                confirmed = (
                    close < break_close if side == "SUPPORT"
                    else close > break_close
                )

                if not confirmed:
                    reason = (
                        f"next candle did not close below previous break candle close "
                        f"{smart_fmt(break_close)}"
                        if side == "SUPPORT" else
                        f"next candle did not close above previous break candle close "
                        f"{smart_fmt(break_close)}"
                    )
                    self._log("warning", "S/R-BREAKOUT",
                              f"[{symbol}] cancelled {item['strategy']} at {smart_fmt(level)}: "
                              f"{reason}; close={smart_fmt(close)}.")
                    if self.notifier:
                        self.notifier.send_custom_alert(
                            f"[S/R BREAKOUT CANCELLED] {symbol} {direction} - {smart_fmt(level)}",
                            f"BREAKOUT CONFIRMATION FAILED\nSymbol: {symbol}\n"
                            f"Strategy: {item['strategy']}\nLevel: {smart_fmt(level)}\n"
                            f"Break candle close: {smart_fmt(item['break_close'])}\n"
                            f"Next candle close: {smart_fmt(close)}\nReason: {reason}"
                        )
                    continue

                handled = True
                self._log("info", "S/R-BREAKOUT",
                          f"[{symbol}] {item['strategy']} confirmed at {smart_fmt(level)} "
                          f"by next close {smart_fmt(close)}.")
                if self.notifier:
                    self.notifier.send_custom_alert(
                        f"[S/R BREAKOUT CONFIRMED] {symbol} {direction} - {smart_fmt(level)}",
                        f"BREAKOUT CONFIRMED\nSymbol: {symbol}\nStrategy: {item['strategy']}\n"
                        f"Direction: {direction}\nLevel: {smart_fmt(level)}\n"
                        f"Break candle close: {smart_fmt(item['break_close'])}\n"
                        f"Confirmation close: {smart_fmt(close)}"
                    )

                direction_enabled = self.enable_short if direction == "SHORT" else self.enable_long
                blocked_reason = None
                if not allow_entry:
                    blocked_reason = "live entry is not permitted for this candle/source or pipeline state"
                elif not direction_enabled:
                    blocked_reason = f"{direction} trading is disabled"
                elif symbol in self.active_trades:
                    blocked_reason = "an active trade already exists for this symbol"
                elif self.daily_loss_tracker.is_limit_reached():
                    blocked_reason = "daily loss limit is reached"
                elif self._post_exit_cooldown.get(symbol, 0) > 0:
                    blocked_reason = "post-exit cooldown is active"

                if blocked_reason:
                    self._log("warning", "S/R-BREAKOUT",
                              f"[{symbol}] confirmed {item['strategy']} not submitted: {blocked_reason}.")
                    if self.notifier:
                        self.notifier.send_custom_alert(
                            f"[S/R BREAKOUT NOT ENTERED] {symbol} {direction} - {smart_fmt(level)}",
                            f"Breakout was confirmed but not submitted.\nSymbol: {symbol}\n"
                            f"Strategy: {item['strategy']}\nLevel: {smart_fmt(level)}\n"
                            f"Reason: {blocked_reason}"
                        )
                    continue

                signal_candle = dict(candle)
                signal_candle.update({
                    "breakout_level": level,
                    "level_strength": item.get("level_strength", 1),
                    "level_touches": item.get("level_touches", 0),
                    "break_candle_close": item.get("break_close"),
                    "confirmation_close": close,
                })
                if direction == "SHORT":
                    signal_candle["pattern_high"] = item["breakout_high"]
                else:
                    signal_candle["pattern_low"] = item["breakout_low"]

                # Uses the existing sizing, wallet, position, order and safety flow.
                self._on_signal(
                    symbol, signal_candle, item["strategy"], None, direction, no_rsi=True
                )

            # Backfill may advance an already-pending confirmation, but must not
            # create new historical setups that could later become live entries.
            if not allow_detection or symbol in self.active_trades:
                return handled

            sr_manager = self.sr_managers.get(symbol)
            if sr_manager is None:
                return handled

            # Read the manager's current classifications without changing its
            # generation, strength, expiry, reclassification or persistence logic.
            with sr_manager._lock:
                supports = [
                    dict(level) for level in sr_manager.support_levels
                    if level.get("strength", 1) >= sr_manager.min_strength
                ]
                resistances = [
                    dict(level) for level in sr_manager.resistance_levels
                    if level.get("strength", 1) >= sr_manager.min_strength
                ]

            # S/R prices are now stable, so forget "already seen" false-breakout
            # marks once their level is gone (otherwise they would block forever).
            if supports or resistances:
                live = {f"{l['price']:.10f}" for l in supports + resistances}
                with self._false_breakout_lock:
                    self._seen_false_breakout_levels = {
                        k for k in self._seen_false_breakout_levels
                        if k[0] != symbol or k[2] in live
                        or k in self._pending_false_breakouts
                    }

            # Retain the existing breakout-candidate distance guard.
            distance_limit = close * 0.50

            # SUPPORT BREAKOUT -> SHORT: close strictly below support.
            if self.enable_short:
                for level_data in supports:
                    level = float(level_data["price"])
                    if abs(level - close) > distance_limit or close >= level:
                        continue
                    key = (symbol, "SUPPORT", f"{level:.10f}")
                    if key in resolved_breakout_keys:
                        continue
                    false_key = (symbol, "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG",
                                 f"{level:.10f}")
                    with self._false_breakout_lock:
                        false_pending = false_key in self._pending_false_breakouts
                    with self._sr_breakout_lock:
                        created = False
                        if key not in self._pending_sr_breakouts and not false_pending:
                            self._pending_sr_breakouts[key] = {
                                "symbol": symbol, "level_type": "SUPPORT",
                                "level": level, "direction": "SHORT",
                                "strategy": "SUPPORT_BREAKDOWN_SHORT",
                                "detection_time": candle_time, "break_close": close,
                                "breakout_high": high, "breakout_low": low,
                                "level_strength": level_data.get("strength", 1),
                                "level_touches": level_data.get("touches", 0),
                            }
                            created = True
                    if created:
                        self._log("info", "S/R-BREAKOUT",
                                  f"[{symbol}] support breakout pending at {smart_fmt(level)}; "
                                  "awaiting the next closed candle below the break candle close.")
                        if self.notifier:
                            self.notifier.send_custom_alert(
                                f"[S/R BREAKOUT PENDING] {symbol} SHORT - {smart_fmt(level)}",
                                f"SUPPORT BREAKOUT PENDING\nSymbol: {symbol}\nLevel: {smart_fmt(level)}\n"
                                f"Break close: {smart_fmt(close)}\n"
                                "Required next candle: close below the previous break candle close.\nNo order placed."
                            )

            # SUPPORT FALSE BREAKOUT -> LONG: low below AND close above.
            if self.enable_long and self.enable_false_breakout:
                near_supports, _ = sr_manager.get_levels_near_price(low, tolerance=0.02)
                for level_data in near_supports:
                    level = float(level_data["price"])
                    if not (low < level and close > level):
                        continue
                    breakout_key = (symbol, "SUPPORT", f"{level:.10f}")
                    with self._sr_breakout_lock:
                        breakout_pending = breakout_key in self._pending_sr_breakouts
                    if breakout_pending:
                        continue
                    signal_candle = dict(candle)
                    signal_candle.update({
                        "pattern_low": low, "pattern_high": high,
                        "breakout_level": level,
                        "level_strength": level_data.get("strength", 1),
                        "level_touches": level_data.get("touches", 0),
                        "reversal_candle_close": close, "confirmation_close": close,
                        "false_breakout_low": low,
                    })
                    self._register_false_breakout_level(
                        symbol, signal_candle, "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG", "LONG"
                    )
                    handled = True

            # RESISTANCE BREAKOUT -> LONG: close strictly above resistance.
            if self.enable_long:
                for level_data in resistances:
                    level = float(level_data["price"])
                    if abs(level - close) > distance_limit or close <= level:
                        continue
                    key = (symbol, "RESISTANCE", f"{level:.10f}")
                    if key in resolved_breakout_keys:
                        continue
                    false_key = (symbol, "RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT",
                                 f"{level:.10f}")
                    with self._false_breakout_lock:
                        false_pending = false_key in self._pending_false_breakouts
                    with self._sr_breakout_lock:
                        created = False
                        if key not in self._pending_sr_breakouts and not false_pending:
                            self._pending_sr_breakouts[key] = {
                                "symbol": symbol, "level_type": "RESISTANCE",
                                "level": level, "direction": "LONG",
                                "strategy": "RESISTANCE_BREAKOUT_LONG",
                                "detection_time": candle_time, "break_close": close,
                                "breakout_high": high, "breakout_low": low,
                                "level_strength": level_data.get("strength", 1),
                                "level_touches": level_data.get("touches", 0),
                            }
                            created = True
                    if created:
                        self._log("info", "S/R-BREAKOUT",
                                  f"[{symbol}] resistance breakout pending at {smart_fmt(level)}; "
                                  "awaiting the next closed candle above the break candle close.")
                        if self.notifier:
                            self.notifier.send_custom_alert(
                                f"[S/R BREAKOUT PENDING] {symbol} LONG - {smart_fmt(level)}",
                                f"RESISTANCE BREAKOUT PENDING\nSymbol: {symbol}\nLevel: {smart_fmt(level)}\n"
                                f"Break close: {smart_fmt(close)}\n"
                                "Required next candle: close above the previous break candle close.\nNo order placed."
                            )

            # RESISTANCE FALSE BREAKOUT -> SHORT: high above AND close below.
            if self.enable_short and self.enable_false_breakout:
                _, near_resistances = sr_manager.get_levels_near_price(high, tolerance=0.02)
                for level_data in near_resistances:
                    level = float(level_data["price"])
                    if not (high > level and close < level):
                        continue
                    breakout_key = (symbol, "RESISTANCE", f"{level:.10f}")
                    with self._sr_breakout_lock:
                        breakout_pending = breakout_key in self._pending_sr_breakouts
                    if breakout_pending:
                        continue
                    signal_candle = dict(candle)
                    signal_candle.update({
                        "pattern_low": low, "pattern_high": high,
                        "breakout_level": level,
                        "level_strength": level_data.get("strength", 1),
                        "level_touches": level_data.get("touches", 0),
                        "reversal_candle_close": close, "confirmation_close": close,
                        "false_breakout_high": high,
                    })
                    self._register_false_breakout_level(
                        symbol, signal_candle, "RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT", "SHORT"
                    )
                    handled = True

            return handled
        except Exception as exc:
            _log_exc("S/R-SETUPS", f"[{symbol}] unified S/R setup evaluation failed safely: {exc}")
            return False

    def _cancel_pending_false_breakout(self, key: Tuple[str, str, str], item: dict,
                                       reason: str, price: float) -> None:
        """Remove a pending setup atomically and issue at most one cancellation alert."""
        with self._false_breakout_lock:
            removed = self._pending_false_breakouts.pop(key, None)
        if removed is None:
            return
        symbol = item["symbol"]
        self._log("warning", "FALSE-BREAKOUT",
                  f"[{symbol}] cancelled {item['strategy']} level {smart_fmt(item['level'])}: {reason}")
        if self.notifier:
            self.notifier.send_custom_alert(
                f"[FALSE-BREAKOUT CANCELLED] {symbol} {item['direction']} - {smart_fmt(item['level'])}",
                "FALSE-BREAKOUT LEVEL CANCELLED\n"
                f"Symbol       : {symbol}\nStrategy     : {item['strategy']}\n"
                f"Direction    : {item['direction']}\nMarked level : {smart_fmt(item['level'])}\n"
                f"Closed price : {smart_fmt(price)}\nReason       : {reason}\n"
                f"Validation   : {item.get('validation_count', 0)}/3 consecutive candles"
            )

    def _check_pending_false_breakout(self, symbol: str, price_candle: dict,
                                      allow_entry: bool = True,
                                      closed_candle: bool = False) -> bool:
        """Mark -> progressive validation (3 closes) -> wait 3 closes -> retest -> normal entry flow."""
        if not self.enable_false_breakout or not closed_candle:
            return False
        try:
            price = float(price_candle.get("close", 0.0))
            candle_time = int(price_candle.get("time", 0) or 0)
            if price <= 0 or candle_time <= 0:
                return False

            with self._false_breakout_lock:
                pending_items = [
                    (key, dict(item)) for key, item in self._pending_false_breakouts.items()
                    if item.get("symbol") == symbol
                ]

            for key, item in pending_items:
                # Each completed candle timestamp may be processed only once per marked level.
                if candle_time <= int(item.get("last_processed_candle_time", item["marked_time"])):
                    continue

                level = float(item["level"])
                direction = item["direction"]
                tolerance = level * self.false_breakout_proximity_pct
                age = max(0, (candle_time - int(item["marked_time"])) // max(1, self._tf.secs))

                if age > self.false_breakout_level_max_age:
                    with self._false_breakout_lock:
                        self._pending_false_breakouts.pop(key, None)
                    self._log("info", "FALSE-BREAKOUT",
                              f"[{symbol}] expired {item['strategy']} level {smart_fmt(level)} after {age} candles.")
                    continue

                # Record this closed candle before applying any stage-specific counter.
                with self._false_breakout_lock:
                    current = self._pending_false_breakouts.get(key)
                    if current is None:
                        continue
                    current["last_processed_candle_time"] = candle_time

                if not item.get("validated", False):
                    # PROGRESSIVE VALIDATION
                    #   candle 1: close beyond the ORIGINAL level
                    #             (LONG: close > support | SHORT: close < resistance)
                    #   candle 2: close beyond candle 1's close
                    #   candle 3: close beyond candle 2's close
                    #             (LONG: strictly higher  | SHORT: strictly lower)
                    # Candle 2/3 must also remain beyond the original level.
                    prev_close = item.get("prev_validation_close")
                    n_next = int(item.get("validation_count", 0)) + 1  # which candle this is (1..3)
                    beyond_level = (price > level) if direction == "LONG" else (price < level)

                    if prev_close is None:
                        valid_close = beyond_level
                        fail_reason = (
                            "validation failed: candle 1 did not close "
                            f"{'above the original support' if direction == 'LONG' else 'below the original resistance'}"
                        )
                    else:
                        progressing = (price > prev_close) if direction == "LONG" else (price < prev_close)
                        valid_close = beyond_level and progressing
                        if not beyond_level:
                            fail_reason = (
                                f"validation failed: candle {n_next} close {smart_fmt(price)} is no longer "
                                f"{'above the original support' if direction == 'LONG' else 'below the original resistance'} "
                                f"{smart_fmt(level)}"
                            )
                        else:
                            fail_reason = (
                                f"validation failed: candle {n_next} close {smart_fmt(price)} did not close "
                                f"{'higher' if direction == 'LONG' else 'lower'} than previous validation "
                                f"candle close {smart_fmt(prev_close)}"
                            )

                    if not valid_close:
                        self._cancel_pending_false_breakout(key, item, fail_reason, price)
                        continue

                    with self._false_breakout_lock:
                        current = self._pending_false_breakouts.get(key)
                        if current is None:
                            continue
                        current["validation_count"] = n_next
                        current["prev_validation_close"] = price   # tracked per pending setup
                        validation_count = n_next
                        if validation_count >= 3:
                            current["validated"] = True
                            current["post_validation_count"] = 0
                    self._log("info", "FALSE-BREAKOUT-VALIDATION",
                              f"[{symbol}] {item['strategy']} validation {validation_count}/3: "
                              f"close={smart_fmt(price)} "
                              + (f"{'>' if direction == 'LONG' else '<'} level {smart_fmt(level)}"
                                 if prev_close is None else
                                 f"{'>' if direction == 'LONG' else '<'} previous close {smart_fmt(prev_close)} "
                                 f"(level {smart_fmt(level)})"))
                    if validation_count == 3:
                        self._log("info", "FALSE-BREAKOUT-VALIDATION",
                                  f"[{symbol}] {item['strategy']} level {smart_fmt(level)} validated; "
                                  "waiting for 3 additional closed candles before retest monitoring.")
                        if self.notifier:
                            self.notifier.send_custom_alert(
                                f"[FALSE-BREAKOUT VALIDATED] {symbol} {direction} - {smart_fmt(level)}",
                                f"{item['strategy']} validated after 3 progressive closed candles "
                                f"(each close {'higher' if direction == 'LONG' else 'lower'} than the previous).\n"
                                "Now waiting for 3 additional fully closed candles before retest monitoring."
                            )
                    continue

                # Count three NEW closed candles after validation; these are not reused.
                if int(item.get("post_validation_count", 0)) < 3:
                    with self._false_breakout_lock:
                        current = self._pending_false_breakouts.get(key)
                        if current is None:
                            continue
                        current["post_validation_count"] = int(current.get("post_validation_count", 0)) + 1
                        post_count = current["post_validation_count"]
                    self._log("info", "FALSE-BREAKOUT-WAIT",
                              f"[{symbol}] {item['strategy']} post-validation wait {post_count}/3 closed candles.")
                    if post_count == 3:
                        self._log("info", "FALSE-BREAKOUT-WAIT",
                                  f"[{symbol}] {item['strategy']} level {smart_fmt(level)} is eligible for retest monitoring.")
                    continue

                # Preserve original invalidation safeguard after validation/wait stage.
                invalid = ((direction == "LONG" and price < level - tolerance) or
                           (direction == "SHORT" and price > level + tolerance))
                if invalid:
                    self._cancel_pending_false_breakout(
                        key, item, "validated level invalidated by a completed candle close", price
                    )
                    continue

                # Preserve the original requirement that price must depart before it can retest.
                if abs(price - level) > tolerance:
                    if not item.get("armed"):
                        with self._false_breakout_lock:
                            current = self._pending_false_breakouts.get(key)
                            if current:
                                current["armed"] = True
                        self._log("info", "FALSE-BREAKOUT",
                                  f"[{symbol}] {item['strategy']} level {smart_fmt(level)} armed; "
                                  f"price moved away to {smart_fmt(price)}.")
                    continue

                if not item.get("armed"):
                    continue
                if not allow_entry:
                    continue
                if (symbol in self.active_trades or self.daily_loss_tracker.is_limit_reached()
                        or self._post_exit_cooldown.get(symbol, 0) > 0):
                    continue

                entry_candle = dict(price_candle)
                entry_candle.update({
                    "close": price, "breakout_level": level,
                    "pattern_low": item["pattern_low"], "pattern_high": item["pattern_high"],
                    "level_strength": item["level_strength"], "level_touches": item["level_touches"],
                    "reversal_candle_close": item.get("reversal_candle_close"),
                    "confirmation_close": item.get("confirmation_close"),
                    "false_breakout_retest": True,
                })
                self._log("info", "FALSE-BREAKOUT-ENTRY",
                          f"[{symbol}] {item['strategy']} {direction} retest: level={smart_fmt(level)}, "
                          f"close={smart_fmt(price)}; submitting normal trade flow.")
                self._on_signal(symbol, entry_candle, item["strategy"], None, direction, no_rsi=True)

                trade = self.active_trades.get(symbol)
                if trade and trade.get("strategy") == item["strategy"]:
                    with self._false_breakout_lock:
                        self._pending_false_breakouts.pop(key, None)
                        self._used_false_breakout_levels.add(key)
                    return True
            return False
        except Exception as exc:
            _log_exc("FALSE-BREAKOUT", f"[{symbol}] pending setup evaluation failed safely: {exc}")
            return False

    def _capital_allocation_for_strategy(self, strategy_name: str) -> float:
        """Return the latest virtual allocation; callers snapshot it for a new signal only."""
        with self._capital_lock:
            total_capital = max(0.0, float(self.trading_capital))
        mr_share = (self.mean_reversion_capital_pct / 100.0
                    if self.enable_mean_reversion else 0.0)
        mr_share = min(0.99, max(0.0, mr_share))
        if strategy_name == Z_STRATEGY_NAME:
            return total_capital * mr_share
        return total_capital * (1.0 - mr_share)

    def _log(self, level: str, tag: str, msg: str) -> None:
        _log(level, tag, msg)
        if self.on_log_callback:
            try:
                self.on_log_callback(f"[{tag}] {msg}", level)
            except Exception as e:
                _log_exc("LOG-CALLBACK", f"on_log_callback raised: {e}")

    # ================================================================
    #  CLOSING TRADES  (exchange-verified, reduce-only, never forgets a failed close)
    # ================================================================
    def _close_trade(self, symbol: str, trade: dict, reason: str,
                      exit_price: Optional[float] = None) -> None:
        # Atomically claim the close so two threads can never close the same trade twice.
        with self._trade_lock:
            if self.active_trades.get(symbol) is not trade or trade.get("_closing"):
                return
            if trade.get("close_failed") and time.time() < float(trade.get("next_close_retry", 0)):
                return   # a previous close failed; honour the retry back-off
            trade["_closing"] = True
        try:
            self._close_trade_impl(symbol, trade, reason, exit_price)
        finally:
            with self._trade_lock:
                trade.pop("_closing", None)

    def _local_exit_estimate(self, symbol: str, trade: dict, reason: str,
                              exit_price: Optional[float]) -> Optional[float]:
        if exit_price is not None and exit_price > 0:
            return float(exit_price)
        if reason == "TAKE_PROFIT" and trade.get("take_profit"):
            return float(trade["take_profit"])
        if reason == "STOP_LOSS" and trade.get("stop_loss"):
            return float(trade["stop_loss"])
        store = self.candle_store.get(symbol)
        if store:
            return float(list(store)[-1]["close"])
        return None

    def _close_trade_impl(self, symbol: str, trade: dict, reason: str,
                      exit_price: Optional[float] = None) -> None:
        try:
            direction = trade.get("direction", "SHORT")
            _log("info", "TRADE-CLOSE", f"Closing trade: {symbol} {direction} | Reason: {reason}")
            local_exit = self._local_exit_estimate(symbol, trade, reason, exit_price)

            if self.paper:
                self._finalize_closed_trade(symbol, trade, reason, local_exit, estimated=True)
                return

            res = self._exchange_close(symbol, trade)
            status = res.get("status")
            if status in ("closed", "already_flat"):
                fill_px = res.get("exit_price")
                pid = trade.get("product_id")
                if pid:
                    # leftover bracket orders must not survive the position
                    self.rest.cancel_bracket_tp(pid)
                if status == "already_flat":
                    self._log("warning", "TRADE-CLOSE",
                              f"[{symbol}] exchange position was already flat (exchange TP/SL "
                              f"or manual close) - NO close order sent; finalising local record.")
                self._finalize_closed_trade(
                    symbol, trade, reason, fill_px if fill_px else local_exit,
                    estimated=not bool(fill_px))
                return

            # ---- the exchange close FAILED: keep the record, keep protection, retry, alert ----
            attempts = int(trade.get("close_attempts", 0)) + 1
            delay = min(CLOSE_RETRY_BASE_DELAY * (2 ** (attempts - 1)), CLOSE_RETRY_MAX_DELAY)
            trade["close_attempts"] = attempts
            trade["close_failed"] = True
            trade["close_pending_reason"] = reason
            trade["close_exit_hint"] = local_exit
            trade["next_close_retry"] = time.time() + delay
            self._log("error", "TRADE-CLOSE",
                      f"[{symbol}] exchange close FAILED (attempt {attempts}): {res.get('detail')}. "
                      f"Local trade record KEPT, exchange SL stays armed, retry in {delay}s.")
            if attempts >= CLOSE_ALERT_AFTER_ATTEMPTS:
                self._critical_alert(
                    f"CLOSE_FAILED_{symbol}",
                    f"{symbol} {direction} could NOT be closed ({attempts} attempts)",
                    f"Symbol: {symbol}\nDirection: {direction}\nReason requested: {reason}\n"
                    f"Last error: {res.get('detail')}\n"
                    f"The position is still tracked and protected by the exchange stop-loss "
                    f"({smart_fmt(trade.get('exchange_sl'))}). The bot keeps retrying every "
                    f"{CLOSE_RETRY_MAX_DELAY}s max. MANUAL CHECK RECOMMENDED.")
            self._save_state()
        except Exception as e:
            _log_exc("TRADE-CLOSE",
                     f"Unexpected error while closing {symbol} - trade record KEPT for retry: {e}")
            trade["close_failed"] = True
            trade["close_attempts"] = int(trade.get("close_attempts", 0)) + 1
            trade["close_pending_reason"] = reason
            trade["next_close_retry"] = time.time() + CLOSE_RETRY_BASE_DELAY

    def _exchange_close(self, symbol: str, trade: dict) -> dict:
        """Verify the REAL exchange position, close it with reduce-only market orders and
        confirm it is flat. Returns {'status': 'closed'|'already_flat'|'failed', ...}."""
        pid = trade.get("product_id")
        if not pid:
            return {"status": "failed", "detail": "no product_id on trade record"}
        direction = trade.get("direction", "SHORT")
        local_size = int(trade.get("size") or 0)
        priced_notional, priced_qty, total_filled = 0.0, 0, 0

        for attempt in range(1, 4):
            pos = self.rest.get_position(pid)
            if pos is None:
                return {"status": "failed", "detail": "exchange position could not be read"}
            actual = int(pos["size"])
            if actual == 0:
                px = (priced_notional / priced_qty) if priced_qty > 0 else None
                return {"status": "closed" if total_filled > 0 else "already_flat",
                        "exit_price": px, "filled": total_filled}
            actual_dir = "LONG" if actual > 0 else "SHORT"
            if actual_dir != direction:
                self._critical_alert(
                    f"DIR_MISMATCH_{symbol}",
                    f"{symbol} position direction mismatch",
                    f"Local trade says {direction} but the exchange holds {actual} contracts "
                    f"({actual_dir}). NO close order sent (it could flip the position). "
                    f"Manual intervention required.")
                return {"status": "failed", "detail": f"direction mismatch local={direction} exchange={actual}"}
            size = abs(actual)
            if local_size > 0 and size > local_size:
                self._critical_alert(
                    f"EXTRA_SIZE_{symbol}",
                    f"{symbol} exchange position larger than tracked size",
                    f"Exchange={size} contracts, bot-tracked={local_size}. Closing only the tracked "
                    f"{local_size}; the remainder stays open and unmanaged. Check manually.")
                size = local_size
            side = "buy" if direction == "SHORT" else "sell"
            cid = self._new_client_id("close")
            r = self.rest.close_position(pid, size, side, client_order_id=cid, symbol=symbol)
            st = r.get("status")
            if st == "rejected":
                self._log("error", "TRADE-CLOSE", f"[{symbol}] close order rejected (attempt {attempt}): {r.get('detail')}")
                time.sleep(1.0)
                continue
            if st == "unknown":
                # Do NOT blindly resend: re-read the position first (loop top). reduce-only
                # guarantees a duplicate can only ever reduce, never reverse.
                self._log("warning", "TRADE-CLOSE", f"[{symbol}] close order outcome unknown - re-checking position")
                time.sleep(2.0)
                continue
            order = r.get("order") or {}
            oid = order.get("id")
            det = self.rest.wait_for_fill_detail(oid, symbol) if oid else {"complete": False, "filled": 0, "avg_price": None}
            if not det["complete"] and oid:
                det = self.rest.cancel_and_settle(oid, pid, symbol)
            f, px = int(det.get("filled", 0)), det.get("avg_price")
            if f > 0:
                total_filled += f
                if px:
                    priced_notional += f * px
                    priced_qty += f
        time.sleep(0.5)
        pos = self.rest.get_position(pid)
        if pos is not None and int(pos["size"]) == 0:
            px = (priced_notional / priced_qty) if priced_qty > 0 else None
            return {"status": "closed", "exit_price": px, "filled": total_filled}
        remaining = abs(int(pos["size"])) if pos is not None else None
        if remaining:
            trade["size"] = remaining     # keep tracking what is really left
        return {"status": "failed",
                "detail": f"position not flat after close attempts (remaining={remaining})"}

    def _finalize_closed_trade(self, symbol: str, trade: dict, reason: str,
                                exit_price: Optional[float], estimated: bool = False) -> None:
        """Book P&L (fill-based), update capital/daily loss, notify, clean up, start cooldown."""
        try:
            entry = float(trade["entry"])
            direction = trade.get("direction", "SHORT")
            size = int(trade.get("size_original") or trade.get("size") or 0)
            lot = float(trade.get("lot_size") or self._lot_for(symbol))
            sign = 1.0 if direction == "LONG" else -1.0
            if exit_price and exit_price > 0 and size > 0:
                trade_pnl = (float(exit_price) - entry) * sign * size * lot
            else:
                trade_pnl = 0.0
            balance_before_entry = trade.get("balance_before_entry")
            with self._capital_lock:
                old_cap = self.trading_capital
            if balance_before_entry is None or balance_before_entry <= 0:
                balance_before_entry = old_cap

            new_cap = old_cap + trade_pnl
            if not self.paper:
                others_open = [s for s, t in list(self.active_trades.items())
                               if s != symbol and isinstance(t, dict)]
                if not others_open:
                    time.sleep(1.0)
                    wallet = self.rest.get_wallet_balance()
                    if wallet is not None and wallet > 0:
                        _log("info", "TRADE-CLOSE",
                             f"[{symbol}] flat: capital re-synced to wallet ${wallet:,.2f} "
                             f"(fill-based P&L ${trade_pnl:,.2f}; difference = fees/funding)")
                        new_cap = wallet
                    else:
                        _log("warning", "TRADE-CLOSE", f"[{symbol}] wallet balance unavailable; using fill-based capital")
            with self._capital_lock:
                self.trading_capital = new_cap
            self.daily_loss_tracker.update_capital(new_cap)
            if self.notifier and not self.paper:
                try:
                    self.notifier.send_capital_update(old_balance=old_cap, new_balance=new_cap,
                                                       reason=f"TRADE_CLOSED_{reason}")
                except Exception as e:
                    _log_exc("TRADE-CLOSE", f"capital email failed: {e}")

            trade["close_reason"] = reason
            trade["close_time"] = datetime.now(timezone.utc).isoformat()
            trade["realized_pnl"] = trade_pnl
            trade["balance_before_entry"] = balance_before_entry
            trade["balance_at_close"] = new_cap
            trade["exit_estimated"] = bool(estimated)
            if exit_price is not None:
                trade["exit_price"] = float(exit_price)

            if reason in ("TAKE_PROFIT", "ST_EXIT"):
                self.tp_events.append({
                    "time": datetime.now(timezone.utc).isoformat(),
                    "symbol": symbol, "entry": entry,
                    "take_profit": exit_price or trade.get("take_profit"), "direction": direction,
                    "realized_pnl": trade_pnl, "reason": reason,
                    "balance_before_entry": balance_before_entry,
                    "balance_at_close": new_cap,
                })
            else:
                self.sl_events.append({
                    "time": datetime.now(timezone.utc).isoformat(),
                    "symbol": symbol, "entry": entry,
                    "stop_loss": exit_price or trade.get("stop_loss"), "direction": direction,
                    "realized_pnl": trade_pnl,
                    "balance_before_entry": balance_before_entry,
                    "balance_at_close": new_cap,
                })

            self.daily_loss_tracker.update_with_realized_pnl(trade_pnl)
            _log("info", "TRADE-CLOSE",
                 f"Trade Closed: {symbol} {direction} | Reason: {reason} | "
                 f"Exit: {smart_fmt(exit_price) if exit_price else 'N/A'}"
                 f"{' (ESTIMATED)' if estimated else ''} | Size: {size} x lot {lot} | "
                 f"Trade PnL: ${trade_pnl:.2f} | {self.daily_loss_tracker.status()}")

            if self.notifier:
                try:
                    if reason == "ST_EXIT":
                        ep = trade.get("exit_price", entry)
                        self.notifier.send_supertrend_exit(
                            symbol=symbol, direction=direction, entry=entry,
                            exit_price=ep if ep else entry, realized_pnl=trade_pnl,
                            timeframe=self.timeframe, mode="PAPER" if self.paper else "LIVE")
                    else:
                        trade_copy = trade.copy()
                        trade_copy["symbol"] = symbol
                        self.notifier.send_trade_closed(trade_copy, reason, trade_pnl)
                except Exception as e:
                    _log_exc("TRADE-CLOSE", f"Notifier error while closing {symbol} (trade still closed correctly): {e}")
        except Exception as e:
            _log_exc("TRADE-CLOSE", f"Error while booking closed trade {symbol}: {e}")
        finally:
            self._cleanup_trade(symbol)
            self._start_post_exit_cooldown(symbol)

    def _finalize_external_close(self, symbol: str, trade: dict) -> None:
        """The exchange is flat but we still hold a record: bracket TP/SL fired (or manual close)."""
        with self._trade_lock:
            if self.active_trades.get(symbol) is not trade or trade.get("_closing"):
                return
            trade["_closing"] = True
        try:
            direction = trade.get("direction", "SHORT")
            tp = float(trade.get("take_profit") or 0.0)
            xsl = float(trade.get("exchange_sl") or 0.0)
            fc = self._forming_candle.get(symbol)
            last_closed = None
            store = self.candle_store.get(symbol)
            if store:
                last_closed = store[-1]
            ref = fc or last_closed
            reason, px = "EXCHANGE_CLOSED", self._last_price(symbol)
            if ref:
                if direction == "SHORT":
                    if tp > 0 and ref["low"] <= tp and not trade.get("st_mode"):
                        reason, px = "TAKE_PROFIT", tp
                    elif xsl > 0 and ref["high"] >= xsl:
                        reason, px = "STOP_LOSS", xsl
                else:
                    if tp > 0 and ref["high"] >= tp and not trade.get("st_mode"):
                        reason, px = "TAKE_PROFIT", tp
                    elif xsl > 0 and ref["low"] <= xsl:
                        reason, px = "STOP_LOSS", xsl
            self._critical_alert(
                f"EXT_CLOSE_{symbol}",
                f"{symbol} {direction} closed on the exchange (bracket/manual)",
                f"The exchange position is flat but the bot still tracked it. Inferred reason: {reason}. "
                f"Exit price is an ESTIMATE ({smart_fmt(px)}) - check the Delta fill history for the "
                f"exact P&L. Local record finalised.")
            self.rest.cancel_bracket_tp(trade["product_id"]) if trade.get("product_id") else None
            self._finalize_closed_trade(symbol, trade, reason, px, estimated=True)
        finally:
            with self._trade_lock:
                trade.pop("_closing", None)

    def _cleanup_trade(self, symbol: str) -> None:
        with self._trade_lock:
            self.active_trades.pop(symbol, None)
        self._log("info", "CLEANUP", f"Trade record removed for {symbol}")
        self._save_state()

    def _start_post_exit_cooldown(self, symbol: str) -> None:
        self._post_exit_cooldown[symbol] = POST_EXIT_COOLDOWN_CANDLES
        # the candle during which the exit happened never counts towards the cooldown
        self._cooldown_start_time[symbol] = int(self._last_closed_time.get(symbol, 0))
        self._log(
            "info", "COOLDOWN",
            f"[{symbol}] Post-exit cooldown STARTED - will skip strategy evaluation "
            f"for the next {POST_EXIT_COOLDOWN_CANDLES} complete closed candle(s) after the exit candle."
        )
        self._save_state()

    def _tick_post_exit_cooldown(self, symbol: str, candle_time: int) -> bool:
        """Advance the cooldown for one closed candle. Returns True when evaluation of THIS
        candle must be skipped. The exit candle itself never counts; the next
        POST_EXIT_COOLDOWN_CANDLES closed candles are skipped, then trading resumes."""
        remaining = self._post_exit_cooldown.get(symbol, 0)
        if remaining <= 0:
            return False
        if candle_time <= self._cooldown_start_time.get(symbol, 0):
            return True
        remaining -= 1
        self._post_exit_cooldown[symbol] = max(0, remaining)
        if remaining > 0:
            self._log("info", "COOLDOWN",
                      f"[{symbol}] Post-exit cooldown WAITING - {remaining} more closed candle(s) "
                      f"to skip after this one.")
        else:
            self._log("info", "COOLDOWN",
                      f"[{symbol}] Post-exit cooldown COMPLETE - evaluation resumes on the next closed candle.")
        return True

    def _check_supertrend_conditions(self, symbol: str, closed_candles: List[dict]) -> None:
        trade = self.active_trades.get(symbol)
        if not trade or "_reserved" in trade:
            return

        direction = trade.get("direction", "SHORT")
        entry = trade.get("entry", 0)
        st_mode = trade.get("st_mode", False)

        if len(closed_candles) < ST2_LENGTH + 2:
            return

        bearish_now = both_supertrends_bearish(closed_candles)
        bullish_now = both_supertrends_bullish(closed_candles)

        if not st_mode:
            confirmed = (
                (direction == "SHORT" and bearish_now) or
                (direction == "LONG" and bullish_now)
            )
            if confirmed:
                st1_val, st2_val = get_supertrend_values(closed_candles)
                trade["st_mode"] = True
                trade["st_confirmed_at"] = datetime.now(timezone.utc).isoformat()

                if not self.paper:
                    pid = trade.get("product_id")
                    if pid and not trade.get("local_exit_only", False):
                        # The fixed TP leaves; the protective STOP-LOSS must NOT. The exchange
                        # cancels TP+SL together, so re-arm an SL-only bracket right away.
                        self.rest.cancel_bracket_tp(pid)
                        trade["protected"] = False
                        trade["bracket_tp_ok"] = False
                    if not trade.get("protected", False):
                        if not self._ensure_protection(symbol, trade):
                            self._critical_alert(
                                f"ST_NO_SL_{symbol}",
                                f"{symbol} SuperTrend mode: stop-loss NOT armed on exchange",
                                "The exchange SL could not be re-armed after the TP was cancelled. "
                                "The reconcile loop retries every "
                                f"{RECONCILE_INTERVAL}s; check the position manually.")

                trend_label = "STRONG DOWN TREND" if direction == "SHORT" else "STRONG UP TREND"
                print()
                print(f"  [SUPERTREND CONFIRMED] {symbol} {trend_label}")
                print(f"    Both ST(14,2) + ST(21,1) {'RED' if direction == 'SHORT' else 'GREEN'}")
                print(f"    Entry        : {smart_fmt(entry)}")
                print(f"    ST(14,2) val : {smart_fmt(st1_val) if st1_val else 'N/A'}")
                print(f"    ST(21,1) val : {smart_fmt(st2_val) if st2_val else 'N/A'}")
                print(f"    TP CHANGED -> Will exit when BOTH SuperTrends reverse direction")
                print(f"    Exchange emergency SL stays armed at {smart_fmt(trade.get('exchange_sl'))}")
                print()

                _log("info", "ST-CONFIRM", f"[{symbol}] {direction} trade - Both SuperTrends confirmed.")
                self._save_state()

                if self.notifier:
                    self.notifier.send_supertrend_strong(
                        symbol=symbol, direction=direction, entry=entry,
                        new_tp=0.0, st1=st1_val or 0.0, st2=st2_val or 0.0,
                        timeframe=self.timeframe, mode="PAPER" if self.paper else "LIVE",
                    )

        else:
            reversed_trend = (
                (direction == "SHORT" and bullish_now) or
                (direction == "LONG" and bearish_now)
            )
            if reversed_trend:
                _log("info", "ST-EXIT", f"[{symbol}] {direction} - Both SuperTrends REVERSED.")
                st_exit_price = closed_candles[-1]["close"] if closed_candles else None
                print()
                print(f"  [ST REVERSAL EXIT] {symbol} {direction}")
                flip_label = "both GREEN" if direction == "SHORT" else "both RED"
                print(f"    SuperTrends flipped {flip_label} - closing position")
                print(f"    Exit reference close: {smart_fmt(st_exit_price) if st_exit_price else 'N/A'}")
                print()
                self._close_trade(symbol, trade, "ST_EXIT", exit_price=st_exit_price)

    # ================================================================
    #  STARTUP SEQUENCE
    # ================================================================

    def start(self) -> None:
        self.running = True
        self._print_banner()

        self._log("info", "STARTUP", "STEP  1/15: Validating configuration...")
        if self.trading_capital <= 0:
            self._log("error", "STARTUP",
                       "Aborting: trading_capital must be > 0. The bot cannot size "
                       "trades or evaluate the daily loss limit with $0 capital.")
            self.running = False
            return
        if self.user_lot_size <= 0:
            self._log("error", "STARTUP",
                       "Aborting: user_lot_size must be > 0. The bot cannot convert "
                       "coin quantity to contracts without a valid lot size.")
            self.running = False
            return

        self._log("info", "STARTUP", "STEP  2/15: Logging and error handling ready.")
        self._log("info", "STARTUP", "STEP  3/15: Initializing REST API client...")
        warm_up_connection()
        if not self.paper:
            profile = self.rest.verify_account()
            if profile is None:
                self._log("error", "STARTUP", "Authentication failed. Aborting.")
                self.running = False
                return

        self._log("info", "STARTUP", "STEP  4/15: Loading product catalogue and resolving symbols...")
        raw_map = self.rest.fetch_product_map()
        if not raw_map:
            self._log("error", "STARTUP", "Product catalogue empty. Aborting.")
            self.running = False
            return
        self.product_map = raw_map

        raw_syms = self.config.get("symbols", [])
        if not raw_syms:
            raw_syms = self.rest.get_top_symbols(
                self.product_map, mode="volatile", limit=5, perp_only=True
            ) or []

        validator = SymbolValidator(self.product_map)
        self.symbols = validator.validate_list(raw_syms)
        if not self.symbols:
            self._log("error", "STARTUP", "No valid symbols. Aborting.")
            self.running = False
            return

        for sym in self.symbols:
            self.candle_store[sym] = deque(maxlen=500)
            self.sr_managers[sym] = SRLevelManager(symbol=sym, notifier=self.notifier)
            self._forming_candle[sym] = None
            self._last_closed_time[sym] = 0
            self._candle_locks[sym] = threading.Lock()
            self._post_exit_cooldown[sym] = 0
            self._cooldown_start_time[sym] = 0

        if not self.paper:
            for sym in self.symbols:
                pid = self.product_map.get(sym)
                if pid:
                    self.rest.set_leverage(pid, self.leverage)

        self._print_startup_summary()

        self._log("info", "STARTUP", "STEP  5/15: Fetching historical OHLCV data for all symbols...")
        self._log("info", "STARTUP", "STEP  6/15: Storing historical closed candles...")
        self._fetch_historical_candles()

        # Restart recovery: restore persisted trade/strategy state, then reconcile with the
        # exchange BEFORE any live candle can trigger a trade.
        self._load_state()
        if not self.paper:
            self._startup_reconcile()

        self._log("info", "STARTUP", "STEP  7/15: Running initial Support/Resistance detection on historical data...")
        # Historical seeding can discover many levels. Suppress individual event
        # emails here; the single startup digest below contains the final S/R map.
        saved_sr_notifiers = {}
        for _sym, _manager in self.sr_managers.items():
            saved_sr_notifiers[_sym] = _manager.notifier
            _manager.notifier = None
        try:
            self._run_initial_sr_detection()
        finally:
            for _sym, _manager in self.sr_managers.items():
                _manager.notifier = saved_sr_notifiers.get(_sym)

        sr_levels_for_email: Dict[str, Dict[str, List[dict]]] = {}
        for sym in self.symbols:
            sr_manager = self.sr_managers.get(sym)
            if sr_manager:
                with sr_manager._lock:
                    sr_levels_for_email[sym] = {
                        "supports": [dict(l) for l in sr_manager.support_levels],
                        "resistances": [dict(l) for l in sr_manager.resistance_levels],
                    }

        if self.notifier:
            self.notifier.send_startup_report(
                self.config, self.symbols, sr_levels_for_email
            )

        self._log("info", "STARTUP", "STEP  8/15: Validating indicator/strategy data readiness...")
        self._validate_indicator_readiness()

        self._start_time = time.time()

        self._start_candle_workers()
        self._log("info", "STARTUP", "STEP  9/15: Initializing WebSocket manager...")
        self.ws_manager = DeltaWebSocket()
        self._wire_ws_callbacks(self.ws_manager)
        ws_symbols = [to_ws_symbol(sym) for sym in self.symbols]
        self.ws_manager.subscribe(self.timeframe, ws_symbols)

        self._log("info", "STARTUP", "STEP 10/15: Connecting WebSocket...")
        self.ws_manager.start()
        connected = self._ws_connected_event.wait(timeout=STARTUP_WS_CONNECT_TIMEOUT)
        if connected:
            self._log("info", "STARTUP", "WebSocket connection CONFIRMED.")
        else:
            self._log("warning", "STARTUP",
                       f"WebSocket did not confirm connection within {STARTUP_WS_CONNECT_TIMEOUT}s - "
                       f"continuing startup; the WS reconnect loop and the watchdog "
                       f"(started at the end of this sequence) will keep trying and will "
                       f"alert if the feed stays down.")

        self._log("info", "STARTUP", "STEP 11/15: Waiting for subscription confirmation from server...")
        subscribed = self._ws_subscribed_event.wait(timeout=STARTUP_SUBSCRIBE_CONFIRM_TIMEOUT)
        if subscribed:
            self._log("info", "STARTUP", "Subscription CONFIRMED by server.")
        else:
            self._log("warning", "STARTUP",
                       f"No explicit subscription confirmation received within "
                       f"{STARTUP_SUBSCRIBE_CONFIRM_TIMEOUT}s - some feeds push data "
                       f"without a separate ack message; continuing and relying on "
                       f"step 12's live-data check instead.")

        self._log("info", "STARTUP", "STEP 12/15: Waiting for first live candle data from all symbols...")
        got_live_data = self._first_live_data_event.wait(timeout=STARTUP_LIVE_DATA_TIMEOUT)
        if got_live_data:
            self._log("info", "STARTUP", "Live candle data CONFIRMED for all monitored symbols.")
        else:
            missing = [s for s in self.symbols if s not in self._symbols_with_live_data]
            self._log("warning", "STARTUP",
                       f"Live data not yet confirmed for all symbols within "
                       f"{STARTUP_LIVE_DATA_TIMEOUT}s "
                       f"({len(self._symbols_with_live_data)}/{len(self.symbols)} reporting, "
                       f"missing: {missing}) - proceeding anyway; the watchdog will "
                       f"monitor these symbols and trigger automatic recovery if the "
                       f"feed genuinely stays silent.")

        self._log("info", "STARTUP", "STEP 13/15: Forming-candle state is being populated by the live feed.")

        self._pipeline_ready.set()
        self._log("info", "STARTUP", "STEP 14/15: Data pipeline healthy - STRATEGY EVALUATION ENABLED.")

        self._log("info", "STARTUP", "STEP 15/15: Starting watchdog and background health monitoring...")
        self._start_watchdog()
        self._start_reconcile_thread()

        self._log("info", "STARTUP", "Startup sequence complete - bot is fully operational.")

    def stop(self) -> None:
        self.running = False
        self._workers_stop.set()
        self._watchdog_stop.set()
        if self._watchdog_thread and self._watchdog_thread.is_alive():
            self._watchdog_thread.join(timeout=5.0)
        if self._reconcile_thread and self._reconcile_thread.is_alive():
            self._reconcile_thread.join(timeout=5.0)
        if self.ws_manager:
            self.ws_manager.stop()
        self._save_state()
        open_live = [s for s, t in self.active_trades.items() if isinstance(t, dict) and not self.paper]
        if open_live:
            self._log("warning", "BOT",
                      f"Bot stopped with OPEN positions {open_live}. They are NOT closed; their "
                      f"exchange-side stop-loss/TP stay armed. State saved to {self.state_file} "
                      f"for reconciliation on the next start.")
        self._log("info", "BOT", "Bot stopped.")

    def _fetch_historical_candles(self) -> None:
        self._log("info", "CANDLES", f"Loading {CANDLE_LIMIT} candles x {self.timeframe} for {len(self.symbols)} symbol(s)")
        tf_secs = self._tf.secs

        for sym in self.symbols:
            try:
                raw_candles = self.rest.get_candles_with_retry(sym, self.api_resolution, CANDLE_LIMIT)
                if not raw_candles:
                    self._log("warning", "CANDLES", f"  [WARN] {sym}: 0 candles after retries.")
                    continue

                normalized: List[dict] = []
                for row in raw_candles:
                    ts = normalize_timestamp_to_seconds(row.get("time"))
                    if ts is None:
                        continue
                    c = dict(row)
                    c["time"] = ts
                    if validate_candle(c, sym):
                        normalized.append(c)

                dedup: Dict[int, dict] = {}
                for c in normalized:
                    dedup[c["time"]] = c
                sorted_candles = sorted(dedup.values(), key=lambda x: x["time"])

                if not sorted_candles:
                    self._log("warning", "CANDLES", f"  [WARN] {sym}: no valid candles after normalization.")
                    continue

                now_ts = time.time()
                confirmed_closed = [
                    c for c in sorted_candles
                    if (c["time"] + tf_secs) <= now_ts
                ]

                if not confirmed_closed:
                    self._log("warning", "CANDLES", f"  [WARN] {sym}: no confirmed closed candles (all excluded as forming).")
                    continue

                for c in confirmed_closed:
                    self.candle_store[sym].append(c)

                self._last_closed_time[sym] = confirmed_closed[-1]["time"]
                self._log("info", "CANDLES",
                          f"  [OK] {sym}: {len(confirmed_closed)} confirmed closed candles loaded | "
                          f"last_close={smart_fmt(confirmed_closed[-1]['close'])} | t={confirmed_closed[-1]['time']}")

            except Exception as e:
                _log_exc("CANDLES", f"  [ERROR] {sym}: historical load failed, continuing with other symbols: {e}")

    def _run_initial_sr_detection(self) -> None:
        self._log("info", "S/R-INIT", f"Starting historical S/R detection for {len(self.symbols)} symbol(s)")

        for idx, sym in enumerate(self.symbols, start=1):
            store = self.candle_store.get(sym)
            sr_manager = self.sr_managers.get(sym)

            self._log("info", "S/R-INIT",
                      f"Processing progress: symbol {idx}/{len(self.symbols)} -> {sym}")

            if not store:
                self._log("info", "S/R-INIT", f"[{sym}] No historical candles stored - skipping initial S/R detection.")
                continue
            if not sr_manager:
                self._log("warning", "S/R-INIT", f"[{sym}] No S/R manager found for symbol - skipping historical S/R detection.")
                continue

            confirmed_closed = list(store)
            self._log("info", "S/R-INIT",
                      f"[{sym}] Started | Candles={len(confirmed_closed)}")

            try:
                sr_manager.update_levels(confirmed_closed, initializing=True)
            except Exception as e:
                _log_exc("S/R-INIT", f"[{sym}] historical S/R detection failed: {e}")

            with sr_manager._lock:
                support_snapshot = sorted(sr_manager.support_levels, key=lambda x: x["price"])
                resistance_snapshot = sorted(sr_manager.resistance_levels, key=lambda x: x["price"])

            if support_snapshot:
                support_str = ", ".join(
                    f"{smart_fmt(l['price'])} ({'*' * l['strength']}, touches={l['touches']})"
                    for l in support_snapshot[:5]
                )
                if len(support_snapshot) > 5:
                    support_str += f", ... and {len(support_snapshot) - 5} more"
                self._log("debug", "S/R-INIT", f"[{sym}] SUPPORT levels: {support_str}")

            if resistance_snapshot:
                resistance_str = ", ".join(
                    f"{smart_fmt(l['price'])} ({'*' * l['strength']}, touches={l['touches']})"
                    for l in resistance_snapshot[:5]
                )
                if len(resistance_snapshot) > 5:
                    resistance_str += f", ... and {len(resistance_snapshot) - 5} more"
                self._log("debug", "S/R-INIT", f"[{sym}] RESISTANCE levels: {resistance_str}")

        self._log("info", "S/R-INIT",
                  f"Completed successfully - historical S/R detection finished for all {len(self.symbols)} symbol(s)")

    def _validate_indicator_readiness(self) -> None:
        min_rsi = RSI_MIN_CANDLES
        min_st = ST2_LENGTH + 2
        for sym in self.symbols:
            historical = list(self.candle_store.get(sym, []))
            if self.enable_mean_reversion:
                z_metrics = calculate_price_zscore(historical)
                self._z_last_eval_time[sym] = (z_metrics["timestamp"] if z_metrics
                                               else (int(historical[-1]["time"]) if historical else 0))
                if z_metrics:
                    self._log("info", "Z-INIT",
                              f"[{sym}] mean-reversion historical seed | n={z_metrics['count']} "
                              f"close={smart_fmt(z_metrics['close'])} mean={smart_fmt(z_metrics['mean'])} "
                              f"std={smart_fmt(z_metrics['std'])} Z={z_metrics['z']:.4f}; "
                              "will only consider new closed candles for entries.")
                else:
                    self._log("warning", "Z-INIT",
                              f"[{sym}] mean-reversion waiting for {Z_LOOKBACK} valid completed candles "
                              f"(currently {len(historical)}).")
            have = len(self.candle_store.get(sym, []))
            rsi_ok = have >= min_rsi
            st_ok = have >= min_st
            if rsi_ok and st_ok:
                self._log("info", "INDICATOR-INIT",
                          f"[{sym}] {have} candles available - sufficient for RSI({RSI_PERIOD}) "
                          f"and both SuperTrends on first evaluation.")
            else:
                missing = []
                if not rsi_ok:
                    missing.append(f"RSI needs >= {min_rsi} (have {have})")
                if not st_ok:
                    missing.append(f"SuperTrend needs >= {min_st} (have {have})")
                self._log("warning", "INDICATOR-INIT",
                          f"[{sym}] insufficient historical candles for some indicators: "
                          f"{'; '.join(missing)}. The bot will keep running and these "
                          f"indicators will simply return 'not enough data' (safely "
                          f"blocking related signals) until enough live candles close.")

    def _wire_ws_callbacks(self, ws: DeltaWebSocket) -> None:
        ws.set_candle_callback(self._on_ws_candle)
        ws.set_connected_callback(self._on_ws_connected)
        ws.set_disconnected_callback(self._on_ws_disconnected)
        ws.set_error_callback(self._on_ws_error)
        ws.set_reconnect_callback(self._on_ws_reconnect)
        ws.set_subscribed_callback(self._on_ws_subscribed)

    # ----------------------------------------------------------------
    #  Candle workers: the WebSocket thread only enqueues; real work
    #  (strategy evaluation, orders, REST calls) runs on one worker per symbol.
    # ----------------------------------------------------------------
    def _start_candle_workers(self) -> None:
        self._workers_stop.clear()
        for sym in self.symbols:
            if sym in self._candle_queues:
                continue
            q = queue.Queue()
            self._candle_queues[sym] = q
            t = threading.Thread(
                target=self._symbol_worker, args=(sym, q), daemon=True,
                name=f"CandleWorker-{sym}",
            )
            self._worker_threads[sym] = t
            t.start()
        self._log("info", "WORKER", f"Started {len(self.symbols)} candle worker thread(s)")

    def _symbol_worker(self, symbol: str, q) -> None:
        while not self._workers_stop.is_set():
            try:
                candle = q.get(timeout=1.0)
            except queue.Empty:
                continue
            try:
                self.process_candle(symbol, candle)
            except Exception as e:
                _log_exc("WORKER", f"[{symbol}] worker error (worker keeps running): {e}")

    def _enqueue_candle(self, symbol: str, candle: dict) -> None:
        q = self._candle_queues.get(symbol)
        if q is None:
            # Workers not started (should not happen) - fall back to inline processing.
            self.process_candle(symbol, candle)
            return
        self.last_ws_update_time[symbol] = time.time()
        q.put(candle)
        depth = q.qsize()
        if depth >= 200 and depth % 100 == 0:
            self._log("warning", "WORKER", f"[{symbol}] candle queue depth={depth} - worker is falling behind")

    def _schedule_backfill(self, symbol: str, reason: str) -> None:
        with self._backfill_flag_lock:
            if symbol in self._backfill_running:
                return
            self._backfill_running.add(symbol)

        def _run() -> None:
            try:
                self._log("warning", "BACKFILL", f"[{symbol}] background backfill started ({reason})")
                self._backfill_symbol(symbol)
            except Exception as e:
                _log_exc("BACKFILL", f"[{symbol}] background backfill failed: {e}")
            finally:
                with self._backfill_flag_lock:
                    self._backfill_running.discard(symbol)

        threading.Thread(target=_run, daemon=True, name=f"Backfill-{symbol}").start()

    def _on_ws_candle(self, symbol: str, candle: dict) -> None:
        resolved: Optional[str] = None
        if symbol in self.candle_store:
            resolved = symbol
        else:
            for known in self.candle_store:
                if to_ws_symbol(known) == to_ws_symbol(symbol):
                    resolved = known
                    break

        if resolved is None:
            self._log("warning", "PIPELINE",
                       f"WS candle for unrecognized symbol '{symbol}' ignored - no matching candle store. "
                       f"Known symbols: {list(self.candle_store.keys())}")
            return

        if resolved not in self._symbols_with_live_data:
            with self._readiness_lock:
                self._symbols_with_live_data.add(resolved)
                if len(self._symbols_with_live_data) >= len(self.symbols):
                    self._first_live_data_event.set()

        self._enqueue_candle(resolved, candle)

    def _on_ws_connected(self) -> None:
        self._log("info", "WS", "WebSocket CONNECTED - live candle feed should now be active")
        self._ws_connected_event.set()

    def _on_ws_subscribed(self) -> None:
        self._log("info", "WS", "Subscription CONFIRMED by server (startup readiness signal)")
        self._ws_subscribed_event.set()

    def _on_ws_disconnected(self) -> None:
        self._log("error", "WS", "WebSocket DISCONNECTED (max attempts reached) - live candle feed is DOWN; automatic retry continues and the watchdog will rebuild the socket if needed")

    def _on_ws_error(self, err) -> None:
        self._log("error", "WS", f"WebSocket error: {err}")

    def _on_ws_reconnect(self) -> None:
        self._log("info", "PIPELINE", "WebSocket reconnected internally - backfilling any missed candles for all symbols")
        for sym in self.symbols:
            try:
                self._backfill_symbol(sym)
            except Exception as e:
                _log_exc("BACKFILL", f"[{sym}] backfill after reconnect failed, continuing with other symbols: {e}")

    def _backfill_symbol(self, symbol: str) -> None:
        store = self.candle_store.get(symbol)
        if store is None:
            return

        lock = self._candle_locks.setdefault(symbol, threading.Lock())
        with lock:
            last_closed_time = self._last_closed_time.get(symbol, 0)
            current_forming = self._forming_candle.get(symbol)

        fresh = self.rest.get_candles_with_retry(symbol, self.api_resolution, CANDLE_LIMIT)
        if not fresh:
            self._log("warning", "BACKFILL", f"[{symbol}] backfill fetch returned no candles")
            return

        normalized: List[dict] = []
        for row in fresh:
            nc = self._validate_and_normalize(row, symbol)
            if nc is not None:
                normalized.append(nc)

        dedup: Dict[int, dict] = {}
        for c in normalized:
            dedup[c["time"]] = c
        deduped = sorted(dedup.values(), key=lambda x: x["time"])

        tf_secs = self._tf.secs
        now = time.time()
        forming_time = current_forming["time"] if current_forming else None

        confirmed_closed: List[dict] = []
        for c in deduped:
            if c["time"] <= last_closed_time:
                continue
            if forming_time is not None and c["time"] >= forming_time:
                continue
            if (c["time"] + tf_secs) > now:
                continue
            confirmed_closed.append(c)

        if not confirmed_closed:
            self._log("info", "BACKFILL", f"[{symbol}] no missing closed candles - already up to date (last closed t={last_closed_time})")
            return

        self._log("warning", "BACKFILL",
                   f"[{symbol}] backfilling {len(confirmed_closed)} missed closed candle(s), "
                   f"t={confirmed_closed[0]['time']}..{confirmed_closed[-1]['time']} "
                   f"(excluding forming candle t={forming_time})")

        for i, closed in enumerate(confirmed_closed):
            with lock:
                current_last = self._last_closed_time.get(symbol, 0)
            if closed["time"] <= current_last:
                continue

            if i + 1 < len(confirmed_closed):
                next_candle = confirmed_closed[i + 1]
            else:
                with lock:
                    latest_forming = self._forming_candle.get(symbol)
                next_candle = latest_forming if latest_forming is not None else closed

            self._process_closed_candle(symbol, closed, next_candle, source="BACKFILL")

    def _validate_and_normalize(self, raw_candle: dict, symbol: str) -> Optional[dict]:
        try:
            ts = normalize_timestamp_to_seconds(raw_candle.get("time"))
            if ts is None:
                self._log("warning", "PIPELINE", f"[{symbol}] rejected candle: invalid/missing timestamp ({raw_candle.get('time')!r})")
                return None
            c = dict(raw_candle)
            c["time"] = ts
            if not validate_candle(c, symbol):
                self._log("warning", "PIPELINE", f"[{symbol}] rejected candle: failed OHLCV validation t={ts}")
                return None
            return c
        except Exception as e:
            _log_exc("PIPELINE", f"[{symbol}] error normalizing incoming candle: {e}")
            return None

    def _verify_closed_candle(self, symbol: str, candle: dict) -> dict:
        """A candle assembled from WebSocket ticks may be missing its final updates. Once the
        next candle has started the exchange's REST copy of the closed candle is final, so it
        replaces the WS copy. If REST cannot confirm it, the WS copy is used and flagged."""
        if not REST_VERIFY_CLOSED_CANDLES:
            return candle
        secs = self._tf.secs
        t0 = int(candle["time"])
        for attempt in range(REST_CANDLE_VERIFY_ATTEMPTS):
            try:
                rows = self.rest.get_candles_range(symbol, self.api_resolution, t0, t0 + secs)
            except Exception as e:
                _log_exc("PIPELINE", f"[{symbol}] REST candle verification raised: {e}")
                rows = []
            for r in rows:
                if int(r["time"]) == t0 and validate_candle(r, symbol):
                    diff = [k for k in ("open", "high", "low", "close")
                            if abs(float(r[k]) - float(candle[k])) > 1e-12 * max(1.0, abs(float(r[k])))]
                    if diff or abs(float(r.get("volume", 0)) - float(candle.get("volume", 0))) > 1e-9:
                        self._log("warning", "PIPELINE",
                                  f"[{symbol}] closed candle t={t0}: WS copy differed from REST ({diff or 'volume'}) "
                                  f"- using the REST (final) candle. WS C={smart_fmt(candle['close'])} "
                                  f"REST C={smart_fmt(r['close'])}")
                    out = dict(r)
                    out["verified"] = True
                    return out
            if attempt + 1 < REST_CANDLE_VERIFY_ATTEMPTS:
                time.sleep(1.0 * (attempt + 1))
        self._log("warning", "PIPELINE",
                  f"[{symbol}] could not confirm closed candle t={t0} via REST - using the "
                  f"WebSocket copy (unverified).")
        out = dict(candle)
        out["verified"] = False
        return out

    def process_candle(self, symbol: str, raw_candle: dict) -> None:
        store = self.candle_store.get(symbol)
        if store is None:
            return

        normalized = self._validate_and_normalize(raw_candle, symbol)
        if normalized is None:
            return

        self.last_ws_update_time[symbol] = time.time()

        self._log("debug", "PIPELINE", f"[{symbol}] Live message received | t={normalized['time']} close={smart_fmt(normalized['close'])}")

        lock = self._candle_locks.setdefault(symbol, threading.Lock())
        same_time_update = False
        closed_for_processing: Optional[dict] = None
        new_forming: Optional[dict] = None
        gap_detected = False
        initial_gap = False

        with lock:
            last_closed_time = self._last_closed_time.get(symbol, 0)

            if normalized["time"] < last_closed_time:
                self._log("warning", "PIPELINE", f"[{symbol}] ignoring out-of-order candle t={normalized['time']} (< last closed t={last_closed_time})")
                return
            if normalized["time"] == last_closed_time:
                self._log("debug", "PIPELINE", f"[{symbol}] ignoring late duplicate of already-closed candle t={normalized['time']}")
                return

            forming = self._forming_candle.get(symbol)

            if forming is None:
                self._forming_candle[symbol] = normalized
                self._log("info", "PIPELINE", f"[{symbol}] Forming candle initialized | t={normalized['time']}")
                # candles between the last stored one and this first live one are missing
                initial_gap = (last_closed_time > 0
                               and normalized["time"] - last_closed_time > self._tf.secs)
            elif normalized["time"] < forming["time"]:
                self._log("warning", "PIPELINE", f"[{symbol}] ignoring stale candle t={normalized['time']} (< forming t={forming['time']})")
                return
            elif normalized["time"] == forming["time"]:
                self._forming_candle[symbol] = normalized
                same_time_update = True
                self._log("debug", "PIPELINE", f"[{symbol}] Forming candle updated | t={normalized['time']} close={smart_fmt(normalized['close'])}")
            else:
                closed_for_processing = forming
                gap_detected = (normalized["time"] - forming["time"]) > self._tf.secs
                new_forming = normalized
                self._forming_candle[symbol] = normalized
                self._log("info", "PIPELINE",
                          f"[{symbol}] New candle timestamp received (t={normalized['time']}) -> "
                          f"previous candle (t={closed_for_processing['time']}) is now CLOSED")

        if initial_gap:
            self._log("warning", "PIPELINE", f"[{symbol}] gap between stored history and first live candle - repairing synchronously")
            self._backfill_symbol(symbol)
            return

        if closed_for_processing is None and not same_time_update:
            return

        if same_time_update:
            self._check_take_profit(symbol, normalized)
            return

        if closed_for_processing is not None:
            # REST is the source of truth for a finished candle (WS ticks can miss the last update).
            verified = self._verify_closed_candle(symbol, closed_for_processing)
            # A closed candle that is followed by a GAP is stale relative to 'now': it may
            # update stops/state but must never open a trade.
            self._process_closed_candle(symbol, verified, new_forming,
                                        source=("BACKFILL" if gap_detected else "LIVE"))
            if gap_detected:
                self._log("warning", "PIPELINE",
                          f"[{symbol}] candle gap detected in live feed - repairing missing candles synchronously")
                self._backfill_symbol(symbol)

    def _process_closed_candle(self, symbol: str, closed_candle: dict,
                                new_forming_candle: dict, source: str = "LIVE") -> None:
        # One closed candle per symbol is processed at a time (live worker vs backfill threads).
        plock = self._symbol_proc_locks.setdefault(symbol, threading.RLock())
        with plock:
            self._process_closed_candle_locked(symbol, closed_candle, new_forming_candle, source)

    def _evaluation_data_ok(self, symbol: str, store_snapshot: List[dict],
                             closed_candle: dict, new_forming_candle: Optional[dict]) -> bool:
        """Strategies index candles[-2..-4] (and 24 candles for volume expansion), so they are only
        valid on a gap-free series whose forming candle directly follows the closed one."""
        secs = self._tf.secs
        if new_forming_candle is None or int(new_forming_candle["time"]) != int(closed_candle["time"]) + secs:
            self._log("info", "EVAL-SKIP",
                      f"[{symbol}] strategy evaluation skipped: forming candle is not adjacent to the closed "
                      f"candle t={closed_candle['time']} (feed gap).")
            return False
        need = (VOL_EXP_LOOKBACK + 4) if self.enable_volume_expansion else 5
        tail = store_snapshot[-need:]
        for a, b in zip(tail, tail[1:]):
            if int(b["time"]) - int(a["time"]) != secs:
                self._log("warning", "EVAL-SKIP",
                          f"[{symbol}] strategy evaluation skipped: missing candle(s) between "
                          f"t={a['time']} and t={b['time']}; scheduling backfill.")
                self._schedule_backfill(symbol, "non-contiguous candle history")
                return False
        return True

    def _process_closed_candle_locked(self, symbol: str, closed_candle: dict,
                                new_forming_candle: dict, source: str = "LIVE") -> None:
        store = self.candle_store.get(symbol)
        if store is None:
            return
        lock = self._candle_locks.setdefault(symbol, threading.Lock())

        try:
            with lock:
                last_closed_time = self._last_closed_time.get(symbol, 0)
                if closed_candle["time"] <= last_closed_time:
                    self._log("debug", "PIPELINE", f"[{symbol}] closed candle t={closed_candle['time']} already processed - skipping duplicate ({source})")
                    return
                store.append(closed_candle)
                self._last_closed_time[symbol] = closed_candle["time"]
                self.last_candle_time[symbol] = time.time()
                store_snapshot = list(store)

            self._recovery_issue_baseline.pop(symbol, None)

            self._log("info", "CANDLE-CLOSED",
                      f"[CANDLE CLOSED] {symbol} | source={source} | timeframe={self.timeframe} | "
                      f"time={closed_candle['time']} | "
                      f"O={smart_fmt(closed_candle['open'])} "
                      f"H={smart_fmt(closed_candle['high'])} "
                      f"L={smart_fmt(closed_candle['low'])} "
                      f"C={smart_fmt(closed_candle['close'])} "
                      f"V={smart_fmt(closed_candle.get('volume', 0))}")
            self._log("info", "PIPELINE",
                      f"[{symbol}] Closed candle t={closed_candle['time']} processed exactly once "
                      f"(store size={len(store_snapshot)})")

            z_metrics = None
            if self.enable_mean_reversion:
                candidate_metrics = calculate_price_zscore(store_snapshot)
                if candidate_metrics and candidate_metrics["timestamp"] > self._z_last_eval_time.get(symbol, 0):
                    self._z_last_eval_time[symbol] = candidate_metrics["timestamp"]
                    z_metrics = candidate_metrics
                    self.last_eval_time[symbol] = time.time()
                    self._log("info", "Z-UPDATE",
                              f"[{symbol}] closed candle Z-score | close={smart_fmt(z_metrics['close'])} "
                              f"mean={smart_fmt(z_metrics['mean'])} std={smart_fmt(z_metrics['std'])} "
                              f"Z={z_metrics['z']:.4f} lookback={z_metrics['count']} "
                              f"timestamp={z_metrics['timestamp']}")
                elif not candidate_metrics:
                    self._log("info", "Z-UPDATE",
                              f"[{symbol}] mean-reversion waiting for {Z_LOOKBACK} valid completed candles "
                              f"(store={len(store_snapshot)}).")

            if symbol in self.active_trades:
                trade = self.active_trades.get(symbol)
                if trade and not trade.get("_reserved"):
                    self._check_supertrend_conditions(symbol, store_snapshot)

                    trade = self.active_trades.get(symbol)
                    if trade and not trade.get("_reserved"):
                        st_mode = trade.get("st_mode", False)
                        if trade.get("strategy") == Z_STRATEGY_NAME and not st_mode:
                            self._check_zscore_trade_exit(symbol, trade, closed_candle, z_metrics)
                        elif not st_mode and trade.get("strategy") != Z_STRATEGY_NAME:
                            self._check_stop_loss_on_close(symbol, closed_candle)

            # Cooldown advances once per closed candle; the exit candle itself never counts.
            cooldown_skip = self._tick_post_exit_cooldown(symbol, int(closed_candle["time"]))

            # Existing marked levels are monitored only on completed candles. A retest entry
            # is submitted immediately after the candle closes inside the configured zone.
            if self.enable_false_breakout:
                self._check_pending_false_breakout(
                    symbol, closed_candle,
                    allow_entry=(source != "BACKFILL" and not cooldown_skip), closed_candle=True)

            sr_setup_handled = self._evaluate_sr_breakout_false_breakout(
                symbol, closed_candle,
                allow_detection=(
                    source != "BACKFILL"
                    and self._pipeline_ready.is_set()
                    and symbol not in self.active_trades
                    and not self.daily_loss_tracker.is_limit_reached()
                    and not cooldown_skip
                ),
                allow_entry=(
                    source != "BACKFILL"
                    and self._pipeline_ready.is_set()
                    and not self.daily_loss_tracker.is_limit_reached()
                    and not cooldown_skip
                ),
            )

            if symbol not in self.active_trades:
                if cooldown_skip:
                    self._log(
                        "info", "EVAL-SKIP",
                        f"[{symbol}] strategy evaluation skipped: post-exit cooldown "
                        f"({self._post_exit_cooldown.get(symbol, 0)} further closed candle(s) after this one)."
                    )
                elif source == "BACKFILL":
                    self._log("info", "EVAL-SKIP",
                              f"[{symbol}] strategy evaluation skipped: candle t={closed_candle['time']} "
                              f"came from BACKFILL (historical) - never trade on stale signals.")
                elif not self._pipeline_ready.is_set():
                    self._log("info", "EVAL-SKIP",
                              f"[{symbol}] strategy evaluation skipped: startup pipeline not yet "
                              f"marked ready (waiting on historical data / initial S/R / live-feed "
                              f"confirmation).")
                elif self.daily_loss_tracker.is_limit_reached():
                    self._log("info", "EVAL-SKIP", f"[{symbol}] strategy evaluation skipped: daily loss limit reached ({self.daily_loss_tracker.status()})")
                elif not self._evaluation_data_ok(symbol, store_snapshot, closed_candle, new_forming_candle):
                    pass   # reason already logged
                else:
                    candle_list = store_snapshot + [new_forming_candle]
                    self._log("info", "PIPELINE", f"[{symbol}] Strategy evaluation RUNNING on {len(candle_list)} candles (closed + forming)")

                    signal_found = sr_setup_handled

                    if not signal_found and self.enable_short:
                        triggered, signal_candle, strategy_name, rsi_value = check_short_signal_no_rsi(
                            candle_list, self.sr_managers[symbol], symbol=symbol,
                            notifier=self.notifier,
                            enable_volume_expansion=self.enable_volume_expansion,
                            enable_false_breakout=self.enable_false_breakout
                        )
                        if triggered and signal_candle is not None:
                            if strategy_name == "RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT":
                                self._register_false_breakout_level(
                                    symbol, signal_candle, strategy_name, "SHORT"
                                )
                            else:
                                self._on_signal(symbol, signal_candle, strategy_name,
                                                 rsi_value, "SHORT", no_rsi=True)
                            signal_found = True
                        else:
                            triggered, signal_candle, strategy_name, rsi_value = check_short_signal(
                                candle_list, symbol=symbol
                            )
                            if triggered and signal_candle is not None:
                                self._on_signal(symbol, signal_candle, strategy_name,
                                                 rsi_value, "SHORT", no_rsi=False)
                                signal_found = True

                    if not signal_found and self.enable_long and symbol not in self.active_trades:
                        triggered, signal_candle, strategy_name, rsi_value = check_long_signal_no_rsi(
                            candle_list, self.sr_managers[symbol], symbol=symbol,
                            notifier=self.notifier,
                            enable_volume_expansion=self.enable_volume_expansion,
                            enable_false_breakout=self.enable_false_breakout
                        )
                        if triggered and signal_candle is not None:
                            if strategy_name == "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG":
                                self._register_false_breakout_level(
                                    symbol, signal_candle, strategy_name, "LONG"
                                )
                            else:
                                self._on_signal(symbol, signal_candle, strategy_name,
                                                 rsi_value, "LONG", no_rsi=True)
                            signal_found = True
                        else:
                            triggered, signal_candle, strategy_name, rsi_value = check_long_signal(
                                candle_list, symbol=symbol
                            )
                            if triggered and signal_candle is not None:
                                self._on_signal(symbol, signal_candle, strategy_name,
                                                 rsi_value, "LONG", no_rsi=False)
                                signal_found = True

                    if (self.enable_mean_reversion and not signal_found
                            and symbol not in self.active_trades and z_metrics is not None):
                        z = float(z_metrics["z"])
                        # RSI is calculated only from completed candles and is an additional
                        # direction-specific filter for mean-reversion entries.
                        z_rsi = compute_rsi(store_snapshot, RSI_PERIOD)
                        direction = None
                        z_stop = 0.0
                        rsi_block_reason = None

                        if Z_ENTRY_THRESHOLD <= z < Z_HARD_STOP and self.enable_short:
                            if z_rsi is not None and z_rsi >= Z_RSI_UPPER:
                                direction = "SHORT"
                                z_stop = float(z_metrics["stop_high"])
                            else:
                                rsi_block_reason = (f"SHORT requires RSI >= {Z_RSI_UPPER}; "
                                                    f"current RSI={z_rsi if z_rsi is not None else 'N/A'}")
                        elif -Z_HARD_STOP < z <= -Z_ENTRY_THRESHOLD and self.enable_long:
                            if z_rsi is not None and Z_RSI_OVERSOLD_BLOCK <= z_rsi <= Z_RSI_LOWER:
                                direction = "LONG"
                                z_stop = float(z_metrics["stop_low"])
                            else:
                                rsi_block_reason = (f"LONG requires {Z_RSI_OVERSOLD_BLOCK} <= RSI <= {Z_RSI_LOWER}; "
                                                    f"current RSI={z_rsi if z_rsi is not None else 'N/A'}")

                        if direction:
                            z_signal_candle = dict(closed_candle)
                            z_signal_candle.update({
                                "z_stop_loss": z_stop,
                                "z_score": z,
                                "z_mean": float(z_metrics["mean"]),
                                "z_std": float(z_metrics["std"]),
                                "z_timestamp": int(z_metrics["timestamp"]),
                                "local_exit_only": True,
                            })
                            self._log("info", "Z-SIGNAL",
                                      f"[{symbol}] {direction} signal | Z={z:.4f} RSI({RSI_PERIOD})={z_rsi:.2f} "
                                      f"| entry=±{Z_ENTRY_THRESHOLD} hard_stop=±{Z_HARD_STOP} "
                                      f"| mean={smart_fmt(z_metrics['mean'])} std={smart_fmt(z_metrics['std'])}")
                            self._on_signal(symbol, z_signal_candle, Z_STRATEGY_NAME,
                                            z_rsi, direction, no_rsi=False)
                            signal_found = True
                        else:
                            reason = (rsi_block_reason or
                                      f"requires {Z_ENTRY_THRESHOLD}<=|Z|<{Z_HARD_STOP} and the matching trade direction enabled")
                            self._log("info", "Z-NO-SIGNAL",
                                      f"[{symbol}] no mean-reversion entry | Z={z:.4f} "
                                      f"RSI({RSI_PERIOD})={z_rsi if z_rsi is not None else 'N/A'}; {reason}.")

                    self._log("info", "PIPELINE",
                              f"[{symbol}] Strategy evaluation COMPLETE - "
                              f"{'signal generated' if signal_found else 'no signal, all strategies rejected'}")

                    self.last_eval_time[symbol] = time.time()
            else:
                self._log("info", "EVAL-SKIP", f"[{symbol}] strategy evaluation skipped: an active trade is already open for this symbol")

            if symbol in self.sr_managers:
                self.sr_managers[symbol].update_levels(store_snapshot, initializing=False)

            if self._symbol_error_counts.get(symbol):
                self._symbol_error_counts[symbol] = 0

        except Exception as e:
            self._handle_symbol_processing_error(symbol, e)

    def _check_take_profit(self, symbol: str, candle: dict) -> None:
        try:
            trade = self.active_trades.get(symbol)
            if not trade or "_reserved" in trade:
                return
            if trade.get("st_mode", False) or trade.get("local_exit_only", False):
                return

            tp = trade.get("take_profit")
            direction = trade.get("direction", "SHORT")
            entry = trade["entry"]
            if tp is None:
                return

            if direction == "SHORT" and candle["low"] <= tp:
                _log("info", "TP-HIT", f"TAKE PROFIT HIT (intra-candle) | {symbol} | entry={smart_fmt(entry)} tp={smart_fmt(tp)}")
                self._close_trade(symbol, trade, "TAKE_PROFIT", exit_price=tp)

            elif direction == "LONG" and candle["high"] >= tp:
                _log("info", "TP-HIT", f"TAKE PROFIT HIT (intra-candle) | {symbol} | entry={smart_fmt(entry)} tp={smart_fmt(tp)}")
                self._close_trade(symbol, trade, "TAKE_PROFIT", exit_price=tp)
        except Exception as e:
            _log_exc("TP-CHECK", f"[{symbol}] take-profit check failed (position left open, will retry next tick): {e}")

    def _check_zscore_trade_exit(self, symbol: str, trade: dict, closed_candle: dict,
                                  z_metrics: Optional[dict]) -> None:
        """Mean-reversion exits.

        1) STOP: real PRICE stop that was fixed at entry (stored in trade["stop_loss"]).
           The old version re-computed Z every candle; Z saturates (max ~14 for a
           200-bar window) so the old |Z|>=11 stop could practically never fire.
        2) TARGET: price back near the rolling mean (|Z| <= Z_MEAN_EXIT_BAND).
        """
        try:
            direction = trade.get("direction", "SHORT")
            sl = float(trade.get("stop_loss") or 0.0)
            close_price = float(closed_candle["close"])
            stop_hit = sl > 0 and (
                (direction == "SHORT" and close_price >= sl) or
                (direction == "LONG" and close_price <= sl)
            )
            if stop_hit:
                self._log("warning", "Z-EXIT",
                          f"[{symbol}] mean-reversion PRICE STOP hit | close={smart_fmt(close_price)} "
                          f"stop={smart_fmt(sl)} ({direction}); closing trade.")
                self._close_trade(symbol, trade, "STOP_LOSS", exit_price=close_price)
                return
            if z_metrics is not None and abs(float(z_metrics["z"])) <= Z_MEAN_EXIT_BAND:
                self._log("info", "Z-EXIT",
                          f"[{symbol}] price returned to rolling mean | Z={float(z_metrics['z']):.4f}; closing trade.")
                self._close_trade(symbol, trade, "TAKE_PROFIT", exit_price=z_metrics["close"])
        except Exception as e:
            _log_exc("Z-EXIT", f"[{symbol}] mean-reversion exit check failed (trade left open): {e}")

    def _check_stop_loss_on_close(self, symbol: str, closed_candle: dict) -> None:
        try:
            trade = self.active_trades.get(symbol)
            if not trade or "_reserved" in trade:
                return
            # Mean-reversion trades have their own exit routine; every other trade
            # (including recovered positions) uses the candle-close stop.
            if trade.get("st_mode", False) or (
                    trade.get("local_exit_only", False) and trade.get("strategy") == Z_STRATEGY_NAME):
                return

            sl = trade["stop_loss"]
            direction = trade.get("direction", "SHORT")
            close_price = closed_candle["close"]

            if direction == "SHORT" and close_price >= sl:
                _log("info", "SL-CLOSE", f"STOP LOSS HIT (candle close) | {symbol} SHORT | close={smart_fmt(close_price)} >= sl={smart_fmt(sl)}")
                self._close_trade(symbol, trade, "STOP_LOSS", exit_price=close_price)

            elif direction == "LONG" and close_price <= sl:
                _log("info", "SL-CLOSE", f"STOP LOSS HIT (candle close) | {symbol} LONG | close={smart_fmt(close_price)} <= sl={smart_fmt(sl)}")
                self._close_trade(symbol, trade, "STOP_LOSS", exit_price=close_price)
        except Exception as e:
            _log_exc("SL-CHECK", f"[{symbol}] stop-loss check failed (position left open, will retry next candle): {e}")

    def _on_signal(self, symbol: str, signal_candle: dict, strategy_name: str,
                   rsi_value: Optional[float], direction: str = "SHORT",
                   no_rsi: bool = False) -> None:
        try:
            entry = signal_candle["close"]

            if strategy_name == Z_STRATEGY_NAME:
                sl = float(signal_candle.get("z_stop_loss", 0.0))
            elif direction == "SHORT":
                if strategy_name in ("SUPPORT_BREAKDOWN_SHORT", "RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT"):
                    sl = signal_candle.get("pattern_high", signal_candle["high"])
                elif strategy_name == "BEARISH_DOJI":
                    sl = signal_candle.get("pattern_high", signal_candle["high"])
                elif strategy_name in ("STRATEGY_1_SHORT", "RANGE_BREAK_SHORT",
                                        "VOL_EXPANSION_SHORT", "BEARISH_ENGULFING") and "pattern_high" in signal_candle:
                    sl = signal_candle["pattern_high"]
                else:
                    store = self.candle_store.get(symbol)
                    sl = list(store)[-2]["high"] if store and len(store) >= 2 else signal_candle["high"]
            else:
                if strategy_name in ("RESISTANCE_BREAKOUT_LONG", "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG"):
                    sl = signal_candle.get("pattern_low", signal_candle["low"])
                elif strategy_name == "BULLISH_DOJI":
                    sl = signal_candle.get("pattern_low", signal_candle["low"])
                elif strategy_name in ("STRATEGY_1_LONG", "RANGE_BREAK_LONG",
                                        "VOL_EXPANSION_LONG", "BULLISH_ENGULFING") and "pattern_low" in signal_candle:
                    sl = signal_candle["pattern_low"]
                else:
                    store = self.candle_store.get(symbol)
                    sl = list(store)[-2]["low"] if store and len(store) >= 2 else signal_candle["low"]

            if abs(sl - entry) == 0:
                self._log("warning", "SIGNAL", f"risk_per_unit=0 for {symbol} - skip")
                return

            # v15: a stop on the wrong side of entry is an invalid trade, not a "negative risk".
            if (direction == "SHORT" and sl <= entry) or (direction == "LONG" and sl >= entry):
                self._log("warning", "SIGNAL",
                          f"[{symbol}] {direction} {strategy_name} REJECTED: stop {smart_fmt(sl)} is on the "
                          f"wrong side of entry {smart_fmt(entry)}")
                return

            local_exit_only = strategy_name == Z_STRATEGY_NAME
            tp = 0.0 if local_exit_only else compute_take_profit(entry, sl, direction)

            # v15: TP is capped at TP_MAX_PCT while the stop is not; reject if that capped reward
            # is smaller than MIN_ACCEPTABLE_RR x the risk.
            if not local_exit_only:
                stop_dist_chk = abs(entry - sl)
                reward_dist_chk = abs(entry - tp)
                if reward_dist_chk < stop_dist_chk * MIN_ACCEPTABLE_RR:
                    self._log("info", "SIGNAL",
                              f"[{symbol}] {direction} {strategy_name} REJECTED: capped reward "
                              f"{smart_fmt(reward_dist_chk)} < {MIN_ACCEPTABLE_RR}x stop distance "
                              f"{smart_fmt(stop_dist_chk)} (R:R {reward_dist_chk / stop_dist_chk:.2f})")
                    return

            # v15: the same strategy/candle can never signal twice.
            dedupe_key = (symbol, strategy_name, direction, int(signal_candle.get("time", 0) or 0))
            now_ts = time.time()
            with self._trade_lock:
                for k in [k for k, ts in self._signal_dedupe.items() if now_ts - ts > 86400]:
                    self._signal_dedupe.pop(k, None)
                if dedupe_key in self._signal_dedupe:
                    self._log("info", "SIGNAL", f"[{symbol}] duplicate {strategy_name} signal for candle "
                                                f"t={dedupe_key[3]} ignored")
                    return
                self._signal_dedupe[dedupe_key] = now_ts

            if self.daily_loss_tracker.is_limit_reached():
                self._log("info", "SIGNAL", f"[{symbol}] {direction} {strategy_name} REJECTED: daily loss limit reached")
                return

            lot_for_symbol = self._lot_for(symbol)

            with self._trade_lock:
                if len(self.active_trades) >= self.max_trades:
                    self._log("info", "SIGNAL", f"[{symbol}] {direction} {strategy_name} REJECTED: Max trades reached")
                    return
                if symbol in self.active_trades:
                    self._log("info", "SIGNAL", f"[{symbol}] {direction} {strategy_name} REJECTED: Active trade exists")
                    return

                current_capital = self._capital_allocation_for_strategy(strategy_name)
                if current_capital <= 0:
                    self._log("warning", "SIGNAL",
                              f"[{symbol}] {strategy_name} has no allocated trading capital; signal skipped.")
                    return

                risk_usd = round(current_capital * self.risk_pct, 2)
                signal = {
                    "time": datetime.now(timezone.utc).isoformat(),
                    "symbol": symbol, "direction": direction,
                    "entry": entry, "stop_loss": sl, "take_profit": tp,
                    "timeframe": self.timeframe,
                    "mode": "PAPER" if self.paper else "LIVE",
                    "executed": False,
                    "product_id": self.product_map.get(symbol),
                    "risk_usd": risk_usd,
                    "trading_capital": current_capital,
                    "strategy_capital": current_capital,
                    # Freeze the allocation and risk inputs for this signal/trade.
                    # Later balance refreshes affect only signals generated afterward.
                    "strategy_capital_snapshot": current_capital,
                    "risk_pct_snapshot": self.risk_pct,
                    "strategy": strategy_name,
                    "rsi": rsi_value,
                    "no_rsi": no_rsi,
                    "breakout_level": signal_candle.get("breakout_level", None),
                    "level_strength": signal_candle.get("level_strength", None),
                    "level_touches": signal_candle.get("level_touches", None),
                    "reversal_candle_close": signal_candle.get("reversal_candle_close", None),
                    "confirmation_close": signal_candle.get("confirmation_close", None),
                    "false_breakout_high": signal_candle.get("false_breakout_high", None),
                    "false_breakout_low": signal_candle.get("false_breakout_low", None),
                    "local_exit_only": local_exit_only,
                    "z_score": signal_candle.get("z_score"),
                    "rolling_mean": signal_candle.get("z_mean"),
                    "rolling_std": signal_candle.get("z_std"),
                    "signal_timestamp": signal_candle.get("z_timestamp"),
                }
                self.signals.append(signal)
                if not self.paper:
                    # Reserve the slot inside this lock so two symbol workers can never
                    # both pass the max-trades check.
                    self.active_trades[symbol] = {"_reserved": True}

                if self.paper:
                    paper_size, _diag = compute_position_size(
                        entry, sl, current_capital, self.risk_pct, self.leverage, lot_for_symbol)
                    self.active_trades[symbol] = {
                        "entry": entry, "stop_loss": sl, "take_profit": tp,
                        "direction": direction, "size": paper_size, "size_original": paper_size,
                        "lot_size": lot_for_symbol,
                        "product_id": self.product_map.get(symbol),
                        "open_time": datetime.now(timezone.utc).isoformat(),
                        "strategy": strategy_name, "rsi": rsi_value,
                        "st_mode": False, "no_rsi": no_rsi,
                        "balance_before_entry": current_capital,
                        "strategy_capital_snapshot": current_capital,
                        "risk_pct_snapshot": self.risk_pct,
                        "risk_usd_snapshot": risk_usd,
                        "local_exit_only": local_exit_only,
                        "protected": True,
                        "z_score": signal_candle.get("z_score"),
                        "rolling_mean": signal_candle.get("z_mean"),
                        "rolling_std": signal_candle.get("z_std"),
                    }

            rsi_str = "N/A (no RSI)" if no_rsi else (f"{rsi_value:.2f}" if rsi_value is not None else "N/A")
            stop_dist = abs(entry - sl)
            rr_actual = abs(entry - tp) / stop_dist if stop_dist > 0 else 0
            direction_arrow = "DOWN SHORT" if direction == "SHORT" else "UP LONG"

            strategy_category = ""
            if strategy_name in ("RESISTANCE_FALSE_BREAKOUT_REVERSAL_SHORT", "SUPPORT_FALSE_BREAKOUT_REVERSAL_LONG"):
                strategy_category = " [S/R FALSE BREAKOUT REVERSAL]"
            elif strategy_name in ("RESISTANCE_BREAKOUT_LONG", "SUPPORT_BREAKDOWN_SHORT"):
                strategy_category = " [S/R BREAKOUT]"
            elif strategy_name in ("BEARISH_ENGULFING", "BULLISH_ENGULFING"):
                strategy_category = " [ENGULFING + CONFIRMATION]"
            elif strategy_name in ("VOL_EXPANSION_SHORT", "VOL_EXPANSION_LONG"):
                strategy_category = " [VOL EXPANSION + CONFIRMATION]"
            elif strategy_name in ("BEARISH_DOJI", "BULLISH_DOJI"):
                strategy_category = " [DOJI]"

            print()
            print(f"  [SIGNAL] {symbol}  {direction_arrow}  [{self.timeframe}] - {strategy_name}{strategy_category}")
            print(f"           Entry       : {smart_fmt(entry)}")
            print(f"           Stop Loss   : {smart_fmt(sl)} (distance={smart_fmt(stop_dist)}) [CANDLE CLOSE + exchange emergency SL]")
            if local_exit_only:
                print(f"           Z-score     : {signal_candle.get('z_score', float('nan')):.4f}")
                print(f"           Rolling Mean: {smart_fmt(signal_candle.get('z_mean', 0.0))}")
                print("           Take Profit : Managed by Z-score mean exit / Supertrend mode")
            else:
                print(f"           Take Profit : {smart_fmt(tp)} (R:R = 1:{rr_actual:.2f}) [PRICE TOUCH]")
            print(f"           Risk        : ${risk_usd:,.2f} ({self.config['risk_pct']}%)")
            print(f"           Lot Size    : {lot_for_symbol}")
            print(f"           RSI(14)     : {rsi_str}")
            if signal.get("breakout_level"):
                stars = "*" * (signal.get("level_strength", 0) or 0)
                print(f"           S/R Level   : {smart_fmt(signal['breakout_level'])} {stars}")
                if signal.get("reversal_candle_close"):
                    print(f"           False Breakout Close: {smart_fmt(signal['reversal_candle_close'])}")
                if signal.get("confirmation_close"):
                    print(f"           Confirm Close: {smart_fmt(signal['confirmation_close'])}")
                if signal.get("break_candle_close"):
                    print(f"           Break Close  : {smart_fmt(signal['break_candle_close'])}")
            print(f"           Mode        : {signal['mode']}")
            print(f"           SuperTrend  : Monitoring ST(14,2) + ST(21,1) post-entry")
            print()

            if self.notifier:
                try:
                    self.notifier.send_signal(signal)
                except Exception as e:
                    _log_exc("SIGNAL", f"[{symbol}] failed to send signal email (signal still recorded): {e}")

            if not self.paper:
                self._execute_trade(symbol, signal)
            else:
                self._save_state()

            if self.on_signal_callback:
                try:
                    self.on_signal_callback(signal)
                except Exception as e:
                    _log_exc("SIGNAL-CALLBACK", f"on_signal_callback raised: {e}")

        except Exception as e:
            _log_exc("ON-SIGNAL", f"[{symbol}] unexpected error handling signal for {strategy_name}: {e}")
            with self._trade_lock:
                trade = self.active_trades.get(symbol)
                if trade and trade.get("_reserved"):
                    self.active_trades.pop(symbol, None)

    # ================================================================
    #  ORDER EXECUTION
    # ================================================================
    def _resolve_unknown_entry(self, symbol: str, pid: int, direction: str, cid: str):
        """An entry order timed out with no answer. Decide from the EXCHANGE what happened.
        Returns ('filled', qty, avg_price) | ('none', 0, None) | ('unverifiable', 0, None)."""
        want = 1 if direction == "LONG" else -1
        for _ in range(3):
            time.sleep(2.0)
            pos = self.rest.get_position(pid)
            if pos is None:
                continue
            if pos["size"] * want > 0:
                return "filled", abs(int(pos["size"])), pos.get("entry_price")
            orders = self.rest.get_open_orders(pid)
            if orders is None:
                continue
            mine = [o for o in orders if o.get("client_order_id") == cid]
            for o in mine:
                self.rest.cancel_order(o["id"], pid)
            if mine:
                time.sleep(1.0)
                continue
            return "none", 0, None
        return "unverifiable", 0, None

    def _emergency_sl_price(self, trade: dict) -> float:
        entry = float(trade["entry"])
        sl = float(trade["stop_loss"])
        extra = abs(entry - sl) * EMERGENCY_SL_EXTRA_STOP_MULT
        return sl + extra if trade.get("direction") == "SHORT" else sl - extra

    def _ensure_protection(self, symbol: str, trade: dict) -> bool:
        """Arm the exchange-side protective bracket (SL always; TP unless SuperTrend/local-exit
        mode). Returns True only when an exchange stop-loss is confirmed in place."""
        if self.paper:
            trade["protected"] = True
            return True
        pid = trade.get("product_id")
        if not pid:
            trade["protected"] = False
            return False
        sl_px = self._emergency_sl_price(trade)
        tp_px = None
        if not trade.get("st_mode") and not trade.get("local_exit_only"):
            tp_px = float(trade.get("take_profit") or 0.0) or None
        last = None
        for attempt in range(1, PROTECTION_MAX_ATTEMPTS + 1):
            ok, res = self.rest.place_bracket(pid, symbol, sl_price=sl_px, tp_price=tp_px)
            if ok:
                trade["protected"] = True
                trade["exchange_sl"] = sl_px
                trade["bracket_tp_ok"] = bool(tp_px)
                self._log("info", "PROTECT",
                          f"[{symbol}] exchange SL armed at {smart_fmt(sl_px)}"
                          f"{' + TP ' + smart_fmt(tp_px) if tp_px else ''}")
                return True
            last = res
            self._log("warning", "PROTECT", f"[{symbol}] bracket attempt {attempt} failed: {res}")
            if tp_px and attempt == PROTECTION_MAX_ATTEMPTS - 1:
                tp_px = None           # a rejected TP must never cost us the stop-loss
            time.sleep(1.0)
        trade["protected"] = False
        self._log("error", "PROTECT", f"[{symbol}] could NOT arm exchange SL: {last}")
        return False

    def _execute_trade(self, symbol: str, signal: dict) -> None:
        try:
            with self._trade_lock:
                existing = self.active_trades.get(symbol)
                if existing is not None and not existing.get("_reserved"):
                    return
                self.active_trades[symbol] = {"_reserved": True}

            account_balance = self.rest.get_usd_balance() or 0.0   # AVAILABLE margin
            # Use the capital/risk snapshot captured when this signal was generated.
            capital_snapshot = float(signal.get(
                "strategy_capital_snapshot",
                signal.get("strategy_capital", signal.get("trading_capital", 0.0)),
            ))
            risk_pct_snapshot = float(signal.get("risk_pct_snapshot", self.risk_pct))
            capital = capital_snapshot
            if capital <= 0 or risk_pct_snapshot <= 0:
                self._cleanup_trade(symbol)
                return
            if account_balance < capital:
                capital = account_balance
            if capital <= 0:
                self._cleanup_trade(symbol)
                return

            entry = signal["entry"]
            sl = signal["stop_loss"]
            direction = signal["direction"]
            pid = self.product_map.get(symbol)
            if not pid:
                self._cleanup_trade(symbol)
                return
            lot = self._lot_for(symbol)

            position_size, size_diag = compute_position_size(
                entry_price=entry, stop_loss_price=sl,
                account_balance=capital, risk_pct=risk_pct_snapshot,
                leverage=self.leverage, user_lot_size=lot,
            )
            if position_size < 1:
                _log("warning", "TRADE",
                     f"[{symbol}] Position sizing REJECTED - calculated contracts < 1 "
                     f"(calc_coin_qty={size_diag.get('calc_coin_qty', 0)}, lot_size={lot}). "
                     f"Try a smaller lot size or larger capital/risk.")
                self._cleanup_trade(symbol)
                return

            # Never open on top of an existing/unknown exchange position.
            pos_before = self.rest.get_position(pid)
            if pos_before is None:
                self._log("error", "TRADE", f"[{symbol}] cannot read exchange position - entry aborted (fail-safe)")
                self._cleanup_trade(symbol)
                return
            if pos_before["size"] != 0:
                self._critical_alert(
                    f"PRE_POS_{symbol}",
                    f"{symbol}: exchange already holds a position - entry blocked",
                    f"Exchange size={pos_before['size']} but the bot has no trade record. The reconcile "
                    f"loop will adopt it with a protective stop. No new order sent.")
                self._cleanup_trade(symbol)
                return

            balance_before_entry = capital
            _log("info", "TRADE",
                 f"[{symbol}] Position sizing: contracts={position_size} "
                 f"(coin_qty={size_diag.get('calc_coin_qty')}, lot_size={lot}) | capital used ${capital:,.2f}")

            side = "sell" if direction == "SHORT" else "buy"
            cid = self._new_client_id("open")
            placed = self.rest.place_order_verified(pid, side, position_size, cid,
                                                    reduce_only=False, symbol=symbol)
            status = placed["status"]
            filled, avg_price, oid = 0, None, None

            if status == "rejected":
                self._log("error", "TRADE", f"[{symbol}] order rejected: {placed.get('detail')}")
                self._cleanup_trade(symbol)
                return
            if status == "unknown":
                outcome, qty, avg = self._resolve_unknown_entry(symbol, pid, direction, cid)
                if outcome == "none":
                    self._log("warning", "TRADE", f"[{symbol}] timed-out order confirmed NOT placed - no position")
                    self._cleanup_trade(symbol)
                    return
                if outcome == "unverifiable":
                    self._critical_alert(
                        f"UNVERIFIED_{symbol}",
                        f"{symbol}: entry order outcome could not be verified",
                        f"client_order_id={cid}. The order may have filled. The reconcile loop will adopt "
                        f"any resulting position with a protective stop - check the exchange.")
                    self._cleanup_trade(symbol)
                    return
                filled, avg_price = qty, avg
            else:
                order = placed["order"]
                oid = order.get("id")
                det = self.rest.wait_for_fill_detail(oid, symbol)
                if not det["complete"]:
                    self._log("warning", "TRADE",
                              f"[{symbol}] entry not fully filled (state={det['state']}, filled={det['filled']}"
                              f"/{position_size}) - cancelling the remainder")
                    det = self.rest.cancel_and_settle(oid, pid, symbol)
                filled, avg_price = int(det["filled"]), det["avg_price"]

            # The exchange position is the final authority for what we really hold.
            pos_after = self.rest.get_position(pid)
            if pos_after is not None:
                want = 1 if direction == "LONG" else -1
                if pos_after["size"] * want > 0:
                    filled = abs(int(pos_after["size"]))
                    avg_price = avg_price or pos_after.get("entry_price")
                elif pos_after["size"] == 0 and filled > 0:
                    self._log("warning", "TRADE", f"[{symbol}] order reported {filled} filled but exchange is flat - treating as no position")
                    filled = 0
            if filled < 1:
                self._log("error", "TRADE", f"[{symbol}] no fill obtained - no trade recorded (order_id={oid})")
                self._cleanup_trade(symbol)
                return

            entry_fill = float(avg_price) if avg_price else float(entry)
            partial = filled < position_size
            print(f"  [FILLED] {symbol} {direction} | order_id={oid} | filled={filled}/{position_size} contracts @ {smart_fmt(entry_fill)}")

            local_exit_only = bool(signal.get("local_exit_only", False))
            tp = 0.0 if local_exit_only else compute_take_profit(entry_fill, sl, direction)

            trade_record = {
                "entry": entry_fill, "stop_loss": sl, "take_profit": tp,
                "direction": direction, "size": filled, "size_original": filled,
                "lot_size": lot,
                "product_id": pid, "order_id": oid, "entry_client_id": cid,
                "open_time": datetime.now(timezone.utc).isoformat(),
                "strategy": signal.get("strategy", "UNKNOWN"),
                "rsi": signal.get("rsi"),
                "bracket_tp_ok": False, "protected": False,
                "st_mode": False,
                "no_rsi": signal.get("no_rsi", False),
                "balance_before_entry": balance_before_entry,
                "user_lot_size": self.user_lot_size,
                "partial_fill": partial, "requested_size": position_size,
                "signal_entry": entry,
                "strategy_capital_snapshot": capital,
                "risk_pct_snapshot": risk_pct_snapshot,
                "risk_usd_snapshot": round(capital * risk_pct_snapshot, 2),
                "local_exit_only": local_exit_only,
                "z_score": signal.get("z_score"),
                "rolling_mean": signal.get("rolling_mean"),
                "rolling_std": signal.get("rolling_std"),
            }
            with self._trade_lock:
                self.active_trades[symbol] = trade_record     # record BEFORE protection
            self._save_state()
            if partial:
                self._log("warning", "TRADE", f"[{symbol}] PARTIAL fill {filled}/{position_size}: tracking and protecting the filled size only")

            signal["executed"] = True
            signal["size"] = filled
            signal["order_id"] = oid
            signal["entry_fill"] = entry_fill

            # Slippage through the stop: the trade is already invalid.
            if (direction == "SHORT" and sl <= entry_fill) or (direction == "LONG" and sl >= entry_fill):
                self._critical_alert(f"SLIP_{symbol}", f"{symbol}: fill beyond stop - closing immediately",
                                     f"fill {smart_fmt(entry_fill)} vs stop {smart_fmt(sl)}")
                self._close_trade(symbol, trade_record, "STOP_LOSS", exit_price=entry_fill)
                return

            if not self._ensure_protection(symbol, trade_record):
                self._critical_alert(
                    f"NOSL_{symbol}",
                    f"{symbol}: protective stop could not be placed - closing position",
                    "An open position must never be left without a stop-loss. Closing now; if that "
                    "fails the bot keeps retrying and alerting.")
                self._close_trade(symbol, trade_record, "PROTECTION_FAILED")
                return
            signal["bracket_tp_ok"] = trade_record.get("bracket_tp_ok", False)
            self._save_state()

            _log("info", "TRADE",
                 f"[{symbol}] Trade opened. Capital snapshot=${capital:,.2f} | "
                 f"Risk={risk_pct_snapshot * 100:.2f}% (~${capital * risk_pct_snapshot:,.2f}) | "
                 f"fill={smart_fmt(entry_fill)} size={filled} lot={lot}")

            if self.notifier:
                try:
                    trade_copy = trade_record.copy()
                    trade_copy["symbol"] = symbol
                    self.notifier.send_trade_executed(trade_copy)
                except Exception as e:
                    _log_exc("TRADE", f"[{symbol}] failed to send execution email (trade still live and tracked): {e}")

            if self.on_trade_callback:
                try:
                    self.on_trade_callback(signal)
                except Exception as e:
                    _log_exc("TRADE-CALLBACK", f"on_trade_callback raised: {e}")

        except Exception as exc:
            with self._trade_lock:
                current = self.active_trades.get(symbol)
                if current and current.get("_reserved"):
                    self.active_trades.pop(symbol, None)
                elif current:
                    self._log("error", "TRADE",
                               f"[{symbol}] error after a live position may already exist - "
                               f"KEEPING the local trade record so SL/TP monitoring stays active. "
                               f"Verify the exchange position manually.")
            _log_exc("TRADE", f"[{symbol}] execution error: {exc}")

    # ================================================================
    #  RECONCILIATION (exchange is the source of truth)
    # ================================================================
    def _adopt_orphan_position(self, symbol: str, pos: dict) -> None:
        size = int(pos["size"])
        direction = "LONG" if size > 0 else "SHORT"
        store = self.candle_store.get(symbol)
        entry = pos.get("entry_price") or self._last_price(symbol)
        if not entry:
            return
        atr = 0.0
        if store and len(store) > 20:
            atrs = compute_atr(list(store)[-60:], 14)
            atr = atrs[-1] if atrs else 0.0
        dist = ORPHAN_SL_ATR_MULT * atr if atr > 0 else entry * 0.02
        sl = entry + dist if direction == "SHORT" else entry - dist
        with self._capital_lock:
            cap = self.trading_capital
        record = {
            "entry": float(entry), "stop_loss": float(sl), "take_profit": 0.0,
            "direction": direction, "size": abs(size), "size_original": abs(size),
            "lot_size": self._lot_for(symbol),
            "product_id": self.product_map.get(symbol),
            "open_time": datetime.now(timezone.utc).isoformat(),
            "strategy": RECOVERED_STRATEGY_NAME, "rsi": None, "st_mode": False, "no_rsi": True,
            "balance_before_entry": cap, "local_exit_only": True, "protected": False,
            "recovered": True, "flat_strikes": 0,
        }
        with self._trade_lock:
            if symbol in self.active_trades:
                return
            self.active_trades[symbol] = record
        self._critical_alert(
            f"ORPHAN_{symbol}",
            f"{symbol}: untracked {direction} position ({abs(size)} contracts) ADOPTED",
            f"Entry {smart_fmt(entry)}. Protective stop set at {smart_fmt(sl)} "
            f"({ORPHAN_SL_ATR_MULT}x ATR); it is managed by the candle-close stop and SuperTrend exit "
            f"only (no TP). Review manually.")
        if not self._ensure_protection(symbol, record):
            self._critical_alert(f"ORPHAN_NOSL_{symbol}", f"{symbol}: adopted position has NO exchange stop",
                                 "Exchange stop placement failed; retrying every reconcile cycle.")
        self._save_state()

    def _reconcile_positions(self, startup: bool = False) -> bool:
        """Compare exchange positions with local records. Returns False if the exchange could not be read."""
        if self.paper:
            return True
        positions = self.rest.get_all_positions()
        if positions is None:
            self._log("warning", "RECONCILE", "could not read exchange positions this cycle")
            return False
        for sym in list(self.symbols):
            pid = self.product_map.get(sym)
            p = positions.get(pid)
            actual = int(p["size"]) if p else 0
            trade = self.active_trades.get(sym)
            if trade is not None and trade.get("_reserved"):
                continue
            if trade is not None:
                if trade.get("_closing"):
                    continue
                if actual == 0:
                    age = 1e9
                    try:
                        age = time.time() - datetime.fromisoformat(trade["open_time"]).timestamp()
                    except Exception:
                        pass
                    trade["flat_strikes"] = int(trade.get("flat_strikes", 0)) + 1
                    if startup or (trade["flat_strikes"] >= FLAT_CONFIRM_STRIKES and age >= FLAT_MIN_TRADE_AGE):
                        self._finalize_external_close(sym, trade)
                    continue
                trade["flat_strikes"] = 0
                if (actual > 0) != (trade.get("direction") == "LONG"):
                    self._critical_alert(f"RECON_DIR_{sym}", f"{sym}: exchange direction differs from bot record",
                                         f"exchange size={actual}, bot={trade.get('direction')}. No automatic action.")
                    continue
                if abs(actual) != int(trade.get("size", 0)):
                    self._log("warning", "RECONCILE",
                              f"[{sym}] size mismatch: exchange={abs(actual)} bot={trade.get('size')} - adopting exchange size")
                    trade["size"] = abs(actual)
                    trade["size_original"] = abs(actual) if not trade.get("close_failed") else trade.get("size_original", abs(actual))
                    trade["protected"] = False     # bracket was sized for the old quantity
                if not trade.get("protected"):
                    if not self._ensure_protection(sym, trade):
                        self._critical_alert(f"UNPROT_{sym}", f"{sym}: position has NO exchange stop-loss",
                                             "Retrying every reconcile cycle.")
            elif actual != 0:
                self._adopt_orphan_position(sym, p)
        return True

    def _startup_reconcile(self) -> None:
        self._log("info", "RECOVERY", "Reconciling local state with the exchange before going live...")
        if not self._reconcile_positions(startup=True):
            self._critical_alert("RECON_START", "Startup reconciliation could not read exchange positions",
                                 "The reconcile loop keeps trying. Do not assume the account is flat.")
        for sym in self.symbols:
            pid = self.product_map.get(sym)
            orders = self.rest.get_open_orders(pid) if pid else None
            for o in (orders or []):
                if str(o.get("client_order_id", "")).startswith(f"{CLIENT_ID_PREFIX}-open"):
                    self._log("warning", "RECOVERY", f"[{sym}] cancelling stale entry order {o.get('id')} from a previous run")
                    self.rest.cancel_order(o["id"], pid)
        self._save_state()

    def _retry_failed_closes(self) -> None:
        for sym, t in list(self.active_trades.items()):
            if isinstance(t, dict) and t.get("close_failed") and not t.get("_closing"):
                self._close_trade(sym, t, t.get("close_pending_reason", "RETRY_CLOSE"),
                                  t.get("close_exit_hint"))

    def _start_reconcile_thread(self) -> None:
        if self.paper:
            return
        self._reconcile_thread = threading.Thread(
            target=self._reconcile_loop, daemon=True, name="Reconcile")
        self._reconcile_thread.start()
        self._log("info", "RECONCILE", f"Exchange reconciliation loop started (every {RECONCILE_INTERVAL}s)")

    def _reconcile_loop(self) -> None:
        while not self._watchdog_stop.is_set():
            for _ in range(RECONCILE_INTERVAL):
                if self._watchdog_stop.is_set():
                    return
                time.sleep(1)
            try:
                self._reconcile_positions()
                self._retry_failed_closes()
                self._save_state()
            except Exception as e:
                _log_exc("RECONCILE", f"reconcile cycle failed (loop continues): {e}")

    # ================================================================
    #  WATCHDOG
    # ================================================================
    def _start_watchdog(self) -> None:
        self._watchdog_stop.clear()
        self._watchdog_thread = threading.Thread(
            target=self._watchdog_loop, daemon=True, name="BotWatchdog"
        )
        self._watchdog_thread.start()
        self._log("info", "WATCHDOG", f"Health watchdog started (checks every {WATCHDOG_CHECK_INTERVAL // 60} min)")

    def _watchdog_loop(self) -> None:
        for _ in range(WATCHDOG_CHECK_INTERVAL):
            if self._watchdog_stop.is_set():
                return
            time.sleep(1)

        while not self._watchdog_stop.is_set():
            try:
                self._run_health_checks()
            except Exception as e:
                _log_exc("WATCHDOG", f"Watchdog check itself failed (watchdog keeps running): {e}")
            for _ in range(WATCHDOG_CHECK_INTERVAL):
                if self._watchdog_stop.is_set():
                    return
                time.sleep(1)

    def _run_health_checks(self) -> None:
        now = time.time()
        current_issues: Dict[str, str] = {}

        with self._capital_lock:
            capital_snapshot = self.trading_capital

        if capital_snapshot <= 0:
            current_issues["CAPITAL_ZERO"] = (
                "trading_capital is $0 or unset. The bot cannot size positions "
                "or evaluate the daily loss limit correctly in this state."
            )

        if not self._pipeline_ready.is_set():
            current_issues["PIPELINE_NOT_READY"] = (
                "The startup pipeline has not marked itself ready even though "
                "the watchdog has started - this should not normally happen, "
                "since the watchdog is only started after pipeline readiness "
                "is confirmed. Investigate the startup sequence."
            )

        # v15: trade-protection health
        for sym, t in list(self.active_trades.items()):
            if not isinstance(t, dict) or t.get("_reserved"):
                continue
            if t.get("close_failed"):
                current_issues[f"CLOSE_FAILED_{sym}"] = (
                    f"[{sym}] exchange close has failed {t.get('close_attempts', 0)} time(s); "
                    f"the position is still open and being retried.")
            if not self.paper and not t.get("protected"):
                current_issues[f"NO_SL_{sym}"] = (
                    f"[{sym}] open position has no confirmed exchange stop-loss.")

        ws_state = self.ws_manager.get_state() if self.ws_manager else "unknown"
        ws_down = ws_state in ("disconnected", "reconnecting")
        if ws_down:
            current_issues["WS_DOWN"] = (
                f"WebSocket state is '{ws_state}'. Live candle data may not be "
                f"updating, so no new signals can be detected until it reconnects."
            )

        expected_secs = self._tf.secs

        # --- WebSocket rebuild safeguard (fixes: watchdog never rebuilt a dead socket) ---
        ws_thread_dead = bool(
            self.ws_manager
            and self.ws_manager.get_state() != "stopped"
            and not self.ws_manager.is_thread_running()
        )
        if ws_down:
            if self._ws_down_since is None:
                self._ws_down_since = now
            ws_down_for = now - self._ws_down_since
        else:
            self._ws_down_since = None
            ws_down_for = 0.0
        if ws_thread_dead or (ws_down and ws_down_for >= WS_DOWN_REBUILD_SECONDS):
            self._log("error", "WATCHDOG",
                      f"WebSocket {'thread is dead' if ws_thread_dead else f'down for {int(ws_down_for)}s'} "
                      f"- forcing a fresh socket + backfill.")
            self._trigger_stale_recovery(list(self.symbols))
            if ws_down:
                self._ws_down_since = now

        ws_stale_symbols: List[str] = []
        for sym in self.symbols:
            last_update = self.last_ws_update_time.get(sym)
            reference = last_update if last_update is not None else self._start_time
            silence = now - reference
            if silence > WS_UPDATE_STALE_SECONDS:
                mins = int(silence // 60)
                if last_update is None:
                    current_issues[f"WS_STALE_{sym}"] = (
                        f"[{sym}] no WebSocket update (forming or closed candle) "
                        f"received at all since startup ({mins} min ago, "
                        f"threshold {WS_UPDATE_STALE_SECONDS}s) - the feed may "
                        f"never have subscribed correctly."
                    )
                else:
                    current_issues[f"WS_STALE_{sym}"] = (
                        f"[{sym}] no WebSocket update (forming or closed candle) "
                        f"received in {mins} min (threshold "
                        f"{WS_UPDATE_STALE_SECONDS}s) - the live feed looks dead "
                        f"even though the connection state is '{ws_state}'."
                    )
                ws_stale_symbols.append(sym)

        closed_candle_stale_symbols: List[str] = []
        for sym in self.symbols:
            forming = self._forming_candle.get(sym)
            last_closed = self._last_closed_time.get(sym, 0)

            if forming is not None:
                forming_time = forming["time"]
                deadline = forming_time + expected_secs + CANDLE_CLOSE_GRACE_SECONDS
                is_overdue = now > deadline and last_closed < forming_time
            else:
                forming_time = None
                deadline = self._start_time + expected_secs + CANDLE_CLOSE_GRACE_SECONDS
                is_overdue = now > deadline and last_closed == 0

            if not is_overdue:
                continue

            mins_overdue = int((now - deadline) // 60)
            if forming_time is not None:
                current_issues[f"STALE_{sym}"] = (
                    f"[{sym}] the candle starting at t={forming_time} should "
                    f"have closed by t={int(deadline)} (timeframe={self.timeframe} "
                    f"+ {CANDLE_CLOSE_GRACE_SECONDS}s grace) but no new closed "
                    f"candle has been processed - {mins_overdue} min overdue."
                )
            else:
                current_issues[f"NO_CANDLES_{sym}"] = (
                    f"[{sym}] no closed candle has been processed since "
                    f"startup, and the expected first close time "
                    f"(+{CANDLE_CLOSE_GRACE_SECONDS}s grace) has passed by "
                    f"{mins_overdue} min. Check the WebSocket symbol "
                    f"subscription matches Delta's feed."
                )

            fingerprint = (last_closed, forming_time)
            baseline = self._recovery_issue_baseline.get(sym)
            if baseline == fingerprint:
                self._log("debug", "WATCHDOG",
                          f"[{sym}] closed-candle deadline still overdue but "
                          f"unchanged since the last recovery attempt - "
                          f"withholding another recovery trigger until real "
                          f"progress is observed")
            else:
                closed_candle_stale_symbols.append(sym)

        stale_trigger_symbols = list(dict.fromkeys(ws_stale_symbols + closed_candle_stale_symbols))
        if stale_trigger_symbols and not ws_down and self.ws_manager and self.ws_manager.get_state() == "connected":
            self._trigger_stale_recovery(stale_trigger_symbols)

        daily_limit_active = self.daily_loss_tracker.is_limit_reached()
        if daily_limit_active:
            current_issues["DAILY_LIMIT_ACTIVE"] = (
                f"Daily loss limit is currently ACTIVE - no new trades will open. "
                f"{self.daily_loss_tracker.status()}. This is expected if you "
                f"genuinely hit your loss cap today; if it persists across a day "
                f"rollover, that itself is worth investigating."
            )

        for sym in self.symbols:
            if sym in stale_trigger_symbols:
                continue
            if sym in self.active_trades:
                continue
            if self._post_exit_cooldown.get(sym, 0) > 0:
                continue
            if daily_limit_active:
                continue
            last_candle = self.last_candle_time.get(sym)
            last_eval = self.last_eval_time.get(sym)
            if last_candle is not None:
                if last_eval is None or last_candle > last_eval:
                    stall_duration = now - last_candle
                    if stall_duration > expected_secs * EVAL_STALL_MULTIPLIER:
                        mins = int(stall_duration // 60)
                        current_issues[f"EVAL_BLOCKED_{sym}"] = (
                            f"[{sym}] closed candles are being processed but strategy "
                            f"evaluation has not run for {mins} min, with no valid skip "
                            f"reason (no stale feed, no open trade, no post-exit cooldown, "
                            f"no daily-loss gate). Something in the evaluation path may "
                            f"be silently failing. The bot auto-resets this symbol's S/R "
                            f"state after {SYMBOL_ERROR_RESET_THRESHOLD} consecutive "
                            f"processing errors - check bot.log for '[PROCESS-CANDLE]' / "
                            f"'[EVAL-SKIP]' entries for {sym}."
                        )

        self._reconcile_watchdog_issues(current_issues)

    def _reconcile_watchdog_issues(self, current_issues: Dict[str, str]) -> None:
        now = time.time()

        for key, message in current_issues.items():
            last_alert = self._active_watchdog_issues.get(key)
            if last_alert is None:
                self._log("error", "WATCHDOG", f"[{key}] {message}")
                if self.notifier:
                    self.notifier.send_health_alert(key, message, resolved=False)
                self._active_watchdog_issues[key] = now
            elif now - last_alert >= HEALTH_ALERT_COOLDOWN:
                self._log("error", "WATCHDOG", f"[{key}] (still active) {message}")
                if self.notifier:
                    self.notifier.send_health_alert(key, message, resolved=False)
                self._active_watchdog_issues[key] = now

        resolved_keys = [k for k in self._active_watchdog_issues if k not in current_issues]
        for key in resolved_keys:
            self._log("info", "WATCHDOG", f"[{key}] condition cleared")
            if self.notifier:
                self.notifier.send_health_alert(key, "This condition is no longer present.", resolved=True)
            del self._active_watchdog_issues[key]

    def _trigger_stale_recovery(self, stale_symbols: List[str]) -> None:
        now = time.time()
        with self._recovery_state_lock:
            if self._recovery_in_progress:
                self._log("info", "RECOVERY", f"Stale condition detected for {stale_symbols} but a recovery is already in progress - skipping")
                return
            elapsed = now - self._last_recovery_attempt
            if elapsed < STALE_RECOVERY_COOLDOWN:
                remaining = int(STALE_RECOVERY_COOLDOWN - elapsed)
                self._log("info", "RECOVERY", f"Stale condition detected for {stale_symbols} but still in cooldown ({remaining}s remaining) - skipping")
                return
            self._recovery_in_progress = True
            self._last_recovery_attempt = now
            for sym in stale_symbols:
                forming = self._forming_candle.get(sym)
                forming_time = forming["time"] if forming else None
                self._recovery_issue_baseline[sym] = (self._last_closed_time.get(sym, 0), forming_time)

        threading.Thread(
            target=self._run_stale_recovery, args=(stale_symbols,),
            daemon=True, name="StaleRecovery"
        ).start()

    def _run_stale_recovery(self, stale_symbols: List[str]) -> None:
        try:
            self._log("warning", "RECOVERY", f"Starting automatic stale-feed recovery (triggered by: {stale_symbols})")
            self._force_ws_reconnect()
            time.sleep(RECOVERY_SETTLE_SECONDS)
            for sym in self.symbols:
                try:
                    self._backfill_symbol(sym)
                except Exception as e:
                    _log_exc("RECOVERY", f"[{sym}] backfill during recovery failed, continuing with other symbols: {e}")
            self._log("info", "RECOVERY", "Recovery sequence complete - watchdog will confirm resolution on its next check")
        except Exception as e:
            _log_exc("RECOVERY", f"Stale-feed recovery attempt failed: {e}")
        finally:
            with self._recovery_state_lock:
                self._recovery_in_progress = False

    def _force_ws_reconnect(self) -> None:
        old_ws = self.ws_manager
        new_ws = DeltaWebSocket()
        self._wire_ws_callbacks(new_ws)
        ws_symbols = [to_ws_symbol(sym) for sym in self.symbols]
        new_ws.subscribe(self.timeframe, ws_symbols)
        new_ws.start()
        self.ws_manager = new_ws
        if old_ws:
            try:
                old_ws.stop()
            except Exception as e:
                _log_exc("RECOVERY", f"Error stopping old WebSocket during forced reconnect: {e}")
        self._log("info", "RECOVERY", "WebSocket force-reconnected with a fresh connection and re-subscribed to all symbols")

    def _handle_symbol_processing_error(self, symbol: str, exc: Exception) -> None:
        count = self._symbol_error_counts.get(symbol, 0) + 1
        self._symbol_error_counts[symbol] = count

        _log_exc("PROCESS-CANDLE",
                  f"[{symbol}] error #{count} while processing closed candle: {exc}")

        if count >= SYMBOL_ERROR_RESET_THRESHOLD:
            self._log("error", "SELF-HEAL",
                       f"[{symbol}] hit {count} consecutive processing errors - "
                       f"resetting S/R level state for this symbol and continuing.")
            sr_manager = self.sr_managers.get(symbol)
            if sr_manager:
                try:
                    sr_manager.reset()
                except Exception as e:
                    _log_exc("SELF-HEAL", f"[{symbol}] SR manager reset itself failed: {e}")
            self._symbol_error_counts[symbol] = 0
            if self.notifier:
                self.notifier.send_health_alert(
                    f"AUTO_RECOVERED_{symbol}",
                    f"[{symbol}] had {count} consecutive candle-processing errors. "
                    f"The bot automatically reset this symbol's S/R level state and "
                    f"will keep trading normally. See bot.log for the underlying "
                    f"exception if you want to investigate the root cause.",
                    resolved=False,
                )

    def _print_banner(self) -> None:
        print()
        print("+========================================================+")
        print("|   DELTA EXCHANGE INDIA - TRADING BOT  v15.0 (HARDENED)  |")
        print("|   Idempotent orders | reduce-only exits | exchange SL   |")
        print("|   Restart reconciliation | REST-verified candles        |")
        print("+========================================================+")
        print()

    def _print_startup_summary(self) -> None:
        mode_str = "PAPER (signals only)" if self.paper else "LIVE TRADING"
        risk_usd = self.trading_capital * self.risk_pct
        daily_limit_usd = self.trading_capital * self.daily_loss_limit_pct
        print("+--------------------------------------------------------+")
        print(f"  Mode              : {mode_str}")
        print(f"  Timeframe         : {self.timeframe}")
        mr_pct = self.mean_reversion_capital_pct if self.enable_mean_reversion else 0.0
        main_pct = 100.0 - mr_pct
        print(f"  Total capital     : ${self.trading_capital:,.2f} USD")
        print(f"  Main strategy cap : ${self.trading_capital * main_pct / 100:,.2f} ({main_pct:.1f}%)")
        if self.enable_mean_reversion:
            print(f"  Mean Rev. cap     : ${self.trading_capital * mr_pct / 100:,.2f} ({mr_pct:.1f}%)")
        print(f"  Risk / trade      : {self.config['risk_pct']}% of each strategy allocation")
        print(f"  Lot / contract    : {self.user_lot_size} (fallback; exchange contract value used per symbol when known)")
        print(f"  Take-Profit (def) : {TP_RR_RATIO:.1f}:1 (triggers on PRICE TOUCH)")
        print(f"  Take-Profit (ST)  : Both SuperTrends reverse direction")
        print(f"  Stop Loss         : CANDLE CLOSE (disabled in ST mode) + exchange emergency SL "
              f"{EMERGENCY_SL_EXTRA_STOP_MULT:.1f}x stop-distance beyond (always armed)")
        print(f"  Min reward/risk   : {MIN_ACCEPTABLE_RR:.2f} (after TP cap)")
        print(f"  Daily loss cap    : {self.daily_loss_limit_pct * 100:.0f}%  =  ~${daily_limit_usd:,.2f} USD (realised + open loss)")
        print(f"  Leverage          : {self.leverage}x")
        print(f"  Max open trades   : {self.max_trades}")
        print(f"  SHORT TRADES      : {'ENABLED' if self.enable_short else 'DISABLED'}")
        print(f"  LONG TRADES       : {'ENABLED' if self.enable_long else 'DISABLED'}")
        print(f"  Mean Reversion    : {'ENABLED' if self.enable_mean_reversion else 'DISABLED'} "
              f"(lookback={Z_LOOKBACK}, entry |Z| in [{Z_ENTRY_THRESHOLD}, {Z_HARD_STOP}), "
              f"price stop {Z_STOP_MIN_SIGMA}-{Z_STOP_MAX_SIGMA} sigma beyond entry (fixed at entry), mean exit |Z|<={Z_MEAN_EXIT_BAND}, "
              f"RSI SHORT>={Z_RSI_UPPER}/LONG<={Z_RSI_LOWER}, ST mode after both confirm)")
        print(f"  RSI SHORT filter  : RSI(14) >= {RSI_OVERBOUGHT}")
        print(f"  RSI LONG  filter  : {Z_RSI_OVERSOLD_BLOCK} <= RSI(14) <= {RSI_OVERSOLD}")
        print(f"  RSI LONG  BLOCK   : RSI(14) < {Z_RSI_OVERSOLD_BLOCK} (extreme oversold - no trades)")
        print(f"  NO RSI FILTER     : S/R Breakout/Breakdown and S/R False Breakout/Reversal")
        print(f"  Volume Expansion : {'ENABLED' if self.enable_volume_expansion else 'DISABLED'}")
        print(f"  Vol Expansion     : lookback={VOL_EXP_LOOKBACK} | tolerance={VOL_EXP_TOLERANCE*100:.2f}% | "
              f"requires 1 confirmation candle after breakout")
        print(f"  S/R Trade Timing  : IMMEDIATE on confirmation candle close")
        print(f"  S/R Levels        : actual swing highs/lows only (never averaged)")
        print(f"  S/R Strength      : ATR(14)-normalised reaction score, minimum {SR_MIN_SCORE:.0f}")
        print(f"  S/R Consolidation : redundant same-zone levels removed, strongest swing kept")
        print(f"  S/R History       : rebuilt from up to {CANDLE_LIMIT} closed candles (startup = live)")
        print(f"  Orders            : unique client_order_id, no blind retry, verify-by-id, reduce-only exits")
        print(f"  Candles           : closed candles confirmed from REST; gaps repaired synchronously")
        print(f"  Reconciliation    : every {RECONCILE_INTERVAL}s + at startup; state file '{self.state_file}'")
        print(f"  Price Precision   : auto dp via smart_fmt() - supports micro-price alts")
        print(f"  GMAIL             : {'ENABLED' if self.notifier and self.notifier.enabled else 'DISABLED'} (non-blocking async send)")
        print(f"  Health Watchdog   : ENABLED (checks every {WATCHDOG_CHECK_INTERVAL // 60} min)")
        print(f"  Auto Stale-Recover: ENABLED (cooldown {STALE_RECOVERY_COOLDOWN}s, WS-stale threshold "
              f"{WS_UPDATE_STALE_SECONDS}s, candle-close grace {CANDLE_CLOSE_GRACE_SECONDS}s)")
        print(f"  Self-Healing      : Per-symbol processing errors auto-reset after "
              f"{SYMBOL_ERROR_RESET_THRESHOLD} consecutive failures")
        print(f"  Post-Exit Cooldown: {POST_EXIT_COOLDOWN_CANDLES} closed candle(s) AFTER the exit candle")
        print(f"  PnL Source        : fill-based: (exit fill - entry fill) x contracts x contract value")
        print(f"  Capital Source    : wallet balance re-sync only when no other trade is open")
        print(f"  Position Sizing   : contracts = int(coin_qty / symbol lot size); "
              f"rejects if contracts < 1 (no max(1,...) fallback)")
        print(f"  Symbols ({len(self.symbols)}):")
        for sym in self.symbols:
            pid = self.product_map.get(sym, "???")
            tick_sz = self.rest.get_tick_size(sym)
            print(f"    - {sym:<22} pid={pid}  tick={smart_fmt(tick_sz)}  lot={self._lot_for(sym)}")
        print("+--------------------------------------------------------+")
        print()


# ================================================================
#  23. USER INPUT HELPERS
# ================================================================

def _divider(title: str = "") -> None:
    if title:
        pad = (56 - len(title) - 2) // 2
        print(f"\n  {'=' * pad} {title} {'=' * pad}")
    else:
        print(f"\n  {'=' * 58}")


def ask_timeframe() -> str:
    _divider("TIMEFRAME")
    print("  Options : 1m  |  5m  |  15m  |  1h")
    raw = input("  Enter timeframe (default = 1h) : ").strip().lower()
    return raw if raw in TIMEFRAME_MAP else "1h"


def ask_mode() -> Tuple[bool, str, str]:
    _divider("MODE")
    print("  [1]  Paper Mode   - signals only, no real orders")
    print("  [2]  Live Trading - real orders on Delta Exchange India")
    raw = input("  Enter 1 or 2 (default = 1) : ").strip()
    if raw == "2":
        _divider("API CREDENTIALS")
        api_key = input("  API Key    : ").strip()
        api_secret = input("  API Secret : ").strip()
        if not api_key or not api_secret:
            print("  [ERROR] Both required. Falling back to paper.")
            return True, "", ""
        return False, api_key, api_secret
    return True, "", ""


def ask_trade_directions() -> Tuple[bool, bool]:
    _divider("TRADE DIRECTIONS")
    print("  Select which types of trades the bot should execute:")
    print()
    enable_short = input("  Enable SHORT trades? (Y/n) : ").strip().lower() != 'n'
    enable_long = input("  Enable LONG trades? (Y/n) : ").strip().lower() != 'n'
    if not enable_short and not enable_long:
        print("\n  WARNING: Both short and long trades are disabled!")
        proceed = input("  Do you want to continue anyway? (y/N) : ").strip().lower()
        if proceed != 'y':
            print("  Restart and select at least one direction.")
            exit(0)
    print()
    print(f"  Short trades: {'ENABLED' if enable_short else 'DISABLED'}")
    print(f"  Long trades : {'ENABLED' if enable_long else 'DISABLED'}")
    print()
    return enable_short, enable_long


def ask_gmail_config() -> Optional[GmailNotifier]:
    _divider("GMAIL NOTIFICATIONS")
    print("  Get alerts for signals, trade executions, SuperTrend events, and daily limits.")
    print("  You'll need a Gmail App Password (not your regular password).")
    enable = input("  Enable Gmail notifications? (y/N) : ").strip().lower()
    if enable != 'y':
        print("  Gmail notifications DISABLED")
        return None
    print()
    sender = input("  Your Gmail address (e.g., yourname@gmail.com): ").strip()
    if not sender:
        print("  Invalid email. Notifications disabled.")
        return None
    app_password = input("  Gmail App Password (16 chars, no spaces): ").strip()
    if not app_password or len(app_password) < 10:
        print("  Invalid password. Notifications disabled.")
        return None
    recipients_raw = input("  Recipient emails (comma separated, default = your email): ").strip()
    recipients = [r.strip() for r in recipients_raw.split(",") if r.strip()] if recipients_raw else [sender]
    print(f"  Gmail notifications ENABLED for {', '.join(recipients)}")
    return GmailNotifier(
        sender_email=sender,
        gmail_app_password=app_password,
        recipient_emails=recipients,
        enabled=True,
    )


def ask_symbols(product_map: Dict[str, int]) -> List[str]:
    _divider("SYMBOLS")
    print("  Enter symbols (space/comma separated).")
    print("  Press Enter to AUTO-SELECT top 5 by volatility.")
    raw = input("  Symbols : ").strip().upper()
    if not raw:
        return []
    return [p.strip() for p in raw.replace(",", " ").split() if p.strip()]


def ask_leverage() -> int:
    _divider("LEVERAGE")
    try:
        lev = int(input("  Leverage x (default = 5) : ").strip() or 5)
        lev = max(1, min(lev, 200))
    except ValueError:
        lev = 5
    print(f"  Leverage : {lev}x")
    return lev


def ask_trading_capital(account_balance: float) -> float:
    _divider("TRADING CAPITAL")
    print(f"  Account balance : ${account_balance:,.2f} USD")
    raw = input(f"  Trading capital (default = ${account_balance:,.0f}) : ").strip()
    if not raw:
        return account_balance
    try:
        capital = float(raw)
    except ValueError:
        capital = account_balance
    if capital <= 0:
        return account_balance
    if capital > account_balance:
        print(f"  [WARN] Capping to balance ${account_balance:,.2f}")
        capital = account_balance
    return capital


def ask_mean_reversion_capital_pct() -> float:
    _divider("MEAN REVERSION CAPITAL ALLOCATION")
    print("  Enter the percentage of selected trading capital reserved for Mean Reversion.")
    print("  The remaining capital will be reserved for the main strategies.")
    while True:
        raw = input("  Mean Reversion allocation % (1-99, default = 50) : ").strip()
        try:
            pct = float(raw) if raw else 50.0
        except ValueError:
            print("  [ERROR] Enter a valid number between 1 and 99.")
            continue
        if 1.0 <= pct <= 99.0:
            print(f"  Mean Reversion: {pct:.2f}% | Main strategies: {100.0-pct:.2f}%")
            return pct
        print("  [ERROR] Allocation must be between 1 and 99 so both strategy groups receive capital.")


def ask_risk_params() -> Tuple[float, int]:
    _divider("RISK MANAGEMENT")
    try:
        risk = float(input("  Risk per trade % (default = 2) : ").strip() or 2)
        risk = max(0.01, min(risk, 100.0))
    except ValueError:
        risk = 2.0
    try:
        mx = int(input("  Max concurrent open trades (default = 2) : ").strip() or 2)
        mx = max(1, min(mx, 20))
    except ValueError:
        mx = 2
    print(f"  Risk/trade : {risk}%   Max open trades : {mx}")
    return risk, mx


def ask_daily_loss_limit() -> float:
    _divider("DAILY LOSS LIMIT")
    print("  Daily loss limit stops trading if cumulative REALIZED + OPEN trade losses exceed this % of day-start capital.")
    print("  (Realized PnL is derived from actual exit/entry fills of each trade.)")
    try:
        daily_loss = float(input("  Daily loss limit % (default = 5) : ").strip() or 5)
        daily_loss = max(0.1, min(daily_loss, 50.0))
    except ValueError:
        daily_loss = 5.0
    print(f"  Daily loss limit : {daily_loss}% of day-start trading capital")
    return daily_loss


def ask_user_lot_size(symbols: List[str]) -> float:
    _divider("LOT / CONTRACT SIZE")
    print("  Enter the lot/contract size for your selected coin(s).")
    print("  Examples:  0.01 ETH   |   0.001 BTC   |   1 SOL   |   0.1 DOGE")
    print("  Used as a fallback; the exchange's contract value is used per symbol when available.")
    print()
    if symbols:
        print(f"  Selected symbol(s): {', '.join(symbols)}")
    while True:
        raw = input("  Enter lot size (e.g. 0.01) : ").strip()
        if not raw:
            print("  [ERROR] Lot size cannot be empty. Try again.")
            continue
        try:
            lot = float(raw)
        except ValueError:
            print("  [ERROR] Invalid number. Try again.")
            continue
        if lot <= 0:
            print("  [ERROR] Lot size must be > 0. Try again.")
            continue
        print(f"  Lot size : {lot}")
        return lot


def test_gmail():
    print("\n  TESTING GMAIL NOTIFICATIONS")
    print("  " + "=" * 50)
    sender = input("  Your Gmail address: ").strip()
    if not sender:
        print("  Invalid email. Test cancelled.")
        return
    app_password = input("  Gmail App Password: ").strip()
    if not app_password:
        print("  Invalid password. Test cancelled.")
        return
    notifier = GmailNotifier(
        sender_email=sender,
        gmail_app_password=app_password,
        recipient_emails=[sender],
        enabled=True,
    )
    print("\n  Sending test signal notification (async, non-blocking)...")
    success = notifier.send_signal({
        "direction": "LONG",
        "symbol": "BTCUSD_PERP",
        "strategy": "TEST_SIGNAL",
        "timeframe": "1h",
        "entry": 65000.0,
        "stop_loss": 63000.0,
        "take_profit": 69000.0,
        "rsi": 28.5,
        "mode": "PAPER",
        "risk_usd": 20.0,
        "trading_capital": 1000.0,
        "time": datetime.now(timezone.utc).isoformat(),
        "no_rsi": False,
    })
    if success:
        print("  Test email dispatched in the background - check bot.log for SUCCESS/FAILURE.")
        time.sleep(3)
    else:
        print("  Failed to dispatch email (notifier disabled).")


# ================================================================
#  24. ENTRY POINT
# ================================================================

def main() -> None:
    print()
    print("  +========================================================+")
    print("  |   DELTA EXCHANGE INDIA  -  TRADING BOT  v15.0 (HARDENED)|")
    print("  +========================================================+")

    _divider("SETUP")
    enable_mean_reversion = input("  Enable Single-Coin Mean Reversion strategy? (y/N) : ").strip().lower() == "y"
    print(f"  Single-Coin Mean Reversion: {'ENABLED' if enable_mean_reversion else 'DISABLED'} (uses the same configured coins)")
    enable_volume_expansion = input("  Enable Volume Expansion strategy? (y/N) : ").strip().lower() == "y"
    print(f"  Volume Expansion: {'ENABLED' if enable_volume_expansion else 'DISABLED'}")
    enable_false_breakout = input("  Enable False Breakout Strategies? (yes/no) : ").strip().lower() in ("y", "yes")
    print(f"  False Breakout Strategies: {'ENABLED' if enable_false_breakout else 'DISABLED'}")
    test_gmail_first = input("  Test Gmail notifications first? (y/N) : ").strip().lower()
    if test_gmail_first == 'y':
        test_gmail()
        print("\n  Continuing with bot setup...")

    timeframe = ask_timeframe()
    paper, api_key, api_secret = ask_mode()
    enable_short, enable_long = ask_trade_directions()
    notifier = ask_gmail_config()

    _divider("CONNECTING TO DELTA EXCHANGE INDIA")
    rest_tmp = DeltaREST(api_key, api_secret)

    print("  Loading product catalogue...")
    product_map = rest_tmp.fetch_product_map()
    if not product_map:
        print("  [WARNING] Could not load product catalogue. Main bot may not start;")
        print("            independent Fed and tech detectors will still be configured and launched.")
    else:
        print(f"  {len(product_map)} products loaded.")

    raw_symbols = ask_symbols(product_map)

    user_lot_size = ask_user_lot_size(raw_symbols)

    leverage = ask_leverage()

    account_balance = 0.0
    if not paper:
        print("\n  Fetching account balance...")
        account_balance = rest_tmp.get_usd_balance() or 0.0
    else:
        _divider("PAPER MODE CAPITAL")
        try:
            account_balance = float(input("  Notional capital USD (default = 1000) : ").strip() or 1000)
        except ValueError:
            account_balance = 1000.0

    trading_capital = ask_trading_capital(account_balance)
    mean_reversion_capital_pct = 0.0
    if enable_mean_reversion:
        mean_reversion_capital_pct = ask_mean_reversion_capital_pct()
    risk_pct, max_trades = ask_risk_params()
    daily_loss_limit_pct = ask_daily_loss_limit()

    # Configuration order: main bot questions first, then Fed, then tech.
    _divider("FED RATE DETECTOR")
    fed_config = fed_rate_detector.ask_runtime_config()
    _divider("TECH STOCK INDEX DETECTOR")
    tech_config = tech_stock.ask_runtime_config()

    _divider("CONFIRM")
    risk_usd = trading_capital * risk_pct / 100
    daily_limit_usd = trading_capital * (daily_loss_limit_pct / 100)
    print(f"  Mode              : {'PAPER' if paper else 'LIVE TRADING'}")
    print(f"  Timeframe         : {timeframe}")
    print(f"  Short Trades      : {'ENABLED' if enable_short else 'DISABLED'}")
    print(f"  Long Trades       : {'ENABLED' if enable_long else 'DISABLED'}")
    print(f"  Symbols           : {raw_symbols if raw_symbols else 'AUTO-SELECT'}")
    print(f"  Lot / contract    : {user_lot_size} (fallback; exchange contract value used per symbol when known)")
    print(f"  Leverage          : {leverage}x")
    main_capital = trading_capital * (100.0 - mean_reversion_capital_pct) / 100.0
    mean_reversion_capital = trading_capital * mean_reversion_capital_pct / 100.0
    print(f"  Total capital     : ${trading_capital:,.2f}")
    print(f"  Main strategy cap : ${main_capital:,.2f} ({100.0 - mean_reversion_capital_pct:.1f}%)")
    if enable_mean_reversion:
        print(f"  Mean Rev. cap     : ${mean_reversion_capital:,.2f} ({mean_reversion_capital_pct:.1f}%)")
    print(f"  Risk / trade      : {risk_pct}% of each strategy allocation")
    print(f"  Main risk amount  : ~${main_capital * risk_pct / 100.0:,.2f}")
    if enable_mean_reversion:
        print(f"  Mean Rev. risk    : ~${mean_reversion_capital * risk_pct / 100.0:,.2f}")
    print(f"  Take-Profit (def) : {TP_RR_RATIO:.1f}:1 R:R (triggers on PRICE TOUCH)")
    print(f"  Take-Profit (ST)  : Both SuperTrends reverse")
    print(f"  Stop Loss         : CANDLE CLOSE + exchange emergency SL ({EMERGENCY_SL_EXTRA_STOP_MULT:.1f}x stop-distance beyond)")
    print(f"  Daily loss cap    : {daily_loss_limit_pct}%  =  ~${daily_limit_usd:,.2f} (realised + open loss)")
    print(f"  Max open trades   : {max_trades}")
    print(f"  GMAIL             : {'ENABLED' if notifier and notifier.enabled else 'DISABLED'}")
    print(f"  Fed detector      : {'ENABLED' if fed_config.get('enabled') else 'DISABLED'}")
    print(f"  Tech index        : {'ENABLED' if tech_config.get('enabled') else 'DISABLED'}")
    print(f"  Mean Reversion    : {'ENABLED' if enable_mean_reversion else 'DISABLED'} | lookback={Z_LOOKBACK} | entry |Z|>={Z_ENTRY_THRESHOLD} | mean exit |Z|<={Z_MEAN_EXIT_BAND} | price stop {Z_STOP_MIN_SIGMA}-{Z_STOP_MAX_SIGMA} sigma (fixed at entry) | RSI short>={Z_RSI_UPPER}, long<={Z_RSI_LOWER}")
    print(f"  Post-Exit Cooldown: {POST_EXIT_COOLDOWN_CANDLES} closed candles per symbol after the exit candle")
    print(f"  PnL Source        : fill-based (exit fill - entry fill) x contracts x contract value")
    print(f"  Capital Source    : wallet re-sync only when no other trade is open")
    print(f"  Position Sizing   : contracts = int(coin_qty / symbol lot size); "
          f"rejects if contracts < 1 (no max(1,...) fallback)")
    print(f"  RSI Filters       : SHORT >= {RSI_OVERBOUGHT}; LONG {Z_RSI_OVERSOLD_BLOCK} to {RSI_OVERSOLD}; below {Z_RSI_OVERSOLD_BLOCK} blocked")
    print(f"  Volume Expansion  : {'ENABLED' if enable_volume_expansion else 'DISABLED'}")
    print(f"  False Breakouts   : {'ENABLED' if enable_false_breakout else 'DISABLED'} (3 progressive validation closes + 3 wait closes + retest)")
    if enable_volume_expansion:
        print(f"  Vol Expansion     : lookback={VOL_EXP_LOOKBACK} | tolerance={VOL_EXP_TOLERANCE*100:.2f}% | confirmation required")
    print("  Removed Strategies: Doji, Engulfing, Range Break")
    print()

    if trading_capital <= 0:
        print("  [ERROR] Trading capital is $0 - the bot cannot start. Enter a positive amount.")
        return

    if user_lot_size <= 0:
        print("  [ERROR] Lot size must be > 0 - the bot cannot start.")
        return

    confirm = input("  Type YES to start the bot : ").strip().upper()
    if confirm != "YES":
        print("  Cancelled.")
        return

    # Collect the market context before bot.start(), so its existing startup
    # report can deliver one combined message (S/R + tech index + Fed rate).
    startup_market_data = {}
    if fed_config.get("enabled"):
        try:
            startup_market_data["fed"] = fed_rate_detector.get_startup_snapshot()
        except Exception as exc:
            startup_market_data["fed_error"] = str(exc)
            _log_exc("STARTUP-DIGEST", f"Fed snapshot unavailable: {exc}")
    if tech_config.get("enabled"):
        try:
            startup_market_data["tech"] = tech_stock.get_startup_snapshot(
                tech_config["tickers"], tech_config["massive_key"], tech_config["fmp_key"]
            )
        except Exception as exc:
            startup_market_data["tech_error"] = str(exc)
            _log_exc("STARTUP-DIGEST", f"Tech index snapshot unavailable: {exc}")

    cfg = {
        "startup_market_data": startup_market_data,
        "paper_mode": paper,
        "symbols": raw_symbols,
        "risk_pct": risk_pct,
        "leverage": leverage,
        "trading_capital": trading_capital,
        "max_concurrent_trades": max_trades,
        "timeframe": timeframe,
        "api_key": api_key,
        "api_secret": api_secret,
        "daily_loss_limit_pct": daily_loss_limit_pct / 100.0,
        "enable_short": enable_short,
        "enable_long": enable_long,
        "enable_mean_reversion": enable_mean_reversion,
        "mean_reversion_capital_pct": mean_reversion_capital_pct,
        "enable_volume_expansion": enable_volume_expansion,
        "enable_false_breakout": enable_false_breakout,
        "user_lot_size": user_lot_size,
    }

    # Bind legacy security helpers to this runtime and create shared API recovery.
    serede.bind_runtime_globals(globals())
    stop_event = threading.Event()
    # Avoid separate API failure/recovery emails during the startup digest phase.
    # After the single digest is queued, normal deduplicated service alerts resume.
    api_guard = serede.ApiResilience(notifier=None)
    service_threads = []

    bot = None
    main_bot_supervisor = None
    try:
        bot = TradingBot(cfg, notifier=notifier)
        bot.start()
        api_guard.notifier = notifier
        if bot.running and bot.symbols:
            main_bot_supervisor = serede.MainBotSupervisor(bot, notifier=notifier)
            main_bot_supervisor.start()
    except Exception as exc:
        _log_exc("STARTUP", f"Main trading bot failed during startup: {exc}")

    # Start the main bot first, then Fed, then tech. Each service owns its loop/thread.
    # A failed bot startup must not prevent the independent detectors from running.
    if fed_config.get("enabled"):
        t = threading.Thread(
            target=serede.run_supervised_service,
            kwargs={
                "label": "FED",
                "target": fed_rate_detector.run_service,
                "config": fed_config,
                "notifier": notifier,
                "api_guard": api_guard,
                "stop_event": stop_event,
            },
            name="FedRateDetector",
            daemon=True,
        )
        t.start()
        service_threads.append(t)
        print("  [START] Fed rate detector launched independently.")

    if tech_config.get("enabled"):
        t = threading.Thread(
            target=serede.run_supervised_service,
            kwargs={
                "label": "TECH",
                "target": tech_stock.run_service,
                "config": tech_config,
                "notifier": notifier,
                "api_guard": api_guard,
                "stop_event": stop_event,
            },
            name="TechStockDetector",
            daemon=True,
        )
        t.start()
        service_threads.append(t)
        print("  [START] Tech stock detector launched independently.")

    if bot is None or not bot.running or not bot.symbols:
        print("  [WARNING] Main trading bot did not fully start. Detector services continue independently.")
    else:
        print("  [START] Main trading bot is running.")

    print()
    print("  Integrated services are running independently. Press Ctrl+C to stop all.")
    print()

    try:
        while True:
            time.sleep(60)
            try:
                if bot is None:
                    print("  [STATUS] Trading bot unavailable; independent detector services remain active.")
                    continue
                open_n = len(bot.active_trades)
                open_syms = list(bot.active_trades.keys())
                ws_state = bot.ws_manager.get_state() if bot.ws_manager else "N/A"
                st_info = ""
                for sym, t in bot.active_trades.items():
                    if isinstance(t, dict) and t.get("st_mode"):
                        st_info += f"[{sym}:ST-MODE] "
                    if isinstance(t, dict) and t.get("close_failed"):
                        st_info += f"[{sym}:CLOSE-FAILED] "
                cooldown_info = ""
                for sym, remaining in bot._post_exit_cooldown.items():
                    if remaining and remaining > 0:
                        cooldown_info += f"[{sym}:COOLDOWN {remaining}] "
                with bot._capital_lock:
                    cap_snapshot = bot.trading_capital
                print(
                    f"  [STATUS] Open={open_n}/{max_trades}  "
                    f"Signals={len(bot.signals)}  "
                    f"TPs={len(bot.tp_events)}  SLs={len(bot.sl_events)}  "
                    f"WS={ws_state}  Capital=${cap_snapshot:,.2f}  "
                    f"Lot={bot.user_lot_size}  "
                    f"{bot.daily_loss_tracker.status()}  "
                    + (f"Trades={open_syms}" if open_syms else "NoOpenTrades")
                    + (f"  {st_info}" if st_info else "")
                    + (f"  {cooldown_info}" if cooldown_info else "")
                )
            except Exception as e:
                _log_exc("STATUS", f"Status print failed (bot itself keeps running): {e}")
    except KeyboardInterrupt:
        print("\n  Stopping all services...")
        stop_event.set()
        try:
            if main_bot_supervisor is not None:
                main_bot_supervisor.stop()
        except Exception as exc:
            _log_exc("SHUTDOWN", f"Main bot supervisor stop raised: {exc}")
        try:
            if bot is not None:
                bot.stop()
        except Exception as exc:
            _log_exc("SHUTDOWN", f"Trading bot stop raised: {exc}")
        for worker in service_threads:
            worker.join(timeout=5)
        print("  All services stopped. Goodbye.")
        print()


if __name__ == "__main__":
    main()
