# app.py
"""
Flask app + Binance websocket listener.
- Public Binance kline stream for BTC/USDT (1s resolution).
- Maintains an in-memory 'matrix' (example: last N OHLC candles).
- Periodically recomputes / persists to file.
- Exposes /matrix and /health endpoints.
"""

import os
import json
import time
import threading
import logging
from datetime import datetime, timezone
from collections import deque

from flask import Flask, jsonify, make_response

# Optional: websocket-client (pip install websocket-client)
import websocket

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Flask app
app = Flask(__name__)

# Configurable via env var
CSV_PATH = os.environ.get("CSV_PATH", "/tmp/latest_matrix.json")
SYMBOL = os.environ.get("SYMBOL", "btcusdt")
KLINE_INTERVAL = os.environ.get("KLINE_INTERVAL", "1s")  # descriptive only; Binance uses stream name
WEBSOCKET_URL = f"wss://stream.binance.com:9443/ws/{SYMBOL}@kline_1s"

# In-memory matrix: hold last N candles as deque of dicts
MAX_CANDLES = int(os.environ.get("MAX_CANDLES", "120"))  # default keep last 120 seconds
matrix_lock = threading.Lock()
matrix = deque(maxlen=MAX_CANDLES)


def init_matrix_template():
    """
    Return initial matrix (empty). Kept as function to be explicit.
    """
    return deque(maxlen=MAX_CANDLES)


def _parse_kline_event(evt: dict):
    """
    Parse Binance kline event structure to our candle dict.
    This function expects the payload to have "k" with OHLC fields.
    """
    k = evt.get("k", {})
    candle = {
        "startTime": k.get("t"),  # epoch ms
        "closeTime": k.get("T"),
        "open": float(k.get("o", 0)),
        "high": float(k.get("h", 0)),
        "low": float(k.get("l", 0)),
        "close": float(k.get("c", 0)),
        "volume": float(k.get("v", 0)),
        "isClosed": bool(k.get("x", False))
    }
    # Convert times to ISO strings for convenience
    try:
        candle["startTimeISO"] = datetime.fromtimestamp(candle["startTime"]/1000, tz=timezone.utc).isoformat()
        candle["closeTimeISO"] = datetime.fromtimestamp(candle["closeTime"]/1000, tz=timezone.utc).isoformat()
    except Exception:
        pass
    return candle


def on_message(ws, message):
    """
    Callback for websocket messages.
    """
    try:
        obj = json.loads(message)
    except Exception:
        logger.exception("Failed to json-decode websocket message")
        return

    # Binance kline payload includes "k"
    if "k" in obj:
        candle = _parse_kline_event(obj)
        with matrix_lock:
            matrix.append(candle)
        # Optionally persist every N messages or only when closed
        if candle.get("isClosed"):
            _persist_matrix()
    else:
        # ignore non-kline messages (e.g., ping)
        pass


def on_error(ws, error):
    logger.error("Websocket error: %s", error)


def on_close(ws, close_status_code, close_msg):
    logger.warning("Websocket closed: %s %s", close_status_code, close_msg)


def on_open(ws):
    logger.info("Websocket connection opened to %s", WEBSOCKET_URL)


def binance_ws_listener():
    """
    Connect to Binance websocket and listen forever (with auto-reconnect).
    This runs in its own thread as a daemon. It will try to reconnect on failure.
    """
    backoff = 1
    while True:
        try:
            logger.info("Connecting to Binance WebSocket: %s", WEBSOCKET_URL)
            # websocket-client run_forever will block until closed
            ws = websocket.WebSocketApp(
                WEBSOCKET_URL,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
                on_open=on_open
            )
            # run_forever will return when connection closed or error; it blocks
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            logger.exception("Exception in websocket run loop: %s", e)
        # Reconnect with exponential backoff (cap)
        logger.info("Reconnecting in %s seconds...", backoff)
        time.sleep(backoff)
        backoff = min(backoff * 2, 60)


def periodic_recompute_windows(interval_seconds: int = 60):
    """
    Periodic task that recomputes any windowed aggregations (example: simple stats)
    and persists matrix to file every interval_seconds.
    """
    while True:
        try:
            # compute simple stats
            with matrix_lock:
                candles = list(matrix)
            if candles:
                closes = [c["close"] for c in candles if c.get("close") is not None]
                if closes:
                    latest = closes[-1]
                    sma = sum(closes) / len(closes)
                    logger.info("Periodic recompute: latest=%.2f, sma(last %d)=%.2f", latest, len(closes), sma)
                else:
                    logger.info("Periodic recompute: no closes available")
                # persist
                _persist_matrix()
            else:
                logger.info("Periodic recompute: matrix empty")
        except Exception:
            logger.exception("Error during periodic recompute")
        time.sleep(interval_seconds)


def _persist_matrix():
    """
    Persist current matrix to a JSON file (CSV/XLSX can be used too). Uses CSV_PATH env var.
    Note: rendered filesystem is ephemeral — for long-term storage use S3 or Render Persistent Disk.
    """
    try:
        with matrix_lock:
            data = list(matrix)
        data_to_write = {
            "symbol": SYMBOL,
            "updatedAt": datetime.now(tz=timezone.utc).isoformat(),
            "count": len(data),
            "candles": data
        }
        tmp_path = CSV_PATH + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(data_to_write, f, indent=2)
        os.replace(tmp_path, CSV_PATH)
        logger.debug("Persisted matrix to %s (count=%d)", CSV_PATH, len(data))
    except Exception:
        logger.exception("Failed to persist matrix")


# ---- Flask endpoints ----

@app.route("/health")
def health():
    return make_response(jsonify({"status": "ok", "time": datetime.now(tz=timezone.utc).isoformat()}), 200)


@app.route("/matrix")
def get_matrix():
    with matrix_lock:
        data = list(matrix)
    return jsonify({
        "symbol": SYMBOL,
        "count": len(data),
        "candles": data
    })


@app.route("/")
def root():
    return make_response(
        jsonify({
            "message": "BTC matrix service (Flask + Binance websocket). See /matrix and /health",
            "symbol": SYMBOL
        }), 200
    )


# ---- For local debug only (not used by gunicorn on Render) ----
if __name__ == "__main__":
    # If you run `python app.py` locally, start threads and run Flask dev server
    logger.info("Starting local dev server and background threads...")
    # start background threads
    t_ws = threading.Thread(target=binance_ws_listener, daemon=True)
    t_ws.start()
    t_recompute = threading.Thread(target=periodic_recompute_windows, kwargs={"interval_seconds": 60}, daemon=True)
    t_recompute.start()

    # run flask dev server (not for production)
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=True)
