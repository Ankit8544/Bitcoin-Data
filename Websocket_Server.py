import json
import time
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime, timezone
from typing import List, Dict
import websocket

WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@kline_1s"
HTTP_HOST = "0.0.0.0"
HTTP_PORT = 8000
MAX_HISTORY = 5000  # keep this many candles in memory

# Thread-safe storage for candles
candles_lock = threading.Lock()

# store candles as dicts: {"start_ts": int(ms), "end_ts": int(ms), "open": str, "high": str, "low": str, "close": str, "volume": str, "is_closed": bool, "ingest_time": ISOstr}
candles: List[Dict] = []

# WebSocket handlers
def add_or_update_candle(candle):
    """Insert or update by start_ts (ms). Keep max history."""
    with candles_lock:
        if not candles:
            candles.append(candle)
            return
        if candles[-1]["start_ts"] == candle["start_ts"]:
            candles[-1].update(candle)
        else:
            if candle["start_ts"] > candles[-1]["start_ts"]:
                candles.append(candle)
            else:
                for i,r in enumerate(candles):
                    if r["start_ts"] == candle["start_ts"]:
                        candles[i].update(candle)
                        break
                else:
                    candles.append(candle)
                    candles.sort(key=lambda x: x["start_ts"])
        if len(candles) > MAX_HISTORY:
            del candles[0: len(candles) - MAX_HISTORY]

# WebSocket event handlers
def on_message(ws, message):
    try:
        data = json.loads(message)
        k = data.get("k")
        if not k:
            return
        start_ts = int(k.get("t"))
        end_ts = int(k.get("T"))
        o = k.get("o")
        h = k.get("h")
        l = k.get("l")
        c = k.get("c")
        v = k.get("v")
        closed = bool(k.get("x", False))
        ingest_time = datetime.now(timezone.utc).isoformat()
        candle = {
            "start_ts": start_ts,
            "end_ts": end_ts,
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": v,
            "is_closed": closed,
            "ingest_time": ingest_time
        }
        add_or_update_candle(candle)
    except Exception as e:
        print("on_message error:", e)

# WebSocket event handlers
def on_error(ws, error):
    print("WebSocket error:", error)

# WebSocket event handlers
def on_close(ws, close_status_code, close_msg):
    print("WebSocket closed:", close_status_code, close_msg)

# WebSocket event handlers
def on_open(ws):
    print("WS opened")

# WebSocket client with reconnection logic
def start_ws_client():
    backoff = 1
    while True:
        try:
            ws = websocket.WebSocketApp(
                WS_URL,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            print("WS connection failed:", e, "reconnecting in", backoff, "s")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)

# HTTP server handler
class SimpleAPIHandler(BaseHTTPRequestHandler):
    def _send_json(self, obj, code=200):
        payload = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        path = self.path.split('?', 1)[0]
        query = {}
        if '?' in self.path:
            q = self.path.split('?', 1)[1]
            for part in q.split('&'):
                if '=' in part:
                    k,v = part.split('=',1)
                    query[k] = v
        if path == "/" or path == "/health":
            self._send_json({"status": "ok", "msg": "WS->HTTP API running", "candles_stored": len(candles)})
            return
        if path == "/latest":
            with candles_lock:
                if not candles:
                    self._send_json({}, 204)
                    return
                latest = candles[-1]
            self._send_json(latest)
            return
        if path == "/history":
            limit = int(query.get("limit", "200"))
            if limit < 1: limit = 1
            with candles_lock:
                out = candles[-limit:]
            self._send_json(out)
            return
        # not found
        self._send_json({"error": "not found"}, 404)

# Start HTTP server
def start_http_server():
    server = HTTPServer((HTTP_HOST, HTTP_PORT), SimpleAPIHandler)
    print(f"HTTP server listening on http://{HTTP_HOST}:{HTTP_PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("HTTP server stopped")
        server.server_close()

# Start WS thread
ws_thread = threading.Thread(target=start_ws_client, daemon=True)
ws_thread.start()

# Start HTTP server thread
http_thread = threading.Thread(target=start_http_server, daemon=True)
http_thread.start()

print("Started background WS client and HTTP API. Try:")
print(f"  Health: http://localhost:{HTTP_PORT}/health")
print(f"  Latest candle: http://localhost:{HTTP_PORT}/latest")
print(f"  History (200): http://localhost:{HTTP_PORT}/history?limit=200")