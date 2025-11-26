from flask import Flask, jsonify, request, abort
import Websocket_Server  # your existing script
from datetime import datetime, timezone

app = Flask(__name__)

@app.route("/")
def home():
    return jsonify({
        "status": "ok",
        "msg": "Flask API running on Render",
        "candles_stored": len(Websocket_Server.candles)
    })

@app.route("/health")
def health():
    return jsonify({
        "status": "ok",
        "time_utc": datetime.now(timezone.utc).isoformat(),
        "candles_stored": len(Websocket_Server.candles)
    })

@app.route("/latest")
def latest():
    with Websocket_Server.candles_lock:
        if not Websocket_Server.candles:
            return ("", 204)
        return jsonify(Websocket_Server.candles[-1])

@app.route("/history")
def history():
    try:
        limit = int(request.args.get("limit", "200"))
    except:
        abort(400, "limit must be int")

    if limit < 1:
        limit = 1

    with Websocket_Server.candles_lock:
        out = Websocket_Server.candles[-limit:]

    return jsonify(out)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000)
