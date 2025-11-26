# wsgi.py
"""
WSGI entrypoint for gunicorn.
This module imports the Flask app and starts background threads on import
so that gunicorn workers will have the websocket listener running.
"""

import threading
import logging
from app import app, init_matrix_template, binance_ws_listener, periodic_recompute_windows, matrix_lock, matrix

logger = logging.getLogger(__name__)

def start_background_threads():
    # initialize matrix if empty
    with matrix_lock:
        if not matrix:
            # matrix is a deque object — refill if needed
            new_matrix = init_matrix_template()
            # if original is deque, we need to mutate in-place
            try:
                matrix.clear()
                # deque can't be replaced easily; just ensure it's empty
            except Exception:
                pass

    # start threads as daemon so they don't block shutdown
    t_ws = threading.Thread(target=binance_ws_listener, daemon=True, name="binance-ws-listener")
    t_ws.start()
    logger.info("Started binance websocket listener thread.")

    t_recompute = threading.Thread(target=periodic_recompute_windows, kwargs={"interval_seconds": 60}, daemon=True, name="periodic-recompute")
    t_recompute.start()
    logger.info("Started periodic recompute thread.")


# Start threads on import (gunicorn imports this module)
start_background_threads()

# WSGI application variable for gunicorn
application = app
