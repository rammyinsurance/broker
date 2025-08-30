import os
import inspect
import asyncio
from datetime import datetime
from functools import wraps
from typing import Any, Optional

from flask import Flask, jsonify, request
from flask_cors import CORS
from dotenv import load_dotenv

# ===================== Config flags =====================
load_dotenv()
PREFER_SYNC = os.getenv("XTS_PREFER_SYNC", "1").lower() in ("1", "true", "yes")

# ===================== XTS SDK import ladder =====================
XTSConnect: Optional[Any] = None
_IMPORT_SOURCE = None
_IS_ASYNC_CLIENT = False

def _try_imports():
    global XTSConnect, _IMPORT_SOURCE, _IS_ASYNC_CLIENT

    if PREFER_SYNC:
        # Try sync first
        try:
            from Connect import XTSConnect as _X  # GitHub SDK
            XTSConnect = _X
            _IMPORT_SOURCE = "Connect (GitHub)"
            _IS_ASYNC_CLIENT = False
            return
        except Exception:
            pass
        try:
            from XTSConnect import XTSConnect as _X  # PyPI classic
            XTSConnect = _X
            _IMPORT_SOURCE = "XTSConnect (PyPI)"
            _IS_ASYNC_CLIENT = False
            return
        except Exception:
            pass

    # Try async (fallback)
    try:
        from xts_api_client.xts_connect_async import XTSConnect as _X
        XTSConnect = _X
        _IMPORT_SOURCE = "xts_api_client.xts_connect_async"
        _IS_ASYNC_CLIENT = True
        return
    except Exception:
        pass

    # If we preferred async (env) but still want sync fallback:
    if not PREFER_SYNC:
        try:
            from Connect import XTSConnect as _X
            XTSConnect = _X
            _IMPORT_SOURCE = "Connect (GitHub)"
            _IS_ASYNC_CLIENT = False
            return
        except Exception:
            pass
        try:
            from XTSConnect import XTSConnect as _X
            XTSConnect = _X
            _IMPORT_SOURCE = "XTSConnect (PyPI)"
            _IS_ASYNC_CLIENT = False
            return
        except Exception:
            pass

_try_imports()

if XTSConnect is None:
    raise ImportError(
        "XTS SDK not found.\n"
        "Install one of these and restart:\n"
        "  1) pip install xts-api-client                    (async)\n"
        '  2) pip install "git+https://github.com/symphonyfintech/xts-pythonclient-api-sdk.git"  (sync)\n'
        "  3) pip install XTSConnect                         (sync; some distributions)\n"
        "Or set XTS_PREFER_SYNC=1 to prefer the sync variants."
    )

# ===================== Base configuration =====================
# Interactive
I_API_KEY = os.getenv("XTS_I_API_KEY", "")
I_API_SECRET = os.getenv("XTS_I_API_SECRET", "")
I_SOURCE = os.getenv("XTS_I_SOURCE", "WEBAPI")
I_CLIENT_ID = os.getenv("XTS_I_CLIENT_ID", "")  # dealer ID; leave blank for investor creds
I_USER_ID = os.getenv("XTS_I_USER_ID", "")

# MarketData
M_API_KEY = os.getenv("XTS_M_API_KEY", "")
M_API_SECRET = os.getenv("XTS_M_API_SECRET", "")
M_SOURCE = os.getenv("XTS_M_SOURCE", "WEBAPI")

# Base URL & extras (some client builds require these)
ROOT_URL = os.getenv("XTS_ROOT_URL", os.getenv("XTS_API_BASE_URL", "https://developers.symphonyfintech.in"))
DISABLE_SSL = os.getenv("XTS_DISABLE_SSL", "0").lower() in ("1", "true", "yes")
BROADCAST_MODE = os.getenv("XTS_BROADCAST_MODE", "Full")

# ===================== Flask =====================
app = Flask(__name__)
CORS(app)

def require_json(f):
    @wraps(f)
    def _wrap(*args, **kwargs):
        if not request.is_json:
            return jsonify({"error": "JSON body required"}), 400
        return f(*args, **kwargs)
    return _wrap

def safe_json(f):
    @wraps(f)
    def _wrap(*args, **kwargs):
        try:
            return f(*args, **kwargs)
        except Exception as e:
            import traceback
            traceback.print_exc()
            return jsonify({"error": str(e)}), 500
    return _wrap

def require_return(f):
    @wraps(f)
    def _wrap(*args, **kwargs):
        rv = f(*args, **kwargs)
        if rv is None:
            return jsonify({"error": "Handler returned None (missing return path)."}), 500
        return rv
    return _wrap

# ===================== Async/sync bridge + normalization =====================
def resolve(value):
    """Await coroutines (async client); otherwise return as-is."""
    if inspect.isawaitable(value):
        return asyncio.run(value)
    return value

def to_jsonable(obj: Any) -> Any:
    """Normalize any SDK response into something jsonify() can handle."""
    if isinstance(obj, (dict, list)) or obj is None:
        return obj
    if isinstance(obj, (tuple, set)):
        return list(obj)
    try:
        return {"description": obj}
    except Exception:
        return {"result": str(obj)}

# If we're on the async client, monkey-patch the flaky methods to avoid UnboundLocalError
if _IS_ASYNC_CLIENT:
    try:
        # store originals
        _orig_net = getattr(XTSConnect, "get_position_netwise", None)
        _orig_day = getattr(XTSConnect, "get_position_daywise", None)

        if _orig_net and inspect.iscoroutinefunction(_orig_net):
            async def _patched_net(self, *args, **kwargs):
                try:
                    return await _orig_net(self, *args, **kwargs)
                except UnboundLocalError as e:
                    if "response" in str(e):
                        return {
                            "type": "error",
                            "message": "sdk-bug-unboundlocal in get_position_netwise",
                            "detail": str(e),
                        }
                    raise
            setattr(XTSConnect, "get_position_netwise", _patched_net)

        if _orig_day and inspect.iscoroutinefunction(_orig_day):
            async def _patched_day(self, *args, **kwargs):
                try:
                    return await _orig_day(self, *args, **kwargs)
                except UnboundLocalError as e:
                    if "response" in str(e):
                        return {
                            "type": "error",
                            "message": "sdk-bug-unboundlocal in get_position_daywise",
                            "detail": str(e),
                        }
                    raise
            setattr(XTSConnect, "get_position_daywise", _patched_day)

    except Exception:
        # If monkey-patching fails, we still have downstream guards.
        pass

# ===================== Client factory =====================
def _build_xts(api_key: str, api_secret: str, source: str):
    """
    Support multiple constructor signatures:
      - kwargs (async): XTSConnect(apiKey=..., secretKey=..., source=..., root=..., disable_ssl=..., broadcastMode=...)
      - positional root: XTSConnect(api_key, api_secret, source, ROOT_URL)
      - classic 3-args:  XTSConnect(api_key, api_secret, source)
    """
    try:
        return XTSConnect(
            apiKey=api_key,
            secretKey=api_secret,
            source=source,
            root=ROOT_URL,
            disable_ssl=DISABLE_SSL,
            broadcastMode=BROADCAST_MODE,
        )
    except TypeError:
        try:
            return XTSConnect(api_key, api_secret, source, ROOT_URL)
        except TypeError:
            return XTSConnect(api_key, api_secret, source)

# ===================== Singletons + Auto-login =====================
_xt_i: Optional[Any] = None
_xt_m: Optional[Any] = None
_i_logged_in = False
_m_logged_in = False

def _make_i():
    global _xt_i
    if _xt_i is None:
        _xt_i = _build_xts(I_API_KEY, I_API_SECRET, I_SOURCE)
    return _xt_i

def _make_m():
    global _xt_m
    if _xt_m is None:
        _xt_m = _build_xts(M_API_KEY, M_API_SECRET, M_SOURCE)
    return _xt_m

def ensure_interactive():
    global _i_logged_in
    xt = _make_i()
    if not _i_logged_in:
        resp = resolve(xt.interactive_login())
        r = to_jsonable(resp)
        if isinstance(r, dict) and r.get("type") == "error":
            raise RuntimeError(f"interactive_login failed: {r}")
        _i_logged_in = True
    return xt

def ensure_marketdata():
    global _m_logged_in
    xt = _make_m()
    if not _m_logged_in:
        resp = resolve(xt.marketdata_login())
        r = to_jsonable(resp)
        if isinstance(r, dict) and r.get("type") == "error":
            raise RuntimeError(f"marketdata_login failed: {r}")
        _m_logged_in = True
    return xt

# ===================== Health =====================
@app.get("/health")
@safe_json
@require_return
def health():
    return jsonify({
        "ok": True,
        "time": datetime.utcnow().isoformat() + "Z",
        "interactiveConfigured": bool(I_API_KEY and I_API_SECRET),
        "marketdataConfigured": bool(M_API_KEY and M_API_SECRET),
        "clientID": I_CLIENT_ID or None,
        "xtsImport": _IMPORT_SOURCE,
        "asyncClient": _IS_ASYNC_CLIENT,
        "interactiveLoggedIn": _i_logged_in,
        "marketdataLoggedIn": _m_logged_in,
        "root": ROOT_URL,
        "disableSSL": DISABLE_SSL,
        "broadcastMode": BROADCAST_MODE,
        "preferSync": PREFER_SYNC,
    })

# =====================================================================
# Routes (same as before, with normalization)
# =====================================================================

# -------- Interactive --------
@app.post("/interactive/login")
@safe_json
@require_return
def interactive_login():
    global _i_logged_in
    xt = _make_i()
    r = to_jsonable(resolve(xt.interactive_login()))
    _i_logged_in = not (isinstance(r, dict) and r.get("type") == "error")
    return jsonify(r)

@app.post("/interactive/place-order")
@require_json
@safe_json
@require_return
def interactive_place_order():
    xt = ensure_interactive()
    r = to_jsonable(resolve(xt.place_order(**request.get_json())))
    return jsonify(r)

@app.get("/interactive/order-book")
@safe_json
@require_return
def interactive_order_book():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_order_book(clientID)))
    return jsonify(r)

@app.get("/interactive/order-history")
@safe_json
@require_return
def interactive_order_history():
    xt = ensure_interactive()
    appOrderID = request.args.get("appOrderID")
    clientID = request.args.get("clientID", I_CLIENT_ID)
    if not appOrderID:
        return jsonify({"error": "appOrderID is required"}), 400
    r = to_jsonable(resolve(xt.get_order_history(appOrderID=appOrderID, clientID=clientID)))
    return jsonify(r)

@app.post("/interactive/modify-order")
@require_json
@safe_json
@require_return
def interactive_modify_order():
    xt = ensure_interactive()
    r = to_jsonable(resolve(xt.modify_order(**request.get_json())))
    return jsonify(r)

@app.post("/interactive/cancel-order")
@require_json
@safe_json
@require_return
def interactive_cancel_order():
    xt = ensure_interactive()
    r = to_jsonable(resolve(xt.cancel_order(**request.get_json())))
    return jsonify(r)

@app.post("/interactive/place-bracket")
@require_json
@safe_json
@require_return
def interactive_place_bracket():
    xt = ensure_interactive()
    r = to_jsonable(resolve(xt.place_bracketorder(**request.get_json())))
    return jsonify(r)

@app.post("/interactive/cancel-bracket")
@require_json
@safe_json
@require_return
def interactive_cancel_bracket():
    xt = ensure_interactive()
    body = request.get_json()
    order_id = body.get("appOrderID") or body.get("OrderID")
    if not order_id:
        return jsonify({"error": "appOrderID (OrderID) required"}), 400
    r = to_jsonable(resolve(xt.bracketorder_cancel(order_id)))
    return jsonify(r)

@app.get("/interactive/profile")
@safe_json
@require_return
def interactive_profile():
    xt = ensure_interactive()
    userID = request.args.get("userID", I_USER_ID)
    r = to_jsonable(resolve(xt.get_profile(clientID=userID)))
    return jsonify(r)

@app.get("/interactive/balance")
@safe_json
@require_return
def interactive_balance():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_balance(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/trades")
@safe_json
@require_return
def interactive_trades():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_trade(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/holdings")
@safe_json
@require_return
def interactive_holdings():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_holding(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/positions/day")
@safe_json
@require_return
def interactive_positions_day():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    if not clientID:
        return jsonify({"error": "clientID is required for dealer creds"}), 400
    r = to_jsonable(resolve(xt.get_position_daywise(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/positions/net")
@safe_json
@require_return
def interactive_positions_net():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    if not clientID:
        return jsonify({"error": "clientID is required for dealer creds"}), 400
    r = to_jsonable(resolve(xt.get_position_netwise(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/dealer/positions/day")
@safe_json
@require_return
def interactive_dealer_positions_day():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_dealerposition_daywise(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/dealer/positions/net")
@safe_json
@require_return
def interactive_dealer_positions_net():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_dealerposition_netwise(clientID=clientID)))
    return jsonify(r)

@app.get("/interactive/dealer/order-book")
@safe_json
@require_return
def interactive_dealer_orderbook():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_dealer_orderbook(clientID)))
    return jsonify(r)

@app.get("/interactive/dealer/trades")
@safe_json
@require_return
def interactive_dealer_trades():
    xt = ensure_interactive()
    clientID = request.args.get("clientID", I_CLIENT_ID)
    r = to_jsonable(resolve(xt.get_dealer_tradebook(clientID=clientID)))
    return jsonify(r)

@app.post("/interactive/convert-position")
@require_json
@safe_json
@require_return
def interactive_convert_position():
    xt = ensure_interactive()
    r = to_jsonable(resolve(xt.convert_position(**request.get_json())))
    return jsonify(r)

@app.post("/interactive/place-cover")
@require_json
@safe_json
@require_return
def interactive_place_cover():
    xt = ensure_interactive()
    r = to_jsonable(resolve(xt.place_cover_order(**request.get_json())))
    return jsonify(r)

@app.post("/interactive/exit-cover")
@require_json
@safe_json
@require_return
def interactive_exit_cover():
    xt = ensure_interactive()
    body = request.get_json()
    if "appOrderID" not in body:
        return jsonify({"error": "appOrderID required"}), 400
    r = to_jsonable(resolve(xt.exit_cover_order(appOrderID=body["appOrderID"], clientID=body.get("clientID", I_CLIENT_ID))))
    return jsonify(r)

@app.post("/interactive/cancel-all")
@require_json
@safe_json
@require_return
def interactive_cancel_all():
    xt = ensure_interactive()
    body = request.get_json()
    if "exchangeInstrumentID" not in body or "exchangeSegment" not in body:
        return jsonify({"error": "exchangeInstrumentID and exchangeSegment required"}), 400
    r = to_jsonable(resolve(xt.cancelall_order(
        exchangeInstrumentID=body["exchangeInstrumentID"],
        exchangeSegment=body["exchangeSegment"])
    ))
    return jsonify(r)

@app.post("/interactive/logout")
@safe_json
@require_return
def interactive_logout():
    global _i_logged_in
    xt = _make_i()
    r = to_jsonable(resolve(xt.interactive_logout(clientID=request.args.get("clientID", I_CLIENT_ID))))
    _i_logged_in = False
    return jsonify(r)

# -------- MarketData --------
@app.post("/marketdata/login")
@safe_json
@require_return
def marketdata_login():
    global _m_logged_in
    xt = _make_m()
    r = to_jsonable(resolve(xt.marketdata_login()))
    _m_logged_in = not (isinstance(r, dict) and r.get("type") == "error")
    return jsonify(r)

@app.get("/marketdata/config")
@safe_json
@require_return
def marketdata_config():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_config()))
    return jsonify(r)

@app.post("/marketdata/quote")
@require_json
@safe_json
@require_return
def marketdata_quote():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_quote(**request.get_json())))
    return jsonify(r)

@app.post("/marketdata/subscribe")
@require_json
@safe_json
@require_return
def marketdata_subscribe():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.send_subscription(**request.get_json())))
    return jsonify(r)

@app.post("/marketdata/unsubscribe")
@require_json
@safe_json
@require_return
def marketdata_unsubscribe():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.send_unsubscription(**request.get_json())))
    return jsonify(r)

@app.post("/marketdata/master")
@require_json
@safe_json
@require_return
def marketdata_master():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_master(**request.get_json())))
    return jsonify(r)

@app.get("/marketdata/ohlc")
@safe_json
@require_return
def marketdata_ohlc():
    xt = ensure_marketdata()
    params = {
        "exchangeSegment": int(request.args.get("exchangeSegment", 1)),
        "exchangeInstrumentID": int(request.args.get("exchangeInstrumentID", 22)),
        "startTime": request.args.get("startTime", "Jan 01 2025 090000"),
        "endTime": request.args.get("endTime", "Jan 01 2025 153000"),
        "compressionValue": request.args.get("compressionValue", "60"),
    }
    r = to_jsonable(resolve(xt.get_ohlc(**params)))
    return jsonify(r)

@app.get("/marketdata/series")
@safe_json
@require_return
def marketdata_series():
    xt = ensure_marketdata()
    exchangeSegment = int(request.args.get("exchangeSegment", 1))
    r = to_jsonable(resolve(xt.get_series(exchangeSegment=exchangeSegment)))
    return jsonify(r)

@app.get("/marketdata/equity-symbol")
@safe_json
@require_return
def marketdata_equity_symbol():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_equity_symbol(
        exchangeSegment=int(request.args.get("exchangeSegment", 1)),
        series=request.args.get("series", "EQ"),
        symbol=request.args.get("symbol", "ACC"),
    )))
    return jsonify(r)

@app.get("/marketdata/expiry-date")
@safe_json
@require_return
def marketdata_expiry_date():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_expiry_date(
        exchangeSegment=int(request.args.get("exchangeSegment", 2)),
        series=request.args.get("series", "FUTIDX"),
        symbol=request.args.get("symbol", "NIFTY"),
    )))
    return jsonify(r)

@app.get("/marketdata/future-symbol")
@safe_json
@require_return
def marketdata_future_symbol():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_future_symbol(
        exchangeSegment=int(request.args.get("exchangeSegment", 2)),
        series=request.args.get("series", "FUTIDX"),
        symbol=request.args.get("symbol", "NIFTY"),
        expiryDate=request.args.get("expiryDate"),
    )))
    return jsonify(r)

@app.get("/marketdata/option-symbol")
@safe_json
@require_return
def marketdata_option_symbol():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_option_symbol(
        exchangeSegment=int(request.args.get("exchangeSegment", 2)),
        series=request.args.get("series", "OPTIDX"),
        symbol=request.args.get("symbol", "NIFTY"),
        expiryDate=request.args.get("expiryDate"),
        optionType=request.args.get("optionType", "CE"),
        strikePrice=float(request.args.get("strikePrice", 10000)),
    )))
    return jsonify(r)

@app.get("/marketdata/option-type")
@safe_json
@require_return
def marketdata_option_type():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.get_option_type(
        exchangeSegment=int(request.args.get("exchangeSegment", 2)),
        series=request.args.get("series", "OPTIDX"),
        symbol=request.args.get("symbol", "NIFTY"),
        expiryDate=request.args.get("expiryDate"),
    )))
    return jsonify(r)

@app.get("/marketdata/index-list")
@safe_json
@require_return
def marketdata_index_list():
    xt = ensure_marketdata()
    exch = int(request.args.get("exchangeSegment", 1))
    r = to_jsonable(resolve(xt.get_index_list(exchangeSegment=exch)))
    return jsonify(r)

@app.post("/marketdata/search-by-id")
@require_json
@safe_json
@require_return
def marketdata_search_by_id():
    xt = ensure_marketdata()
    r = to_jsonable(resolve(xt.search_by_instrumentid(**request.get_json())))
    return jsonify(r)

@app.get("/marketdata/search-by-script")
@safe_json
@require_return
def marketdata_search_by_script():
    xt = ensure_marketdata()
    q = request.args.get("q") or request.args.get("searchString")
    if not q:
        return jsonify({"error": "q (searchString) is required"}), 400
    r = to_jsonable(resolve(xt.search_by_scriptname(searchString=q)))
    return jsonify(r)

@app.post("/marketdata/logout")
@safe_json
@require_return
def marketdata_logout():
    global _m_logged_in
    xt = _make_m()
    r = to_jsonable(resolve(xt.marketdata_logout()))
    _m_logged_in = False
    return jsonify(r)

# ===================== Runner =====================
if __name__ == "__main__":
    import sys
    host, port = "0.0.0.0", 5000
    try:
        if sys.version_info >= (3, 13):
            from waitress import serve
            print(f"Starting (waitress) on {host}:{port} — XTS import: {_IMPORT_SOURCE} — async: {_IS_ASYNC_CLIENT} — root: {ROOT_URL} — preferSync: {PREFER_SYNC}")
            serve(app, host=host, port=port)
        else:
            from gevent.pywsgi import WSGIServer
            print(f"Starting (gevent) on {host}:{port} — XTS import: {_IMPORT_SOURCE} — async: {_IS_ASYNC_CLIENT} — root: {ROOT_URL} — preferSync: {PREFER_SYNC}")
            http_server = WSGIServer((host, port), app)
            http_server.serve_forever()
    except Exception:
        app.run(host=host, port=port, debug=True)
