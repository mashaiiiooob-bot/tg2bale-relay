import os
import sys
import io
import re
import json
import time
import hashlib
import logging
import threading
import runpy
import fcntl
import urllib.request
import urllib.parse
import urllib.error

DATA_DIR = os.environ.get("DATA_DIR", "./data")
os.makedirs(DATA_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}'
)
log = logging.getLogger("relay_patch_runner")

# 1) قفل تک‌نمونه برای جلوگیری از اجرای هم‌زمان
LOCK_PATH = os.path.join(DATA_DIR, ".relay_instance.lock")
_lock_fp = open(LOCK_PATH, "w")
try:
    fcntl.flock(_lock_fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print("Another relay instance is already running. Exiting.", file=sys.stderr)
    sys.exit(0)

STATE_LOCK = threading.Lock()
SEEN_FILE = os.path.join(DATA_DIR, "seen_updates.json")

def atomic_write_json(path, obj):
    tmp = f"{path}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)

def load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default

CONTROL_TOKEN = os.environ.get("BALE_CONTROL_TOKEN", "")
DATA_TOKENS = {
    os.environ.get(k, "")
    for k in ("BALE_TOKEN", "BALE_TOKEN_B", "BALE_TOKEN_C")
} - {""}

def token_key(token):
    return hashlib.sha256(token.encode()).hexdigest()[:12] if token else "unknown"

TOKEN_STATE = {}
for t in ({CONTROL_TOKEN} | DATA_TOKENS):
    if t:
        TOKEN_STATE[token_key(t)] = {
            "token": t,
            "pending_offset": None,
        }

STALE_PATTERNS = (
    "query is too old",
    "query id is invalid",
    "response timeout expired",
)

def is_stale_text(text):
    t = (text or "").lower()
    return any(p in t for p in STALE_PATTERNS)

def bale_api_sync(token, method, params=None):
    url = f"https://tapi.bale.ai/bot{token}/{method}"
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))

def drain_control_backlog():
    """دور ریختن آپدیت‌های کهنهٔ بات کنترل در استارت تا کلیک‌های قدیمی خطا ندهند."""
    if not CONTROL_TOKEN:
        return
    latest_id = None
    try:
        res = bale_api_sync(CONTROL_TOKEN, "getUpdates", {"offset": -1, "limit": 1, "timeout": 0})
        if res.get("ok") and res.get("result"):
            latest_id = res["result"][-1]["update_id"]
    except Exception:
        pass
    if latest_id is None:
        try:
            res = bale_api_sync(CONTROL_TOKEN, "getUpdates", {"limit": 100, "timeout": 0})
            if res.get("ok") and res.get("result"):
                latest_id = res["result"][-1]["update_id"]
        except Exception:
            pass
    if latest_id is not None:
        tk = token_key(CONTROL_TOKEN)
        TOKEN_STATE.setdefault(tk, {"token": CONTROL_TOKEN})["pending_offset"] = latest_id + 1
        log.info("Control backlog drained, starting offset=%s", latest_id + 1)

def adjust_request(url, params, json_body, form_data):
    if not url or "bale" not in url.lower():
        return params, json_body, form_data
    m = re.search(r"/bot([^/]+)/([A-Za-z0-9_]+)", url)
    if not m:
        return params, json_body, form_data
    token, method = m.group(1), m.group(2)
    tk = token_key(token)
    st = TOKEN_STATE.setdefault(tk, {"token": token, "pending_offset": None})

    if method == "getUpdates" and st.get("pending_offset") is not None:
        new_offset = st["pending_offset"]
        st["pending_offset"] = None
        if isinstance(params, dict):
            params["offset"] = new_offset
        elif isinstance(json_body, dict):
            json_body["offset"] = new_offset
        elif isinstance(form_data, dict):
            form_data["offset"] = new_offset

    target = json_body if isinstance(json_body, dict) else (form_data if isinstance(form_data, dict) else None)
    if target:
        for key in ("caption", "text"):
            val = target.get(key)
            if isinstance(val, str) and len(val) > 1024:
                target[key] = val[:1000] + "..."
    return params, json_body, form_data

def process_response(raw_bytes, url, status_code=200):
    if not url or "bale" not in url.lower():
        return raw_bytes, status_code
    m = re.search(r"/bot([^/]+)/([A-Za-z0-9_]+)", url)
    if not m:
        return raw_bytes, status_code
    token, method = m.group(1), m.group(2)
    tk = token_key(token)
    try:
        obj = json.loads(raw_bytes.decode("utf-8", "ignore"))
    except Exception:
        return raw_bytes, status_code
    if not isinstance(obj, dict):
        return raw_bytes, status_code

    # پاسخ به کلیک‌های منقضی‌شده را موفق فرض کن تا حلقهٔ کنترل کرش نکند
    if method == "answerCallbackQuery" and obj.get("ok") is False:
        desc = obj.get("description", "")
        if obj.get("error_code") == 400 and is_stale_text(desc):
            log.warning("Ignored stale answerCallbackQuery: %s", desc)
            return json.dumps({"ok": True, "result": True}).encode(), 200

    # خطای offset قدیمی در getUpdates را با ریست به ابتدای صف جبران کن
    if method == "getUpdates" and obj.get("ok") is False:
        desc = obj.get("description", "")
        if obj.get("error_code") == 400 and is_stale_text(desc):
            log.warning("Recovered stale getUpdates, resetting offset: %s", desc)
            TOKEN_STATE.setdefault(tk, {"token": token})["pending_offset"] = -1
            return json.dumps({"ok": True, "result": []}).encode(), 200

    # جلوگیری از پردازش تکراری آپدیت‌ها بعد از Restart در بات‌های داده
    if method == "getUpdates" and obj.get("ok") is True and isinstance(obj.get("result"), list):
        if token in DATA_TOKENS:
            with STATE_LOCK:
                seen = load_json(SEEN_FILE, {})
                t_seen = set(seen.get(tk, []))
                new_seen = set(t_seen)
                kept = []
                dropped_max_id = None
                for upd in obj["result"]:
                    uid = upd.get("update_id")
                    if uid in t_seen:
                        if dropped_max_id is None or uid > dropped_max_id:
                            dropped_max_id = uid
                        continue
                    kept.append(upd)
                    if uid is not None:
                        new_seen.add(uid)
                if dropped_max_id is not None:
                    TOKEN_STATE.setdefault(tk, {"token": token})["pending_offset"] = dropped_max_id + 1
                if len(new_seen) > 5000:
                    new_seen = set(sorted(new_seen)[-5000:])
                if kept != obj["result"]:
                    seen[tk] = list(new_seen)
                    atomic_write_json(SEEN_FILE, seen)
                    obj["result"] = kept
                    return json.dumps(obj).encode(), 200

    return raw_bytes, status_code

def _wrap_urllib():
    orig = urllib.request.urlopen

    class FakeResp(io.BytesIO):
        def __init__(self, data):
            super().__init__(data)
            self.status = 200
        def getcode(self):
            return 200

    def patched(url, data=None, *args, **kwargs):
        if isinstance(url, urllib.request.Request):
            full_url = url.full_url
            req_data = url.data
        else:
            full_url = str(url)
            req_data = data

        parsed = urllib.parse.urlparse(full_url)
        params = dict(urllib.parse.parse_qsl(parsed.query))
        json_body, form_data = None, None
        if req_data:
            try:
                txt = req_data.decode("utf-8", "ignore") if isinstance(req_data, bytes) else str(req_data)
                if txt.strip().startswith("{"):
                    json_body = json.loads(txt)
                else:
                    form_data = dict(urllib.parse.parse_qsl(txt))
            except Exception:
                pass

        params, json_body, form_data = adjust_request(full_url, params, json_body, form_data)
        if params != dict(urllib.parse.parse_qsl(parsed.query)):
            full_url = urllib.parse.urlunparse(parsed._replace(query=urllib.parse.urlencode(params)))

        new_req_data = req_data
        if json_body is not None:
            new_req_data = json.dumps(json_body).encode()
        elif form_data is not None:
            new_req_data = urllib.parse.urlencode(form_data).encode()

        if isinstance(url, urllib.request.Request):
            url.full_url = full_url
            url.data = new_req_data
            req_obj = url
        else:
            req_obj = urllib.request.Request(full_url, data=new_req_data)

        try:
            resp = orig(req_obj, *args, **kwargs)
            raw = resp.read()
            new_raw, new_status = process_response(raw, full_url)
            return FakeResp(new_raw if new_status == 200 else raw)
        except urllib.error.HTTPError as e:
            raw = e.read()
            new_raw, new_status = process_response(raw, full_url, e.code)
            if new_status == 200:
                return FakeResp(new_raw)
            raise

    urllib.request.urlopen = patched

def _wrap_requests():
    try:
        import requests
    except ImportError:
        return
    orig = requests.Session.request

    def patched(self, method, url, **kwargs):
        params = kwargs.get("params")
        json_body = kwargs.get("json")
        data = kwargs.get("data") if isinstance(kwargs.get("data"), dict) else None
        params, json_body, data = adjust_request(str(url), params, json_body, data)
        if params is not None:
            kwargs["params"] = params
        if json_body is not None:
            kwargs["json"] = json_body
        elif data is not None:
            kwargs["data"] = data

        resp = orig(self, method, url, **kwargs)
        raw = resp.content
        new_raw, new_status = process_response(raw, str(resp.url or url), resp.status_code)
        if new_status != resp.status_code or new_raw != raw:
            resp._content = new_raw
            resp.status_code = new_status
            resp.reason = "OK" if new_status == 200 else resp.reason
            resp.headers["Content-Length"] = str(len(new_raw))
        return resp

    requests.Session.request = patched

def _wrap_httpx():
    try:
        import httpx
    except ImportError:
        return
    for cls_name in ("Client", "AsyncClient"):
        cls = getattr(httpx, cls_name, None)
        if not cls:
            continue
        orig = cls.request

        if cls_name == "Client":
            def make_sync(orig_func):
                def patched(self, method, url, **kwargs):
                    params = kwargs.get("params")
                    json_body = kwargs.get("json")
                    content = kwargs.get("content")
                    form_data = None
                    params, json_body, form_data = adjust_request(str(url), params, json_body, form_data)
                    if params is not None: kwargs["params"] = params
                    if json_body is not None: kwargs["json"] = json_body
                    resp = orig_func(self, method, url, **kwargs)
                    raw = resp.content
                    new_raw, new_status = process_response(raw, str(resp.url or url), resp.status_code)
                    if new_status != resp.status_code or new_raw != raw:
                        resp._content = new_raw
                        resp.status_code = new_status
                    return resp
                return patched
            cls.request = make_sync(orig)
        else:
            def make_async(orig_func):
                async def patched(self, method, url, **kwargs):
                    params = kwargs.get("params")
                    json_body = kwargs.get("json")
                    params, json_body, _ = adjust_request(str(url), params, json_body, None)
                    if params is not None: kwargs["params"] = params
                    if json_body is not None: kwargs["json"] = json_body
                    resp = await orig_func(self, method, url, **kwargs)
                    raw = resp.content
                    new_raw, new_status = process_response(raw, str(resp.url or url), resp.status_code)
                    if new_status != resp.status_code or new_raw != raw:
                        resp._content = new_raw
                        resp.status_code = new_status
                    return resp
                return patched
            cls.request = make_async(orig)

def _wrap_aiohttp():
    try:
        import aiohttp
    except ImportError:
        return
    orig = aiohttp.ClientSession._request

    async def patched(self, method, str_or_url, **kwargs):
        url = str(str_or_url)
        params = kwargs.get("params")
        json_body = kwargs.get("json")
        params, json_body, _ = adjust_request(url, params, json_body, None)
        if params is not None: kwargs["params"] = params
        if json_body is not None: kwargs["json"] = json_body
        resp = await orig(self, method, str_or_url, **kwargs)
        raw = await resp.read()
        new_raw, new_status = process_response(raw, str(resp.url or url), resp.status)
        if new_status != resp.status or new_raw != raw:
            resp._body = new_raw
            resp.status = new_status
        return resp

    aiohttp.ClientSession._request = patched

def main():
    drain_control_backlog()
    _wrap_urllib()
    _wrap_requests()
    _wrap_httpx()
    _wrap_aiohttp()

    sys.argv = ["tg2bale_relay"] + sys.argv[1:]
    runpy.run_module("tg2bale_relay", run_name="__main__", alter_sys=True)

if __name__ == "__main__":
    main()
