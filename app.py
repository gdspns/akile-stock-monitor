import os, json, threading, time
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import monitor

URL = os.getenv("MONITOR_URL", monitor.DEFAULT_URL)
INTERVAL = max(60, int(os.getenv("CHECK_INTERVAL_SECONDS", "60")))
STATE = Path(os.getenv("STATE_FILE", "/data/state.json"))
PORT = int(os.getenv("PORT", "8080"))
DRY = os.getenv("DRY_RUN") == "1"
lock = threading.Lock()
snapshot = {"product": monitor.PRODUCT, "status": "unknown", "lastCheck": None, "error": None, "notifiedCount": 0}

def load():
    if STATE.exists():
        data = json.loads(STATE.read_text())
        if data.get("url") == URL and data.get("product") == monitor.PRODUCT and data.get("status") in ("sold_out", "in_stock"):
            snapshot.update(data)

def save(data):
    STATE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False))
    tmp.replace(STATE)

def startup_mail_test():
    token = os.getenv("TEST_MAIL", "").strip()
    if not token or token == "0":
        return
    marker = STATE.parent / "test_mail_sent.json"
    try:
        if marker.exists() and json.loads(marker.read_text()).get("token") == token:
            return
        from test_mail import send_test
        if DRY:
            print("[TEST_MAIL] DRY_RUN enabled; no email sent", flush=True)
            return
        send_test()
        marker.parent.mkdir(parents=True, exist_ok=True)
        tmp = marker.with_suffix(".tmp")
        tmp.write_text(json.dumps({"token": token}))
        tmp.replace(marker)
        print("[TEST_MAIL] SMTP accepted test email", flush=True)
    except Exception as exc:
        print("[TEST_MAIL ERROR]", str(exc), flush=True)

def worker():
    startup_mail_test()
    delay = INTERVAL
    while True:
        try:
            current = monitor.check(URL)
            checked = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
            with lock:
                data = dict(snapshot)
            old = data["status"]
            if old == "sold_out" and current == "in_stock":
                subject = "【Akile补货】JPIIJ-Lite 已恢复库存"
                body = f"JPIIJ-Lite 售罄 → 有货\n检测时间：{checked}\n购买链接：{URL}"
                if DRY:
                    print("[DRY_RUN]", body, flush=True)
                else:
                    from html import escape
                    monitor.send_mail(subject, body, "<pre>" + escape(body) + "</pre>")
                    data["notifiedCount"] += 1
            data.update(status=current, lastCheck=checked, error=None, url=URL)
            save(data)
            with lock:
                snapshot.update(data)
            print("[CHECK]", checked, old, "->", current, flush=True)
            delay = INTERVAL
        except Exception as exc:
            with lock:
                snapshot["error"] = str(exc)
            print("[ERROR]", str(exc), flush=True)
            delay = min(600, max(INTERVAL, delay * 2))
        time.sleep(delay)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ("/", "/health", "/status"):
            self.send_error(404)
            return
        with lock:
            payload = dict(snapshot)
        payload.update(service="akile-stock-monitor", checkIntervalSeconds=INTERVAL, dryRun=DRY, ok=not bool(payload["error"]))
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

if __name__ == "__main__":
    load()
    threading.Thread(target=worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
