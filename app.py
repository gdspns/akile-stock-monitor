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
        with config_lock:
            enabled = config["enabled"]
            interval = config["interval"]
        if not enabled:
            time.sleep(2)
            continue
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
            delay = interval
        except Exception as exc:
            with lock:
                snapshot["error"] = str(exc)
            print("[ERROR]", str(exc), flush=True)
            delay = min(600, max(interval, delay * 2))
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

import hmac, base64, urllib.request
from html import escape
from urllib.parse import parse_qs
CONFIG = STATE.parent / "config.json"
config_lock = threading.RLock()
config = {"api_key": os.getenv("AKILE_API_KEY", ""), "interval": INTERVAL, "enabled": True}
def load_config():
    if CONFIG.exists():
        config.update(json.loads(CONFIG.read_text()))
def persist_config():
    CONFIG.parent.mkdir(parents=True, exist_ok=True)
    tmp = CONFIG.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(config, f)
    tmp.replace(CONFIG)
def page(message=""):
    with config_lock:
        interval = config["interval"]
        enabled = config["enabled"]
        key_status = "已保存" if config["api_key"] else "未设置"
    with lock:
        status = dict(snapshot)
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Akile 库存监控</title><style>body{{font:16px system-ui;background:#f4f6fa;color:#172033;margin:0}}main{{max-width:780px;margin:auto;padding:24px}}section{{background:white;border:1px solid #dce2ea;border-radius:12px;padding:24px;margin:16px 0}}label{{display:block;margin:16px 0 6px}}input,select,button{{box-sizing:border-box;padding:12px;border:1px solid #bac5d3;border-radius:7px;font:inherit}}input,select{{width:100%}}button{{background:#1555bc;color:white;margin-top:16px;cursor:pointer}}small{{color:#526176}}pre{{white-space:pre-wrap;overflow-wrap:anywhere}}</style><main><h1>Akile 库存监控中心</h1><small>JPIIJ-Lite · API 下单尚未验证 · 不自动付款</small><section><h2>实时状态</h2><p>库存：{escape(str(status.get('status')))}　通知次数：{status.get('notifiedCount',0)}</p><p>最后检测：{escape(str(status.get('lastCheck')))}</p><p>异常：{escape(str(status.get('error') or '无'))}</p><a href="/">刷新状态</a></section><section><h2>监控设置</h2><p>{escape(message)}</p><form method="post" action="/save"><label>API 密钥（{key_status}，留空保留原值）</label><input type="password" name="api_key" autocomplete="new-password"><label>检测间隔（秒，最少60）</label><input type="number" name="interval" min="60" max="3600" value="{interval}" required><label><input style="width:auto" type="checkbox" name="enabled" value="1" {'checked' if enabled else ''}> 启用网页库存监控</label><p>地区 5 · 节点 9 · 套餐 826（待 API 核实）</p><p>自动下单：未启用，等待官方接口参数验证。</p><p>自动付款：关闭。</p><button>保存配置</button></form><form method="post" action="/test-mail"><button>发送测试邮件</button></form><small>邮件使用 MiniPaaS 环境变量。</small></section></main></html>"""
class Dashboard(Handler):
    def auth(self):
        password = os.getenv("ADMIN_PASSWORD", "")
        if not password:
            self.send_error(503, "Set ADMIN_PASSWORD in MiniPaaS")
            return False
        expected = "Basic " + base64.b64encode(("admin:" + password).encode()).decode()
        if not hmac.compare_digest(self.headers.get("Authorization", ""), expected):
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="Akile admin"')
            self.end_headers()
            return False
        return True
    def html(self, message=""):
        body = page(message).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            return
        if not self.auth():
            return
        if self.path == "/":
            self.html()
        else:
            super().do_GET()
    def do_POST(self):
        if not self.auth():
            return
        # Reject cross-origin form submissions, including browser cached Basic credentials.
        from urllib.parse import urlsplit
        origin = self.headers.get("Origin", "")
        if not origin or urlsplit(origin).netloc != self.headers.get("Host") or self.headers.get("Sec-Fetch-Site") == "cross-site":
            self.send_error(403)
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 <= size <= 8192:
                self.send_error(413)
                return
            form = parse_qs(self.rfile.read(size).decode())
            if self.path == "/save":
                interval = int(form.get("interval", ["60"])[0])
                if not 60 <= interval <= 3600:
                    raise ValueError()
                with config_lock:
                    config.update(interval=interval, enabled="enabled" in form)
                    if form.get("api_key", [""])[0].strip():
                        config["api_key"] = form["api_key"][0].strip()
                    persist_config()
                self.html("设置已保存")
            elif self.path == "/test-mail":
                if DRY:
                    self.html("DRY_RUN 已开启，未发送实际邮件")
                    return
                from test_mail import send_test
                send_test()
                self.html("SMTP 已接受测试邮件，请查看邮箱")
            else:
                self.send_error(404)
        except Exception:
            self.html("操作失败，请检查配置或服务日志")

if __name__ == "__main__":
    load()
    load_config()
    threading.Thread(target=worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Dashboard).serve_forever()
