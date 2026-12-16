import os, json, threading, time
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import monitor

URL = os.getenv("MONITOR_URL", monitor.DEFAULT_URL)
INTERVAL = max(1, min(3600, int(os.getenv("CHECK_INTERVAL_SECONDS", "3"))))
interval_wake = threading.Event()
# MiniPaaS mounts the application's persistent volume at /app/data.  Keep
# runtime settings and purchase journals there so a rollout does not discard
# them with the old container filesystem.
STATE = Path(os.getenv("STATE_FILE", "/app/data/state.json"))
PORT = int(os.getenv("PORT", "8080"))
DRY = os.getenv("DRY_RUN") == "1"
lock = threading.Lock()
snapshot = {"product": monitor.PRODUCT, "status": "unknown", "lastCheck": None, "error": None, "notifiedCount": 0}

def load():
    if STATE.exists():
        data = json.loads(STATE.read_text())
        if data.get("url") == URL and data.get("status") in ("sold_out", "in_stock"):
            snapshot.update(data)

def save(data):
    STATE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False))
    tmp.replace(STATE)

RESTOCK_FILE = STATE.parent / "restock_history.json"
restock_lock = threading.Lock()

def restock_read():
    if not RESTOCK_FILE.exists():
        return {"last":{},"events":[]}
    return json.loads(RESTOCK_FILE.read_text())

def record_stock(product,node,plan,status,checked):
    # Track each exact monitored product independently, and atomically store the event and baseline.
    key=json.dumps([product,str(node),str(plan)],ensure_ascii=False)
    with restock_lock:
        data=restock_read()
        old=data["last"].get(key)
        if old==status: return
        if old=="sold_out" and status=="in_stock":
            data["events"].append({"time":checked,"product":product,"plan_id":str(plan)})
        data["last"][key]=status
        RESTOCK_FILE.parent.mkdir(parents=True,exist_ok=True)
        tmp=RESTOCK_FILE.with_suffix(".tmp")
        with tmp.open("w") as f:
            json.dump(data,f,ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(RESTOCK_FILE)

def restock_history(product=None, plan_id=None):
    with restock_lock:
        events = list(reversed(restock_read().get("events", [])))
    if product is not None:
        events = [e for e in events if e.get("product") == product]
    if plan_id is not None:
        events = [e for e in events if str(e.get("plan_id")) == str(plan_id)]
    return events

runtime = {"phase":"starting","heartbeat":0,"next":0,"logs":[]}
def beat(phase, message=None, delay=0):
    with lock:
        runtime.update(phase=phase,heartbeat=time.time(),next=time.time()+delay if delay else 0)
        if message:
            runtime["logs"]=(runtime["logs"]+[{"time":time.time(),"text":message}])[-10:]

monitor_due = 0.0

def worker():
    global monitor_due
    while True:
        with config_lock:
            enabled = config["enabled"]
            interval = config["interval"]
            mode = config["mode"]
            target = config["target"]
            node = config["node_id"]
            plan_id = config["plan_id"]
        if not enabled:
            beat("disabled")
            with tasks_lock:
                for t in tasks_read()["tasks"]:
                    if t.get("active"):
                        task_beat(t["id"], "disabled")
            time.sleep(2)
            continue
        now = time.monotonic()
        wake = max(0.2, min(3600, interval))
        rows = None
        try:
            active_tasks = [t for t in tasks_read()["tasks"] if t.get("active")]
            need_global = now >= monitor_due
            due = []
            for task in active_tasks:
                tid = task["id"]
                ti = task_interval(task.get("interval"), interval)
                rt = task_runtime.setdefault(tid, {"phase": "starting", "heartbeat": 0, "next": 0, "logs": []})
                due_at = rt.get("next_due", 0)
                if now >= due_at:
                    due.append((task, ti))
                else:
                    wake = min(wake, max(0.2, due_at - now))
            if need_global or due:
                # One catalog read per cycle is shared by the monitor and all due tasks.
                if (need_global and mode == "api") or due:
                    rows = all_products(force=True)
                if need_global:
                    beat("checking")
                    if mode == "api":
                        current = api_stock(target, plan_id, rows)
                    else:
                        current = monitor.check(URL)
                        target, node = monitor.PRODUCT, "9"
                    checked = now_bj()
                    if mode == "api":
                        with lock:
                            observed = (snapshot.get("observed_product"), snapshot.get("observed_plan"), snapshot.get("observed_node"))
                        if observed[0] == target and observed[1] is not None:
                            record_stock(target, observed[2], observed[1], current, checked)
                    with lock:
                        data = dict(snapshot)
                    old = data["status"] if data.get("product") == target and data.get("node_id") == node and data.get("mode") == mode else "unknown"
                    if old == "sold_out" and current == "in_stock":
                        print("[RESTOCK]", target, "有货（不发送补货邮件）", flush=True)
                    data.update(status=current, lastCheck=checked, error=None, url=URL, product=target, node_id=node, mode=mode)
                    save(data)
                    with lock:
                        snapshot.update(data)
                    print("[CHECK]", checked, old, "->", current, flush=True)
                    beat("checking", target + "：库存 " + str(data.get("stock", "未知")) + " / " + ("有货" if current == "in_stock" else "无货"))
                    monitor_due = time.monotonic() + interval
            for task, ti in due:
                tid = task["id"]
                try:
                    item = stock_rows(task.get("target", ""), task.get("plan_id", ""), rows)
                    current = "in_stock" if item["stock"] > 0 else "sold_out"
                    checked = now_bj()
                    record_stock(item["plan_name"], item.get("node_id", ""), item["id"], current, checked)
                    t = tasks_update(tid, stock=item["stock"], lastCheck=checked, error=None)
                    task_beat(tid, "checking", t["target"] + "：库存 " + str(item["stock"]), ti)
                    if current == "in_stock":
                        task_tick(tid)
                    task_runtime.setdefault(tid, {})["next_due"] = time.monotonic() + ti
                    task_beat(tid, "waiting", delay=ti)
                    wake = min(wake, ti)
                except Exception as exc:
                    task_runtime.setdefault(tid, {})["next_due"] = time.monotonic() + max(ti, 10)
                    tasks_update(tid, error=str(exc)[:300])
                    task_beat(tid, "error", "检测异常：" + str(exc)[:200], max(ti, 10))
                    print("[TASK_ERROR]", tid, str(exc), flush=True)
        except Exception as exc:
            with lock:
                snapshot["error"] = str(exc)
            print("[ERROR]", str(exc), flush=True)
            backoff = min(3600, max(interval, wake * 2, 60 if getattr(exc, "code", None) == 429 else 10))
            if getattr(exc, "code", None) == 429:
                retry = getattr(exc, "headers", {}).get("Retry-After", "")
                try:
                    backoff = max(backoff, int(retry))
                except (ValueError, TypeError):
                    pass
            monitor_due = time.monotonic() + backoff
            beat("error", "检测异常：" + str(exc)[:200], backoff)
            wake = backoff
        with lock:
            backing_off = runtime["phase"] == "error"
        if backing_off:
            time.sleep(wake)
        else:
            interval_wake.wait(wake)
        interval_wake.clear()

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path not in ("/", "/health", "/status"):
            self.send_error(404)
            return
        with lock:
            payload = dict(snapshot)
        payload.update(version="v1.5.0", service="akile-stock-monitor", checkIntervalSeconds=INTERVAL, dryRun=DRY, ok=not bool(payload["error"]))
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
config = {"api_client": os.getenv("AKILE_API_CLIENT", ""), "api_secret": os.getenv("AKILE_API_SECRET", ""), "interval": INTERVAL, "enabled": True, "node_id":"9", "target":"JPIIJ-Lite", "mode":"api", "os_preference":"Ubuntu 22.04 LTS", "quantity":1,"plan_id":"","shop_code":"","terms_confirmed":False,"broadcast_confirmed":False}
from urllib.parse import urlencode
API_BASE = "https://api.akile.ai/api/v1"
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None
def api_request(path, params=None, body=None, credentials=False):
    url = API_BASE + path + (("?" + urlencode(params)) if params else "")
    headers = {"Accept":"application/json","User-Agent":"akile-stock-monitor/1.5.0"}
    if credentials:
        with config_lock:
            client, secret = config["api_client"], config["api_secret"]
        if not client or not secret:
            raise ValueError("请先填写两个 API 凭证")
        headers.update({"Api-Client":client,"Api-Secret":secret})
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, headers=headers, data=None if body is None else json.dumps(body).encode())
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=20) as resp:
        data = json.loads(resp.read(4000000))
    if isinstance(data, dict) and "status_code" in data and data["status_code"] not in (0, 200):
        # Some endpoints may use a different business success code.
        # Accept only structurally valid product data for read-only inventory queries.
        if path == "/api/storeApi/GetTemplates":
            try:
                find_products(data)
                return data
            except RuntimeError:
                pass
        message = next((data[k] for k in ("status_msg","message","msg","error") if isinstance(data.get(k), str) and data[k].strip()), "")
        # Never expose credentials in status or logs.
        if credentials:
            for value in (client, secret):
                if value:
                    message = message.replace(value, "[redacted]")
        raise RuntimeError("API 返回错误代码：" + str(data["status_code"])[:40] + ("；服务端消息：" + message[:250] if message else "；未返回可识别商品数据"))
    return data
def find_products(data, default_node=""):
    result = []
    def walk(x, node="", area="", parent=None):
        if isinstance(x, str):
            if x.strip().startswith(("[","{")):
                try: walk(json.loads(x),node,area,parent)
                except ValueError: pass
        elif isinstance(x, dict):
            node = str(x.get("node_id",x.get("nodeId",node)) or node)
            area = str(x.get("area_name",x.get("areaName",area)) or area)
            if "id" in x and ("node_name" in x or "nodeName" in x or parent in ("nodes","node_list","node_datas","node_data","nodeList")) and "plan_name" not in x:
                node = str(x["id"])
            if isinstance(x.get("plan_name"), str) and type(x.get("stock")) is int and "id" in x:
                result.append({**{k:x.get(k) for k in ("id","plan_name","stock","price_datas","is_pre_sale")},"node_id":node or default_node,"area":area,"template_candidates": [x[k] for k in ("templates","template","system_templates","template_datas","systems") if k in x]})
            else:
                for k,v in x.items():
                    walk(v,node,area,k)
        elif isinstance(x, list):
            for v in x: walk(v,node,area,parent)
    walk(data)
    if not result: raise RuntimeError("API 未返回可识别的套餐库存字段")
    return result

catalog_lock = threading.Lock()
catalog_cache = []
catalog_time = 0

def all_products(force=False):
    global catalog_cache, catalog_time
    with catalog_lock:
        if not force and catalog_cache and time.monotonic()-catalog_time<10:
            return catalog_cache
        with config_lock:
            shop_code = config["shop_code"]
        errors=[]
        for path,params in [
            ("/store/GetVpsStoreV2",None),
            ("/store/GetVpsStore",None),
            ("/api/storeApi/GetVpsStore",{"shop_code":shop_code})
        ]:
            try:
                rows=find_products(api_request(path,params))
                catalog_cache=rows
                catalog_time=time.monotonic()
                return rows
            except Exception as exc:
                if getattr(exc,"code",None)==429:
                    raise
                errors.append(path+"："+str(exc)[:220])
        raise RuntimeError("；".join(errors))

def products_for(node):
    try:
        return find_products(api_request("/api/storeApi/GetTemplates", {"nodeId":node}),node)
    except RuntimeError as exc:
        raise RuntimeError("GetTemplates (nodeId=" + str(node) + ")：" + str(exc)) from None

def stock_rows(target, plan_id, rows=None):
    rows = rows if rows is not None else all_products(force=True)
    items = [p for p in rows if p["plan_name"] == target and (not plan_id or str(p["id"]) == str(plan_id))]
    if len(items) != 1 or items[0]["stock"] < 0 or items[0].get("is_pre_sale") is True:
        raise RuntimeError("目标套餐不存在、重名、库存不明确或为预售，请从全部商品列表重新选择")
    return items[0]

def api_stock(target=None, plan_id=None, rows=None, snapshot_update=True):
    with config_lock:
        target = target if target is not None else config["target"]
        plan_id = plan_id if plan_id is not None else config["plan_id"]
    item = stock_rows(target, plan_id, rows)
    if snapshot_update:
        with lock:
            snapshot["stock"] = item["stock"]
            snapshot["observed_plan"] = str(item["id"])
            snapshot["observed_node"] = item.get("node_id", "")
            snapshot["observed_product"] = item["plan_name"]
    return "in_stock" if item["stock"] > 0 else "sold_out"

def catalog_html(items):
    out=['<div class="catalog"><h3>商品库存列表</h3><p>仅显示查询到的数据；库存可能实时变化。</p><table><thead><tr><th>商品 / ID</th><th>库存</th><th>价格（API 原值）</th><th>操作</th></tr></thead><tbody>']
    for i,p in enumerate(items):
        prices=p.get("price_datas") or []
        price_text=" / ".join(str(v.get("price",""))+"（周期 "+str(v.get("cycle",""))+"）" for v in prices if isinstance(v,dict)) if isinstance(prices,list) else ""
        color="#3fb950" if p["stock"]>0 else "#f85149"
        out.append('<tr><td>'+escape(p["plan_name"])+'<br><small>套餐 '+escape(str(p["id"]))+' · 节点 '+escape(p["node_id"] or "未识别")+'</small></td><td style="color:'+color+'">'+str(p["stock"])+'</td><td>'+escape(price_text or "未知")+'</td><td><form method="post" action="/select-product"><input type="hidden" name="plan_id" value="'+escape(str(p["id"]),quote=True)+'"><input type="hidden" name="target" value="'+escape(p["plan_name"],quote=True)+'"><button>选择监控</button></form></td></tr>')
    out.append("</tbody></table></div>")
    return "".join(out)
ENV_NAMES = {"api_client":("AKILE_API_CLIENT","API_CLIENT","Api-Client"),"api_secret":("AKILE_API_SECRET","API_SECRET","Api-Secret")}
def read_env_credentials():
    normalized = {k.strip().upper().replace("-","_"):v for k,v in os.environ.items()}
    return {key:next((normalized.get(n.upper().replace("-","_"),"").strip() for n in names if normalized.get(n.upper().replace("-","_"),"").strip()),"") for key,names in ENV_NAMES.items()}
ENV_CREDENTIALS = read_env_credentials()
ORDER_MARKER = STATE.parent / "manual_order_test.json"
order_lock = threading.Lock()
def test_order_form():
    with config_lock:
        ready=bool(config["api_client"] and config["api_secret"])
        target=escape(str(config["target"]))
        os_name=escape(str(config["os_preference"]))
    return '<section><h2>真实下单测试（不付款）</h2><p>目标：'+target+'　系统偏好：'+os_name+'　测试数量：1 台 · 月付</p><form method="post" action="/test-order"><label>用户 ID（留空自动从历史订单识别）</label><input name="user_id" inputmode="numeric" placeholder="可通过 AKILE_USER_ID 环境变量配置"><label>订单类型（普通云新购）</label><input name="order_type" value="1" readonly><button '+('' if ready else 'disabled')+'>自动获取系统模板并准备下单</button></form><small>不再要求买过相同商品。确认后仅提交一笔订单，不付款。</small><form method="post" action="/reset-order-lock"><label><input type="checkbox" name="verified" value="1" required style="width:auto">我已在官网核对，上次明确返回订单类型错误且未生成订单（不是超时或结果未知）</label><button>解除旧版失败测试锁</button></form></section>'

import secrets, re
order_preview = {}
def order_rows(value):
    if isinstance(value,str):
        try: yield from order_rows(json.loads(value))
        except ValueError: return
    elif isinstance(value,list):
        for x in value: yield from order_rows(x)
    elif isinstance(value,dict):
        yield value
        for x in value.values():
            if isinstance(x,(dict,list)): yield from order_rows(x)

def system_matches(name, preferred):
    def norm(x):
        return re.sub(r"[^a-z0-9]", "", x.lower().replace("lts",""))
    a,b=norm(name),norm(preferred)
    return a==b or (b=="ubuntu2204" and a=="ubuntu22")

def manual_order(form, automatic=False, profile=None):
    if profile:
        # A task carries its own product profile; credentials stay global.
        target = str(profile.get("target", ""))
        pid = str(profile.get("plan_id", ""))
        node = str(profile.get("node_id", ""))
        os_name = str(profile.get("os_preference", "Ubuntu 22.04 LTS"))
        with config_lock:
            ready = bool(config["api_client"] and config["api_secret"])
        terms = True
    else:
        with config_lock:
            target = config["target"]
            pid = config["plan_id"]
            node = config["node_id"]
            os_name = config["os_preference"]
            ready = bool(config["api_client"] and config["api_secret"])
            terms = config["terms_confirmed"]
    if not ready or not pid: raise RuntimeError("请配置凭证并选择有库存商品")
    if not terms: raise RuntimeError("请先阅读并保存服务协议确认")
    items=[p for p in all_products() if str(p["id"])==pid and p["plan_name"]==target and p["stock"]>0 and p.get("is_pre_sale") is False]
    if len(items)!=1: raise RuntimeError("目标商品库存或预售状态无法确认")
    item=items[0]
    node=item.get("node_id") or ""
    prices=[p for p in (item.get("price_datas") or []) if isinstance(p,dict) and str(p.get("cycle"))=="1" and p.get("price") is not None]
    if len(prices)!=1: raise RuntimeError("未能唯一确认月付价格")
    price=prices[0]
    fallback=False
    raw=item.get("template_candidates") or []
    if (node in ("10","25","39") or (node=="9" and (pid,target) in (("822","JPIIJ-Pro"),("826","JPIIJ-Lite")))) and system_matches("Ubuntu 22",os_name):
        # Support-provided opaque identifier, not a standard UUID.
        raw=[{"template_uuid":"063c07af-b200-40c0-83c-218674saw","system_name":"Ubuntu 22"}]
        fallback=True
    if not raw:
        if not node:
            raise RuntimeError("商品列表未提供真实节点 ID；请先查看商品结构诊断，旧默认节点 9 不再用于下单")
        try:
            raw=api_request("/api/storeApi/GetTemplates",{"nodeId":node})
        except RuntimeError as exc:
            raise RuntimeError("商品 "+target+"，套餐 "+pid+"，商品列表节点 "+node+"：模板查询失败："+str(exc)) from None
    templates={}
    for row in order_rows(raw):
        name=row.get("system_name") or row.get("name") or row.get("template_name")
        identifier=row.get("template_uuid") or row.get("uuid")
        if not isinstance(name,str) or not isinstance(identifier,str) or not system_matches(name,os_name): continue
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}",identifier): continue
        templates[(identifier,name)]=True
    if len(templates)!=1:
        raise RuntimeError("节点 "+str(node)+" 未返回唯一匹配的 "+os_name+" 系统模板标识。请确认所选节点和模板接口。")
    template_uuid,system_name=next(iter(templates))
    result=api_request("/api/order/GetOrderListByUserId",body={"page_num":1,"page_size":20},credentials=True)
    if not isinstance(result,dict) or result.get("status_code") not in (0,200): raise RuntimeError("订单列表查询失败")
    ids={str(row["user_id"]) for row in order_rows(result.get("data")) if str(row.get("user_id","")).isdigit() and int(row["user_id"])>0}
    user_id=form.get("user_id",[""])[0].strip() or os.getenv("AKILE_USER_ID","").strip()
    if not user_id and len(ids)==1: user_id=next(iter(ids))
    if not user_id.isdigit() or int(user_id)<=0: raise RuntimeError("未识别唯一用户 ID，请填写自己账号的数字用户 ID")
    if ids and user_id not in ids: raise RuntimeError("填写的用户 ID 与当前凭证的订单记录不一致")
    order_type=form.get("order_type",["1"])[0].strip()
    if order_type!="1": raise RuntimeError("当前仅支持普通云新购，订单类型必须为字符串 1")
    if not pid.isdigit() or int(pid)<=0: raise RuntimeError("套餐 ID 无效")
    payload={"order_plan_id":int(pid),"order_type":order_type,"user_id":int(user_id),"order_data":[{"key":"template_uuid","value":template_uuid},{"key":"cycle","value":"1"},{"key":"system_name","value":system_name}]}
    if automatic:
        return {"payload":payload,"target":target,"pid":pid,"price":price}
    token=secrets.token_urlsafe(24)
    with order_lock:
        order_preview.clear()
        order_preview.update(token=token, expires=time.monotonic()+300, payload=payload, target=target,pid=pid,price=price,os_name=os_name,client=config["api_client"],secret=config["api_secret"])
    return '<section><h3>确认真实下单</h3><p>商品：'+escape(target)+'；系统：'+escape(system_name)+'；数量：1；月付价格（API 原值）：'+escape(str(price.get("price")))+'；订单类型（普通云新购）：'+escape(order_type)+('；使用客服提供的 Ubuntu 22 全局模板；节点 9 的兼容性仍待验证' if fallback else '')+'</p><form method="post" action="/submit-order"><input type="hidden" name="token" value="'+token+'"><label><input type="checkbox" name="confirm" value="1" required style="width:auto">确认创建一笔真实订单，已阅读并同意适用服务协议及退款条款，不付款</label><button>确认创建订单（不付款）</button></form></section>'

def reset_legacy_order_lock(form):
    if form.get("verified",[""])[0]!="1":
        raise RuntimeError("请先核对官方订单列表，确认上一次明确返回订单类型错误且没有生成订单")
    with order_lock:
        if not ORDER_MARKER.exists():
            return "没有旧测试锁"
        record=json.loads(ORDER_MARKER.read_text())
        if record.get("status")!="submitted" or record.get("order_no"):
            raise RuntimeError("已有确认订单或非旧版测试记录，不允许解除")
        ORDER_MARKER.unlink()
        order_preview.clear()
    return "旧测试锁已解除，请重新准备一笔订单"

def submit_order(form):
    if DRY: raise RuntimeError("DRY_RUN 禁止真实下单")
    if form.get("confirm",[""])[0]!="1": raise RuntimeError("请确认订单")
    with order_lock:
        token=form.get("token",[""])[0]
        if not order_preview or not hmac.compare_digest(token,order_preview["token"]) or time.monotonic()>order_preview["expires"]: raise RuntimeError("请重新获取下单参数")
        if ORDER_MARKER.exists(): raise RuntimeError("已有测试记录，请先在官网核对；禁止重复提交。若上次明确返回订单类型错误，请核对无订单后使用后台的旧测试锁解除功能")
        preview=dict(order_preview)
        with config_lock:
            if config["target"]!=preview["target"] or config["plan_id"]!=preview["pid"] or config["os_preference"]!=preview["os_name"] or not config["terms_confirmed"] or config["api_client"]!=preview["client"] or config["api_secret"]!=preview["secret"]: raise RuntimeError("配置已改变或未保存协议确认")
        items=[p for p in all_products(force=True) if p["plan_name"]==preview["target"] and str(p["id"])==preview["pid"] and p["stock"]>0 and p.get("is_pre_sale") is False and preview["price"] in (p.get("price_datas") or [])]
        if len(items)!=1: raise RuntimeError("商品库存或价格已改变")
        ORDER_MARKER.parent.mkdir(parents=True,exist_ok=True)
        with ORDER_MARKER.open("x") as f:
            json.dump({"status":"submitted","product":preview["target"]},f)
            f.flush()
            os.fsync(f.fileno())
        order_preview.clear()
        try:
            result=api_request("/api/storeApi/makeOrder",body=preview["payload"],credentials=True)
        except RuntimeError as exc:
            if str(exc)=="API 返回错误代码：1；服务端消息：订单类型错误":
                ORDER_MARKER.unlink()
            raise
        # Do not claim success from HTTP status alone.
        if not isinstance(result,dict) or result.get("status_code") not in (0,200): raise RuntimeError("订单结果未确认，请到官网核对，不会自动重试")
        data=result.get("data")
        number=data.get("order_no") if isinstance(data,dict) else (data.strip() if isinstance(data,str) and re.fullmatch(r"[A-Za-z0-9_-]{1,128}",data.strip()) else None)
        if not isinstance(number,str) or not number.strip(): return "创建订单接口返回成功，但未识别订单号；请到官网核对，未付款，未发送成功邮件。"
        # The official creation API has returned a success code and an order number.
        # Persist it before attempting mail or any subsequent query.
        ORDER_MARKER.write_text(json.dumps({"status":"created","product":preview["target"],"order_no":number},ensure_ascii=False))
        return notify_created(preview["target"],number)

def notify_created(product,number):
    msg="商品："+product+"\n订单号："+number+"\n官方创建订单接口已返回成功及订单号。未调用支付接口；实际订单及付款状态请到官网查看。\nhttps://akile.ai/console/finance/order/"+number
    try:
        monitor.send_mail("【Akile订单已创建】"+product,msg,"<pre>"+escape(msg)+"</pre>")
        with lock:
            snapshot["notifiedCount"]=snapshot.get("notifiedCount",0)+1
    except Exception:
        return "创建接口已返回订单号："+number+"；邮件发送失败，请检查 SMTP 配置。未付款。"
    return "创建接口已返回订单号："+number+"；邮件已提交 SMTP。未付款，请到官网核对。"



from decimal import Decimal
import hashlib
AUTO_FILE = STATE.parent / "auto_purchase.json"
TASKS_FILE = STATE.parent / "tasks.json"
ARCHIVE_FILE = STATE.parent / "task_archive.json"
tasks_lock = threading.RLock()
task_runtime = {}
MAX_TASKS = 20

def cents(value):
    n = Decimal(str(value)) * 100
    if not n.is_finite() or n <= 0 or n != n.to_integral_value() or n > 10000000:
        raise ValueError("金额必须为正数，最多两位小数")
    return int(n)

def task_interval(value, default=None):
    raw = default if value in (None, "", []) else value
    if isinstance(raw, list):
        raw = raw[0] if raw else default
    try:
        n = int(raw)
    except (TypeError, ValueError):
        raise RuntimeError("检测间隔须为 1–3600 秒的整数")
    if not 1 <= n <= 3600:
        raise RuntimeError("检测间隔须为 1–3600 秒")
    return n

def now_bj():
    return datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")

def account_hash():
    with config_lock:
        client, secret = config["api_client"], config["api_secret"]
    uid = os.getenv("AKILE_USER_ID", "").strip()
    return hashlib.sha256((client + "\0" + secret + "\0" + uid).encode()).hexdigest()

def auto_read():
    # Legacy single-task journal, kept for one-time migration and inspection.
    if not AUTO_FILE.exists():
        return {"active": False, "orders": []}
    return json.loads(AUTO_FILE.read_text())

def tasks_read():
    if not TASKS_FILE.exists():
        return {"tasks": []}
    data = json.loads(TASKS_FILE.read_text())
    if not isinstance(data, dict) or not isinstance(data.get("tasks"), list):
        return {"tasks": []}
    return data

def tasks_write(data):
    TASKS_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = TASKS_FILE.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(TASKS_FILE)

def tasks_update(task_id, **fields):
    with tasks_lock:
        data = tasks_read()
        for t in data["tasks"]:
            if t.get("id") == task_id:
                t.update(fields)
                t["updatedAt"] = now_bj()
                tasks_write(data)
                return dict(t)
    raise RuntimeError("任务不存在")

def task_beat(task_id, phase, message=None, delay=0):
    with lock:
        rt = task_runtime.setdefault(task_id, {"phase": "starting", "heartbeat": 0, "next": 0, "logs": []})
        rt.update(phase=phase, heartbeat=time.time(), next=time.time() + delay if delay else 0)
        if message:
            rt["logs"] = (rt["logs"] + [{"time": time.time(), "text": message}])[-10:]

def migrate_tasks():
    # Import the old single-task journal once; the original file is never deleted.
    with tasks_lock:
        data = tasks_read()
        if data["tasks"] or not AUTO_FILE.exists():
            return
        old = auto_read()
        if not old.get("active") and not old.get("orders"):
            return
        tid = "t_" + secrets.token_hex(4)
        task = {
            "id": tid,
            "name": str(old.get("target") or "JPIIJ-Lite") + "（迁移任务）",
            "target": str(old.get("target") or "JPIIJ-Lite"),
            "plan_id": str(old.get("plan_id") or "826"),
            "node_id": str(old.get("node_id") or "9"),
            "os_preference": "Ubuntu 22.04 LTS",
            "interval": task_interval(None, config.get("interval", INTERVAL)),
            "quantity": int(old.get("quantity", 1)),
            "cap": int(old.get("cap", 2499)),
            "budget": int(old.get("budget", 2499)),
            "pay": bool(old.get("pay")),
            "active": bool(old.get("active")),
            "orders": list(old.get("orders", [])),
            "message": str(old.get("message") or "已从旧版任务迁移"),
            "account": str(old.get("account") or ""),
            "stock": None,
            "lastCheck": None,
            "error": str(old.get("error") or "") or None,
            "createdAt": now_bj(),
            "updatedAt": now_bj(),
        }
        tasks_write({"tasks": [task]})

def task_state(t):
    rt = task_runtime.get(t["id"], {})
    orders = t.get("orders") or []
    uncertain = any(o.get("state") not in ("created", "paid") for o in orders)
    return {
        "id": t["id"],
        "name": t.get("name") or t.get("target") or "未命名任务",
        "target": t.get("target", ""),
        "plan_id": str(t.get("plan_id", "")),
        "node_id": str(t.get("node_id", "")),
        "os_preference": t.get("os_preference", ""),
        "interval": task_interval(t.get("interval"), INTERVAL),
        "quantity": int(t.get("quantity", 1)),
        "cap": int(t.get("cap", 2499)),
        "budget": int(t.get("budget", 2499)),
        "pay": bool(t.get("pay")),
        "active": bool(t.get("active")),
        "message": str(t.get("message") or "尚未启动"),
        "uncertain": uncertain,
        "created": sum(o.get("state") in ("created", "paid") for o in orders),
        "paid": sum(o.get("state") == "paid" for o in orders),
        "spent": sum(int(o.get("amount", 0)) for o in orders if o.get("state") == "paid"),
        "stock": t.get("stock"),
        "lastCheck": t.get("lastCheck"),
        "error": t.get("error"),
        "phase": rt.get("phase", "stopped"),
        "heartbeat": rt.get("heartbeat", 0),
        "next": rt.get("next", 0),
        "logs": list(rt.get("logs", [])),
        "restocks": restock_history(t.get("target"), t.get("plan_id"))[:10],
    }

def live_state():
    # Atomic journal replacement permits read-only inspection without waiting for payment locks.
    with tasks_lock:
        tasks = [dict(t) for t in tasks_read()["tasks"]]
    with lock:
        rt = dict(runtime)
        rt["logs"] = list(runtime["logs"])
        s = dict(snapshot)
    with config_lock:
        interval = config["interval"]
    orders = []
    for t in tasks:
        orders.extend(t.get("orders", []))
    uncertain = any(o.get("state") not in ("created", "paid") for o in orders)
    return {
        "tasks": [task_state(t) for t in tasks],
        "restocks": restock_history()[:20],
        "interval": interval,
        "now": time.time(),
        "active": any(t.get("active") for t in tasks),
        "quantity": sum(int(t.get("quantity", 0)) for t in tasks),
        "created": sum(o.get("state") in ("created", "paid") for o in orders),
        "paid": sum(o.get("state") == "paid" for o in orders),
        "spent": sum(int(o.get("amount", 0)) for o in orders if o.get("state") == "paid"),
        "uncertain": uncertain,
        "pay": any(t.get("pay") for t in tasks),
        "cap": max([int(t.get("cap", 0)) for t in tasks] or [0]),
        "budget": sum(int(t.get("budget", 0)) for t in tasks),
        "message": "；".join(str(t.get("message") or "")[:60] for t in tasks) or "尚未创建任务",
        "stock": s.get("stock"),
        "product": s.get("product"),
        "lastCheck": s.get("lastCheck"),
        "error": s.get("error"),
        "phase": rt["phase"],
        "heartbeat": rt["heartbeat"],
        "next": rt["next"],
        "logs": rt["logs"],
    }

def task_card(t):
    s = task_state(t)
    tid = escape(str(t["id"]), quote=True)
    css = "running" if s["active"] else ("warning" if s["uncertain"] else "stopped")
    title = "任务已启动" if s["active"] else ("异常待核对" if s["uncertain"] else ("任务已完成" if s["quantity"] and s["created"] >= s["quantity"] else "已停止"))
    disabled = "disabled" if s["active"] or s["uncertain"] else ""
    name = escape(str(s["name"]))
    target = escape(str(s["target"]))
    plan = escape(str(s["plan_id"]))
    node_value = escape(str(s["node_id"]))
    os_value = escape(str(t.get("os_preference") or "Ubuntu 22.04 LTS"))
    qty = s["quantity"]
    cap = s["cap"] / 100
    budget = s["budget"] / 100
    details = escape(json.dumps(t.get("orders", []), ensure_ascii=False, indent=2))
    archive_box = '<label><input type="checkbox" name="archive" value="1" style="width:auto" required> 我已核对订单；删除时归档记录（task_archive.json）</label>' if t.get("orders") else ""
    edit_box = f"""<details class="edit-box"><summary class="edit-summary">编辑 / 修改任务</summary><form method="post" action="/task-update"><fieldset {disabled}><input type="hidden" name="task_id" value="{tid}"><label>任务名称</label><input name="name" value="{name}" maxlength="60"><label>商品名称</label><input name="target" value="{target}" required maxlength="100"><label>套餐 ID</label><input name="plan_id" value="{plan}" required inputmode="numeric"><label>节点 ID（留空自动识别）</label><input name="node_id" value="{node_value}" inputmode="numeric"><label>操作系统偏好</label><input name="os_preference" value="{os_value}" maxlength="100" required><label>检测间隔（秒，1–3600；仅本任务）</label><input type="number" name="interval" min="1" max="3600" value="{s['interval']}" required><label>购买数量（台）</label><input type="number" name="qty" min="1" max="10" value="{qty}" required><label>最高单价（元）</label><input type="number" name="max_price" min="0.01" step="0.01" value="{cap:.2f}" required><label>任务总金额上限（元）</label><input type="number" name="budget" min="0.01" step="0.01" value="{budget:.2f}" required><label><input type="checkbox" name="pay" value="1" style="width:auto" {'checked' if s['pay'] else ''}> 自动账户余额付款（真实扣款）</label><label><input type="checkbox" name="authorize" value="1" style="width:auto" required> 我确认修改，并重新授权本任务按新参数自动下单</label><button>保存修改</button></fieldset></form></details>"""
    return f"""<article class="task-card" id="task-{tid}">
<div class="task-head"><h3>{name}</h3><span class="task-meta">{target} · 套餐 {plan} · 节点 {escape(str(s['node_id']) or '自动')}</span></div>
<div id="banner-{tid}" class="live-banner {css}"><span class="status-dot"></span><strong id="title-{tid}">{title}</strong><small id="phase-{tid}"></small></div>
<div class="live-grid"><div>建单 / 付款 / 目标<strong id="progress-{tid}">{s['created']} / {s['paid']} / {qty}</strong></div><div>最高单价 / 预算<strong id="budget-{tid}">¥{cap:.2f} / ¥{budget:.2f}</strong></div><div>余额付款<strong id="pay-{tid}">{'开启' if s['pay'] else '关闭'}</strong></div><div>已确认支付<strong id="spent-{tid}">¥{s['spent'] / 100:.2f}</strong></div><div>当前库存<strong id="stock-{tid}">{escape(str(s['stock'] if s['stock'] is not None else '等待检测'))}</strong></div><div>最后检测<strong id="check-{tid}">{escape(str(s['lastCheck'] or '尚未检测'))}</strong></div><div>检测间隔<strong id="interval-{tid}">{s['interval']} 秒</strong></div><div>最后心跳<strong id="heartbeat-{tid}">等待连接</strong></div><div>下次检测<strong id="next-{tid}">等待连接</strong></div></div>
<p id="message-{tid}">{escape(s['message'])}</p><p id="error-{tid}" class="task-error">{escape(str(s['error'] or ''))}</p>
<form method="post" action="/task-start"><fieldset id="start-fields-{tid}" {disabled}><input type="hidden" name="task_id" value="{tid}"><label>购买数量（台）</label><input type="number" name="qty" min="1" max="10" value="{qty}" required><label>最高单价（元）</label><input type="number" name="max_price" min="0.01" step="0.01" value="{cap:.2f}" required><label>任务总金额上限（元）</label><input type="number" name="budget" min="0.01" step="0.01" value="{budget:.2f}" required><label>检测间隔（秒，1–3600；仅本任务）</label><input type="number" name="interval" min="1" max="3600" value="{s['interval']}" required><label><input type="checkbox" name="pay" value="1" style="width:auto" {'checked' if s['pay'] else ''}> 自动余额付款（真实扣款）</label><label><input type="checkbox" name="authorize" value="1" style="width:auto" required> 我已核对订单并授权本任务按以上参数自动下单</label><button>启动任务</button></fieldset></form>
<div class="task-actions"><form method="post" action="/task-stop"><input type="hidden" name="task_id" value="{tid}"><button>停止</button></form>{edit_box}<form method="post" action="/task-delete"><input type="hidden" name="task_id" value="{tid}">{archive_box}<button class="danger">删除任务</button></form></div>
<details><summary>订单记录 / 补货记录 / 日志</summary><pre>{details}</pre><pre id="restocks-{tid}">等待读取补货记录</pre><pre id="logs-{tid}">等待实时日志</pre></details>
</article>"""

def auto_panel():
    with tasks_lock:
        tasks = [dict(t) for t in tasks_read()["tasks"]]
    cards = "".join(task_card(t) for t in tasks)
    if not cards:
        cards = '<p class="empty">还没有任务。用下方「新建监控任务」创建第一个任务。</p>'
    return f"""<section id="auto-task"><h2>自动购买任务 <small>共 {len(tasks)} 个</small></h2><p><small>每张卡片可启动、停止、编辑（修改需先停止并重新授权）和删除（有订单记录需勾选确认，订单会归档）。同一商品同时只允许一个运行中的任务；下单与付款串行执行，避免重复扣款。邮件只在「订单创建成功」和「余额付款成功」时发送；普通补货只记录时间，不发邮件。</small></p><small id="live-connection">实时连接中，每 3 秒只读刷新，不会重新下单。</small><div id="task-grid" class="task-grid">{cards}</div><section class="inner"><h3>最近检测日志（最近10条）</h3><pre id="live-logs">等待实时日志</pre></section></section>"""

def task_create(form):
    if DRY:
        raise RuntimeError("DRY_RUN 禁止真实购买")
    if form.get("authorize", [""])[0] != "1":
        raise RuntimeError("需要明确授权")
    name = form.get("name", [""])[0].strip()[:60]
    target = form.get("target", [""])[0].strip()
    plan_id = form.get("plan_id", [""])[0].strip()
    node_id = form.get("node_id", [""])[0].strip()
    os_name = form.get("os_preference", ["Ubuntu 22.04 LTS"])[0].strip() or "Ubuntu 22.04 LTS"
    if not target or len(target) > 100 or not plan_id.isdigit() or len(plan_id) > 20 or len(os_name) > 100:
        raise RuntimeError("商品名称、套餐 ID 或系统名称不合法")
    if node_id and not node_id.isdecimal():
        raise RuntimeError("节点 ID 只能是数字")
    qty = int(form.get("qty", ["1"])[0])
    cap = cents(form.get("max_price", [""])[0])
    budget = cents(form.get("budget", [""])[0])
    pay = form.get("pay", [""])[0] == "1"
    with config_lock:
        default_interval = config["interval"]
    interval = task_interval(form.get("interval"), default_interval)
    if not 1 <= qty <= 10 or budget < cap:
        raise RuntimeError("检查数量及预算")
    with config_lock:
        if not config["api_client"] or not config["api_secret"] or not os.getenv("AKILE_USER_ID", "").isdigit():
            raise RuntimeError("请配置 API 凭证及 AKILE_USER_ID")
    item = stock_rows(target, plan_id)
    node_id = node_id or str(item.get("node_id") or "")
    with tasks_lock:
        data = tasks_read()
        if len(data["tasks"]) >= MAX_TASKS:
            raise RuntimeError("任务数量已达上限 " + str(MAX_TASKS))
        if any(t.get("active") and t.get("target") == target and str(t.get("plan_id")) == plan_id for t in data["tasks"]):
            raise RuntimeError("同一商品已有运行中的任务，请先停止")
        tid = "t_" + secrets.token_hex(4)
        task = {
            "id": tid,
            "name": name or (target + " 任务"),
            "target": target,
            "plan_id": plan_id,
            "node_id": node_id,
            "os_preference": os_name,
            "interval": interval,
            "quantity": qty,
            "cap": cap,
            "budget": budget,
            "pay": pay,
            "active": True,
            "orders": [],
            "message": "等待库存",
            "account": account_hash(),
            "stock": item["stock"],
            "lastCheck": now_bj(),
            "error": None,
            "createdAt": now_bj(),
            "updatedAt": now_bj(),
        }
        data["tasks"].append(task)
        tasks_write(data)
    task_beat(tid, "starting", "任务已创建并启动")
    return "已创建并启动任务"

def task_start(form):
    if DRY:
        raise RuntimeError("DRY_RUN 禁止真实购买")
    if form.get("authorize", [""])[0] != "1":
        raise RuntimeError("需要明确授权")
    tid = form.get("task_id", [""])[0]
    qty = int(form.get("qty", ["1"])[0])
    cap = cents(form.get("max_price", [""])[0])
    budget = cents(form.get("budget", [""])[0])
    pay = form.get("pay", [""])[0] == "1"
    if not 1 <= qty <= 10 or budget < cap:
        raise RuntimeError("检查数量及预算")
    with config_lock:
        if not config["api_client"] or not config["api_secret"] or not os.getenv("AKILE_USER_ID", "").isdigit():
            raise RuntimeError("请配置 API 凭证及 AKILE_USER_ID")
    with tasks_lock:
        data = tasks_read()
        t = next((row for row in data["tasks"] if row["id"] == tid), None)
        if t is None:
            raise RuntimeError("任务不存在")
        if t.get("active"):
            raise RuntimeError("任务已在运行")
        interval = task_interval(form.get("interval"), t.get("interval", INTERVAL))
        if any(o.get("state") not in ("created", "paid") for o in t.get("orders", [])):
            raise RuntimeError("存在未明确订单，禁止启动")
        if any(row.get("active") and row.get("target") == t.get("target") and str(row.get("plan_id")) == str(t.get("plan_id")) and row["id"] != tid for row in data["tasks"]):
            raise RuntimeError("同一商品已有运行中的任务")
        t.update(quantity=qty, cap=cap, budget=budget, pay=pay, interval=interval, active=True, message="等待库存", account=account_hash(), error=None, updatedAt=now_bj())
        task_runtime.setdefault(tid, {}).pop("next_due", None)
        tasks_write(data)
    task_beat(tid, "starting", "任务已重新启动")
    return "任务已启动"

def task_update(form):
    if DRY:
        raise RuntimeError("DRY_RUN 禁止真实购买")
    if form.get("authorize", [""])[0] != "1":
        raise RuntimeError("修改任务需要重新授权")
    tid = form.get("task_id", [""])[0]
    name = form.get("name", [""])[0].strip()[:60]
    target = form.get("target", [""])[0].strip()
    plan_id = form.get("plan_id", [""])[0].strip()
    node_id = form.get("node_id", [""])[0].strip()
    os_name = form.get("os_preference", ["Ubuntu 22.04 LTS"])[0].strip() or "Ubuntu 22.04 LTS"
    if not target or len(target) > 100 or not plan_id.isdigit() or len(plan_id) > 20 or len(os_name) > 100:
        raise RuntimeError("商品名称、套餐 ID 或系统名称不合法")
    if node_id and not node_id.isdecimal():
        raise RuntimeError("节点 ID 只能是数字")
    qty = int(form.get("qty", ["1"])[0])
    cap = cents(form.get("max_price", [""])[0])
    budget = cents(form.get("budget", [""])[0])
    pay = form.get("pay", [""])[0] == "1"
    if not 1 <= qty <= 10 or budget < cap:
        raise RuntimeError("检查数量及预算")
    with config_lock:
        if not config["api_client"] or not config["api_secret"] or not os.getenv("AKILE_USER_ID", "").isdigit():
            raise RuntimeError("请配置 API 凭证及 AKILE_USER_ID")
    item = stock_rows(target, plan_id)
    node_id = node_id or str(item.get("node_id") or "")
    with tasks_lock:
        data = tasks_read()
        t = next((row for row in data["tasks"] if row["id"] == tid), None)
        if t is None:
            raise RuntimeError("任务不存在")
        if t.get("active"):
            raise RuntimeError("请先停止任务再修改")
        interval = task_interval(form.get("interval"), t.get("interval", INTERVAL))
        if any(o.get("state") not in ("created", "paid") for o in t.get("orders", [])):
            raise RuntimeError("存在未明确订单，禁止修改")
        if t.get("orders") and (t.get("target") != target or str(t.get("plan_id")) != plan_id):
            raise RuntimeError("已有订单记录的任务不能修改商品或套餐，避免对账混淆")
        if any(row.get("active") and row.get("target") == target and str(row.get("plan_id")) == plan_id and row["id"] != tid for row in data["tasks"]):
            raise RuntimeError("同一商品已有运行中的任务")
        t.update(name=name or (target + " 任务"), target=target, plan_id=plan_id, node_id=node_id,
                 os_preference=os_name, quantity=qty, cap=cap, budget=budget, pay=pay, interval=interval,
                 message="参数已修改；等待启动", account=account_hash(), error=None, updatedAt=now_bj())
        task_runtime.setdefault(tid, {}).pop("next_due", None)
        tasks_write(data)
    task_beat(tid, "stopped", "任务参数已修改")
    return "任务已修改"

def task_stop(tid):
    with tasks_lock:
        data = tasks_read()
        t = next((row for row in data["tasks"] if row["id"] == tid), None)
        if t is None:
            raise RuntimeError("任务不存在")
        t.update(active=False, message="已停止；不再创建或发起付款", updatedAt=now_bj())
        tasks_write(data)
    task_beat(tid, "stopped", "任务已停止")
    return "任务已停止"

def archive_task(t):
    # Keep an immutable copy of paid/created orders before a task is removed.
    data = {"records": []}
    if ARCHIVE_FILE.exists():
        try:
            data = json.loads(ARCHIVE_FILE.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            pass
    data.setdefault("records", []).append({
        "id": t.get("id"),
        "name": t.get("name"),
        "target": t.get("target"),
        "plan_id": t.get("plan_id"),
        "deletedAt": now_bj(),
        "orders": t.get("orders", []),
    })
    ARCHIVE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = ARCHIVE_FILE.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(ARCHIVE_FILE)

def task_delete(tid, form=None):
    form = form or {}
    with tasks_lock:
        data = tasks_read()
        t = next((row for row in data["tasks"] if row["id"] == tid), None)
        if t is None:
            raise RuntimeError("任务不存在")
        if t.get("active"):
            raise RuntimeError("请先停止任务再删除")
        if t.get("orders") and form.get("archive", [""])[0] != "1":
            raise RuntimeError("该任务已有订单记录，请勾选「已核对订单」后删除（记录会归档）")
        if t.get("orders"):
            archive_task(t)
        data["tasks"] = [row for row in data["tasks"] if row["id"] != tid]
        tasks_write(data)
    task_runtime.pop(tid, None)
    return "任务已删除（如有订单已归档）"

def get_order(number):
    r=api_request("/api/order/GetOrderByOrderNo",params={"orderNo":number},credentials=True)
    if not isinstance(r,dict) or r.get("status_code")!=0 or not isinstance(r.get("data"),dict):
        raise RuntimeError("订单详情无法确认")
    d=r["data"]
    if d.get("order_no")!=number or type(d.get("id")) is not int or d["id"]<=0:
        raise RuntimeError("订单身份无法确认")
    return d

def task_tick(task_id):
    if DRY:
        return
    def current():
        with tasks_lock:
            return next((dict(t) for t in tasks_read()["tasks"] if t["id"] == task_id), None)
    t = current()
    if not t or not t.get("active"):
        return
    try:
        with config_lock:
            if account_hash() != t.get("account") or not config["enabled"] or config["mode"] != "api" or not config["terms_confirmed"] or not system_matches("Ubuntu 22", t.get("os_preference", "")):
                raise RuntimeError("任务配置已变更，停止")
        orders = t.get("orders", [])
        if any(o.get("state") not in ("created", "paid") for o in orders):
            raise RuntimeError("上次订单或付款结果不明确，请官网核对")
        if len(orders) >= int(t.get("quantity", 1)):
            tasks_update(task_id, active=False, message="已达到购买数量")
            return
        p = manual_order({}, automatic=True, profile=t)
        raw_price = p["price"]["price"]
        if type(raw_price) is not int or raw_price <= 0:
            raise RuntimeError("商品价格单位无法确认，禁止自动下单")
        quoted = raw_price
        remaining = int(t["budget"]) - sum(int(o["amount"]) for o in orders)
        limit = min(int(t["cap"]), remaining)
        if quoted > limit:
            tasks_update(task_id, active=False, message="超过授权价格或剩余预算")
            return
        if p["target"] != t["target"] or p["pid"] != str(t["plan_id"]):
            raise RuntimeError("目标商品不匹配")
        task_beat(task_id, "ordering", "准备创建订单")
        o = {"state": "creating", "amount": quoted}
        with tasks_lock:
            data = tasks_read()
            for row in data["tasks"]:
                if row["id"] == task_id:
                    row.setdefault("orders", []).append(o)
                    row["updatedAt"] = now_bj()
                    break
            tasks_write(data)
        def sync_order():
            with tasks_lock:
                data = tasks_read()
                for row in data["tasks"]:
                    if row["id"] == task_id:
                        for i, existing in enumerate(row.get("orders", [])):
                            if existing is o or (o.get("number") and existing.get("number") == o.get("number")):
                                row["orders"][i] = o
                                break
                        row["updatedAt"] = now_bj()
                        break
                tasks_write(data)
        with config_lock:
            if not config["enabled"] or account_hash() != t.get("account"):
                raise RuntimeError("配置已变化")
            r = api_request("/api/storeApi/makeOrder", body=p["payload"], credentials=True)
        d = r.get("data") if isinstance(r, dict) and r.get("status_code") == 0 else None
        number = d.get("order_no") if isinstance(d, dict) else d
        if not isinstance(number, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", number):
            raise RuntimeError("建单结果不明确，禁止重复")
        task_beat(task_id, "ordering", "已创建订单：" + number)
        o.update(number=number, state="checking")
        sync_order()
        message = notify_created(p["target"], number)
        with config_lock:
            detail = get_order(number)
        amount = detail.get("order_price")
        # Akile currently returns order_status as a JSON string ("1"/"2").
        if type(amount) is not int or not 0 < amount <= limit or str(detail.get("order_status")) != "1":
            raise RuntimeError("实际订单金额或状态异常，未发起付款")
        o["amount"] = amount
        o["id"] = detail["id"]
        if t.get("pay"):
            with config_lock:
                if not config["enabled"] or account_hash() != t.get("account"):
                    raise RuntimeError("配置已变化，未付款")
            task_beat(task_id, "paying", "正在发起余额付款")
            o["state"] = "paying"
            sync_order()
            api_request("/api/storeApi/pay", body={"order_id": o["id"], "pay_gw": "credit"}, credentials=True)
        else:
            o["state"] = "created"
            sync_order()
        if t.get("pay"):
            for _ in range(20):
                task_beat(task_id, "paying")
                with config_lock:
                    if account_hash() != t.get("account"):
                        raise RuntimeError("凭证变更，请核对支付结果")
                    detail = get_order(number)
                if detail["id"] != o["id"] or detail.get("order_price") != amount:
                    raise RuntimeError("付款订单不匹配")
                if str(detail.get("order_status")) == "2":
                    task_beat(task_id, "paying", "已确认付款：" + number)
                    o["state"] = "paid"
                    sync_order()
                    msg = "商品：" + t["target"] + "\n订单号：" + number + "\n已支付：¥" + format(amount / 100, ".2f") + "\nhttps://akile.ai/console/finance/order/" + number
                    try:
                        monitor.send_mail("【Akile余额付款成功】" + t["target"], msg, "<pre>" + escape(msg) + "</pre>")
                        message = "已确认付款，SMTP 已接受通知"
                    except Exception:
                        message = "已确认付款，但邮件发送失败"
                    break
                if str(detail.get("order_status")) != "1":
                    raise RuntimeError("订单状态异常")
                time.sleep(3)
            else:
                raise RuntimeError("付款确认超时，禁止再次扣款")
        with tasks_lock:
            data = tasks_read()
            for row in data["tasks"]:
                if row["id"] == task_id:
                    row["message"] = message
                    if len(row.get("orders", [])) >= int(row.get("quantity", 1)):
                        row["active"] = False
                        row["message"] = message + "；已达到目标数量"
                    row["updatedAt"] = now_bj()
                    break
            tasks_write(data)
    except Exception as exc:
        tasks_update(task_id, active=False, message="已暂停：" + str(exc)[:300], error=str(exc)[:300])
        task_beat(task_id, "error", "已暂停：" + str(exc)[:200])
        print("[TASK_PAUSED]", task_id, str(exc), flush=True)

def load_config():
    if CONFIG.exists():
        config.update(json.loads(CONFIG.read_text()))
    config.pop("api_key", None)
    if not config.get("interval_migrated_142_to_143"):
        if auto_read().get("active"):
            config["interval"]=3
        config["interval_migrated_142_to_143"]=True
        config["interval_migrated_141_to_142"]=True
        persist_config()
    # One-time migration of the running task requested by the administrator.
    # Do not modify the purchase journal, quantity, budget, payment flag or authorization.
    if not config.get("interval_migrated_141_to_142"):
        if auto_read().get("active"):
            config["interval"]=10
        config["interval_migrated_141_to_142"]=True
        persist_config()
    for key, value in ENV_CREDENTIALS.items():
        if value:
            config[key] = value
def persist_config():
    CONFIG.parent.mkdir(parents=True, exist_ok=True)
    tmp = CONFIG.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump({k:v for k,v in config.items() if not ENV_CREDENTIALS.get(k)}, f)
    tmp.replace(CONFIG)
STYLE = """
body{font:16px system-ui;background:#0d1117;color:#e6edf3;color-scheme:dark;margin:0}
main{max-width:1120px;margin:auto;padding:24px}
section{background:#161b22;border:1px solid #30363d;border-radius:12px;padding:20px;margin:16px 0}
section.inner{background:#0d1117;margin:18px 0 0}
h1{font-size:26px;margin:0 0 12px}
h2{font-size:19px;margin:0 0 12px}
h3{font-size:16px;margin:0}
label{display:block;margin:14px 0 6px}
input,select,button{box-sizing:border-box;padding:11px;border:1px solid #3d4654;background:#0d1117;color:#e6edf3;border-radius:7px;font:inherit}
input,select{width:100%}
button{background:#225cc7;color:#fff;margin-top:14px;cursor:pointer}
button.danger{background:#6e2730}
button:hover{filter:brightness(1.12)}
small{color:#a2afc0}
a{color:#79b8ff}
pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#0d1117;border:1px solid #30363d;padding:14px;border-radius:8px;font-size:13px}
.version{display:inline-block;border:1px solid #395574;border-radius:6px;padding:5px 10px;color:#a8ceff;font-weight:700}
table{width:100%;border-collapse:collapse}
th,td{padding:10px;text-align:left;border-bottom:1px solid #30363d}
td button{margin:0;white-space:nowrap}
.catalog{overflow-x:auto;margin-top:16px}
.task-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(340px,1fr));gap:16px;align-items:start}
.task-card{background:#161b22;border:1px solid #30363d;border-radius:14px;padding:18px;display:flex;flex-direction:column;gap:6px}
.task-card h3{margin:0;font-size:18px}
.task-meta{color:#a2afc0;font-size:13px}
.task-card form{margin:0}
.task-card button{padding:9px 12px;font-size:14px}
.task-actions{display:flex;flex-wrap:wrap;gap:8px;margin-top:4px}
.task-error{color:#ff7b72}
.empty{color:#a2afc0}
.live-banner{display:flex;gap:10px;align-items:center;padding:14px;border:1px solid #30363d;border-radius:10px}
.live-banner.running{border-color:#238636;background:#102619;color:#56d364}
.live-banner.warning{border-color:#f85149;color:#ff7b72}
.status-dot{width:11px;height:11px;background:#8b949e;border-radius:50%;flex-shrink:0}
.running .status-dot{background:#3fb950;animation:pulse 1.8s infinite}
.warning .status-dot{background:#f85149}
@keyframes pulse{0%,100%{box-shadow:0 0 0 0 #3fb95070}50%{box-shadow:0 0 0 9px #3fb95000}}
.live-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:8px;margin-top:8px}
.live-grid div{background:#0d1117;padding:10px;border-radius:8px;color:#a2afc0;font-size:12px}
.live-grid strong{display:block;color:#e6edf3;font-size:15px;margin-top:5px}
fieldset{border:0;padding:0;margin:0;min-width:0}
fieldset:disabled{opacity:.45}
details{margin-top:8px}
summary{cursor:pointer;color:#a8ceff}
.edit-summary{display:inline-block;background:#30363d;border:1px solid #3d4654;border-radius:7px;padding:9px 12px;font-size:14px;color:#e6edf3}
.edit-box{margin:4px 0 0}
@media(prefers-reduced-motion:reduce){.running .status-dot{animation:none}}
"""

LIVE_JS = r"""(()=>{let last=null,received=0;const q=(id,r)=>(r||document).querySelector('#'+id);const put=(id,v,r)=>{const n=q(id,r);if(n)n.textContent=v};const money=n=>'¥'+(Number(n||0)/100).toFixed(2);const fmt=t=>new Date(t*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});function draw(){if(!last)return;const now=last.now+(Date.now()-received)/1000;(last.tasks||[]).forEach(s=>{const r=q('task-'+s.id);if(!r)return;const age=s.heartbeat?Math.max(0,Math.floor(now-s.heartbeat)):null;const stale=age===null||age>Math.max(90,s.next?s.next-s.heartbeat+30:180);const failed=s.phase==='error'||s.uncertain||(!s.active&&String(s.message).startsWith('已暂停'));const live=s.active&&!stale&&!failed&&s.phase!=='disabled';const title=failed?'异常 / 暂停':s.active?(live?'监控运行中':'任务已启动 · 等待心跳'):(s.quantity&&s.created>=s.quantity?'任务已完成':'任务已停止');const b=q('banner-'+s.id,r);if(b)b.className='live-banner '+(failed?'warning':live?'running':'stopped');put('title-'+s.id,title,r);put('phase-'+s.id,({checking:'正在检测库存',waiting:'等待下一轮',ordering:'正在建单',paying:'处理付款',error:'检测异常',starting:'启动中',stopped:'',disabled:'监控关闭'})[s.phase]||'',r);put('progress-'+s.id,s.created+' / '+s.paid+' / '+s.quantity,r);put('budget-'+s.id,money(s.cap)+' / '+money(s.budget),r);put('pay-'+s.id,s.pay?'开启':'关闭',r);put('spent-'+s.id,money(s.spent),r);put('stock-'+s.id,s.stock!==null?s.stock:'等待检测',r);put('check-'+s.id,s.lastCheck||'尚未检测',r);put('interval-'+s.id,s.interval+' 秒',r);put('heartbeat-'+s.id,age===null?'尚无心跳':age+' 秒前',r);put('next-'+s.id,s.next?Math.max(0,Math.ceil(s.next-now))+' 秒后':'未启用',r);put('message-'+s.id,s.message,r);put('error-'+s.id,s.error||'',r);put('restocks-'+s.id,(s.restocks||[]).map(x=>new Date(x.time).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false})).join('\n')||'暂无补货记录',r);put('logs-'+s.id,(s.logs||[]).map(x=>fmt(x.time)+'  '+x.text).join('\n')||'暂无日志',r);const fs=q('start-fields-'+s.id,r);if(fs)fs.disabled=s.active||s.uncertain;});put('live-logs',(last.logs||[]).map(x=>fmt(x.time)+'  '+x.text).join('\n')||'暂无日志');}async function poll(){try{const r=await fetch('/live-status',{cache:'no-store',credentials:'same-origin'});if(!r.ok)throw Error();last=await r.json();received=Date.now();draw();}catch(e){last=null;document.querySelectorAll('.live-banner').forEach(b=>{b.className='live-banner warning'});put('live-connection','无法读取服务器状态，不能据此判断任务是否停止');}finally{setTimeout(poll,3000)}}if(q('task-grid')){poll();setInterval(draw,1000)}})();"""

def page(message="", rows=""):
    with config_lock:
        interval = config["interval"]
        enabled = config["enabled"]
        client_status = "环境变量已配置" if ENV_CREDENTIALS["api_client"] else ("已保存" if config["api_client"] else "未设置")
        secret_status = "环境变量已配置" if ENV_CREDENTIALS["api_secret"] else ("已保存" if config["api_secret"] else "未设置")
        node = escape(str(config["node_id"]))
        target = escape(str(config["target"]))
        mode = config["mode"]
        os_preference = escape(str(config["os_preference"]))
        quantity = int(config["quantity"])
        plan_id = escape(str(config["plan_id"]))
        shop_code = escape(str(config["shop_code"]))
        terms = config["terms_confirmed"]
        broadcast = config["broadcast_confirmed"]
    with lock:
        status = dict(snapshot)
    status_html = f"""<section><h2>实时状态</h2><p>监控焦点：{escape(str(status.get('product')))}　状态：{escape(str(status.get('status')))}　库存数量：{escape(str(status.get('stock', '未知')))}　通知次数：{status.get('notifiedCount', 0)}</p><p>最后检测：{escape(str(status.get('lastCheck')))}</p><p>异常：{escape(str(status.get('error') or '无'))}</p><a href="/">刷新状态</a></section>"""
    new_task_html = f"""<section id="new-task"><h2>新建监控任务</h2><p><small>每个任务独立设置商品、数量、价格和预算；可从下方商品库存列表复制商品名称与套餐 ID。同一商品同时只允许一个运行中的任务。</small></p><form method="post" action="/task-create"><label>任务名称</label><input name="name" placeholder="例如：JPIIJ-Lite 补货" maxlength="60"><label>商品名称</label><input name="target" value="{target}" required maxlength="100"><label>套餐 ID</label><input name="plan_id" value="{plan_id}" required inputmode="numeric"><label>节点 ID（可留空，自动识别）</label><input name="node_id" value="" inputmode="numeric"><label>操作系统偏好</label><input name="os_preference" value="{os_preference}" maxlength="100" required><label>检测间隔（秒，1–3600；仅本任务）</label><input type="number" name="interval" min="1" max="3600" value="{interval}" required><label>购买数量（台）</label><input type="number" name="qty" min="1" max="10" value="1" required><label>最高单价（元）</label><input type="number" name="max_price" min="0.01" step="0.01" value="2499.00" required><label>本任务总金额上限（元）</label><input type="number" name="budget" min="0.01" step="0.01" value="2499.00" required><label><input type="checkbox" name="pay" value="1" style="width:auto"> 自动账户余额付款（真实扣款）</label><label><input type="checkbox" name="authorize" value="1" style="width:auto" required> 我已核对订单、同意服务协议并授权本任务自动下单及所选付款方式</label><button>创建并启动任务</button></form></section>"""
    settings_html = f"""<section><h2>监控设置</h2><p>{escape(message)}</p><p><small>环境变量检测：AKILE_API_CLIENT：{("已读取" if ENV_CREDENTIALS['api_client'] else '未读取')}；AKILE_API_SECRET：{("已读取" if ENV_CREDENTIALS['api_secret'] else '未读取')}。仅显示状态，不显示值。</small></p><form method="post" action="/save"><label>Api-Client（{client_status}，留空保留）</label><input type="password" name="api_client" autocomplete="new-password" {'disabled' if ENV_CREDENTIALS['api_client'] else ''}><label>Api-Secret（{secret_status}，留空保留）</label><input type="password" name="api_secret" autocomplete="new-password" {'disabled' if ENV_CREDENTIALS['api_secret'] else ''}><label>节点 ID</label><input name="node_id" value="{node}" placeholder="从商品列表识别"><label>套餐 ID（从列表选择）</label><input name="plan_id" value="{plan_id}"><label>活动代码 shop_code（可选）</label><input name="shop_code" value="{shop_code}"><label>目标商品名称（监控焦点）</label><input name="target" value="{target}" required><label>监控方式</label><select name="mode"><option value="api" {'selected' if mode == 'api' else ''}>官方 API</option><option value="web" {'selected' if mode == 'web' else ''}>原网页监控（仅 JPIIJ-Lite）</option></select><label>检测间隔（秒，1–3600；仅对全局监控焦点生效，各任务单独设置）</label><input type="number" name="interval" min="1" max="3600" value="{interval}" required><label><input style="width:auto" type="checkbox" name="enabled" value="1" {'checked' if enabled else ''}> 启用库存监控</label><label>操作系统偏好（实际镜像参数待验证）</label><input name="os_preference" value="{os_preference}" maxlength="100" required><label>计划购买数量（台）</label><input type="number" name="quantity" value="{quantity}" min="1" max="100" required><small>正式购买数量及预算在各任务卡片中设置。</small><label><input style="width:auto" type="checkbox" name="terms_confirmed" value="1" {'checked' if terms else ''}> 我已阅读并同意 AkileCloud 服务协议</label><label><input style="width:auto" type="checkbox" name="broadcast_confirmed" value="1" {'checked' if broadcast else ''}> 我已知悉广播 IP 及相关退款限制（适用时）</label><small>确认仅在本地保存，不代表官方已接受。</small><button>保存配置</button></form><form method="post" action="/test-api"><button>测试 API 凭证（查询订单列表）</button></form><form method="post" action="/catalog"><label>搜索商品名称</label><input name="search" placeholder="例如 JPIIJ-Lite"><label><input type="checkbox" name="available" value="1" style="width:auto" checked> 仅显示有库存商品</label><button>获取全部商品库存</button></form><details><summary>高级诊断</summary><form method="post" action="/catalog-diagnostic"><button>查看所选商品结构诊断</button></form><form method="post" action="/products"><button>获取当前节点商品列表（备用）</button></form></details><form method="post" action="/test-mail"><button>发送测试邮件</button></form><small>邮件使用 MiniPaaS 环境变量。</small></section>"""
    legacy_html = f"""<details><summary>旧版手动测试（仅诊断）</summary>{test_order_form()}</details>"""
    return (
        '<!doctype html><html lang="zh-CN"><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        '<script src="/live.js" defer></script><title>Akile 库存监控 · 多任务</title>'
        '<style>' + STYLE + '</style><main>'
        '<h1>Akile 库存监控中心</h1><span class="version">v1.5.0</span> <small>多任务卡片视图</small>'
        + status_html + auto_panel() + new_task_html + settings_html + rows + legacy_html
        + '</main></html>'
    )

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
    def html(self, message="", rows=""):
        body = page(message, rows).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'self'; connect-src 'self'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        if self.path == "/health":
            self.send_response(200)
            self.end_headers()
            return
        if not self.auth():
            return
        if self.path == "/live-status":
            body=json.dumps(live_state(),ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("Content-Type","application/json; charset=utf-8")
            self.send_header("Cache-Control","no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path == "/live.js":
            body=LIVE_JS.encode()
            self.send_response(200)
            self.send_header("Content-Type","application/javascript; charset=utf-8")
            self.send_header("Cache-Control","no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path in ("/", "/?mail=sent", "/?mail=dry", "/?mail=failed"):
            self.html({"/?mail=sent":"SMTP 已接受测试邮件，请查看邮箱","/?mail=dry":"DRY_RUN 已开启，未发送实际邮件","/?mail=failed":"测试邮件发送失败，请检查配置或日志"}.get(self.path,""))
        else:
            super().do_GET()
    def redirect_tasks(self):
        self.send_response(303)
        self.send_header("Location", "/#auto-task")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
    def redirect_mail(self, result):
        self.send_response(303)
        self.send_header("Location", "/?mail=" + result)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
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
                interval = int(form.get("interval", ["3"])[0])
                if not 1 <= interval <= 3600:
                    raise ValueError()
                quantity = int(form.get("quantity", ["1"])[0])
                os_preference = form.get("os_preference", ["Ubuntu 22.04 LTS"])[0].strip()
                if not 1 <= quantity <= 100 or not os_preference or len(os_preference) > 100:
                    raise ValueError("Invalid purchase preferences")
                with config_lock:
                    config.update(interval=interval, enabled="enabled" in form, quantity=quantity, os_preference=os_preference)
                    node = form.get("node_id", ["9"])[0].strip()
                    target = form.get("target", ["JPIIJ-Lite"])[0].strip()
                    mode = form.get("mode", ["api"])[0]
                    if (node and not node.isdecimal()) or not target or len(target)>100 or mode not in ("api","web"):
                        raise ValueError()
                    config.update(node_id=node, target=target, mode=mode, plan_id=form.get("plan_id",[""])[0].strip(), shop_code=form.get("shop_code",[""])[0].strip(), terms_confirmed="terms_confirmed" in form, broadcast_confirmed="broadcast_confirmed" in form)
                    for key in ("api_client", "api_secret"):
                        if not ENV_CREDENTIALS.get(key) and form.get(key, [""])[0].strip():
                            config[key] = form[key][0].strip()
                    persist_config()
                interval_wake.set()
                self.html("设置已保存")
            elif self.path == "/interval":
                interval=int(form.get("interval",["3"])[0])
                if not 1<=interval<=3600: raise RuntimeError("检测间隔须为1至3600秒")
                with config_lock:
                    config["interval"]=interval
                    persist_config()
                interval_wake.set()
                self.send_response(303)
                self.send_header("Location","/#auto-task")
                self.send_header("Cache-Control","no-store")
                self.end_headers()
            elif self.path == "/task-create":
                task_create(form)
                self.redirect_tasks()
            elif self.path == "/task-start":
                task_start(form)
                self.redirect_tasks()
            elif self.path == "/task-update":
                task_update(form)
                self.redirect_tasks()
            elif self.path == "/task-stop":
                task_stop(form.get("task_id", [""])[0])
                self.redirect_tasks()
            elif self.path == "/task-delete":
                task_delete(form.get("task_id", [""])[0], form)
                self.redirect_tasks()
            elif self.path == "/test-api":
                result = api_request("/api/order/GetOrderListByUserId", body={"page_num":1,"page_size":1}, credentials=True)
                if not isinstance(result,dict) or result.get("status_code") not in (0,200):
                    raise RuntimeError("无法确认凭证")
                self.html("订单列表 API 返回成功，未创建订单")
            elif self.path == "/catalog":
                items=all_products()
                query=form.get("search",[""])[0].strip().casefold()
                items=[p for p in items if (not query or query in p["plan_name"].casefold()) and ("available" not in form or p["stock"]>0)]
                self.html("找到 "+str(len(items))+" 个商品",catalog_html(items))
            elif self.path == "/select-product":
                pid=form.get("plan_id",[""])[0]
                target=form.get("target",[""])[0]
                matches=[p for p in all_products() if str(p["id"])==pid and p["plan_name"]==target]
                if len(matches)!=1:
                    raise RuntimeError("商品不存在或重复，请重新获取列表")
                item=matches[0]
                with config_lock:
                    config.update(target=item["plan_name"],plan_id=str(item["id"]),mode="api")
                    config["node_id"]=item["node_id"] or ""
                    persist_config()
                self.html("已选择监控 "+item["plan_name"]+"，未创建订单")
            elif self.path == "/catalog-diagnostic":
                with config_lock:
                    target=config["target"]
                    pid=config["plan_id"]
                items=[p for p in all_products() if p["plan_name"]==target and str(p["id"])==pid]
                self.html("商品结构诊断（不下单）","<pre>"+escape(json.dumps(items,ensure_ascii=False,indent=2))+"</pre>")
            elif self.path == "/products":
                with config_lock:
                    node = config["node_id"]
                items = products_for(node)
                self.html("商品查询成功", "<pre>"+escape(json.dumps(items,ensure_ascii=False,indent=2))+"</pre>")
            elif self.path == "/test-order":
                self.html("已找到可验证的订单参数，请确认", manual_order(form))
            elif self.path == "/reset-order-lock":
                self.html(reset_legacy_order_lock(form))
            elif self.path == "/submit-order":
                with auto_lock:
                    if any(t.get("active") for t in tasks_read()["tasks"]): raise RuntimeError("自动任务运行中，禁止手动下单")
                    self.html(submit_order(form))
            elif self.path == "/test-mail":
                if DRY:
                    self.redirect_mail("dry")
                    return
                from test_mail import send_test
                try:
                    send_test()
                except Exception as exc:
                    print("[TEST_MAIL ERROR]", type(exc).__name__, flush=True)
                    self.redirect_mail("failed")
                    return
                self.redirect_mail("sent")
            else:
                self.send_error(404)
        except Exception as exc:
            self.html("操作失败："+(str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__+(" HTTP "+str(exc.code) if hasattr(exc,"code") else "")))

if __name__ == "__main__":
    load()
    load_config()
    migrate_tasks()
    threading.Thread(target=worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Dashboard).serve_forever()
