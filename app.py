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
        if data.get("url") == URL and data.get("status") in ("sold_out", "in_stock"):
            snapshot.update(data)

def save(data):
    STATE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False))
    tmp.replace(STATE)

def worker():
    delay = INTERVAL
    while True:
        with config_lock:
            enabled = config["enabled"]
            interval = config["interval"]
        if not enabled:
            time.sleep(2)
            continue
        try:
            with config_lock:
                mode = config["mode"]
                target = config["target"]
                node = config["node_id"]
            current = api_stock() if mode == "api" else monitor.check(URL)
            if mode == "web":
                target, node = monitor.PRODUCT, "9"
            checked = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
            with lock:
                data = dict(snapshot)
            old = data["status"] if data.get("product") == target and data.get("node_id") == node and data.get("mode") == mode else "unknown"
            # Stock transitions are recorded only. Order-success emails will be enabled
            # when the verified order creation and confirmation flow is implemented.
            if old == "sold_out" and current == "in_stock":
                print("[RESTOCK]", target, "有货（不发送补货邮件）", flush=True)
            data.update(status=current, lastCheck=checked, error=None, url=URL, product=target, node_id=node, mode=mode)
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
        payload.update(version="v1.3.4", service="akile-stock-monitor", checkIntervalSeconds=INTERVAL, dryRun=DRY, ok=not bool(payload["error"]))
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
    headers = {"Accept":"application/json","User-Agent":"akile-stock-monitor/1.3.4"}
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
        if not force and catalog_cache and time.monotonic()-catalog_time<60:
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
                errors.append(path+"："+str(exc)[:220])
        raise RuntimeError("；".join(errors))

def products_for(node):
    try:
        return find_products(api_request("/api/storeApi/GetTemplates", {"nodeId":node}),node)
    except RuntimeError as exc:
        raise RuntimeError("GetTemplates (nodeId=" + str(node) + ")：" + str(exc)) from None

def api_stock():
    with config_lock:
        target=config["target"]
        plan_id=config["plan_id"]
    rows=all_products()
    items=[p for p in rows if p["plan_name"]==target and (not plan_id or str(p["id"])==plan_id)]
    if len(items)!=1 or items[0]["stock"]<0 or items[0].get("is_pre_sale") is True:
        raise RuntimeError("目标套餐不存在、重名、库存不明确或为预售，请从全部商品列表重新选择")
    with lock:
        snapshot["stock"]=items[0]["stock"]
    return "in_stock" if items[0]["stock"]>0 else "sold_out"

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

def manual_order(form):
    with config_lock:
        target=config["target"]
        pid=config["plan_id"]
        node=config["node_id"]
        os_name=config["os_preference"]
        ready=bool(config["api_client"] and config["api_secret"])
        terms=config["terms_confirmed"]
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
        try:
            lookup=api_request("/api/order/GetOrderListByUserId",body={"page_num":1,"page_size":20},credentials=True)
            found=[row for row in order_rows(lookup.get("data")) if row.get("order_no")==number] if isinstance(lookup,dict) and lookup.get("status_code") in (0,200) else []
        except Exception:
            found=[]
        if not found:
            return "创建订单接口返回订单号："+number+"；订单列表尚未确认，请到官网核对。未调用支付，未发送成功邮件。"
        text_body="商品："+preview["target"]+"\n订单号："+number+"\n数量：1 台\n订单已在官方订单列表查到。未调用支付接口，请到官网核对付款状态。"
        ORDER_MARKER.write_text(json.dumps({"status":"confirmed","product":preview["target"],"order_no":number},ensure_ascii=False))
        try:
            monitor.send_mail("【Akile下单成功】"+preview["target"],text_body,"<pre>"+escape(text_body)+"</pre>")
        except Exception:
            return "订单已确认："+number+"；邮件发送失败，请检查 SMTP 配置。未调用支付。"
        return "订单已确认："+number+"；成功邮件已发送至 SMTP。未调用支付，请到官网核对。"

def load_config():
    if CONFIG.exists():
        config.update(json.loads(CONFIG.read_text()))
    config.pop("api_key", None)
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
def page(message="", rows=""):
    with config_lock:
        interval = config["interval"]
        enabled = config["enabled"]
        client_status = "环境变量已配置" if ENV_CREDENTIALS["api_client"] else ("已保存" if config["api_client"] else "未设置")
        secret_status = "环境变量已配置" if ENV_CREDENTIALS["api_secret"] else ("已保存" if config["api_secret"] else "未设置")
        node = escape(str(config["node_id"]))
        target = escape(config["target"])
        mode = config["mode"]
        os_preference = escape(str(config["os_preference"]))
        quantity = int(config["quantity"])
        plan_id = escape(str(config["plan_id"]))
        shop_code = escape(str(config["shop_code"]))
        terms = config["terms_confirmed"]
        broadcast = config["broadcast_confirmed"]
    with lock:
        status = dict(snapshot)
    return f"""<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Akile 库存监控</title><style>body{{font:16px system-ui;background:#0d1117;color:#e6edf3;color-scheme:dark;margin:0}}main{{max-width:780px;margin:auto;padding:24px}}section{{background:#161b22;border:1px solid #30363d;border-radius:12px;padding:24px;margin:16px 0}}label{{display:block;margin:16px 0 6px}}input,select,button{{box-sizing:border-box;padding:12px;border:1px solid #3d4654;background:#0d1117;color:#e6edf3;border-radius:7px;font:inherit}}input,select{{width:100%}}button{{background:#225cc7;color:white;margin-top:16px;cursor:pointer}}small{{color:#a2afc0}}a{{color:#79b8ff}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;background:#0d1117;border:1px solid #30363d;padding:16px;border-radius:8px}}.version{{display:inline-block;border:1px solid #395574;border-radius:6px;padding:5px 10px;color:#a8ceff;font-weight:700}}table{{width:100%;border-collapse:collapse}}th,td{{padding:10px;text-align:left;border-bottom:1px solid #30363d}}td button{{margin:0;white-space:nowrap}}.catalog{{overflow-x:auto;margin-top:20px}}</style><main><h1>Akile 库存监控中心</h1><span class="version">v1.3.4</span> <small>官方 API 查询 · 不自动付款</small><section><h2>实时状态</h2><p>商品：{escape(str(status.get('product')))}　库存：{escape(str(status.get('status')))}　数量：{escape(str(status.get('stock', '未知')))}　通知次数：{status.get('notifiedCount',0)}</p><p>最后检测：{escape(str(status.get('lastCheck')))}</p><p>异常：{escape(str(status.get('error') or '无'))}</p><a href="/">刷新状态</a></section><section><h2>监控设置</h2><p>{escape(message)}</p><p><small>环境变量检测：AKILE_API_CLIENT：{("已读取" if ENV_CREDENTIALS["api_client"] else "未读取")}；AKILE_API_SECRET：{("已读取" if ENV_CREDENTIALS["api_secret"] else "未读取")}。仅显示状态，不显示值。</small></p><form method="post" action="/save"><label>Api-Client（{client_status}，留空保留）</label><input type="password" name="api_client" autocomplete="new-password" {'disabled' if ENV_CREDENTIALS["api_client"] else ''}><label>Api-Secret（{secret_status}，留空保留）</label><input type="password" name="api_secret" autocomplete="new-password" {'disabled' if ENV_CREDENTIALS["api_secret"] else ''}><label>节点 ID</label><input name="node_id" value="{node}" placeholder="从商品列表识别"><label>套餐 ID（从列表选择）</label><input name="plan_id" value="{plan_id}"><label>活动代码 shop_code（可选）</label><input name="shop_code" value="{shop_code}"><label>目标商品名称</label><input name="target" value="{target}" required><label>监控方式</label><select name="mode"><option value="api" {'selected' if mode=='api' else ''}>官方 API</option><option value="web" {'selected' if mode=='web' else ''}>原网页监控（仅 JPIIJ-Lite）</option></select><label>检测间隔（秒，最少60）</label><input type="number" name="interval" min="60" max="3600" value="{interval}" required><label><input style="width:auto" type="checkbox" name="enabled" value="1" {'checked' if enabled else ''}> 启用库存监控</label><label>操作系统偏好（实际镜像参数待验证）</label><input name="os_preference" value="{os_preference}" maxlength="100" required><label>计划购买数量（台）</label><input type="number" name="quantity" value="{quantity}" min="1" max="100" required><small>仅保存购买计划；实际下单须遵守平台限购，当前不会创建订单。</small><label><input style="width:auto" type="checkbox" name="terms_confirmed" value="1" {'checked' if terms else ''}> 我已阅读并同意 AkileCloud 服务协议</label><label><input style="width:auto" type="checkbox" name="broadcast_confirmed" value="1" {'checked' if broadcast else ''}> 我已知悉广播 IP 及相关退款限制（适用时）</label><small>确认仅在本地保存，不代表官方已接受。</small><p>自动下单：未启用，等待官方接口参数验证。普通补货不发邮件；正式订单成功通知待接入。</p><p>自动付款：关闭。</p><button>保存配置</button></form><form method="post" action="/test-api"><button>测试 API 凭证（查询订单列表）</button></form><form method="post" action="/catalog"><label>搜索商品名称</label><input name="search" placeholder="例如 JPIIJ-Lite"><label><input type="checkbox" name="available" value="1" style="width:auto" checked> 仅显示有库存商品</label><button>获取全部商品库存</button></form><form method="post" action="/catalog-diagnostic"><button>查看所选商品结构诊断</button></form><form method="post" action="/products"><button>获取当前节点商品列表（备用）</button></form>{rows}<form method="post" action="/test-mail"><button>发送测试邮件</button></form><small>邮件使用 MiniPaaS 环境变量。</small></section>{test_order_form()}</main></html>"""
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
        if self.path in ("/", "/?mail=sent", "/?mail=dry", "/?mail=failed"):
            self.html({"/?mail=sent":"SMTP 已接受测试邮件，请查看邮箱","/?mail=dry":"DRY_RUN 已开启，未发送实际邮件","/?mail=failed":"测试邮件发送失败，请检查配置或日志"}.get(self.path,""))
        else:
            super().do_GET()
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
                interval = int(form.get("interval", ["60"])[0])
                if not 60 <= interval <= 3600:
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
                self.html("设置已保存")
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
    threading.Thread(target=worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Dashboard).serve_forever()
