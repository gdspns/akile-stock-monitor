import os, re, smtplib, ssl
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formataddr
from playwright.sync_api import sync_playwright

DEFAULT_URL = "https://akile.ai/zh-cn/shop/server?areaId=5&nodeId=9&type=traffic"
PRODUCT = "JPIIJ-Lite"

def classify(text, controls):
    if re.search(r"售罄|已售完|缺货|sold\s*out|out of stock", text, re.I):
        return "sold_out"
    if re.search(r"库存\s*[:：]?\s*0(?!\d)", text):
        return "sold_out"
    if any(not disabled and re.search(r"立即购买|立即订购|购买|订购|Buy now|Order now", label, re.I) for label, disabled in controls):
        return "in_stock"
    raise RuntimeError("商品库存状态不明确")

def check(url):
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            page = browser.new_page(locale="zh-CN")
            response = page.goto(url, wait_until="domcontentloaded", timeout=45000)
            if not response or not response.ok:
                raise RuntimeError("商品页面 HTTP 请求失败")
            target = page.get_by_text(PRODUCT, exact=True)
            target.first.wait_for(state="visible", timeout=30000)
            if target.count() != 1:
                raise RuntimeError("目标商品名称不唯一")
            # Find closest ancestor containing a purchase control or stock indicator.
            data = target.evaluate("""el => {
              for (let n = el.parentElement, i = 0; n && i < 7; n = n.parentElement, i++) {
                const text = n.innerText || '';
                const controls = Array.from(n.querySelectorAll('button,a,[role=button]')).filter(b => b.getClientRects().length).map(b => [(b.innerText || '').trim(), !!(b.disabled || b.getAttribute('aria-disabled') === 'true' || b.matches(':disabled'))]);
                if (text.length > 1800 || /JPIIJ-(?!Lite\\b)[A-Za-z0-9]+/.test(text)) break;
                if (/售罄|已售完|缺货|sold\\s*out|out of stock|库存\\s*[:：]?\\s*0(?!\\d)/i.test(text) || controls.some(c => /购买|订购|Buy now|Order now/i.test(c[0]))) return {text, controls};
              }
              return null;
            }""")
            if not data:
                raise RuntimeError("无法定位目标商品库存区域")
            return classify(data["text"], data["controls"])
        finally:
            browser.close()

def smtp_settings(sender):
    """返回 (host, port, use_ssl)。use_ssl=True 用 465 隐式 SSL，False 用 587 STARTTLS。"""
    host = os.environ.get("SMTP_HOST", "").strip()
    port_raw = os.environ.get("SMTP_PORT", "").strip()
    if host:
        port = int(port_raw or 465)
        return host, port, port != 587

    domain = sender.split("@")[-1].lower() if "@" in sender else ""
    table = {
        "qq.com": ("smtp.qq.com", 465, True),
        "foxmail.com": ("smtp.qq.com", 465, True),
        "163.com": ("smtp.163.com", 465, True),
        "126.com": ("smtp.126.com", 465, True),
        "yeah.net": ("smtp.yeah.net", 465, True),
        "gmail.com": ("smtp.gmail.com", 465, True),
        "outlook.com": ("smtp.office365.com", 587, False),
        "hotmail.com": ("smtp.office365.com", 587, False),
        "live.com": ("smtp.office365.com", 587, False),
    }
    if domain not in table:
        raise RuntimeError(
            "无法自动推断 %s 的 SMTP 服务器，请设置 Secrets：SMTP_HOST 与 SMTP_PORT" % (domain or sender)
        )
    return table[domain]



def send_mail(subject, text, html_body):
    sender = os.environ.get("MAIL_FROM", "").strip()
    password = os.environ.get("MAIL_PASSWORD", "").strip()
    recipients = [x.strip() for x in (os.environ.get("MAIL_TO", "").strip() or sender).split(",") if x.strip()]
    if not sender or not password or not recipients:
        raise RuntimeError("邮件配置不完整：需要 MAIL_FROM 与 MAIL_PASSWORD（MAIL_TO 可省略）")

    host, port, use_ssl = smtp_settings(sender)
    msg = MIMEMultipart("alternative")
    msg["Subject"] = Header(subject, "utf-8")
    msg["From"] = formataddr(("Akile补货监控", sender))
    msg["To"] = ", ".join(recipients)
    msg.attach(MIMEText(text, "plain", "utf-8"))
    msg.attach(MIMEText(html_body, "html", "utf-8"))

    context = ssl.create_default_context()
    if use_ssl:
        with smtplib.SMTP_SSL(host, port, context=context, timeout=25) as srv:
            srv.login(sender, password)
            srv.sendmail(sender, recipients, msg.as_string())
    else:
        with smtplib.SMTP(host, port, timeout=25) as srv:
            srv.starttls(context=context)
            srv.login(sender, password)
            srv.sendmail(sender, recipients, msg.as_string())
    return recipients



