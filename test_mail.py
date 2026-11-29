from monitor import send_mail
from datetime import datetime, timezone, timedelta

def send_test():
    now = datetime.now(timezone(timedelta(hours=8))).isoformat(timespec="seconds")
    body = f"JPIIJ-Lite 库存监控邮件测试成功。\n测试时间：{now}\n此邮件不代表商品已补货。"
    send_mail("【Akile监控】测试邮件", body, "<p>JPIIJ-Lite 库存监控测试邮件，不代表补货。</p>")
    print("SMTP 已接受测试邮件")


if __name__ == "__main__":
    send_test()
