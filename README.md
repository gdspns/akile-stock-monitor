# Akile JPIIJ-Lite 库存监控

只监控 JPIIJ-Lite，默认每60秒检查，售罄变有货时发送 SMTP 邮件。首次运行仅建立基线。页面异常保留旧状态并退避重试。

## MiniPaaS
选择 Dockerfile 构建，应用端口 8080，单实例，持久卷 /data。配置 MAIL_FROM、MAIL_PASSWORD（SMTP授权码）、MAIL_TO；可选 SMTP_HOST、SMTP_PORT、MONITOR_URL、CHECK_INTERVAL_SECONDS（最低60秒）。不要提交真实授权码。

## Docker
复制 .env.example 为 .env 并填写邮件配置，运行 docker compose up -d --build。访问 /status 查看库存与错误，/health 为进程探针。DRY_RUN=1 仅打印邮件预览，测试时使用独立状态卷，避免消费正式通知状态。

## 验证
容器内执行 python -m unittest test_monitor。当前商品定位为浏览器页面启发式识别，实际页面及真实补货尚未验证；首次部署请检查 /status 是否识别出 sold_out 或 in_stock，若 unknown 或 error 请检查日志。不要把页面异常当作补货。
