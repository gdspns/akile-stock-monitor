# Akile 库存监控（多任务版 v1.5.0）

支持同时创建多个相互独立的监控 / 自动购买任务，首页以卡片形式陈列。每个任务有自己的商品、套餐、数量、最高单价、总预算和付款方式；页面每 3 秒只读刷新一次状态，不会重复下单。

## 任务管理

- **新建**：在「新建监控任务」填写商品名称、套餐 ID（可从「获取全部商品库存」列表复制）、节点 ID（可留空自动识别）、系统偏好、数量、价格和预算，勾选授权后创建并启动。
- **卡片操作**：每张卡片可启动、停止、编辑、删除。编辑需先停止任务并重新勾选授权；已有订单的任务不能修改商品或套餐，避免对账混淆。
- **检测间隔**：每个任务单独设置 1–3600 秒，创建、启动和编辑时都可修改，卡片上会显示当前值与倒计时；「监控设置」里的检测间隔只作用于全局监控焦点，不再覆盖任务。
- **删除**：先停止；若任务已有订单，需要勾选「已核对订单」，删除前会把订单归档到 `/data/task_archive.json`。
- **并发约束**：同一商品（名称 + 套餐 ID）同时只允许一个运行中的任务；下单与付款串行执行，防止重复扣款。同一商品已有运行任务时，新任务创建/启动会被拒绝。
- **安全约束**：每个任务绑定创建时的 API 凭证与用户 ID；凭证或配置变化会暂停任务。价格超过最高单价或剩余预算会暂停；订单结果不明确时禁止再次下单或付款。
- **状态文件**：`/data/tasks.json`（任务列表）、`/data/task_archive.json`（删除归档）、`/data/restock_history.json`（补货记录）。旧版单任务文件 `auto_purchase.json` 会在首次启动时自动迁移为一张任务卡片，原文件保留不删除。

## MiniPaaS

选择 Dockerfile 构建，应用端口 8080，单实例，持久卷 /data。配置 MAIL_FROM、MAIL_PASSWORD（SMTP 授权码）、MAIL_TO、ADMIN_PASSWORD；可选 SMTP_HOST、SMTP_PORT、MONITOR_URL、CHECK_INTERVAL_SECONDS、AKILE_API_CLIENT、AKILE_API_SECRET、AKILE_USER_ID。不要提交真实授权码。

## Docker

复制 `.env.example` 为 `.env` 并填写配置，运行 `docker compose up -d --build`。访问 `/status` 查看进程状态与最近检测，`/health` 为进程探针，`/` 为管理页面（Basic Auth：admin / ADMIN_PASSWORD）。`DRY_RUN=1` 禁止真实下单与付款，测试时请使用独立状态卷。

## 验证

容器内执行 `python -m unittest test_monitor`，多任务流程可执行 `python test_multitask.py`（无需真实 API，使用本地临时目录与桩函数）。当前网页模式商品定位为启发式识别，实际页面及真实补货尚未验证；首次部署请检查 `/status` 是否识别出 `sold_out` 或 `in_stock`，若 `unknown` 或 `error` 请检查日志。不要把页面异常当作补货。
