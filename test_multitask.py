import os
import sys
import tempfile
from pathlib import Path

tmp = tempfile.mkdtemp(prefix="akile-smoke-")
os.environ["STATE_FILE"] = str(Path(tmp) / "state.json")
os.environ["AKILE_API_CLIENT"] = "test-client"
os.environ["AKILE_API_SECRET"] = "test-secret"
os.environ["AKILE_USER_ID"] = "12345"

sys.path.insert(0, str(Path(__file__).parent))
# Playwright is only needed for the legacy web-mode monitor; stub it for local tests.
import types
pw = types.ModuleType("playwright")
sync_api = types.ModuleType("playwright.sync_api")
sync_api.sync_playwright = lambda: None
pw.sync_api = sync_api
sys.modules["playwright"] = pw
sys.modules["playwright.sync_api"] = sync_api
import app

app.stock_rows = lambda target, plan_id, rows=None: {
    "id": str(plan_id), "plan_name": target, "stock": 0, "node_id": "9", "is_pre_sale": False
}

form_a = {
    "name": ["任务 A"], "target": ["JPIIJ-Lite"], "plan_id": ["826"], "node_id": [""],
    "os_preference": ["Ubuntu 22.04 LTS"], "interval": ["10"], "qty": ["2"], "max_price": ["99.50"],
    "budget": ["500.00"], "authorize": ["1"],
}
form_b = {
    "name": ["任务 B"], "target": ["JPIIJ-Pro"], "plan_id": ["822"], "node_id": ["10"],
    "os_preference": ["Ubuntu 22.04 LTS"], "interval": ["30"], "qty": ["1"], "max_price": ["199.00"],
    "budget": ["300.00"], "pay": ["1"], "authorize": ["1"],
}
print("create A:", app.task_create(form_a))
print("create B:", app.task_create(form_b))
state = app.live_state()
assert len(state["tasks"]) == 2, state
assert [t["name"] for t in state["tasks"]] == ["任务 A", "任务 B"]
assert state["tasks"][0]["cap"] == 9950 and state["tasks"][0]["budget"] == 50000
assert state["tasks"][0]["interval"] == 10 and state["tasks"][1]["interval"] == 30
assert state["tasks"][1]["pay"] is True
html = app.page()
assert html.count('class="task-card"') == 2
assert 'id="task-' in html
assert 'action="/task-create"' in html
assert 'action="/task-update"' in html
assert '编辑 / 修改任务' in html
assert '启动任务 / 修改参数' in html
assert 'action="/task-delete"' in html
assert '全局补货历史' not in html
assert 'restock-history' not in html
assert '最近检测日志' not in html
assert 'live-logs' not in html
assert '<h2>实时状态</h2>' not in html
assert '<script src="/live.js"' in html
assert 'id="logs-' in html
assert 'name="interval"' in html
assert 'id="interval-' in html
print("page cards:", html.count('class="task-card"'))

# Duplicate active task for same product must be rejected.
try:
    app.task_create(dict(form_a))
    raise AssertionError("duplicate task should fail")
except RuntimeError as exc:
    print("duplicate rejected:", exc)

tid_a = state["tasks"][0]["id"]
print("stop A:", app.task_stop(tid_a))
assert app.live_state()["tasks"][0]["active"] is False
update_form = {
    "task_id": [tid_a], "name": ["改名任务"], "target": ["JPIIJ-Lite"], "plan_id": ["826"],
    "node_id": ["9"], "os_preference": ["Ubuntu 22.04 LTS"], "interval": ["7"], "qty": ["3"],
    "max_price": ["88.80"], "budget": ["500.00"], "pay": ["1"], "authorize": ["1"],
}
print("update A:", app.task_update(update_form))
updated = app.live_state()["tasks"][0]
assert updated["name"] == "改名任务" and updated["quantity"] == 3 and updated["cap"] == 8880 and updated["pay"] is True and updated["interval"] == 7
print("start A:", app.task_start({**form_a, "task_id": [tid_a]}))
assert app.live_state()["tasks"][0]["active"] is True
app.task_stop(state["tasks"][1]["id"])
print("delete B:", app.task_delete(state["tasks"][1]["id"]))
assert len(app.live_state()["tasks"]) == 1

# Deleting a task with orders requires explicit confirmation and archives the journal.
app.tasks_write({"tasks": [{"id": "t_archive", "name": "归档测试", "target": "JPIIJ-Lite", "plan_id": "826", "orders": [{"state": "paid", "amount": 1000, "number": "ABC"}]}]})
try:
    app.task_delete("t_archive")
    raise AssertionError("delete with orders should require confirmation")
except RuntimeError as exc:
    print("delete guard:", exc)
print("delete archived:", app.task_delete("t_archive", {"archive": ["1"]}))
assert app.ARCHIVE_FILE.exists()
assert "ABC" in app.ARCHIVE_FILE.read_text(encoding="utf-8")

# Migration from the legacy single-task journal.
legacy = Path(os.environ["STATE_FILE"]).parent / "auto_purchase.json"
legacy.write_text('{"active":true,"orders":[],"quantity":3,"cap":1000,"budget":3000,"pay":true,"target":"JPIIJ-Lite","plan_id":"826","message":"旧任务"}', encoding="utf-8")
app.TASKS_FILE.unlink()
app.migrate_tasks()
migrated = app.live_state()["tasks"]
assert len(migrated) == 1 and migrated[0]["quantity"] == 3 and migrated[0]["active"] is True
assert legacy.exists(), "legacy journal must be preserved"
print("migrated:", migrated[0]["name"], migrated[0]["quantity"])

print("SMOKE OK")
