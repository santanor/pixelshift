"""Run against an installed Hermes Python and the matching stock source checkout."""
import contextlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace

PACKAGE = Path(__file__).resolve().parents[1] / "plugins/factory-visualiser"
BOARD, OTHER = "factory-check", "other-check"
ORIGIN = "https://factory-check.test"
URL = "/api/plugins/factory-visualiser/snapshot"
IDLE = {"version": 1, "state": "idle", "workers": []}
LIVE = {"version": 1, "state": "live", "workers": [{"kind": "kanban-parent", "slot": 0}]}
GUARD = """
import sys

def local_only(event, args):
    if event == "socket.getaddrinfo" and args[0] not in ("127.0.0.1", "::1", "localhost", None):
        raise PermissionError("fixture DNS is loopback-only")
    if event in ("socket.bind", "socket.connect") and isinstance(args[1], tuple):
        if args[1][0] not in ("127.0.0.1", "::1", "localhost"):
            raise PermissionError("fixture TCP is loopback-only")

sys.addaudithook(local_only)
"""


def wait_for(check, description, seconds=35):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        result = check()
        if result:
            return result
        time.sleep(0.15)
    raise AssertionError(description)


def run(root, checkout):
    home = root / "h"
    dirs = {key: root / name for key, name in {
        "HOME": "os", "HERMES_MANAGED_DIR": "managed", "HERMES_INSTALL_STATE_DIR": "install",
        "HERMES_RUNTIME_DIR": "runtime", "HERMES_GATEWAY_LOCK_DIR": "locks", "TMPDIR": "tmp",
        "XDG_CONFIG_HOME": "config", "XDG_DATA_HOME": "data", "XDG_STATE_HOME": "state",
        "XDG_CACHE_HOME": "cache", "XDG_RUNTIME_DIR": "xdg-runtime", "HERMES_WEBAPP_DIST": "dist",
    }.items()}
    for directory in [home, *dirs.values(), root / "work"]:
        directory.mkdir(mode=0o700)
    if len(os.fsencode(home / "gateway.sock")) > 100:
        raise RuntimeError("Use a private scratch root short enough for the native control socket")
    os.chdir(root)
    os.environ.clear()
    os.environ.update({key: str(path) for key, path in dirs.items()})
    os.environ.update(USERPROFILE=str(dirs["HOME"]), HERMES_REAL_HOME=str(dirs["HOME"]),
                      HERMES_HOME=str(home), HERMES_KANBAN_HOME=str(home),
                      HERMES_GATEWAY_NO_SUPERVISE="1", HERMES_DISABLE_LAZY_INSTALLS="1",
                      HERMES_FACTORY_VISUALISER_BOARD=BOARD, PYTHONDONTWRITEBYTECODE="1",
                      PYTHONPATH=os.pathsep.join(map(str, (root, checkout))), PATH="/usr/bin:/bin")
    (root / "sitecustomize.py").write_text(GUARD)
    sys.path.insert(0, str(root))
    sys.path.insert(0, str(checkout))
    __import__("sitecustomize")
    sys.dont_write_bytecode = True

    from gateway.control_socket import query_gateway_control, resolve_server_socket_path
    from gateway.status import _get_lock_dir, _get_pid_path
    from hermes_constants import get_default_hermes_root, get_hermes_home
    from hermes_cli import kanban_db as kb
    from hermes_cli.kanban_db_connect import connect
    from hermes_cli.dashboard_auth import register_provider
    from plugins.dashboard_auth.basic import BasicAuthProvider, hash_password
    from tests.fakes.fake_llm_provider import Error, FakeLLMServer, MODEL_ID, Text, ToolCall
    from starlette.testclient import TestClient

    assert get_default_hermes_root() == get_hermes_home() == kb.kanban_home() == home
    assert _get_lock_dir() == dirs["HERMES_GATEWAY_LOCK_DIR"] and _get_pid_path() == home / "gateway.pid"
    assert resolve_server_socket_path(home) == (home / "gateway.sock", None)
    assert Path.home() == dirs["HOME"]
    (dirs["HERMES_WEBAPP_DIST"] / "index.html").write_text("<!doctype html><title>Fixture</title>")
    shutil.copytree(PACKAGE, home / "plugins" / PACKAGE.name)
    (home / "models_dev_cache.json").write_text(json.dumps({"offline-check": {"models": {}}}))
    barriers = {board: (threading.Event(), threading.Event()) for board in (OTHER, BOARD)}
    titles = {board: f"Inert local acceptance check {secrets.token_hex(8)}" for board in barriers}
    provider_cards: dict[str, str] = {}

    def reply(request):
        messages = request["body"].get("messages", [])
        if any(message.get("role") == "tool" for message in messages):
            return Text("Done")
        for board, (entered, release) in barriers.items():
            header = rf"^# Kanban task (t_[0-9a-f]{{8}}): {re.escape(titles[board])}$"
            for message in messages:
                content = message.get("content")
                if message.get("role") == "user" and isinstance(content, str):
                    match = re.search(header, content, re.MULTILINE)
                    if match:
                        break
            else:
                continue
            if entered.is_set():
                return Error(500, "Repeated fixture opening request")
            provider_cards[board] = match[1]
            entered.set()
            if not release.wait(50):
                return Error(500, "Fixture barrier expired")
            return ToolCall("kanban_complete", {"summary": "Inert fixture finished"})
        return Error(500, "No matching fixture worker in opening request")

    def card(board, *, assignee: str | None = "default") -> str:
        with contextlib.closing(connect(board=board)) as conn:
            return kb.create_task(conn, title=titles[board] if assignee else "Inert queued fixture", assignee=assignee,
                                  workspace_kind="dir", workspace_path=str(root / "work"),
                                  completion_contract="local-only", max_runtime_seconds=75, max_retries=1)

    def status(board, task):
        with contextlib.closing(connect(board=board)) as conn:
            row = kb.get_task(conn, task)
            assert row is not None, "Missing disposable task"
            return row.status

    with FakeLLMServer(reply, aux=lambda _: Error(400, "No auxiliary calls")) as model:
        config = {"gateway": {"multiplex_profiles": False},
                  "model": {"provider": "custom", "default": MODEL_ID, "base_url": model.base_url,
                            "context_length": 128000},
                  "plugins": {"enabled": [PACKAGE.name], "isolation": "in_process"},
                  "agent": {"max_turns": 4, "api_max_retries": 1, "environment_probe": False},
                  "kanban": {"dispatch_in_gateway": True, "dispatch_interval_seconds": 1,
                             "max_spawn": 1, "max_in_progress": 1, "auto_decompose": False},
                  "telemetry": {"shared_metrics": {"enabled": False, "send": False}},
                  "memory": {"memory_enabled": False, "user_profile_enabled": False},
                  "auxiliary": {"title_generation": {"enabled": False}},
                  "updates": {"check": False}}
        config_path = home / "config.yaml"
        config_path.write_text(json.dumps(config))
        kb.create_board(BOARD)
        kb.create_board(OTHER)
        queued = card(BOARD, assignee=None)
        with (root / "owner.log").open("w+") as log:
            owner = subprocess.Popen([sys.executable, "-m", "gateway.run"], stdout=log,
                                     stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
            try:
                def ready():
                    desc = query_gateway_control(home, "identify") or {}
                    return desc if desc.get("state") == "ready" and desc.get("pid") == owner.pid else None

                wait_for(ready, "Stock Hermes owner did not become ready")
                config["webapp"] = {"enabled": True, "host": "127.0.0.1", "port": 9120, "public_url": ORIGIN}
                config_path.write_text(json.dumps(config))
                user, password = "fixture-operator", secrets.token_urlsafe(24)
                register_provider(BasicAuthProvider(username=user, password_hash=hash_password(password),
                                                    secret=secrets.token_bytes(32)))
                from hermes_cli import web_server
                from gateway.run_api import GatewayDashboardMount
                from gateway.webapp_listener import listener_plan
                host, port, mount, reason = listener_plan(home)
                assert mount and reason is None, reason
                GatewayDashboardMount(None, SimpleNamespace(bound_host=host, bound_port=port, webapp=mount))._bind_state(web_server)
                assert web_server.app.state.auth_required and web_server.app.state.ui_surface == "webapp"
                assert Path(web_server.__file__).resolve().is_relative_to(checkout)
                with contextlib.closing(TestClient(web_server.app, base_url=ORIGIN, follow_redirects=False)) as browser:
                    r = browser.get(URL)
                    assert r.status_code == 401 and "workers" not in r.text, r.status_code
                    r = browser.post("/auth/password-login", headers={"Origin": ORIGIN},
                                     json={"provider": "basic", "username": user, "password": password, "next": "/"})
                    assert r.status_code == 200 and browser.get("/api/auth/me").json()["user_id"] == user

                    def snapshot():
                        r = browser.get(URL)
                        assert r.status_code == 200, f"Signed-in mounted snapshot returned {r.status_code}"
                        assert r.headers["cache-control"] == "private, no-store"
                        return r.json()

                    def kanban_get(path, board):
                        r = browser.get("/api/plugins/kanban" + path, params={"board": board})
                        assert r.status_code == 200, (path, board, r.status_code)
                        return r.json()

                    def held_worker(board, task_id):
                        entered, _ = barriers[board]
                        assert entered.wait(35), f"{board}/{task_id} never reached the loopback provider"
                        assert provider_cards[board] == task_id, (board, task_id, provider_cards[board])
                        first = last = None

                        def published_and_bound():
                            nonlocal first, last
                            details = kanban_get(f"/tasks/{task_id}", board)
                            task = details["task"]
                            run_id, lock = task["current_run_id"], task["claim_lock"]
                            run, = details["runs"]  # A retry cannot satisfy the opening barrier.
                            events = [e for e in details["events"] if (e["task_id"], e["run_id"]) == (task_id, run_id)]
                            bindings = [e["payload"] for e in events if e["kind"] == "worker_bound"]
                            managed_pid = bindings[0]["pid"] if len(bindings) == 1 else None
                            dispatcher_pid = run["worker_pid"]
                            active = kanban_get("/workers/active", board)["workers"]
                            published = any((row["task_id"], row["run_id"], row["claim_lock"], row["worker_pid"])
                                            == (task_id, run_id, lock, dispatcher_pid) for row in active)
                            last = (board, task_id, run_id, task["status"], run["status"], published,
                                    dispatcher_pid, managed_pid)
                            if first is None:
                                first = last
                            assert (run["task_id"], run["id"]) == (task_id, run_id), last
                            assert task["status"] == run["status"] == "running" and run["ended_at"] is None, last
                            assert not any(e["kind"] == "worker_result" for e in events), last
                            return (published and isinstance(lock, str) and bool(lock) and run["claim_lock"] == lock
                                    and type(dispatcher_pid) is int and dispatcher_pid > 0
                                    and type(managed_pid) is int and managed_pid > 0
                                    and bindings[0]["claim_lock"] == lock)

                        try:
                            wait_for(published_and_bound, "Exact held execution did not publish and bind", seconds=8)
                        finally:
                            print("Fixture readiness (board/card/run/task/run/published/dispatcher/managed): "
                                  f"first={first}, last={last}", flush=True)
                        return last

                    assert status(BOARD, queued) == "ready" and snapshot() == IDLE
                    print("PASS: stock sign-in unlocked the mounted route; queued card absent", flush=True)
                    foreign = card(OTHER)
                    foreign_ready = held_worker(OTHER, foreign)
                    assert snapshot() == IDLE, foreign_ready
                    barriers[OTHER][1].set()
                    wait_for(lambda: status(OTHER, foreign) == "done", "Unselected worker did not finish")
                    print("PASS: executing unselected-board worker absent", flush=True)
                    selected = card(BOARD)
                    selected_ready = held_worker(BOARD, selected)
                    active = snapshot()
                    assert status(BOARD, selected) == "running" and active == LIVE, (active, selected_ready)
                    print("PASS: exactly one managed parent at slot 0 during selected-board provider barrier", flush=True)
                    barriers[BOARD][1].set()
                    wait_for(lambda: status(BOARD, selected) == "done", "Selected worker did not finish")
                    assert snapshot() == IDLE and status(BOARD, queued) == "ready"
                    assert browser.post("/auth/logout", headers={"Origin": ORIGIN}).status_code == 302
                    r = browser.get(URL)
                    assert r.status_code == 401 and "workers" not in r.text
                    print("PASS: selected worker cleared; stock logout denied snapshot", flush=True)
            except BaseException:
                log.seek(0)
                for line in log.readlines()[-24:]:
                    print(line.rstrip(), file=sys.stderr)
                raise
            finally:
                for _, release in barriers.values():
                    release.set()
                if owner.poll() is None:
                    owner.terminate()
                try:
                    owner.wait(10)
                except subprocess.TimeoutExpired:
                    os.killpg(owner.pid, signal.SIGKILL)
                    owner.wait(5)


if __name__ == "__main__":
    checkout = Path(sys.argv[1]).resolve(strict=True)
    base = Path(sys.argv[2]).resolve(strict=True)
    assert (checkout / "gateway/run.py").is_file()
    with tempfile.TemporaryDirectory(prefix="px-", dir=base) as temp:
        run(Path(temp), checkout)
