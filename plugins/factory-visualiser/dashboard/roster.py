"""Private evidence in; only placement and lifecycle state out."""

import json
import re
from collections.abc import Awaitable, Callable
from typing import Any

BoardRead = Callable[..., Awaitable[dict[str, Any]]]
OwnerRead = Callable[[str, str], Awaitable[str]]


def _rows(data: dict, key: str) -> list[dict]:
    rows = data[key]
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("Invalid observation")
    return rows


def _single(rows: list[dict]) -> dict:
    if len(rows) != 1:
        raise ValueError("Missing or ambiguous observation")
    return rows[0]


def _binding(board: str, task_id: str, run_id: int, lock: str,
             worker_pid: int, details: dict) -> tuple[str, str]:
    task = details["task"]
    if (task["id"], task["status"], task["current_run_id"], task["claim_lock"]) != (
        task_id, "running", run_id, lock,
    ) or type(task["current_run_id"]) is not int:
        raise ValueError("Claim changed")
    run = _single([row for row in _rows(details, "runs") if row["id"] == run_id])
    if (run["task_id"], run["status"], run["ended_at"], run["claim_lock"]) != (
        task_id, "running", None, lock,
    ) or type(run["id"]) is not int:
        raise ValueError("Run changed")
    # Stock worker_bound records the managed PID, not this dispatcher PID.
    if type(run["worker_pid"]) is not int or run["worker_pid"] != worker_pid:
        raise ValueError("Dispatcher PID changed")
    events = [row for row in _rows(details, "events")
              if row["task_id"] == task_id and type(row["run_id"]) is int and row["run_id"] == run_id]
    if any(row["kind"] == "worker_result" for row in events):
        raise ValueError("Managed worker already finished")
    admitted = _single([row for row in events if row["kind"] == "owner_admitted"])["payload"]
    bound = _single([row for row in events if row["kind"] == "worker_bound"])["payload"]
    if bound["claim_lock"] != lock or type(bound["pid"]) is not int or bound["pid"] <= 0:
        raise ValueError("Managed worker not bound")
    sid = admitted["session_id"]
    request = "kanban:" + json.dumps([board, task_id, run_id], separators=(",", ":"))
    if admitted["request_id"] != request or not re.fullmatch(r"local-[0-9a-f]{16,64}", sid):
        raise ValueError("Owner did not admit this attempt")
    return sid, request


def unavailable() -> dict:
    return {"version": 1, "state": "indeterminate", "workers": []}


async def snapshot(board: str, read_board: BoardRead, read_owner: OwnerRead) -> dict:
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", board):
        return unavailable()
    try:
        active = await read_board("/workers/active", board=board)
        rows = _rows(active, "workers")
        # Slice 01 makes no claim about selecting among concurrent candidates.
        if type(active["count"]) is not int or active["count"] != len(rows) or len(rows) > 1:
            return unavailable()
        if not rows:
            # The dispatcher may not have published a worker row for an open claim.
            # The first board response may join a read that predates /workers/active.
            # Stock coalesces only in-flight reads, so confirm after it completes.
            for _ in range(2):
                board_view = await read_board("/board", board=board)
                running = _single([lane for lane in _rows(board_view, "columns")
                                   if lane["name"] == "running"])
                if _rows(running, "tasks"):
                    return unavailable()
            return {"version": 1, "state": "idle", "workers": []}
        claim = rows[0]
        task_id, run_id, lock = claim["task_id"], claim["run_id"], claim["claim_lock"]
        if not re.fullmatch(r"t_[0-9a-f]{8}", task_id) or type(run_id) is not int or run_id < 1:
            return unavailable()
        if not isinstance(lock, str) or not lock:
            return unavailable()
        worker_pid = claim["worker_pid"]
        if type(worker_pid) is not int or worker_pid <= 0:
            return unavailable()
        path = f"/tasks/{task_id}"
        sid, request = _binding(board, task_id, run_id, lock, worker_pid, await read_board(path, board=board))
        status = await read_owner(sid, request)
        if status not in {"started", "terminal", "queued"}:
            return unavailable()
        if (sid, request) != _binding(board, task_id, run_id, lock, worker_pid, await read_board(path, board=board)):
            return unavailable()
        # A stable task does not imply a stable roster: another worker may have
        # appeared during the owner read. Ignore volatile heartbeat fields.
        latest = await read_board("/workers/active", board=board)
        row = _single(_rows(latest, "workers"))
        if (type(latest["count"]) is not int or latest["count"] != 1
                or type(row["run_id"]) is not int
                or type(row["worker_pid"]) is not int
                or (row["task_id"], row["run_id"], row["claim_lock"], row["worker_pid"])
                != (task_id, run_id, lock, worker_pid)):
            return unavailable()
        if status in {"terminal", "queued"}:
            return {"version": 1, "state": "idle", "workers": []}
        return {"version": 1, "state": "live", "workers": [{"kind": "kanban-parent", "slot": 0}]}
    except (AttributeError, KeyError, TypeError, ValueError):
        return unavailable()



async def owner_status(rpc: Callable[..., Awaitable[dict]], profile: str, epoch: int,
                       sid: str, request_id: str) -> str:
    """Find the exact pending admission via replay, then re-read its live receipt."""
    probe = await rpc("session.events.since", session_id=sid)
    replay_epoch = probe["replay_epoch"]
    if not isinstance(replay_epoch, str) or not replay_epoch:
        return "unknown"
    replay = await rpc("session.events.since", session_id=sid, replay_epoch=replay_epoch)
    if replay["snapshot_required"] is not False or replay["replay_epoch"] != replay_epoch:
        return "unknown"
    ids: set[str] = set()
    generations: set[int] = set()
    ref = {"profile_id": profile, "session_id": sid}
    for event in _rows(replay, "events"):
        if (
            (event.get("type"), event.get("session_id"), event.get("authority_epoch")) != ("session.info", sid, epoch)
            or type(event.get("authority_epoch")) is not int
            or "pending" not in event.get("payload", {})
        ):
            continue
        for row in _rows(event["payload"], "pending"):
            if row.get("input_id") != request_id:
                continue
            aid = row["admission_id"]
            if (not re.fullmatch(r"[0-9a-f]{32}", aid) or row["ref"] != ref
                    or type(row["authority_epoch"]) is not int or row["authority_epoch"] != epoch):
                return "unknown"
            ids.add(aid)
            if row["status"] != "started":
                continue
            generation = row["execution_generation"]
            if (type(generation) is not int or generation < 1
                    or type(event.get("execution_generation")) is not int
                    or (event.get("admission_id"), event.get("execution_generation")) != (aid, generation)):
                return "unknown"
            generations.add(generation)
    if len(ids) != 1:
        return "unknown"
    admission_id = ids.pop()
    receipt = await rpc("prompt.receipt", session_id=sid, admission_id=admission_id)
    if ((receipt["ref"], receipt["admission_id"], receipt["authority_epoch"]) != (ref, admission_id, epoch)
            or type(receipt["authority_epoch"]) is not int):
        return "unknown"
    status = receipt["status"]
    if status in {"queued", "terminal"}:
        return status
    generation = receipt["execution_generation"]
    if status == "started" and type(generation) is int and generations == {generation} and receipt["outcome"] is None:
        return "started"
    return "unknown"
