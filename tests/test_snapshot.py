import json
from pathlib import Path
import sys
import unittest
from importlib.util import find_spec

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "plugins/factory-visualiser/dashboard"))


class SnapshotTest(unittest.IsolatedAsyncioTestCase):
    async def test_exact_live_worker_is_reduced_to_a_public_roster_row(self):
        self.assertIsNotNone(find_spec("roster"), "No snapshot reader is implemented")
        from roster import snapshot

        request_id = "kanban:" + json.dumps(["factory-test", "t_0123abcd", 7], separators=(",", ":"))
        session_id = "local-" + "a" * 32
        ref = {"profile_id": "/private/owner", "session_id": session_id}
        claim = {"task_id": "t_0123abcd", "run_id": 7, "claim_lock": "private-lock", "worker_pid": 41}
        binding = dict(id=7, status="running", ended_at=None, **claim)
        card = {
            "task": {"id": claim["task_id"], "status": "running", "current_run_id": 7, "claim_lock": claim["claim_lock"]},
            "runs": [binding],
            "events": [
                dict(kind="owner_admitted", payload={"request_id": request_id, "session_id": session_id}, **claim),
                dict(kind="worker_bound", payload={"claim_lock": claim["claim_lock"], "pid": 42}, **claim),
            ],
        }
        receipt = {"ref": ref, "admission_id": "b" * 32, "execution_generation": 1,
                   "authority_epoch": 2, "status": "started", "outcome": None}

        async def board(path, **params):
            self.assertEqual(params, {"board": "factory-test"})
            return {"workers": [claim], "count": 1} if path == "/workers/active" else card

        async def owner(sid, request):
            self.assertEqual((sid, request), (session_id, request_id))
            return receipt["status"]

        self.assertEqual(await snapshot("factory-test", board, owner), {
            "version": 1, "state": "live", "workers": [{"kind": "kanban-parent", "slot": 0}],
        })


        unclear = {"version": 1, "state": "indeterminate", "workers": []}
        events = card["events"]
        for label, change in (
            ("no binding", events[:1]),
            ("duplicate owner evidence", [*events, events[0]]),
            ("wrong board", [dict(events[0], payload=dict(
                events[0]["payload"], request_id=request_id.replace("factory-test", "other-board"))), events[1]]),
            ("malformed payload", [events[0], dict(events[1], payload=None)]),
        ):
            with self.subTest(label):
                card["events"] = change
                self.assertEqual(await snapshot("factory-test", board, owner), unclear)
        card["events"] = events
        receipt["status"] = "unknown"
        self.assertEqual(await snapshot("factory-test", board, owner), unclear)
        for status in ("queued", "terminal"):
            with self.subTest(status):
                receipt["status"] = status
                result = await snapshot("factory-test", board, owner)
                self.assertEqual(result, {"version": 1, "state": "idle", "workers": []})

        async def ambiguous(path, **params):
            self.assertEqual(path, "/workers/active")
            return {"workers": [claim, claim], "count": 2}

        self.assertEqual(await snapshot("factory-test", ambiguous, owner), unclear)

    async def test_empty_active_workers_requires_confirmed_empty_selected_running_lane(self):
        from roster import snapshot

        async def owner(sid, request):
            self.fail("Owner must not be queried without an active worker")

        for label, columns, expected in (
            ("only queued", [{"name": "ready", "tasks": [{"id": "t_0123abcd"}]},
                             {"name": "running", "tasks": []}], "idle"),
            ("open claim", [{"name": "running", "tasks": [{"id": "t_0123abcd"}]}], "indeterminate"),
            ("missing lane", [], "indeterminate"),
            ("malformed lane", [{"name": "running", "tasks": {}}], "indeterminate"),
            ("duplicate lane", [{"name": "running", "tasks": []}] * 2, "indeterminate"),
        ):
            with self.subTest(label):
                async def board(path, **params):
                    self.assertEqual(params, {"board": "factory-test"})
                    if path == "/workers/active":
                        return {"workers": [], "count": 0}
                    self.assertEqual(path, "/board")
                    return {"columns": columns}

                self.assertEqual(await snapshot("factory-test", board, owner), {
                    "version": 1, "state": expected, "workers": [],
                })

    async def test_stale_empty_running_lane_cannot_confirm_idle(self):
        from roster import snapshot

        lanes = iter(([], [{"id": "t_0123abcd"}]))
        reads = []

        async def board(path, **params):
            self.assertEqual(params, {"board": "factory-test"})
            reads.append(path)
            if path == "/workers/active":
                return {"workers": [], "count": 0}
            self.assertEqual(path, "/board")
            # First response joined an in-flight read before the claim opened.
            return {"columns": [{"name": "running", "tasks": next(lanes)}]}

        async def owner(sid, request):
            self.fail("An unpublished claim must not be queried at the owner")

        self.assertEqual(await snapshot("factory-test", board, owner), {
            "version": 1, "state": "indeterminate", "workers": [],
        })
        self.assertEqual(reads, ["/workers/active", "/board", "/board"])

    async def test_dispatcher_pid_must_match_the_exact_run_on_both_reads(self):
        from roster import snapshot

        claim = {"task_id": "t_0123abcd", "run_id": 7, "claim_lock": "lock", "worker_pid": 41}
        run = dict(id=7, status="running", ended_at=None, **claim)
        card = {
            "task": {"id": claim["task_id"], "status": "running", "current_run_id": 7, "claim_lock": "lock"},
            "runs": [run],
            "events": [
                dict(kind="owner_admitted", payload={"request_id": 'kanban:["factory-test","t_0123abcd",7]',
                                                     "session_id": "local-" + "a" * 32}, **claim),
                dict(kind="worker_bound", payload={"claim_lock": "lock", "pid": 42}, **claim),
            ],
        }

        async def owner(sid, request):
            return "started"

        for label, active_pid, latest_pid, first_run_pid, last_run_pid in (
            ("missing", None, None, 41, 41),
            ("zero", 0, 0, 0, 0),
            ("negative", -1, -1, -1, -1),
            ("boolean", True, True, 1, 1),
            ("wrong first run", 41, 41, 43, 41),
            ("wrong last run", 41, 41, 41, 43),
            ("non-integer last run", 41, 41, 41, 41.0),
            ("non-integer last active", 41, 41.0, 41, 41),
        ):
            with self.subTest(label):
                active_pids = iter((active_pid, latest_pid))
                run_pids = iter((first_run_pid, last_run_pid))

                async def board(path, **params):
                    if path == "/workers/active":
                        pid = next(active_pids)
                        row = dict(claim, worker_pid=pid)
                        if pid is None:
                            del row["worker_pid"]
                        return {"workers": [row], "count": 1}
                    return dict(card, runs=[dict(run, worker_pid=next(run_pids))])

                self.assertEqual((await snapshot("factory-test", board, owner))["state"], "indeterminate")

    async def test_owner_requires_exact_request_current_epoch_and_fresh_receipt(self):
        import roster
        self.assertTrue(hasattr(roster, "owner_status"), "No exact owner evidence reader is implemented")
        sid, profile, admission = "local-" + "a" * 64, "/private/owner", "b" * 32
        request_id = "kanban:[\"factory-test\",\"t_0123abcd\",7]"
        receipt = {"ref": {"profile_id": profile, "session_id": sid}, "admission_id": admission,
                   "execution_generation": 1, "authority_epoch": 2, "status": "started", "outcome": None}
        event = {"type": "session.info", "session_id": sid, "admission_id": admission,
                 "authority_epoch": 2, "execution_generation": 1,
                 "payload": {"pending": [dict(receipt, input_id=request_id, text="do not expose")]}}
        answer = dict(receipt)

        async def rpc(method, **params):
            self.assertEqual(params["session_id"], sid)
            if method == "session.events.since":
                epoch = params.get("replay_epoch")
                return {"replay_epoch": "known", "snapshot_required": epoch != "known",
                        "events": [event] if epoch == "known" else []}
            self.assertEqual(method, "prompt.receipt")
            self.assertEqual(params, {"session_id": sid, "admission_id": admission})
            return answer

        self.assertEqual(await roster.owner_status(rpc, profile, 2, sid, request_id), "started")
        for field, malformed in (("authority_epoch", 2.0), ("execution_generation", True)):
            with self.subTest(field=field):
                original = event[field]
                event[field] = malformed
                try:
                    self.assertEqual(await roster.owner_status(rpc, profile, 2, sid, request_id), "unknown")
                finally:
                    event[field] = original
        answer["authority_epoch"] = 3
        self.assertEqual(await roster.owner_status(rpc, profile, 2, sid, request_id), "unknown")
        answer["authority_epoch"] = 2
        self.assertEqual(await roster.owner_status(rpc, profile, 2, sid, request_id + "x"), "unknown")


    async def test_exact_run_worker_result_overrides_started_receipt(self):
        from roster import snapshot

        claim = {"task_id": "t_0123abcd", "run_id": 7, "claim_lock": "lock", "worker_pid": 41}
        card = {
            "task": {"id": claim["task_id"], "status": "running", "current_run_id": 7, "claim_lock": "lock"},
            "runs": [dict(id=7, status="running", ended_at=None, **claim)],
        }
        events = [
            dict(kind="owner_admitted", payload={"request_id": 'kanban:["factory-test","t_0123abcd",7]',
                                                 "session_id": "local-" + "a" * 32}, **claim),
            dict(kind="worker_bound", payload={"claim_lock": "lock", "pid": 42}, **claim),
        ]
        result = dict(kind="worker_result", payload={"claim_lock": "lock", "pid": 42, "exit_code": 0}, **claim)

        async def owner(sid, request):
            return "started"

        for label, first, last, expected in (
            ("prior run", dict(result, run_id=6), dict(result, run_id=6), "live"),
            ("already terminal", result, result, "indeterminate"),
            ("became terminal", None, result, "indeterminate"),
        ):
            with self.subTest(label):
                results = iter((first, last))

                async def board(path, **params):
                    if path == "/workers/active":
                        return {"workers": [claim], "count": 1}
                    event = next(results)
                    return dict(card, events=[*events, event] if event else events)

                self.assertEqual((await snapshot("factory-test", board, owner))["state"], expected)

    async def test_roster_change_while_reading_owner_is_indeterminate(self):
        from roster import snapshot

        reads = 0
        request_id = "kanban:[\"factory-test\",\"t_0123abcd\",7]"
        claim = {"task_id": "t_0123abcd", "run_id": 7, "claim_lock": "lock", "worker_pid": 42}
        card = {
            "task": {"id": claim["task_id"], "status": "running", "current_run_id": 7, "claim_lock": "lock"},
            "runs": [dict(id=7, status="running", ended_at=None, **claim)],
            "events": [
                dict(kind="owner_admitted", payload={"request_id": request_id, "session_id": "local-" + "a" * 32}, **claim),
                dict(kind="worker_bound", payload={"claim_lock": "lock", "pid": 42}, **claim),
            ],
        }

        async def board(path, **params):
            nonlocal reads
            if path != "/workers/active":
                return card
            reads += 1
            workers = [claim] if reads == 1 else [claim, dict(claim, run_id=8)]
            return {"workers": workers, "count": len(workers)}

        async def owner(sid, request):
            return "started"

        self.assertEqual(await snapshot("factory-test", board, owner), {
            "version": 1, "state": "indeterminate", "workers": [],
        })
