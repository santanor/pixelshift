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
        claim = {"task_id": "t_0123abcd", "run_id": 7, "claim_lock": "private-lock"}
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
        answer["authority_epoch"] = 3
        self.assertEqual(await roster.owner_status(rpc, profile, 2, sid, request_id), "unknown")
        answer["authority_epoch"] = 2
        self.assertEqual(await roster.owner_status(rpc, profile, 2, sid, request_id + "x"), "unknown")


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
