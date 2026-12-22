"""Explicit Grok4.6-low subprocess approval trial; existing auth, fresh data only."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
import uuid

spec = importlib.util.spec_from_file_location("prompt_smoke", Path(__file__).with_name("prompt-steer-smoke.py"))
helpers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helpers)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--decision", choices=("allow", "deny"), required=True)
    parser.add_argument("--runtime", type=Path, help="exact installed runtime to verify (default: debug candidate)")
    args = parser.parse_args()
    root = args.root
    if not root.is_absolute() or root.exists() or not root.parent.is_dir() or len(str(root).encode()) > 65:
        parser.error("root must be a fresh short absolute path with an existing parent")
    root.mkdir(mode=0o700)
    binary = (args.runtime or Path(__file__).resolve().parent.parent / "oxnet-runtime/target/debug/oxnet-runtime").resolve()
    evidence = {"status": "failed", "decision": args.decision, "root": str(root),
                "binary": str(binary), "sha256": helpers.binary_hash(binary), "cleanup": []}
    process = wire = None
    failure = None
    with (root / "host.stderr").open("w") as log:
        try:
            process = subprocess.Popen([str(binary), "host", "--root", str(root), "--workers", "1",
                "--model", "grok-4.6", "--worker-executor", "subprocess", "--approve-tool", "bash"],
                cwd=root, env=dict(os.environ, MONOLEX_RUNTIME_NO_CONTEXT_FILES="1"),
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=log, text=True)
            ready = helpers.bounded_json_line(process.stdout, time.monotonic() + 20, "host ready")
            evidence["host"] = {"pid": process.pid, "ready": ready}
            wire = helpers.HostWire(ready["socket"])
            session = wire.call("session_create", cwd=str(root))["session"]
            evidence["session"] = session
            wire.call("attach", session=session)
            writer = wire.call("acquire_writer", session=session, ttl_ms=120000)["writer"]
            evidence["model"] = wire.call("set_session_model", writer=writer, session=session,
                model="grok-4.6", provider="xai", thinking="low")
            marker = "APPROVED_" + uuid.uuid4().hex[:12]
            command = f"printf '{marker}\\n' >> approved.txt"
            wire.call("submit_prompt", writer=writer, mode="prompt", prompt={
                "origin": {"message_id": "approval-live", "session_id": session,
                           "sender_kind": "agent", "sender_id": "approval-test"},
                "text": f"Use bash exactly once with this exact command: {command}. "
                        "If approval is denied, do not retry or use another tool. Reply with a brief result."})
            deadline = time.monotonic() + 90
            ticket = None
            while time.monotonic() < deadline:
                with sqlite3.connect(root / "threads.db") as db:
                    ticket = db.execute("SELECT id,operation_id,call_id FROM approval_requests LIMIT 1").fetchone()
                if ticket:
                    break
                op = wire.call("get_operation", session=session, operation="approval-live")
                if op["state"] not in ("queued", "running"):
                    raise RuntimeError(f"no approval requested: {op}")
                time.sleep(0.05)
            if ticket is None:
                raise TimeoutError("approval was not requested")
            assert not (root / "approved.txt").exists(), "effect before approval"
            review = wire.call("get_approval", session=session, execution=ticket[1], call=ticket[2])["approval"]
            assert review["intent"]["arguments"]["command"] == command
            evidence["review"] = review
            evidence["decision_receipt"] = wire.call("reply_approval", writer=writer, execution=ticket[1],
                call=ticket[2], approval=ticket[0], approve=args.decision == "allow")
            deadline = time.monotonic() + 90
            while True:
                op = wire.call("get_operation", session=session, operation="approval-live")
                if op["state"] not in ("queued", "running"):
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("approval operation did not settle")
                time.sleep(0.05)
            evidence["operation"] = op
            assert op["state"] == "completed", op
            worker = op["executionParameters"]["workerExecution"]
            assert worker["executor"] == "subprocess" and worker["pid"] != process.pid
            with sqlite3.connect(root / "threads.db") as db:
                rows = db.execute("SELECT decision,consumed FROM approval_requests").fetchall()
                expected = ("approved", 1) if args.decision == "allow" else ("denied", 0)
                assert rows == [expected], rows
                evidence["approval_rows"] = rows
                evidence["effects"] = db.execute("SELECT json_extract(outcome,'$.status') FROM effects").fetchall()
            if args.decision == "allow":
                assert (root / "approved.txt").read_text() == marker + "\n", "effect not exactly once"
            else:
                assert not (root / "approved.txt").exists(), "denied tool executed"
            evidence["status"] = "passed"
        except BaseException as error:
            failure = error
            evidence["error"] = str(error)
        finally:
            if wire:
                wire.close()
            helpers.stop_process(process, "approval-host", evidence["cleanup"])
            if any(row["returncode"] is None for row in evidence["cleanup"]):
                evidence["status"] = "failed"
                failure = failure or RuntimeError("owned host cleanup incomplete")
            path = root / "approval-evidence.json"
            path.write_text(json.dumps(evidence, indent=2) + "\n")
            path.chmod(0o600)
            print(json.dumps({"status": evidence["status"], "evidence": str(path)}), flush=True)
    if failure:
        raise failure


if __name__ == "__main__":
    main()
