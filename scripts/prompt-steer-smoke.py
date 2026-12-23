"""One bounded live prompt-to-steer acceptance trial against prebuilt OXv1 binaries.

This intentionally performs a real provider turn.  It never builds, retries a
prompt, copies credentials, or removes its evidence root.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import socket
import sqlite3
import stat
import subprocess
import threading
import time
import uuid


MODEL = "grok-4.6"
THINKING = "low"
START_TIMEOUT = 20
TOOL_START_TIMEOUT = 90
TERMINAL_TIMEOUT = 120
COMMAND_TIMEOUT = 45
MAX_PACKETS = 128
MAX_PACKET_TYPES = 128


class OwnerDeathProbeComplete(Exception):
    """Leave the steering branch but still execute and validate common cleanup."""


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        required=True,
        type=Path,
        help="absolute, nonexistent, short durable directory retained as evidence",
    )
    parser.add_argument(
        "--executor",
        choices=("in_process", "subprocess"),
        default="in_process",
        help="host worker executor provenance (not a child-agent topology)",
    )
    parser.add_argument("--kill-owner", choices=("worker", "host"), help="instead of steer, verify owned subprocess shell cleanup after SIGKILL")
    parser.add_argument("--runtime", type=Path, help="exact installed runtime to verify (default: debug candidate)")
    parser.add_argument("--client", type=Path, help="exact installed client to verify (default: debug candidate)")
    return parser.parse_args()


def bounded_json_line(stream, deadline, label):
    line = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"timeout waiting for {label}")
        ready, _, _ = select.select([stream], [], [], remaining)
        if not ready:
            raise TimeoutError(f"timeout waiting for {label}")
        byte = os.read(stream.fileno(), 1)
        if not byte:
            raise RuntimeError(f"EOF waiting for {label}")
        if byte == b"\n":
            if line.strip():
                return json.loads(line)
            line.clear()
        else:
            line.extend(byte)
            if len(line) > 1024 * 1024:
                raise RuntimeError(f"oversized {label}")


class HostWire:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(START_TIMEOUT)
        self.sock.connect(path)
        self.reader = self.sock.makefile("r")
        self.events = []

    def call(self, kind, **fields):
        request_id = uuid.uuid4().hex
        request = {"version": 1, "id": request_id, "command": {"type": kind, **fields}}
        self.sock.sendall((json.dumps(request, separators=(",", ":")) + "\n").encode())
        deadline = time.monotonic() + START_TIMEOUT
        while True:
            reply = bounded_json_line(self.reader, deadline, f"host {kind}")
            if reply.get("id") == request_id:
                if not reply.get("ok"):
                    raise RuntimeError(f"host {kind} failed: {reply}")
                return reply.get("result")
            if len(self.events) < MAX_PACKETS:
                self.events.append(reply)

    def close(self):
        try:
            self.reader.close()
        finally:
            self.sock.close()


class RootWire:
    def __init__(self, path):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(1)
        self.sock.connect(path)
        self.rest = b""

    def read(self, timeout):
        deadline = time.monotonic() + timeout
        while b"\n" not in self.rest:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timeout reading session-root packet")
            self.sock.settimeout(remaining)
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("session root closed")
            self.rest += chunk
        line, _, self.rest = self.rest.partition(b"\n")
        return json.loads(line)

    def send(self, value):
        self.sock.sendall((json.dumps(value, separators=(",", ":")) + "\n").encode())

    def close(self):
        self.sock.close()


def drain_root(wire, stopped, packets, types, errors):
    while not stopped.is_set():
        try:
            packet = wire.read(0.5)
        except TimeoutError:
            continue
        except (EOFError, OSError) as error:
            if not stopped.is_set():
                errors.append(str(error))
            return
        packet_type = str(packet.get("type", "unknown"))
        if len(types) < MAX_PACKET_TYPES:
            types.append(packet_type)
        if len(packets) < MAX_PACKETS:
            packets.append(packet)


def run_native(argv, cwd, env):
    result = subprocess.run(
        argv,
        cwd=cwd,
        env=env,
        text=True,
        capture_output=True,
        timeout=COMMAND_TIMEOUT,
    )
    parsed = None
    if result.stdout.strip():
        try:
            parsed = json.loads(result.stdout.strip().splitlines()[-1])
        except json.JSONDecodeError:
            pass
    return {
        "argv": [str(item) for item in argv],
        "returncode": result.returncode,
        "stdout": result.stdout.strip(),
        "stderr": result.stderr.strip(),
        "json": parsed,
    }


def binary_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def origin_matches(value, message_id, sender_id, session):
    return isinstance(value, dict) and value == {
        "message_id": message_id,
        "sender_kind": "agent",
        "sender_id": sender_id,
        "session_id": session,
    }


def decoded_history(db, session):
    rows = db.execute(
        "SELECT seq,payload FROM history_nodes WHERE session_id=? ORDER BY seq", (session,)
    ).fetchall()
    decoded = []
    for seq, payload in rows:
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        decoded.append((seq, json.loads(payload)))
    return decoded


def message_text(payload):
    message = payload.get("message", payload)
    content = message.get("content", [])
    if isinstance(content, str):
        return content
    return "".join(
        block.get("text", "")
        for block in content
        if isinstance(block, dict) and block.get("type") == "text"
    )


def stop_process(process, name, cleanup):
    if process is None:
        return
    outcome = {"pid": process.pid, "name": name, "already_exited": process.poll() is not None}
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=15)
            outcome["sigterm_wait"] = "exited"
        except subprocess.TimeoutExpired:
            outcome["sigterm_wait"] = "timeout"
    outcome["returncode"] = process.poll()
    cleanup.append(outcome)


def main():
    args = arguments()
    if args.kill_owner and args.executor != "subprocess":
        raise SystemExit("owner-death trial requires subprocess executor")
    root = args.root
    if not root.is_absolute():
        raise SystemExit("--root must be absolute")
    if root.exists():
        raise SystemExit("--root must not exist")
    if len(str(root).encode()) > 90:
        raise SystemExit("--root is too long for a short Unix-socket lab path (max 90 bytes)")
    volatile = (Path("/tmp"), Path("/private/tmp"), Path("/var/tmp"))
    if any(root == item or item in root.parents for item in volatile):
        raise SystemExit("--root must be durable, not under a temporary directory")
    if not root.parent.is_dir():
        raise SystemExit("--root parent must already exist")

    repo = Path(__file__).resolve().parent.parent
    runtime = (args.runtime or repo / "oxnet-runtime/target/debug/oxnet-runtime").resolve()
    client = (args.client or repo / "client/target/debug/oxv1-client").resolve()
    for binary in (runtime, client):
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise SystemExit(f"missing prebuilt executable: {binary}")

    root.mkdir(mode=0o700)
    if stat.S_IMODE(root.stat().st_mode) != 0o700:
        raise RuntimeError("evidence root is not mode 0700")
    host_stderr_path = root / "host.stderr.log"
    client_stderr_path = root / "client.stderr.log"
    evidence_path = root / "prompt-steer-evidence.json"
    initial_id = "prompt-" + uuid.uuid4().hex
    steer_id = "steer-" + uuid.uuid4().hex
    base_marker = "BASE_" + uuid.uuid4().hex[:12]
    steer_marker = "STEER_" + uuid.uuid4().hex[:12]
    initial_text = (
        "Use bash exactly once to run this exact command: "
        "printf started > steer-started; sleep 12; printf done > steer-finished. "
        f"Do not use any other tool. After completion answer exactly {base_marker} "
        "unless a new instruction arrives."
    )
    if args.kill_owner:
        initial_text = (
            "Use bash exactly once with this exact command: "
            "sleep 12 & child=$!; printf '%s %s\\n' \"$$\" \"$child\" > tool-pids.partial; "
            "mv tool-pids.partial tool-pids; printf started > steer-started; wait; printf done > steer-finished. "
            "Do not use any other tools. Then reply done."
        )
    steer_text = (
        "After the current tool returns, do not call any more tools. "
        f"Reply exactly {steer_marker}."
    )
    evidence = {
        "schema": "oxv1.prompt-steer-smoke.v1",
        "status": "failed",
        "root": str(root),
        "executor": args.executor,
        "kill_owner": args.kill_owner,
        "executor_scope": "host worker executor; no child-agent topology created",
        "model": MODEL,
        "thinking": THINKING,
        "ids": {"initial": initial_id, "steer": steer_id},
        "markers": {"base": base_marker, "steer": steer_marker},
        "binaries": {
            "runtime": {"path": str(runtime), "sha256": binary_hash(runtime)},
            "client": {"path": str(client), "sha256": binary_hash(client)},
        },
        "packets": [],
        "packet_types": [],
        "cleanup": [],
        "limitations": [
            "not pixel or graphical TUI proof",
            "subprocess selects host worker provenance only",
        ],
    }
    host = client_process = None
    host_wire = occupant = None
    drain_thread = None
    drain_stop = threading.Event()
    drain_errors = []
    inconclusive = False
    failure = None

    try:
        env = dict(os.environ, MONOLEX_RUNTIME_NO_CONTEXT_FILES="1")
        host_stderr = host_stderr_path.open("w")
        host = subprocess.Popen(
            [str(runtime), "host", "--root", str(root), "--model", MODEL,
             "--workers", "1", "--worker-executor", args.executor],
            cwd=repo,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=host_stderr,
            text=True,
        )
        ready = bounded_json_line(host.stdout, time.monotonic() + START_TIMEOUT, "host ready")
        if not ready.get("socket"):
            raise RuntimeError(f"invalid host ready envelope: {ready}")
        evidence["host"] = {"pid": host.pid, "ready": ready}
        host_wire = HostWire(ready["socket"])
        session = host_wire.call("session_create", cwd=str(root))["session"]
        host_wire.call("attach", session=session)
        writer = host_wire.call("acquire_writer", session=session, ttl_ms=120000)["writer"]
        evidence["session_model"] = host_wire.call(
            "set_session_model", writer=writer, session=session, model=MODEL,
            thinking=THINKING, provider="xai",
        )
        host_wire.call("release_writer", writer=writer)
        evidence["session"] = session

        client_env = dict(
            env,
            OXV1_HOST_ROOT=str(root),
            OXV1_HOST_SOCKET=ready["socket"],
            OX_ROOT_DETACH="1",
        )
        client_stderr = client_stderr_path.open("w")
        client_process = subprocess.Popen(
            [str(client), "rpc", "--session", session],
            cwd=root,
            env=client_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=client_stderr,
            text=True,
        )
        listening = bounded_json_line(
            client_process.stdout, time.monotonic() + START_TIMEOUT, "session root listening"
        )
        if listening.get("type") != "listening" or listening.get("sessionId") != session:
            raise RuntimeError(f"invalid listening envelope: {listening}")
        evidence["client_root"] = {"pid": client_process.pid, "listening": listening}

        occupant = RootWire(listening["socket"])
        hello = occupant.read(START_TIMEOUT)
        if hello.get("type") != "hello" or hello.get("session", {}).get("id") != session:
            raise RuntimeError(f"invalid occupant hello: {hello}")
        occupant.send({"type": "attach"})
        drain_thread = threading.Thread(
            target=drain_root,
            args=(occupant, drain_stop, evidence["packets"], evidence["packet_types"], drain_errors),
            daemon=True,
        )
        drain_thread.start()
        probe = RootWire(listening["socket"])
        probe_hello = probe.read(START_TIMEOUT)
        probe.close()
        if probe_hello.get("session", {}).get("attached") is not True:
            raise RuntimeError(f"occupant did not become attached: {probe_hello}")
        evidence["occupancy_before"] = probe_hello

        send_base = [
            str(client), "send", "--socket", listening["socket"], "--session", session,
            "--sender-kind", "agent", "--sender-id", "agent:a",
            "--message-id", initial_id, "--text", initial_text,
        ]
        initial_receipt = run_native(send_base, root, client_env)
        evidence["initial_receipt"] = initial_receipt
        if initial_receipt["returncode"] != 0 or (initial_receipt["json"] or {}).get("status") not in ("accepted", "queued"):
            raise RuntimeError("initial prompt acceptance was not confirmed")
        operation_id = initial_receipt["json"].get("operation_id")
        if not operation_id:
            raise RuntimeError("initial prompt receipt did not name its operation")
        evidence["ids"]["operation"] = operation_id

        deadline = time.monotonic() + TOOL_START_TIMEOUT
        running = None
        while time.monotonic() < deadline:
            running = host_wire.call("get_operation", session=session, operation=operation_id)
            if (root / "steer-started").exists() and running.get("state") == "running":
                break
            if running.get("state") not in ("queued", "running"):
                break
            time.sleep(0.1)
        if not ((root / "steer-started").exists() and running and running.get("state") == "running"):
            evidence["pre_steer_operation"] = running
            if running and running.get("state") not in ("queued", "running", "completed"):
                raise RuntimeError(f"operation failed before requested tool: {running}")
            inconclusive = True
            evidence["status"] = "inconclusive"
            evidence["inconclusive_reason"] = "model did not enter the requested tool within 90 seconds"
            raise RuntimeError(evidence["inconclusive_reason"])
        if (root / "steer-finished").exists():
            raise RuntimeError("missed active-tool boundary: finish marker already exists")
        evidence["active_boundary"] = {"operation": running, "start_marker": True, "finish_marker": False}
        worker = running.get("executionParameters", {}).get("workerExecution", {})
        if running.get("admittedExecutor") != args.executor or worker.get("executor") != args.executor:
            raise RuntimeError(f"executor provenance mismatch: {worker}")
        if args.executor == "in_process" and worker.get("pid") != host.pid:
            raise RuntimeError("in-process worker does not belong to this host")
        if args.executor == "subprocess" and (not worker.get("pid") or worker["pid"] == host.pid):
            raise RuntimeError("subprocess worker must have its own PID")
        os.kill(worker["pid"], 0)
        evidence["worker_pid_observed_alive"] = worker["pid"]

        if args.kill_owner:
            pids = [int(value) for value in (root / "tool-pids").read_text().split()]
            if len(pids) != 2 or any(pid <= 1 for pid in pids):
                raise RuntimeError("invalid task-owned tool identities")
            if os.getpgid(pids[0]) != pids[0] or os.getpgid(pids[1]) != pids[0]:
                raise RuntimeError("tool identities do not share expected separate group")
            target = host.pid if args.kill_owner == "host" else worker["pid"]
            os.kill(target, signal.SIGKILL)
            deadline = time.monotonic() + 8
            def present(pid):
                try:
                    os.kill(pid, 0)
                    return True
                except ProcessLookupError:
                    return False
            while True:
                if args.kill_owner == "host":
                    host.poll()
                alive = [pid for pid in [worker["pid"], *pids] if present(pid)]
                group_present = present(-pids[0])
                if not alive and not group_present:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"owner death left tool processes: {alive}, group={group_present}")
                time.sleep(0.02)
            evidence["owner_death"] = {"target": target, "worker": worker["pid"],
                "tool_pids": pids, "all_absent": True, "tool_group_absent": True}
            evidence["status"] = "passed"
            raise OwnerDeathProbeComplete()

        steer_command = send_base.copy()
        replacements = {
            "agent:a": "agent:b",
            initial_id: steer_id,
            initial_text: steer_text,
        }
        steer_command = [replacements.get(item, item) for item in steer_command] + ["--mode", "steer"]
        steer_receipt = run_native(steer_command, root, client_env)
        evidence["steer_receipt"] = steer_receipt
        if steer_receipt["returncode"] != 0 or (steer_receipt["json"] or {}).get("status") not in ("accepted", "queued"):
            raise RuntimeError("steer acceptance was not confirmed")
        if steer_receipt["json"].get("operation_id") != operation_id:
            raise RuntimeError(
                "steer receipt did not name the initial prompt's running operation: "
                f"{steer_receipt['json'].get('operation_id')} != {operation_id}"
            )

        deadline = time.monotonic() + TERMINAL_TIMEOUT
        terminal = None
        while time.monotonic() < deadline:
            terminal = host_wire.call("get_operation", session=session, operation=operation_id)
            if terminal.get("state") not in ("queued", "running"):
                break
            time.sleep(0.1)
        if not terminal or terminal.get("state") != "completed":
            raise RuntimeError(f"operation did not complete: {terminal}")
        evidence["terminal"] = terminal
        if (root / "steer-finished").read_text() != "done":
            raise RuntimeError("tool finish marker is absent or incorrect")

        with sqlite3.connect(root / "threads.db") as db:
            steer_rows = db.execute(
                "SELECT operation_id,steer_id,delivered,prompt_origin FROM host_steers "
                "WHERE session_id=? AND steer_id=?", (session, steer_id)
            ).fetchall()
            if len(steer_rows) != 1:
                raise RuntimeError(f"expected one host_steers row, got {len(steer_rows)}")
            operation_id, stored_steer, delivered, raw_origin = steer_rows[0]
            steer_origin = json.loads(raw_origin)
            if operation_id != evidence["ids"]["operation"] or stored_steer != steer_id or delivered != 1:
                raise RuntimeError(f"invalid delivered steer row: {steer_rows[0]}")
            if not origin_matches(steer_origin, steer_id, "agent:b", session):
                raise RuntimeError(f"invalid steer prompt_origin: {steer_origin}")

            history = decoded_history(db, session)
            origin_counts = {initial_id: 0, steer_id: 0}
            assistant_texts = []
            for _, payload in history:
                message = payload.get("message", payload)
                origin = message.get("prompt_origin")
                if origin_matches(origin, initial_id, "agent:a", session):
                    origin_counts[initial_id] += 1
                if origin_matches(origin, steer_id, "agent:b", session):
                    origin_counts[steer_id] += 1
                if message.get("role") == "assistant":
                    assistant_texts.append(message_text(payload).strip())
            if origin_counts != {initial_id: 1, steer_id: 1}:
                raise RuntimeError(f"canonical prompt origin counts are not exact: {origin_counts}")
            if not assistant_texts or assistant_texts[-1] != steer_marker:
                raise RuntimeError(f"final assistant text is not steer marker: {assistant_texts[-3:]}")
            evidence["database"] = {
                "steer_row": {"operation": operation_id, "steer": stored_steer,
                              "delivered": delivered, "prompt_origin": steer_origin},
                "origin_counts": origin_counts,
                "history_nodes": len(history),
                "final_assistant_text": assistant_texts[-1],
            }

        if host.poll() is not None or client_process.poll() is not None:
            raise RuntimeError("host or session root did not survive the trial")
        final_probe = RootWire(listening["socket"])
        final_hello = final_probe.read(START_TIMEOUT)
        final_probe.close()
        if final_hello.get("session", {}).get("attached") is not True:
            raise RuntimeError(f"occupant was no longer attached: {final_hello}")
        evidence["occupancy_after"] = final_hello
        evidence["host_survived"] = {"pid": host.pid, "alive": True}
        evidence["status"] = "passed"
    except OwnerDeathProbeComplete:
        pass
    except BaseException as error:
        failure = error
        evidence["error"] = {"type": type(error).__name__, "message": str(error)}
        if not inconclusive:
            evidence["status"] = "failed"
    finally:
        drain_stop.set()
        if occupant is not None:
            occupant.close()
        if drain_thread is not None:
            drain_thread.join(timeout=2)
        evidence["drain_errors"] = drain_errors
        if host_wire is not None:
            evidence["host_async_events"] = host_wire.events
            host_wire.close()
        stop_process(client_process, "session-root", evidence["cleanup"])
        stop_process(host, "runtime-host", evidence["cleanup"])
        for handle_name in ("client_stderr", "host_stderr"):
            handle = locals().get(handle_name)
            if handle is not None:
                handle.close()
        if any(item["returncode"] is None for item in evidence["cleanup"]):
            evidence["status"] = "failed"
            failure = failure or RuntimeError("owned process cleanup incomplete")
        evidence["finished_at_unix_ms"] = int(time.time() * 1000)
        evidence_path.write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
        os.chmod(evidence_path, 0o600)
        print(json.dumps({"status": evidence["status"], "root": str(root),
                          "evidence": str(evidence_path)}, sort_keys=True), flush=True)
    if failure is not None:
        raise failure


if __name__ == "__main__":
    main()
