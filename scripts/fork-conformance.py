"""U22 acceptance: the session tree, against a real host over a real forked store.

`fork-conformance.py <root> <session> <off-path-node>`.

**What it proves.** The shared OSOX conformance harness
(`vendor/OSOX/tests/host_conformance.py`) is run whole in `--socket` mode
against an `ox1` root socket standing in front of a real `oxv1-runtime`
host, so its paged phase is this bundle's gate rather than a reading of it:
the snapshot names a revision, the pages fold to the leaf behind a cursor that
counts, the path walks back from that leaf, and a revision the host no longer
stands at is refused rather than answered. Then three things that phase cannot
reach on its own, because it runs read-only (`turns=False`) and never calls
`forked_branch`:

  * `get_tree` — every entry the host holds, hung from the `parentId` it
    carries, with the head's leaf among them and exactly one node carrying two
    children, which is the fork the seed made;
  * `forked` — a fork this driver makes itself, through the painter's own
    `fork` intent: the head moves to the named node, the revision moves by one,
    and the branch it stands on is served whole from `after: 0`;
  * `moved revision replays the whole path` — the revision the reader held is
    then refused by the one name the painter reads as a branch that moved
    (`history revision mismatch`), which is what sends it back to the snapshot
    to replay the path from.

**Usage — two steps.** The history has to exist before a host can serve it, and
no provider is called to make one: the turns come from this crate's in-process
fixture model, which is reachable only from inside the crate. So an ignored
host test seeds a throwaway root first, and prints what this driver needs.

    SEED=/tmp/oxv1-forkroot-$(uuidgen | tr 'A-Z' 'a-z' | cut -c1-8)
    OXV1_FORK_ROOT=$SEED cargo test \\
        --manifest-path .../OXv1/oxv1-runtime/Cargo.toml \\
        --target-dir .../OXv1/oxv1-runtime/target --locked -j 1 \\
        fixture_fork_root_for_conformance -- --ignored --nocapture
    # -> FORK_ROOT / FORK_SESSION / FORK_REVISION / FORK_LEAF / FORK_OFFPATH
    python3 scripts/fork-conformance.py $SEED <FORK_SESSION> <FORK_OFFPATH>
    rm -rf $SEED

`FORK_OFFPATH` is a node on the branch the seed's head is no longer on: this
driver stands the head there, which is the fork it proves. The bundle it runs
is `.local/ox1/current` (`scripts/build-ox1.sh`).

**It never touches ~/.oxv1.** The root is the one named on the command line and
nothing else is read or written: this driver starts the host and the root
itself and stops both, and the operator's host, sessions and client records are
not opened at all. Nothing here reaches a provider — the seeded turns were the
fixture model's, and a fork is a store write, not a model call.

**One OXv0 criterion is corrected here.** `host_conformance.forked_branch`
asserts the replaced branch fits one page of `PAGE_LIMIT` (`nextAfter is
None`). That holds for the OXv0 fixture host, whose fork rewrites the history
into a shorter one. This host's fork adds a head over the nodes that are
already there — the branch the old leaf is on stays in the store, which is what
makes the tree a tree — so a replaced branch is paged exactly like any other
history. This driver folds those pages and then walks, rather than requiring
the one-page shape; every other assertion of `forked_branch` is kept as it is.

`host_conformance` is imported from `vendor/OSOX/tests`, resolved relative to
this file (`scripts/../vendor/OSOX/tests`), so it is always the pinned painter's
copy and never a stray one on `sys.path`.
"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

REPO = Path(__file__).resolve().parent.parent
BUNDLE = REPO / ".local/ox1/current"
sys.path.insert(0, str(REPO / "vendor/OSOX/tests"))
import host_conformance as hc  # noqa: E402

if len(sys.argv) != 4:
    raise SystemExit("usage: fork-conformance.py <root> <session> <off-path-node>")
root = Path(sys.argv[1]).resolve()
session, offpath = sys.argv[2], sys.argv[3]
assert root.is_dir(), f"no seeded root at: {root}"
assert root != (Path.home() / ".oxv1/host"), "this driver runs on a throwaway root only"

env = dict(os.environ, MONOLEX_RUNTIME_NO_CONTEXT_FILES="1")
host = subprocess.Popen(
    [str(BUNDLE / "oxv1-runtime"), "host", "--root", str(root),
     "--model", "grok-4.3", "--workers", "1"],
    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
client = None
try:
    ready = json.loads(host.stdout.readline())
    print("READY", json.dumps({k: ready[k] for k in ("boot", "socket")}))
    assert "session_fork" in ready["capabilities"], ready
    client_env = dict(env, OXV1_HOST_SOCKET=ready["socket"], OXV1_HOST_ROOT=str(root),
                      OX_ROOT_DETACH="1")
    client = subprocess.Popen([str(BUNDLE / "oxv1-client"), "rpc", "--session", session],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              env=client_env, cwd=str(root))
    listening = json.loads(client.stdout.readline())
    assert listening["type"] == "listening", listening
    socket_path = listening["socket"]
    print("LISTENING", socket_path)
    done = subprocess.run([sys.executable, str(REPO / "vendor/OSOX/tests/host_conformance.py"),
                           "--socket", socket_path], capture_output=True, text=True)
    print(done.stdout.strip() or done.stderr.strip())
    assert done.returncode == 0, done.stderr
    conn = hc.Conn(socket_path)
    try:
        hello = conn.next()
        profile = hc.check_profile(hello, "socket")
        assert "fork" in hello["capabilities"], hello
        assert "tree" in hello["capabilities"], hello
        conn.send({"type": "attach"})
        conn.send({"type": "get_snapshot", "id": "before"})
        before = conn.response("before")["data"]["historyRevision"]
        conn.send({"type": "get_tree", "id": "tree"})
        tree = conn.response("tree")
        assert tree.get("success") is True, tree
        held, stack, branches = set(), list(tree["data"]["tree"]), 0
        while stack:
            node = stack.pop()
            held.add(node["entry"]["id"])
            branches += 1 if len(node["children"]) > 1 else 0
            stack.extend(node["children"])
        assert tree["data"]["leafId"] in held, tree
        assert branches == 1, tree
        print("PASS tree", {"nodes": len(held), "forks": branches,
                            "leaf": tree["data"]["leafId"]})
        conn.send({"type": "fork", "id": "fork", "entryId": offpath})
        answer = conn.response("fork")
        assert answer.get("success") is True, f"paged: fork was refused: {answer}"
        conn.send({"type": "get_snapshot", "id": "forked"})
        snapshot = conn.response("forked")
        assert snapshot.get("success") is True, f"paged: get_snapshot refused: {snapshot}"
        moved = snapshot.get("data", {}).get("historyRevision")
        assert moved == before + 1, f"paged: the replaced branch stands at {moved}, not {before + 1}"
        entries, after, pages, leaf = [], 0, 0, None
        while True:
            pages += 1
            assert pages <= 64, "paged: the replaced branch never served a last page"
            data = hc.read_page(conn, f"branch{pages}", moved, after)
            entries.extend(data["entries"])
            after += len(data["entries"])
            if data.get("nextAfter") is None:
                leaf = data["leafId"]
                break
        assert entries, f"paged: the replaced branch is empty: {data}"
        assert leaf == offpath, data
        print("PASS forked", {"revision": moved, "pages": pages, "entries": len(entries),
                              "path": hc.walk(entries, leaf)})
        conn.send({"type": "get_history", "id": "stale", "revision": before, "after": 0,
                   "limit": hc.PAGE_LIMIT})
        refused = conn.response("stale")
        assert refused.get("success") is False, refused
        assert "revision" in (refused.get("error") or ""), refused
        print("PASS moved revision replays the whole path",
              {"refused": refused["error"], "mode": profile["mode"]})
    finally:
        conn.close()
finally:
    if client is not None:
        client.terminate()
        try:
            client.wait(timeout=10)
        except subprocess.TimeoutExpired:
            client.kill()
    host.send_signal(signal.SIGTERM)
    try:
        host.wait(timeout=15)
    except subprocess.TimeoutExpired:
        host.kill()
    time.sleep(0.2)
