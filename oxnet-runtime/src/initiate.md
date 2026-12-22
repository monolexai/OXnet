oxnet-runtime — OXnet headless host and agent loop

Use prompt for a standalone conversation, rpc for a JSONL client, and host
for the native host service. The OXnet terminal launcher is oxnet (short form
oxn). Earlier product sets expose oxv1 or ox1.

CODEX LOGIN ON THIS MACHINE
  oxnet-runtime logged-in
  oxnet-runtime login openai-codex-device
  oxnet-runtime logged-in
  Run the login in the server or WSL account that will execute the model.
  Open the verification address, approve the code and wait for login to finish.
  The provider then appears as openai-codex. Run login again for a fresh code
  if it expires. A separate Codex CLI sign-in can coexist with an empty OXnet
  account list. For "no authentication configured for openai-codex", use the
  commands above. See https://docs.monolex.ai/guides/oxnet

THREAD
  thread_ID   envelope id (durable). --thread and --session are the same flag.
  callsign    envelope title. User may change it anytime. Does not fork the thread.
  chat        a viewer. May look like the thread. This CLI is not that viewer.

USAGE
  models [--json]                existing text lists native account-filtered provider/id;
                                 JSON lists composed metadata without a Host/session.
                                 JSON keeps provider/id separate, per-model thinking,
                                 exact agent/auth configuration selectors and partial
                                 shown/known counts. It does not refresh, save defaults,
                                 create history or prove live entitlement/current model.
  auth-context                   selected auth backend and absolute auth path as JSON;
                                 configuration only, no credentials or refresh
  new / prompt / talk|continue   think on a thread (--thread/--last, optional --as)
  print                          last assistant only
  host --root ABS [--socket ABS] [--model MODEL] [--workers 2]
    [--worker-executor in_process|subprocess] [--peer-policy JSON]
    [--graph-policy JSON] selects immutable depth/pending/service/retained limits
    and optional sibling_mail. Defaults: 8/16/4/128, sibling_mail=false.
    Zero depth/pending/services disables the capability; retained stays positive.
    peer-policy sets explicit positive limits frozen into each admission.
    Defaults: max_peers=8, max_message_bytes=4096, max_pending_messages=32,
    max_pending_bytes=65536, max_sent_messages=128, max_received_messages=128,
    max_receive_messages=16, max_ack_messages=32. Partial JSON uses field
    defaults; zero/negative/unknown fields and oversized frame budgets refuse.
    Peer {operation:list|post|status|receive|ack} exchanges untrusted data between
    explicitly linked native host work. list discovers only permitted peers;
    post needs id,to={session,operation},text. status(id) observes only the
    actor's own sent mail: delivered/read/revoked; read means explicit ack.
    receive is nonblocking and does
    not acknowledge; ack needs delivery keys. It never starts a model turn,
    steers, cancels, approves or grants wider tool/credential authority.
    Host link_peers requires both connection-bound Writers, their operation
    ids, linked and expected_revision. peer requires the actor Writer,
    operation and nested request. No model-controlled sender identity.
    Links bind accepted operations, not all future work of a session. A new
    host boot or revoked/replaced link cannot implicitly deliver old mail.
    Explicit links are separate from policy-enabled same-parent parallel Task
    batches. They do not imply durable live-actor restoration.
    [--approve-tool bash --approve-tool write]
    [--approval-timeout-ms 30000] [--approval-max-args-bytes 65536]
    Optional exact-tool approval policy. Names must be known and unique;
    timeout 1..300000ms, review budget 1..65536 bytes. No selection preserves
    default behavior. Nondefault approval bounds require a selected tool.
    [--require-descendant-containment]
    Recorded in the work's configuration; the process_group backend does not
    enforce descendant containment and the host starts and dispatches as usual.
    Foreground persistent host for the existing supervisor. No daemon installer.
    Host JSONL: stop_agent {writer}; set_agent_open {writer,open,expected_revision}.
    Stop-agent selects up to256 queued/running admissions in one snapshot and
    reports each native cancellation separately; a signal is not completion.
    Closing commits a reversible admission gate before cancellation; failures
    leave the gate closed and are reported. Missing gate means open revision0.
    Close blocks new Submit/steer/follow-up/Resume and descendant delegation.
    Reopen permits new work, never resurrects cancelled/uncertain work. Detach
    only drops interactive interest; accepted background work continues.
    Host JSONL: get_graph {session,operation,after,limit}; requires attachment.
    Limit1..64, after>=0, keyset by admission seq. Each page is one read-only
    snapshot and returns next/has_more; an empty page is not a missing graph.
    Projection includes canonical ancestry, gate, placement, segment and mail
    counts, no prompts/credentials/raw histories. Persisted PID liveness is
    not_checked; resource/residency counts remain a separate host hello view.
    ox1 graph/stop-agent/open-agent/close-agent use explicit --socket/--session
    selectors; open/close also require --expected-revision. No model or new engine.
    Host JSONL command: reconcile_terminal {writer, operation}. Requires the
    current connection-bound writer. Verifies an exact prior-boot terminal
    under session custody; atomically clears verified obligations and releases
    restored metadata, never reexecutes effects or repairs corrupt data.
    Nonterminal, uncertain, missing-execution and corrupt replay are refused.
    Host JSONL: resume_operation {writer, operation, execution, revision}.
    safe_boundary_resume requires a fresh current connection-bound writer,
    an exact observed V2 continuation and newly acquired exclusive OS custody.
    On the same macOS boot only, a safe parent with no external effect intents
    and verified terminal children can resume the SAME execution. No new input,
    execution start, child replay, deadline reset or HTTP allowance refill.
    Frozen policy/source digests and durable send ledger must still agree.
    Unsupported clock/OS reboot, V1, uncertain model/tool/child or changed source
    refuse. This is explicit adoption, never automatic boot replay.
    Duplicate requests read the prior adoption receipt without redelivery.
    accepted means committed adoption, not completed execution or tool approval.
    GetOperation.continuation is observation-only. Subscription adoption events
    identify the committed receipt; neither surface grants execution authority.
    Old grants are not transferred: future tools require current approval.
    Root and socket paths must be absolute. A dead socket at the socket path is
    replaced. Emits host_ready with exact socket, boot and PID. Socket is
    owner-only (0600). Does not replace the legacy rpc mode.
    JSONL: {"version":1,"id":"r","command":{"type":"hello"}}
    Commands: session_create(cwd), session_list(after,limit), attach(session),
    get_host_info(): current host-owned model/provider/thinking/defaults/approval
    policy observation. No credentials,writer grants or settings mutation.
    get_events(session,after): bounded canonical cursor page without subscription
    or provisional serialization. Same attachment authorization as subscribe.
    detach(session), acquire_writer(session,ttl_ms), renew_writer(writer,ttl_ms),
    release_writer(writer), submit(writer,operation,text), cancel(writer,operation),
    get_operation(session,operation,include_completion_message?), get_snapshot(session),
    get_approval(session,execution,call): attached read-only canonical approval
    metadata and exact bounded review arguments. execution is the executionId,
    not the client submission operationId. recorded_decision is historical, not
    a fresh permission grant; consumed/terminal/changed intents return null intent.
    Missing request returns approval:null; foreign execution is refused.
    reply_approval(writer,execution,call,approval,approve): record a boolean
    decision for that exact request. Current connection/writer/Work authority
    and host time are checked after acquiring the decision transaction.
    ACK means recorded decision, not effect completion or consumed permission.
    Subscribe from a retained cursor (or 0) to discover durable approval
    references: execution,call,approval,kind. Fetch GetApproval for review;
    provisional approval_required notifications are not needed for recovery.
    approval_review capability identifies this contract. Startup appends missing
    pre-trigger approval references atomically before publishing its new boot;
    existing cursors/decisions are preserved, not reissued as new grants.
    Hello.request_buffer_reservations reports a host-shared 64MiB reservation
    ceiling for journal request encoding: limit/reserved/peak_reserved/denials.
    The request limit is reserved before serialization and held until its managed
    backing drops. Growth reserves old/new overlap before allocation; failure
    retains old bytes. buffer_limit=1024 bounds live and overlapping buffer slots;
    reserved_buffers/peak_reserved_buffers/poisoned are diagnostic fields.
    Refusal is a typed limit before provider invocation. These are capacity
    reservations, not allocated heap/RSS or complete context/tool/image accounting.
    Native model-context reads use charged selected JSON/text/index arenas and
    fixed-layout retained arrays. Hello.context_reservations reports their
    separate 128MiB host quota (32768 slots); selected ancestry is capped at4096
    nodes, JSON at65536 tokens/document and64 depth. Quota refusal is a typed
    limit, never silent context truncation. Legacy envelope/write/compaction,
    provider codecs/opaque Value metadata and total RSS are not covered.
    get_artifacts(session,operation,call): current file size/hash observation for
    one settled tool result; attachment required. Does not rewrite the receipt.
    call is an opaque nonempty journal tool ID (<=1024 UTF-8 bytes), not a path.
    Reads <=8 references/64MiB with bounded buffers; reports missing/corrupt.
    manifest.state is verified, corrupt, or legacy_unverified. Missing legacy
    coverage never authorizes file deletion; corrupt manifests are unavailable.
    A corrupt manifest skips file I/O (file_observation=skipped_manifest_corrupt).
    File observation checks attachment/host stop and a 1s deadline between
    chunks; blocking filesystem calls are not forcibly interrupted.
    Shell full-output spool is capped at 64MiB. Overflow stops spool writes,
    retains bounded tail, and reports output persistence failure; no retry.
    Runtime artifact publication has a 1GiB logical-byte quota and 4096-entry
    bound, counting orphan files. Concurrent publication can return busy;
    no automatic deletion is used to make space.
    get_history(session,revision,after,limit), subscribe(session,after).
    Writer tokens are bound to the authenticated connection; observers cannot
    mutate. Accepted work survives client disconnect. Poll get_operation for
    canonical completion. With include_completion_message=true, a bounded
    completed receipt can include completionEntry.message from the same history
    snapshot. When absent, read get_history with completionEntry.revision and
    completionEntry.after and match the entry ID. Each subscription resumes
    committed events from its own cursor when the session worker finishes.
    A live in-process assistant message_end may carry published_after on the
    outer frame. It identifies the stored history position immediately before
    this final answer. The host provides it after the terminal transaction,
    JSONL and envelope publication. Use the frame's work and the event's
    executionId, historyEntryId and historyRevision for that published answer.
    A reply_published hint with a missing body, a gap or an older host uses
    the ordinary get_operation and history reads.
    Undispatched admissions recover after restart; prior
    unresolved dispatches are quarantined, never automatically repeated.
    On macOS, native host work yields after a fully settled tool batch when
    another model step remains. The same execution/input and OS lease survive;
    the worker returns and resumes from canonical refs with its original HTTP
    budget minus suspend-inclusive elapsed time. Yield and physical return are
    separate required proofs. Suspended cancellation/stop do not send again.
    This is same-host safe-point continuation, not mid-HTTP/tool suspension,
    cross-boot automatic resume or whole-framework completion.
    Task {prompt, kind?: task|service} delegates bounded on-demand child work.
    New interactive Hosts explicitly allow available coding tools to be inherited;
    --delegation-policy can narrow this ceiling. Historical policy remains frozen.
    Capabilities reports admitted tools and native remote destination selections.
    Evidence searches prior workspace results separately from current-parent history.
    Accepted parent tools are narrowed to read/ls/find/grep, excluding any tool
    that requires parent approval. Task itself respects its accepted approval
    policy. No forged writer, recursive Task, write tools or eager service graph.
    Parent wait/child admission are atomic; the physical worker returns while
    logical parent custody stays held. Verified child result joins once, then
    the same parent resumes its remaining tool frontier. One worker suffices.
    Parent and children debit one durable family HTTP allowance/deadline; sends
    with unknown outcome stay spent. Parent cancel/stop propagates to children.
    Insufficient host capacity returns a limit instead of deadlocking the parent.
    kind=service is a bounded model-result service, not a general plugin daemon.
    Child result DTOs over 1MiB join as failure; original child history remains.
    Same-host lost wakes are rediscovered from canonical refs and retained OS
    custody. Prior-boot running/waiting work is not automatically replayed.
    SendToAgent retains its separate file-queue behavior.
    Service {adapter: history_search, query: TEXT} is the explicit native utility
    entry: search this parent's selected model-effective history without a child
    model or HTTP send. Query1..4096 bytes;8 UTF-8-safe
    snippets<=2048 bytes with explicit clipping metadata. Both fields are required.
    Results bind request/hash/source revisions and join only after native terminal
    verification. Late source/cancel results are rejected; unknown result storage
    never triggers automatic recomputation. Receipts label native_service work.
    No separate daemon, index DB or mandatory plugin graph is instantiated.
    Hello.resource_domains exposes managed host/family/execution capacity vectors
    (bytes, buffers, workers, tools, services), not RSS or total heap accounting.
    Request64MiB/context128MiB global ceilings remain; family data is128MiB.
    Checkpoints have separate control headroom (host1MiB, execution16KiB).
    Worker grants return at yield; service lifetime and uncertain tool permits
    remain with logical execution until verified terminal/result. Same-parent
    resume reuses domains. Durable family policy mismatch refuses activation.
    Non-macOS and unhosted entrypoints retain the whole-run driver for now.
    get_snapshot reads bounded canonical heads and event_cursor in one SQLite
    read transaction. get_history pages require its history_revision (limit 1..32).
    subscribe returns up to 32 committed references after the cursor, then pushes
    committed pages and provisional events for one session per connection.
    A later subscribe replaces that subscription. Detach removes it.
    Committed event_seq is durable; Work/stream_seq/gap_before is provisional.
    Reconnect with a snapshot/cursor; provisional tails are not recoverable.
    No subscriber means no host progress serialization/retention. Progress has
    a separate 1 MiB/256-frame queue and 64 KiB frame cap; a subscriber with
    more than 8 MiB waiting skips live frames and takes committed pages by its
    cursor. Shutdown retains custody until native
    workers stop; an exceeded deadline is reported without fabricated completion.
    Connections are not counted. Responses wait in their connection's queue
    until the client reads them. A root with nobody attached holds none.
    hello includes residency counts. Catalog pages do not activate sessions;
    idle metadata is evicted only without observers, live writers or pending Work.
    Reactivation gets a new generation; stale writer/eviction identities reject.
    Native host admissions bind CWD and system-prompt digest in their transaction.
    Changed context or a legacy missing stamp stops before execution claim, with
    rejectionReason=host_context_conflict. Submit a new operation after reviewing
    current settings. Queued inputs use latest committed history at claim; each
    logical model step freezes its own context revision and request.
    Socket I/O is separate from the single Runtime coordinator thread. Each
    client has one ordinary in-flight command; later requests wait in its queue.
    Correlate response IDs: fast control can overtake them.
    hello is a labelled control_snapshot, not a fresh canonical DB read.
    A contended control snapshot can return Busy immediately. A completed Busy
    for a read-only hello/catalog observation may be retried with a new request
    ID and a bounded overall deadline; this is not permission to replay writes
    or requests whose outcome was not received.
    After the shutdown grace expires, shutdown.quarantine reports retained
    resource/pin counts from that snapshot with durable:false. It is not a
    terminal receipt, proof of stopped descendants, or permission to reuse them.
    tool_containment reports the selected process_group backend. Descendant
    containment, host-death termination and cross-session resource exclusion
    are false; do not treat this backend as a strong process sandbox.
    get_operation labels unresolved prior-boot dispatches with hostRecovery:
    quarantined, outcome_unknown:true, replay_allowed:false. This read-only
    annotation is not a terminal receipt or evidence that descendants stopped.
    Running cancel and OS stop signal exact per-Work abort handles without
    waiting on SQLite; signal_sent with durable:false is not a terminal receipt.
    Canonical reads use one bounded read-only lane with revocable permissions.
    Each client has one in-flight and one deferred read, separate from mutations.
    Reads may overtake mutations; await the mutation ACK for dependent reads.
    Reader never initializes/migrates history and retains host-root custody.
    Durable queued cancellation still uses the coordinator.
    Stop after confirmed dispatch but before worker delivery records
    host_shutdown_before_delivery only with a committed stopped receipt.
    Failed receipt persistence keeps the dispatch quarantined across restart.
  rpc                            JSONL on stdin/stdout (prompt/abort/get_state)
    Sealed tool arguments are checked before dispatch against catalog required
    fields, declared JSON types and nested edit items. Rejected calls produce
    denied/not_started nonexecution plus history, without a tool start event.
    OXv1 prompt/steer/follow_up: optional operationId (nonempty, <=128 bytes).
    id correlates the response only; operationId is the session-scoped retry key.
    Success data: sessionId, operationId, admissionSeq, mode, state, executionId.
    Same key/input returns its receipt without another execution; conflicts fail.
    get_operation: operationId required, sessionId optional (defaults to active).
    get_state includes sessionRevision for the canonical envelope snapshot.
    get_last_assistant_text returns text:null only when no selected answer exists;
    canonical read failures return success=false/error (empty text stays "").
    The title is part of the session metadata. The 16 MiB limit applies
    to the complete metadata record when reading or writing a snapshot.
    historyRevision is separate: canonical session-tree history in threads.db.
    get_session_stats folds selected canonical ancestry one node at a time
    (16 MiB/node cap); failures return success=false/error, not partial counters.
    message_count retains zero on error; stats is the diagnostic surface.
    Canonical get_entries is complete-or-error, capped at 256 entries/512 KiB;
    oversized responses require get_history_page, never silent truncation.
    Canonical get_tree uses the same input bounds and a 512 KiB output cap;
    failures return success=false/error rather than a false empty tree.
    Canonical get_messages/get_fork_messages share the complete bounded entries
    input (256/512 KiB); oversized or corrupt input returns success=false/error.
    Canonical export_html reads the branches and writes their entries from one
    read-only snapshot (16 MiB/node). It atomically replaces the destination
    with a standalone HTML document.
    get_history_page: optional revision, after (sequence, default 0), limit
    (1..256, default 64), byteLimit (1..4194304, default 1048576).
    Returns revision, entries, nextAfter (null at end), leafId. Pass the returned
    revision and nextAfter for subsequent pages; a changed revision requires
    restarting at after=0. An entry too large for the budget returns an error.
    Pages read canonical indexed nodes without loading the whole session tree.
    Live user message events follow atomic execution-claim/history commit and
    include executionId, historyRevision and historyEntryId.
    Assistant message_end follows canonical history commit; ordinary final replies
    also wait for successful execution settlement. Stream updates remain transient.
    Normal final reply history, envelope and terminal outcome commit together;
    compatibility projection failures do not undo an already committed completion.
    Model/tree/messages read DB history; JSONL is imported once, then projected.
    Stale envelope writes fail with revision conflict; metadata JSON is a projection.
    executionOutcome.kind: completed/failed/cancelled/limited/panicked/uncertain.
    executionOutcome.error: the last model attempt's error, when that attempt failed.
    stopped describes the execution, not proof that external effects are resolved.
    An uncertain effect requires reconciliation, never automatic re-execution.
    Tool completion result: content, status, exitCode; isError derives from status.
    Settled model-tool completions carry historyRevision and historyEntryId,
    linked atomically to the effect result. Uncertain observations remain unresolved.
    Tool status: succeeded/failed/denied/cancelled/timed_out/uncertain.
    A failed tool can be handled by the model within a completed AI execution.
    clear_queue durably cancels queued admissions before clearing the UI queue.
    Queued admissions survive restart but automatic scheduling recovery is pending.
    Worker failures before execution claim stop their unclaimed admissions and
    record rejected_before_claim; repeating operationId returns that stopped receipt.
  threads | sessions             list thread_ID + callsign
    The CLI combines saved session IDs with older on-disk sessions and
    sorts them by recency. JSON output has a 16 MiB limit. For larger
    catalogs, use the host's session_list command to request individual pages.
    CLI tree uses the canonical 256-entry / 512 KiB observer; larger trees
    explicitly require get_history_page. Legacy import fallback is separate.
  who                            callsign + patches + optional --as
  read                           Chat-shaped tape (not the book)
  load                           prefix the model would see (does not append)
  callsign | name TITLE          IFF name; does not change thread_ID
  last / status / export / copy

MANAGE
  id create [--name]             mint idt_ mouth slot
  id list|get|freeze|shard-path|remember
  id bind|unbind|mouths          mouths on a thread (N>1 talk needs --as)
  knw create [--name] [--body|--file] [--steward]
  knw list|get|slice|seal|write [--as] | globalize [--off]
  patch classes|list|wear|drop
  patch wear CLASS NAME --knw    bind a book; skill NAME must be a tool
  bot enqueue|status|wake|round  local queue; exclusive per mouth
  job add|list|run               clock -> enqueue+wake (due)
  board                          threads + tape/patch/mouth counts
  room create NAME               shared TAPE (Grok group). Not a shared book.
  room add IDT                   bind a mouth; talk needs --as
  room say TEXT                  user line, then every mouth takes a turn (Grok group)
  room say --as IDT TEXT         that mouth speaks, then the others reply
  room log | room round
  default model: the shared store's (engine-settings.json, else the first available row)
  A providerMaxOutputTokens entry in engine-settings.json sets the maximum output
  for a model request, for example `{"providerMaxOutputTokens":{"openrouter":256}}`.
  id home IDT                    private 1:1 tape; group turns tagged here
  clone / fork / tree / import
  model / thinking / compact / settings / trust / reload / doctor / models
  allowlist / hotkeys / login / logout
  settings remote_agents full|folder|off   what an agent from another machine may do here
                                 (full: every tool and path; folder: no bash, one folder
                                 only; off: none). Default full.
  settings remote_agents_folder PATH   that one folder. Default the home folder.
  settings file_scope all|folder where the file tools of local sessions reach. Default all.
                                 bash is not limited by it.

  Amazon Bedrock accepts AWS_PROFILE or a profile selected by
  ox-runtime login amazon-bedrock. The session uses that profile for SigV4.
  IAM Identity Center profiles use AWS CLI v2 on PATH and an active AWS SSO login.

PATCH
  Cloth on a thread. One bind row. No nest. No UnitId org.
  iff/callsign is `callsign TITLE`, not patch wear.
  Store: sessions/<thread_ID>/patches.json  schema monolex.loop.patches.v0
  Identity slots: <runtime-root>/identity/identities/<idt_>/
  Knowledge:      <runtime-root>/identity/knowledge/<knw_>/
  load injects knw slices + shard; it does not persist onto the tape.
  bot wake / Exchange / PTY are not this binary.

FLAGS
  --thread <id>           same as --session
  --last                  newest thread
  --json                  machine output
  --model                 a row the signed-in accounts may select (`models`)

JSON threads rows include id, thread_id, title, callsign, messages, model, updated_at.
thread_id == id. callsign == title.

RESOURCES
  Standalone prompt and rpc run in the native runtime. The interactive
  terminal uses the OSOX painter and oxv1-client.
  The shared file authentication backend defaults to ~/.ox/auth/auth.json.
  OX_AUTH_DIR selects the auth directory. OX_HOME supplies its default root.

STORE
  Standalone runtime root: OXV1_RUNTIME_ROOT or ~/.oxv1/runtime.
  <runtime-root>/threads.db holds session metadata and canonical history.
  <runtime-root>/sessions/<thread_ID>/envelope.json is a metadata projection.
  Per-session files include patches.json and mouths.json. The managed host
  selects its own root through the launcher or host --root.
Host operator management: versioned stop_host {boot} on the private same-UID
socket requests existing cooperative shutdown, not confirmed termination.
It requires the current connection and exact boot; no writer grant or force flag.
The ox1 manager verifies process, endpoint and root-custody release separately.
