OXnet — terminal client for the OXnet host

oxv1 settings durability                  show the host root's draft policy
oxv1 settings durability strict           current behavior, no periodic drafts (default)
oxv1 settings durability balanced         save visible partial replies every second
oxv1 settings durability performance      save visible partial replies every five seconds
oxv1 settings durability.flushIntervalMs 750   set custom mode in milliseconds
oxv1 drafts --session UUID               read provisional text without executing a prompt

Critical commits and final replies keep the same rules in every mode.
Draft intervals are targets. The host can lose the latest interval or more if storage stalls.
The policy applies to subsequent turns in the selected root.

oxv1-client send --socket ABS --session ID --sender-kind human|agent --sender-id ID --message-id ID --text TEXT [--mode prompt|steer]
  Submit through an existing session-root socket without occupying the TUI.
  Plain prompts use follow-up admission while busy; steer is explicit.
  Receipt is acceptance, not completion. Unknown delivery is never retried.

oxnet                       open/reopen the current directory's host session
oxn                         short form (existing oxv1 and ox1 launchers also work)
oxnet --new                 create a new host session for this directory
oxnet --session UUID        attach a specific host session
oxnet --fresh-root-descriptor ABS  keyed fresh root from private launch descriptor
oxnet --once 'PROMPT'       print a completed real host answer
oxnet --status              host boot/PID/socket observation
oxnet status                live diagnostic snapshot (does not start host)
oxnet remote observe --socket ABS
                            source-qualified remote journal state; no Host start
oxnet remote manage --socket ABS --expect-boot UUID < request.json
                            one strict remote Management request (128 KiB max)
oxnet remote queue --socket ABS --expect-boot UUID < intent.json
                            one MessageIntent, exact session Writer acquired here
oxnet remote transport --socket ABS --expect-boot UUID < control.json
                            observe/renew/open_pair/query_original/take_query
oxnet remote child --socket ABS --expect-boot UUID < control.json
                            describe/set_catalog/workspace/grants/put_grant/revoke_grant
oxnet remote placement --socket ABS --expect-boot UUID < control.json
                            boot_request/accept_boot for an enrolled portable Host
  Offline transfer: oxnet-runtime snapshot-prepare --root ABS --output ABS --request ABS
  Inspect: oxnet-runtime snapshot-inspect --snapshot ABS
  Fresh paused fork: oxnet-runtime fork-activate --snapshot ABS --target ABS --request ABS
  Receipt: oxnet-runtime fork-query --root ABS --operation UUID
  Planned move: oxnet-runtime placement --help (native signed transitions only).
  Snapshot/fork refuse live source custody and never stop a running Host. Imported
  history and native patch metadata are archives, not restored execution/grants.
  Workspace members use bounded sealed artifacts. Portable identities require an
  independently verified authority receipt at every fresh boot; no timed takeover.
  Remote controls connect only to the named existing local Host. A busy Writer
  refuses without takeover. Queue acceptance is local TX01, not remote delivery;
  unknown sends are never automatically retried. Manage never accepts a Writer
  from stdin: use queue for messages. Child/fork/move readiness remains explicit.
  Machines signed in to the same account (monosystem login) find each other by
  themselves; a Task can name any of them. The remote_agents setting lowers what
  an agent from another machine may do here (full, folder, off; default full).
  A one-shot Host accepts --remote-config ABS (private 0600 ox.remote.launch.v1
  JSON with helper, helper_sha256, admission_ref, startup_intent_id and
  expected_endpoint). A resident service accepts --remote-template ABS and
  creates a fresh startup ID at each boot. Monosystem owns auth/key custody.
  Transport observe reports the registration/key digest for a shared PairPlan.
  open_pair requests the pair. channel_admitted becomes true after the handshake.
  take_query consumes only the named local request result; not_observed does not
  establish absence of the original operation. Gateway deployment is separate.
oxnet resident status       observe the existing host's resident identity and mode
oxnet resident enroll       explicitly enroll one durable OX identity in that host
oxnet resident quiesce --request UUID --grace-ms 30000
oxnet resident export       inert identity metadata, no execution authority
oxnet resident service install --runtime ABS [--remote-template ABS] [--local-runtime ABS]
                            --predecessor-boot UUID records the stopped setup Host.
                            --bind-manager-environment binds an already admitted private
                            OpenCLIs image/store and non-secret paths; account HOME stays.
                            An unconfirmed manual launch record is kept as unknown
                            history; it is not replayed or cancelled.
oxnet resident service start|status|update|stop|uninstall
  On macOS, launchd runs the LaunchAgent in the user's graphical login session.
  Check state and remote_configured with oxnet resident service status.
  A macOS remote sender uses the Keychain for grant proofs.
  On Linux, export OXV1_HOST_ROOT to the service's private directory. Install
  the service once, then run start to enable and start its systemd user unit.
  User lingering starts it at boot before login. For a sender without an OS
  keyring, set "grant_storage": "file" in its remote template.
  Native Windows currently has no OXnet resident service. An x86_64 WSL 2
  distribution running systemd uses the Linux setup.
  See the platform guide for installation, enrollment and status commands.
  https://docs.monolex.ai/guides/oxnet
oxnet resident mode enabled|paused|retired --agent UUID --expected-revision N
                            set the enrolled OX mode using its observed revision
oxnet start                 start/reuse host without opening the TUI
oxnet stop [--timeout SECS]  cancel active work and wait for host exit (default 30)
oxnet restart [--timeout SECS] verify old exit, then start the installed host
oxnet follow [--timeout SECS]  stop an idle host started from another runtime
oxnet logs [--lines N] [--follow]  host stderr tail (100 lines)
oxnet --sessions            first 32 canonical host sessions
oxnet --version             this client and the pinned painter it launches
oxnet login [PROVIDER] [--api-key]  native shared authentication, no host launch
oxnet logout [PROVIDER]     native shared logout, no host launch
oxnet providers             provider IDs, names and login kinds
oxnet logged-in             stored provider IDs, names and credential kinds
oxnet --login / --logout    aliases for login / logout with remaining arguments preserved

For "no authentication configured for openai-codex", run
oxnet login openai-codex-device in the account executing the model. On a
runtime-only server or inside WSL, use oxnet-runtime login openai-codex-device.
Approve the displayed code in a browser and wait for login to finish. Repeat
login for a fresh code if it expires. Check oxnet logged-in (or oxnet-runtime
logged-in) for openai-codex. The native Codex CLI has its own login status.

Shared authentication uses the public OXnet launcher commands above. The private
oxv1-client login/logout/providers/logged-in bridge requires an explicit
OX_AUTH_INVOCATION marker from a compatible painter: selected with its complete
target identity, or standalone with no target fields. Missing or contradictory
metadata refuses before any authentication or host operation. Older painters
must use the public standalone commands rather than an unbound private bridge.
The public standalone commands clear inherited painter invocation/target fields
for their child and execute the adjacent runtime before host/session work.
The runtime's shared ox-auth owns credentials, provider validation and login UI.
Standard input/output/error, exit status and signals are preserved. Explicit
standalone intent preserves the caller's native auth directory/backend.
From the TUI, the exact selected host supplies its config-only auth context;
the native command uses that directory/backend, including after session switches.
Unavailable or mismatched target context refuses instead of changing another
owner. providers and logged-in print tab-separated metadata, not tokens.
OX_AUTH_DIR selects the shared auth directory; no credentials enter client RPC.

For long private data paths, OXV1_ROOT_SOCKET_DIR selects a short absolute
directory for session Root sockets only. Data, auth, HOME and Host sockets stay
in their existing scopes. The directory must fit a compact Root pathname and
the native discovery path-list grammar; invalid explicit values refuse without
falling back. The listener makes the directory when it is missing. Default
legacy fitting socket names stay unchanged. The original data-root claim stays
held across a socket-directory change; an unreachable held Root is not replaced.
The painter discovers both the selected directory and the original directory.
This is cooperative same-user transport separation, not an OS sandbox.

An explicit OXV1_HOST_SOCKET names the Host for launch/RPC. Reconnect to that
endpoint if a read fails. Fresh launch descriptors retain their scoped settings.

Resident commands use the existing native host selected by OXV1_HOST_ROOT.
They never start a host or attach/claim a session. Status reports unavailable
when the host is absent, stopped or unreachable; only a successful native
observation can report resident:null (unenrolled). Enrollment is explicit,
creates an enabled identity once, and subsequently returns that same identity.
Use its agent_id and revision for mode changes. Paused blocks new or resumed
dispatch while running work may finish. Retired is terminal and requires no
unfinished or unresolved work. Unenrolled roots retain legacy dispatch policy.
All commands require resident_lifecycle_v1 from the connected host. Mutations
use that connection's current boot and are sent once. After a lost response,
query status before deciding another command. Readiness is not_assessed: these
receipts do not assert model availability or execution continuation after an OS
reboot. This first slice creates no automatic session-to-resident binding.

Native agent management (also accepted by the IPC client directly):
  oxnet role catalog --socket ABS --session ID
  oxnet role read --socket ABS --session ID --operation ID
  oxnet role preview --socket ABS --session ID --operation ID --role ROLE --text-file ABS [--overrides-file ABS]
  oxnet role submit --socket ABS --session ID --operation ID --text-file ABS --selection-file ABS [--overrides-file ABS]
Role commands connect an existing host. Read uses attachment-only GetOperation
for requested/accepted/applied evidence; other commands acquire the exact writer.
Preview/submit require a new empty root; they never spawn a child or start a host.
Use identical operation, text file bytes and overrides for preview and submit.
Selection file contains the preview result's selection object. Lost replies are
not automatically retried; query the original operation. No prompt text in argv.

  oxnet graph --socket ABS --session ID --operation ID [--after 0] [--limit 32]
  oxnet stop-agent --socket ABS --session ID
  oxnet close-agent --socket ABS --session ID --expected-revision N
  oxnet open-agent --socket ABS --session ID --expected-revision N
These commands never start a host, open the TUI, or access its database.
Graph acquires only an attachment, not a Writer. Pages have limit1..64 and
admission-sequence next cursors; each is a separate read-only snapshot.
Persisted worker PIDs are historical observations, never proof of liveness.
No prompts, histories, credentials or workspace paths are projected.
Mutations acquire a current Writer for the explicit session. Stop-agent selects
up to256 queued/running admissions in one snapshot and reports each result;
it does not close the agent. Signals are not terminal completion receipts.
Close commits a durable admission gate before requesting those cancellations;
partial cancellation failures remain visible and the gate stays closed.
Missing gate is open revision0. Use the returned gate.revision for the next CAS.
An exact CAS retry still needs a current Writer; no request is automatically
retried after a lost acknowledgement. Reopen permits new work, never replay of
old work. Detach/background keeps accepted work running. These CLI receipts do
not claim TUI rendering or broader graph recovery support.

Inside the TUI:
  /help or /hotkeys           supported surface help (not legacy feature claims)
  /session                   same as /client status
  /client help
  /client status
  /client approve ID yes     approve the displayed exact request (or no)
  Escape                    request cancellation; wait for canonical terminal
  /quit                     close this client; accepted host work continues

Initial surface renders committed model/tool steps, not token-level previews.
It reopens history on relaunch; network failure does not silently retry input.
The host owns model and thinking selection; /model refreshes its catalog from
get_host_info on every request, including after a shared authentication change.
Settings/local JSONL resume/images remain outside this adapter's mapped surface.
Interactive login/logout are offered only when the host and native auth command
are bound to the same credential owner. An unknown owner does not enable them.
The UI menu hides unmapped commands; direct invocation fails before legacy handlers.
Startup resource/trust text is not guessed from painter-local files.
Use --session UUID, not a V0 session file. No fallback to V0 runtime.
A registered user service starts its Host. For a manual start, the client runs
the adjacent runtime directly in an independent Unix session and connects
to its socket. Closing the starting terminal leaves the Host running.
A start reuses a running host when it runs this client's adjacent runtime.
A host started from another runtime (an older product-set release) is stopped
and replaced when it serves nobody: no other connection, no resident session, no
active, pending or uncertain work, nothing pinned. A busy one keeps serving
until a later start finds it idle. status reports the runtime it runs.
OXV1_HOST_ROOT defaults to ~/.oxv1/host; auth storage stays unchanged.
OXV1_MODEL selects the model only when creating a new host; unset, the host boots on the shared store's default (engine-settings.json, else the first available row).
Changing it never changes an already-running host's accepted policy.
OXV1_WORKER_EXECUTOR optionally selects in_process or subprocess for a new host.
Omission preserves the existing executor selection and old-host reuse.
New interactive launches do not inject a Bash approval gate. Existing Hosts
retain their explicit approval policy until an owner-controlled replacement.
Subprocess uses the host's live approval authority over a private inherited channel.
An explicit executor must match the running host's declared backend and boot;
otherwise start/launch refuses. Select a separate root or explicitly stop/restart.
Previously accepted operations retain their admitted executor across restarts.
Stop/restart require host_stop capability; old running hosts are never signaled.
Stop cancels active work; undispatched input is retained for later host startup.
Timeout is how long the host may take to finish; a host still there after it is ended.
A host that does not answer and does no work for 20 seconds is woken, then ended,
and start/launch puts a new host in its place. Session data is retained.
Log follow stays on that host file; restart does not retarget it. Ctrl+C exits follow.
