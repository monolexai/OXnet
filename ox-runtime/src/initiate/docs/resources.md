# Runtime resources

`ox-runtime prompt` runs a standalone turn. `ox-runtime rpc` accepts
JSONL requests on standard input and emits responses and events on standard
output. Both run without a terminal UI. For an interactive session, `ox`
draws the screen and speaks with `ox-runtime rpc`.

Standalone commands store their data under `OX_RUNTIME_ROOT`, which
defaults to `~/.oxv1/runtime`. The native host uses its selected host root.
The launcher defaults to `~/.oxv1/host` and accepts `OX_HOST_ROOT`.

Sign-in is shared through `ox-auth`. Its file backend
uses `$OX_AUTH_DIR/auth.json` when an auth directory is supplied. Otherwise
it uses `$OX_HOME/auth/auth.json`, with `~/.ox` as the default OX home.
`ox-runtime auth-context` shows the selection.

Session metadata and history are committed to SQLite. Standalone per-session
projections and sidecar files live under `sessions/<id>/`. Provider request
and response limits apply to an execution. RPC event-buffer capacity applies
to a connection.
