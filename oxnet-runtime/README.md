# OXnet runtime

`oxnet-runtime` runs standalone agent sessions, JSONL RPC and the native OXnet
host. The interactive `oxnet` and `oxn` launchers use the shared OSOX terminal
painter with `oxv1-client`.

## Commands

```sh
oxnet-runtime models
oxnet-runtime login openai-codex-device
oxnet-runtime logged-in
oxnet-runtime prompt "hello"
oxnet-runtime status --session <id>
```

Run `oxnet-runtime --help` for subcommands or run it without arguments for its
runtime guide. `auth-context` reports the selected auth backend and path.
The xAI adapter in OSOX uses xAI's public OAuth client identifier.

## Storage and limits

Standalone sessions use `OXV1_RUNTIME_ROOT` or `~/.oxv1/runtime`. The runtime
stores metadata and history in `threads.db` and projects session metadata to
`sessions/<id>/envelope.json`. The managed host uses its own selected root.
Shared file authentication defaults to `~/.ox/auth/auth.json`. Set
`OX_AUTH_DIR` to select an auth directory or `OX_HOME` to select its default
parent. See [runtime resources](src/initiate/docs/resources.md).

```sh
oxnet-runtime settings event_buffer_bytes 16777216
```

Event-buffer capacity applies to the RPC connection.

## Durability settings

Use `oxv1 settings` for the managed host. The default host file is
`~/.oxv1/host/settings.json`. An explicit `OXV1_RUNTIME_ROOT` takes precedence
over `OXV1_HOST_ROOT` for the forwarded commands. For standalone operation use
`oxnet-runtime settings` and `oxnet-runtime drafts` in the same runtime root.

```sh
oxv1 settings durability
oxv1 settings durability balanced
oxv1 settings durability performance
oxv1 settings durability.flushIntervalMs 750
oxv1 settings durability.flushIntervalMs
oxv1 drafts --session SESSION_ID
oxv1 settings durability strict
```

The custom interval command stores the following in the existing settings file.

```json
{"durability":{"mode":"custom","flushIntervalMs":750}}
```

| Mode | Visible response draft | Intermediate session file |
| --- | --- | --- |
| `strict` or absent | No additional draft | Existing dispatch and reader behavior |
| `balanced` | Every 1,000 ms | Batch for up to 1,000 ms |
| `performance` | Every 5,000 ms | Batch for up to 5,000 ms |
| `custom` | Positive `flushIntervalMs` | Same interval |

Changing the interval selects custom mode. Presets use fixed intervals. Use
`durability.mode` to inspect the mode. Subsequent turns pick up changes without
restarting the service. Direct readers and terminal publication wake file work early.
The interval is a scheduling target. Disk stalls, a failed write or power loss can
leave a longer gap. No mode relaxes prompt admission, tool intent or outcome,
or final answer commits.

Periodic saving adds visible text to `threads.db` while a model attempt streams.
It excludes thinking and tool argument events. The drafts command prints JSON
with attempt and execution IDs, provisional text and the abandonment flag.
Reading never resumes work. A settled response removes its provisional chunks.
An interrupted attempt can retain its saved prefix after recovery. Returning to
strict stops new checkpoints on subsequent turns and leaves interrupted drafts
available. Treat the database as containing potentially sensitive response text.
