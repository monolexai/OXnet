# ox-runtime

`ox-runtime` runs the service of OX, JSONL RPC and standalone agent sessions. The
interactive `ox` draws the screen and speaks with it.

## Commands

```sh
ox-runtime models
ox-runtime login openai-codex-device
ox-runtime logged-in
ox-runtime prompt "hello"
ox-runtime status --session <id>
```

Run `ox-runtime --help` for subcommands or run it without arguments for its
runtime guide. `auth-context` reports the selected auth backend and path.
The xAI adapter uses xAI's public OAuth client identifier.

## Storage and limits

The managed host keeps its conversations in `OX_HOST_ROOT` or `~/.ox/host`, a
standalone session in `OX_RUNTIME_ROOT` or `~/.ox/runtime`. Where an earlier
version made `~/.oxv1/host` or `~/.oxv1/runtime`, that folder stays in use. The
runtime stores metadata and history in `threads.db` and projects session metadata
to `sessions/<id>/envelope.json`.
Shared file authentication defaults to `~/.ox/auth/auth.json`. Set
`OX_AUTH_DIR` to select an auth directory or `OX_HOME` to select its default
parent. See [runtime resources](src/initiate/docs/resources.md).

```sh
ox-runtime settings event_buffer_bytes 16777216
```

Event-buffer capacity applies to the RPC connection.

## Durability settings

Use `ox settings` for the managed host. Its file is `settings.json` in the
folder of the conversations. An explicit `OX_RUNTIME_ROOT` takes precedence
over `OX_HOST_ROOT` for the forwarded commands. For standalone operation use
`ox-runtime settings` and `ox-runtime drafts` in the same runtime root.

```sh
ox settings durability
ox settings durability balanced
ox settings durability performance
ox settings durability.flushIntervalMs 750
ox settings durability.flushIntervalMs
ox drafts --session SESSION_ID
ox settings durability strict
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
