# Codex sources in OX

These files come from OpenAI Codex release `rust-v0.154.0`, commit
`6b9826e3aa83b1a5947db50f4332cb9c65f1b340`. The upstream
[LICENSE](LICENSE) and [NOTICE](NOTICE) accompany them. [Upstream source](https://github.com/openai/codex/tree/6b9826e3aa83b1a5947db50f4332cb9c65f1b340)

| Local files | Upstream paths | Use in OX |
| --- | --- | --- |
| `sandbox/*.sbpl` | `codex-rs/sandboxing/src/` | The macOS sandbox of `OX_SANDBOX` includes the two original Seatbelt policy files. |

Run `shasum -a 256 -c SOURCES.sha256` from this directory to verify the
upstream files and notices.
