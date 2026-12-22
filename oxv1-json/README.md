# Bounded JSON views

Document owns charged raw UTF-8, token records, decoded strings and sorted key
indexes. The same handwritten grammar first measures counts on immutable input,
then fills exactly sized arenas. Neither pass allocates serde Value trees.
Limits independently cap raw bytes, tokens, decoded bytes and nesting (hard128).
Raw JSON is preserved exactly; Serialize emits Value-compatible normalized key
order, last duplicate key and native serde_json Number semantics. Object indexes
use in-place heapsort, not quadratic sorting or an uncharged map. get_unique
allows typed DTO readers to retain duplicate-field rejection.

```text
Borrowed input -> Reserve raw -> Validate UTF-8
    -> Bounded grammar count pass
    -> Reserve token / decoded string / key-index layouts
    -> Fill pass -> Sort key indexes -> Publish immutable Document
                                      |
                Raw view <------------+------------> Normalized serializer
                                      |
                                      v
                         ChargedText range + shared backing
                         (may outlive Document safely)
```

Small Arc/control/error metadata and SQLite/provider serializer workspaces are
not an OS heap/RSS guarantee. Any retained ChargedText range holds its entire
decoded-string backing, including other strings in that document. Empty/missing
fields therefore should not be used as a proxy for physically freed arenas.
There is no raw pointer escape, mutable document API, repair parser or JSON Schema
validator. Generic JSON and typed DTO duplicate policies are deliberately distinct.

Verify: cargo test --manifest-path oxv1-json/Cargo.toml
Strict lint: cargo clippy --manifest-path oxv1-json/Cargo.toml --all-targets -- -D warnings
Tests compare normalized bytes to serde Value across valid containers, Unicode,
surrogates, finite/overflow numbers, duplicate keys, every truncation and ten
byte substitutions at every position of a nested fixture. Node/text/depth/raw
limits, quota release, cross-document text lifetime and sorted objects are covered.
Feature changes to serde_json number/map semantics require renewed parity proof.
