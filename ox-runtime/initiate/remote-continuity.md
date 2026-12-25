# Remote child continuity (explicit V3)

V1/V2 keep exact registration semantics. A stale, definitely unsubmitted legacy
child fails with a refresh-required result instead of waiting forever.

V3 grants survive transport key/registration rotation only inside the same two
Host boots and placement epochs. Account, device, endpoint, root store, agent,
model, role, tools, workspace, expiry and resource bounds remain fixed. Restart
either Host or move its placement and prepare a new catalog/grant explicitly.
No old grant is promoted. No dispatched-unknown child is resubmitted/refunded.

Preparation uses existing authenticated local Host control, not a model tool:

1. Start/register both Hosts and inspect `remote_child_manage describe` and
   `remote_transport observe`. Describe advertises `same_host_continuity_v3`.
2. Inspect target workspace and prepare a destination. Its `target_host_boot`
   and `target_placement_epoch` come from the actual target HostBinding.
3. Set policy schema to
   `{"ox.remote.child-policy.v3":{"max_remote_depth":"1"}}` (or an explicitly
   bounded descendant depth). Use `remote_child_manage set_catalog` with the
   described `catalog_revision` as `expected_revision` and the complete policy.
   This boot-fenced compare-and-swap changes only future admissions. It neither
   grants remote execution nor changes an accepted operation. A lost reply is
   inspected via Describe; do not replay a stale revision. Catalog updates are
   Host-local and must be prepared again after restart.
4. Create sender grant proof through `monosystem ox-remote grant-proof create`.
   Never export its secret. Install the receiver grant with schema:
   `{"ox.remote.child-grant.v3":{"hosts":{"source_host_boot":"SOURCE_UUID",
   "target_host_boot":"TARGET_UUID","source_placement_epoch":null,
   "target_placement_epoch":null},"max_remote_depth":"1"}}`.
   All ordinary grant fields/ceilings and the public proof hash are still
   required. Grant ID/revision is immutable; revocation stays receiver-owned.
5. Run native maintainers continuously, using owned0600 peer selection files.
   The model selects the prepared destination and narrower credits only; it
   never supplies Host identities, proof or scope.

A renewed channel can obtain a fresh preview while credit is still reserved.
The child ID, immutable contract and reservation ID do not change. Once the
source marks Submit, recovery is Query/Cancel of that original only. Lost
responses and unobserved targets never become permission to execute twice.

`child_activity.first_failure` retains bounded fixed-class diagnostics through
helper replacement; `last_failure` remains the latest observation. These are
observations, not execution receipts. Verify receiver admission, terminal result,
source join and settled credit independently. `remote_child_ready` is not a
completion signal; actual channel admission is also not child execution.

Build only the selected Host/helper, run the already-built checks separately,
then publish/install and perform real-use acceptance. This package does not
replace the product aliases of 02 and ox or start a service.

## Return hops and headless sender custody (Host0.1.2 / helper0.5.58)

Explicit V3 child work can originate at either end of the same authenticated
pair. Each direction needs its own prepared catalog, receiver grant and sender
proof. Pair initiator/responder roles do not create execution authority. Legacy
V1/V2 and ordinary message/query direction retain their previous behavior.
Describe advertises `bidirectional_child_v3`; prepare both Hosts with this
capability before allowing a remote node to delegate back to its peer.

On a Linux sender without an admitted OS keyring, explicitly choose file custody
for new task grant proofs:

```
monosystem ox-remote grant-proof create --grant-id UUID --revision 1 --file-storage
monosystem ox-remote grant-proof status --grant-id UUID --revision 1 --file-storage
monosystem ox-remote grant-proof delete --grant-id UUID --revision 1 --file-storage
```

Use `"grant_storage":"file"` in that Linux Host's private launch configuration
or immutable launch template. The option survives native helper renewal and
selects only the fixed vault child's durable operations. It neither forwards
arbitrary environment nor changes the account-token storage policy. Default
behavior stays unchanged; macOS Host file custody is rejected. An existing vault
slot cannot change backend: do not treat the flag as migration or a retry of an
uncertain create. Keep the original grant/revision and inspect its native status.

A cancellation acknowledgement alone is not a result. Repeating the same native
cancellation after a receiver has sealed its terminal result returns that exact
result, allowing the original source join and accounting to finish once.
