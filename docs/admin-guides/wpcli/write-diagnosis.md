# Diagnose the current WP write path

Use a wpcli binary built from this revision. This is an on-site, read-only check
of current WP service evidence. It works without Prometheus, Jaeger or Loki and
does not alter data, flush writers or repair replicas.

```bash
# Reuse your existing WP service connection and node-admin mappings.
wp --context local diagnose --scenario write --window 30s --interval 1s \
  --max-writers 16 --budget 1m -o json > write-report.json

# Current disk policy/admission only; progress rules remain inconclusive.
wp --context local diagnose node-0 --scenario write --mode snapshot
```

With no node argument, the command inspects all discovered nodes, within
`--max-nodes`. If the writer count exceeds `--max-writers`, it reports partial
coverage. Increase a limit deliberately or narrow the target; a truncated list
cannot establish that omitted writers are healthy. `--window` samples starting
now and does not retrieve incident history.

Read `collection_status` and `coverage_gaps` first, then inspect each finding:

| Finding | What it means | What to inspect next |
| --- | --- | --- |
| Append `suspected_stall` | The same operation persisted without matching-log completions | Its `operation_id`, `ops show`, and matching completion counters |
| Append `conflicting` | The operation stayed pending while same-log work completed | The particular operation may still be slow; aggregate progress cannot clear it |
| Flush `observed_buildup` | Buffer bytes or queued tasks grew while sampled | The same node/log/segment's writer details; incoming load versus downstream capacity |
| Flush `no_durable_progress_observed` | A nonempty queue persisted without durable entry advance | Matching `file.flush` operations and backend-specific evidence; this is not proof of fsync/disk failure |
| Flush `queue_saturated` | The queue was at its own capacity in every sample | Whether durable entries advance despite queue pressure; a busy queue is not automatically a stalled writer |
| `observed_admission_pressure` | Deployed policy and admission state report warn/blocked | Exported watermarks, current configuration and rejected writes/client errors |
| `inconclusive` | A required signal, identity, version or complete live window is missing | The finding's explicit gaps and `next_read_only_checks`; missing is not healthy |

For example, `queue 2→2/8`, `buffer 1024→1024 bytes`, `durable entry 5→9`
shows durable progress. A `file.flush` operation visible throughout that interval
does not establish that the entire writer is stalled. Conversely, a full queue
and durable progress can coexist: pressure is observable even though work still
completes. The command does not convert either case into a p95/p99 latency claim.

## Optional replica comparison

The WP service context selects nodes. A separate, explicitly selected WP-client
metadata namespace supplies a log's segment quorum. For Milvus, use that Milvus
instance's WP-client metadata prefix, not the WP service's own metadata prefix.

```bash
wp --context local diagnose --scenario write --window 30s \
  --log-name YOUR_LOG_NAME --segment 0 \
  --etcd http://127.0.0.1:2379 --meta-prefix YOUR_WP_CLIENT_PREFIX \
  -o json > replica-report.json
```

Existing etcd TLS/auth flags apply. The command reads two exact keys in one
read-only transaction, retains the revision and configured `es/wq/aq`, then
compares the selected segment's loaded writers across discovered replicas.
Writer detail collection is narrowed to that log/segment; append checks remain
node-level. Missing metadata does not fall back to another namespace.

`suspected_replica_lag` means a replica stayed behind while peers advanced, or
its gap grew. Fewer observed loaded writers than `wq`/`aq` means the observation
is incomplete; it does **not** prove writes or reads lost quorum. Sealed/unloaded
segments and idle positions do not establish a live write fault. API snapshots
are non-atomic and cannot establish client acknowledgements or prove a tenant
association merely from matching numeric log IDs.

```bash
# Further read-only quorum position check, with the same metadata selection:
wp --context local logstore lac YOUR_LOG_NAME 0 \
  --etcd http://127.0.0.1:2379 --meta-prefix YOUR_WP_CLIENT_PREFIX
```

Exit 0 means evaluation completed, including inconclusive findings. Add
`--fail-on-findings` for exit 8 on warning/critical findings. Required collection
failures, cancellation and budget exhaustion retain the JSON report and have
their own exit codes. Original focused `stuck-write`/`stuck-read` scenarios stay
compatible with the standalone tool. Expanded source/stage correlation belongs
to that tool; historical metrics, traces and logs are outside this native command.

See the [full rule contract and limits](https://github.com/zilliztech/woodpecker/blob/master/cmd/wpcli/diagnosis/README.md).

## Recover a blocked OpenWriter

Use this procedure when the client repeatedly fails to fence or complete an
**Active** service segment. The new writer starts its Auditor only after opening.
An existing Completed segment stalled in replay needs a separate investigation.

### Identify the failed decision

1. Locate the failing client and log using the C10 alert or the client log
   message `failed to fence all active segments`. Check the exact log namespace,
   log name, log ID and segment ID. One open can process multiple Active segments.
2. Group the client's `Segment replica RPC failed` and
   `Replica finalized but does not locally cover target LAC` records by attempt,
   node and `targetLAC`. Save all attempts, including any change in target.
   With the coverage check installed, `Cannot publish completed segment`
   gives the finalized and qualified counts.
3. A lock failure calls for checking writer ownership. A transport failure calls
   for checking access to the original node with automatic opens paused.
   The OpenWriter histogram counts for `operation="complete"` can help
   distinguish these other outcomes.

| Metric and result | Interpretation |
|---|---|
| `woodpecker_client_open_writer_quorum_latency_count` with `no_coverage` | A quorum recorded the boundary but no successful reply covered it |
| `woodpecker_client_open_writer_replica_task_latency_count` with `invalid_lac` | A replica reported an alignment error. Inspect the actual footer before concluding there is a conflict |

These two series require a client with the new coverage check. They count
attempts across logs. Use the client logs to tie them to a specific segment.

### Preserve evidence and inspect replicas

Coordinate with the owner to pause repeated opens on the affected log and
ensure only one writer can resume. Preserve the original volumes, metadata
revisions and logs before replacing pods or disks. Run the following read-only
commands with the application's metadata prefix, WP context and storage location.

Read `completion_target_lac` from the Active segment with `wp meta segment show`.
The service writer pins this target before sending Complete. Each new
OpenWriter fences again and reuses the pin, even if Fence reports different
local tails. While the segment is Active, `lastEntryId` stays at `-1` and
does not identify the target.

If the field is absent, the next open runs target selection again. A legacy
client may have finalized a replica without recording the target in metadata.
Check prior Complete attempts and existing footers. If a previous Complete
may have reached a replica and the decision is unclear, keep automatic opens
paused and escalate. The example below assumes a verified target of 1.

```bash
LOG=my-channel
SEG=7
wp --context "$WP_CONTEXT" node list --strict
wp_meta() {
  wp --context "$WP_CONTEXT" "$@" --etcd "$ETCD_ENDPOINTS" --meta-prefix "$META_PREFIX"
}
wp_meta meta segment show "$LOG" "$SEG"
TARGET=1  # Replace with the verified completion target.
wp_meta segment probe "$LOG" "$SEG" --from-entry 0 --max-entries 2 \
  --bucket "$BUCKET" --root-path "$ROOT_PATH"
wp_meta segment inspect "$LOG" "$SEG" --target-lac="$TARGET" \
  --bucket "$BUCKET" --root-path "$ROOT_PATH" -o json
wp_meta meta segment show "$LOG" "$SEG"
```

Compare both revisions and repeat the survey if metadata changed. Probe the
suspect entry separately for a longer segment. The probe measures readable
positions. Use the same explicit bucket and root path for every replica.
Target inspection requires both flags and a separate admin endpoint for
each member. Use direct pod addresses or one port-forward per pod. A node
with a wildcard listener also needs a matching member ID from `/admin/node/status`.
Target inspection starts at block zero and follows server pages automatically.
An explicit `--max-blocks` limits the total blocks inspected per replica.
The CLI stops requesting new pages for a replica after `--timeout`. Changed
files, missing pages and incomplete scans leave the result uncertain.
A local footer can record a LAC past the end of the data. It does not
establish object publication.
Use `--target-lac=-1` only for a recorded empty target. Check for a physically
empty finalized replica as well. A nonempty replica can cover `-1` in the
survey but cannot compact an empty segment. Omitting the flag runs the normal
reader inspection.

| Evidence | Action |
|---|---|
| At least Aq matching footers, including one verified prefix through the target | Check for a lost RPC reply or metadata update. Recheck the state and target before a controlled reopen |
| A full verified prefix with no readable footer | Preserve this volume and restore access so the writer can retry Complete at the pinned target |
| Only short copies, unknown surveys or fewer than Aq finalizations | Restore access to the original replicas. Repeat incomplete scans without a block limit and increase `--timeout` if needed. Check backups if the volume was lost |
| A conflicting footer or different targets across opens | Keep writes paused. Escalate with the metadata revisions, all attempts and volume snapshots before attempting another open |

Exit 0 means the surveyed files satisfy the checks. Exit 8 means incomplete
evidence or insufficient matching copies. Exit 9 signals a conflicting footer.
An unreachable node, a bounded walk or missing local data cannot establish loss.
A physical snapshot can never certify a live quorum or authorize metadata edits.

### Restore and validate

Restore the original endpoint and volume under normal ownership controls.
If the volume is gone, validate the identity, range, checksums and recorded
decision of a backup in isolation before coordinating restoration. Escalate
if no verified source exists. Keep the original evidence intact.

Once a quorum and a covering replica are reachable and the evidence agrees, use a
client that honors the pinned target for one controlled reopen. For example,
if two replicas finalized at 1 but their data ends at 0, restore the copy
containing entry 1. A successful Complete still requires a finalized quorum
and at least one successful reply covering the target.

If the original target cannot be recovered, preserve the evidence and
escalate. Only consider an [offline target correction](../../wp-meta-cli.md#correct-a-pending-completion-target)
after independently verifying the application recovery point, truncation
frontier, replica data and immutable footers. Lowering or clearing a target
can discard acknowledged entries. Changing the target leaves the segment
Active and cannot rewrite a footer, restore data or clear server reader caches.
Never infer a safe lower LAC from the surviving pair alone.

After recovery, verify that the segment reached Completed or Sealed with
`lastEntryId` equal to the verified target and `completion_target_lac` cleared.
Confirm WAL replay, a successful append and read in the next segment, and
eventual sealing. Check that the alert clears and failures stay flat before
resuming the workload.
