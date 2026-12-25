# WAL Disk Watermarks: Sizing, Warning, and Write Backpressure

In service mode each LogStore node stages WAL data on a local disk/PVC
(`woodpecker.storage.rootPath`) before it is uploaded/compacted to object storage.
If that disk fills, appends fail with `no space left on device` and clients see
opaque timeouts. Woodpecker monitors the WAL disk and applies three stages
(`woodpecker.logstore.diskWatermarkPolicy`):

| Stage | Range | Default | Behaviour |
|---|---|---|---|
| Soft (`softThresholdRatio`) | `ratio == softThresholdRatio` boundary | 0.80 | Rate-limited WARN log + `backpressure_state=1`. Writes still accepted. |
| Throttle | `softThresholdRatio < ratio < hardThresholdRatio` | ramps 0%→100% | New appends are rejected with a **retriable** error with a probability that ramps linearly from 0% at soft to 100% at hard (`logstore_write_reject_probability`). Each append is an independent coin flip, so writers slow down proportionally to disk pressure instead of hitting a hard cliff. Controlled by `throttleEnabled` (default `true`); when `false`, no rejections happen until the hard watermark. |
| Hard (`hardThresholdRatio` **or** `minFreeBytes`) | `ratio >= hardThresholdRatio` or `free <= minFreeBytes` | 0.90 / 1GB | New appends always rejected with a **retriable** error (`logstore local disk above hard watermark`, code 2007). Clients treat it as a transient rate-limit and retry. Applies regardless of `throttleEnabled`. |

The usage ratio is `used/(used+free)` with `free` = space available to the process
(df semantics — on ext4 this excludes root-reserved blocks). Sampling runs every
`sampleInterval` (default 10s); recovery clears the gate on the next sample after
usage drops below the thresholds. Reads, segment fence/complete/compact/clean are
never gated — those operations free disk.

## Config notes

- `throttleEnabled` (default `true`) turns the probabilistic throttle band on or
  off. When `true`, appends between soft and hard are rejected with probability
  `(ratio - soft) / (hard - soft)`. When `false`, the policy behaves as a
  two-stage warn/block gate: nothing is rejected until the hard watermark (or
  the `minFreeBytes` floor) is reached.
- If `hardThresholdRatio <= softThresholdRatio` the throttle band is empty (no
  ramp is computed); only the hard rule can reject.

## Metrics to alert on

- `woodpecker_server_logstore_disk_usage_ratio{node_id,path}` — alert at >= 0.80
- `woodpecker_server_logstore_disk_free_bytes{node_id,path}` — alert near `minFreeBytes`
- `woodpecker_server_logstore_write_backpressure_state{node_id}` — 0 normal / 1 warn / 2 blocked
- `woodpecker_server_logstore_write_rejected_total{node_id,reason="disk_pressure"}` — rejection rate
- `woodpecker_server_logstore_write_reject_probability{node_id}` — current reject probability (0..1) applied by the throttle stage

## Sizing the PVC / tuning retention

Size each service node for the WAL it receives while waiting for compaction and
[compacted-file cleanup](../compacted_file_cleanup.md), plus compaction headroom.
If compaction stalls, budget for the backlog until truncation, retention expiry
and reader progress allow GC. The default retention period is 72 hours.

Before reaching for any remedy below, confirm the space is actually held by live
instances. A Milvus instance whose Woodpecker data was never reclaimed — the node was
down when the delete went out, or the control plane skipped the cleanup step — keeps
occupying the PVC, and none of the options below will free it:

```bash
curl -s http://localhost:9091/admin/instance/data \
  | jq '.instances[] | {root_path, size_bytes, active_processors, last_modified_ms}'
```

An instance with `active_processors: 0` and a `last_modified_ms` long in the past, which
the control plane no longer knows about, is stranded rather than merely idle. See
[Instance Local Data](../../common/http/README.md#instance-local-data) for how to confirm
that across every node and reclaim it.

If the usage is genuine and nodes sit above the soft watermark in steady state, either:

1. **Expand the PVC** (preferred for sustained higher ingest), or
2. **Scale out logstore nodes** — new nodes bind fresh PVCs, quorum selection
   places new segments on them, and the pressured node drains naturally as its
   existing segments compact to object storage and get reclaimed, or
3. **Lower `woodpecker.logstore.retentionPolicy.ttl`** only if a shorter replay
   window is acceptable. This can advance GC of both local files and objects.
   Healthy compaction already frees local WAL during retention.
4. Reduce ingest (upstream rate limiting).

To disable write rejection entirely and keep only the warn stage, set
`throttleEnabled: false`, `hardThresholdRatio: 1.0`, and `minFreeBytes: 0`;
`enabled: false` disables watermark monitoring entirely.
