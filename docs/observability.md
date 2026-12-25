[basin]: <glossary/basin.md>
[flow]: <glossary/flow.md>
[flow-reads]: <flow-reads.md>
[follower]: <glossary/follower.md>
[jet]: <glossary/jet.md>
[leader]: <glossary/leader.md>
[metric]: <glossary/metric.md>
[milestone]: <glossary/milestone.md>
[tracing]: <glossary/tracing.md>

# Observability

Use `RUST_LOG` to filter *tracing*[~][tracing] output; the default is
`basinsync=info`. `BASINSYNC_LOG_FORMAT=text|json` selects the representation,
defaulting to `json`. API responses include a generated `x-request-id`.
JSON logs carry it as `request_id`. At least one JSON line of each request that
joins a batch carries both its `request_id` and that batch's `batch_id`, and
one names the *Milestone*[~][milestone] it was published at as `milestone`, so a
request can be traced to its batch and position without joining lines.

`GET /metrics` on the server listener exposes process-local *Prometheus
metrics*[~][metric]. Counters reset at restart; queue counts are
resampled from recovered state, approximately once per second.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `basinsync_http_total`, `basinsync_http_seconds` | `operation`, `status` | HTTP outcomes and handler latency |
| `basinsync_stage_seconds`, `basinsync_stage_total` | `stage`, `operation`, `outcome` | Processing-stage latency and completion outcomes |
| `basinsync_http_inflight` | `operation` | Active handlers |
| `basinsync_stage_inflight` | `stage`, `operation` | Active stages |
| `basinsync_requests_queued`, `basinsync_submissions_inflight` | `operation` | Requests awaiting preparation or a final result |
| `basinsync_submissions_total` | `operation`, `outcome` | `ok`, `rejected`, `failed`, or `abandoned` final-result handling |
| `basinsync_batches_queued`, `basinsync_batches_publishing` | none | Prepared-batch pressure |
| `basinsync_batches_total` | `operation`, `outcome` | Prepared-batch outcomes |
| `basinsync_background_pending`, `basinsync_background_oldest_age_seconds` | `space`, `queue` | Sweeping, marking, freed-node, and promotion queues. A sweep that waits is pending, and has no age until it is due again |
| `basinsync_background_sample_timestamp_seconds` | none | Freshness of the last successful queue sample |
| `basinsync_s3_copy_total` | `status` | COPY attempts; destination verification determines promotion success |
| `basinsync_analogue_buffer_bytes` | `reservoir` | Bytes on disk that the next archive upload has so far |
| `basinsync_leading` | `reservoir` | 1 while this server leads, else 0 |
| `basinsync_followers` | `reservoir` | Connected *followers*[~][follower] |
| `basinsync_behind_milestones` | `reservoir` | Events a *follower*[~][follower] has yet to apply of those its *leader*[~][leader] is known to have published |
| `basinsync_reads` | none | Open *reads*[~][flow-reads] of *Flows*[~][flow] |
| `basinsync_read_replies_total` | `outcome` | Their replies: `feed`, `link`, `empty`, or the error's `code` |
| `basinsync_last_success_timestamp_seconds` | `operation` | Last local Timeline, backup, or archive publication |

Stages include `admission`, `prepare`, `publish` (operation `timeline`, once per
Timeline PUT), and `acknowledgement`, which times each submission from admission
to its final result.

`operation` names the request or batch kind, such as `commit`, `reserve`,
`status`, `kernel`, `promotion`, or `cleanup`; `outcome` uses the
final-result values above. A *Jet's*[~][jet] requests are `deltaflow`. What it
shares with the *Basin*[~][basin] takes a `jet_` prefix, as in `jet_timeline` and
`jet_kernel`, also for `space`; recovery and backup name the Reservoir itself.

Histograms expose `_bucket`, `_sum`, and `_count`. Queue wait runs from submission
to preparation; acknowledgement latency runs from submission to the final
result, excluding body parsing. HTTP latency includes the handler's earlier work.
HTTP cancellation and completion are independent: disconnected clients'
accepted work can still succeed, and its `outcome` still reports that final
result. `abandoned` counts only submissions dropped before any final result.
