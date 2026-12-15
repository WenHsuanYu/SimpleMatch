# Local Matching runtime metrics adapter

`native-exporter.py` is a Python 3.11+ standard-library-only HTTP exporter for the
optional Local monitoring stack (#322). It reads the existing five
`matching-N.matching-headless:8081/runtime-metrics.json` endpoints in parallel and
publishes `/metrics` on port `9109`. The status JSON comes from the Native
out-of-band observation writer; neither Matching nor Gateway calls this exporter.

The adapter has a 16 KiB document limit, 8 KiB HTTP header limit, a one-second
per-source deadline and a two-second scrape deadline. It checks fixed partition
and process-owner identities, schema versions, enumerated states, ring bounds and
JSON field types. Invalid or unavailable partitions expose only
`simplematch_matching_source_up{partition="N"} 0`. They do not replay an old
measurement. Concurrent scrapes receive HTTP 503 instead of duplicating IO.

All metrics are gauges with the prefix `simplematch_matching_`.
The dashboard contract uses `source_up`, `updated_at_epoch_ms`,
`input_ring_occupancy`, `output_ring_occupancy`, `pending_publications`,
`pending_publications_capacity` and `next_commit_offset`. The ratio of pending
publications to their Native-configured capacity is diagnostic pressure, not an
admission threshold. The adapter rejects pending counts above their respective
input Ring or publication capacities, rather than graphing impossible values.
Additional gauges report each ring's capacity and high watermark, pending
inputs, the highest contiguous completed offset, and independent runtime-ready,
partition-open, ownership and recovery flags.
Absent or null optional offsets omit the sample; missing required fields
invalidate the partition. The only label is the fixed `partition` (0 to 4).
Session, Pod UID, incarnation, artifact identity and image digest are never
exported. Source availability and runtime readiness do not prove freshness,
confirmed ownership, recovery or Gateway admission permission. Next commit
offset is a runtime observation, not a broker-committed offset.

The focused loopback HTTP regression suite in `tests/native_exporter_test.py`
protects the ongoing exporter contract, including the required publication
capacity field. Run it using the command in the overlay README. The former
one-off stack-smoke harness remains retired. Refer to #322 for deployed
evidence and its limitations.
