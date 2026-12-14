# Matching broker progress regression trace

`broker-progress.tsv` is the immutable 191-sample trace from the real Kafka
4.4.0 (RF1) and independent k3s 1.36.1 Lease API component witness in #321.
The production Native driver was exercised at source `00f4883f`, with a
temporary measurement-only patch. See issue comment 7545239165 for the
exact source, fixture identities, patch digest, output proof and cleanup.

SHA-256: `6eced4bbc812c47cc721cfd1e0b52b59dd2ba65e21c2e323fbe422e9a1f7a861`.

Columns: phase, wave, elapsed microseconds, UTC epoch milliseconds,
committed-next, command end, input occupancy/capacity/high-watermark,
output occupancy/capacity/high-watermark, pending inputs, pending
publications, publication capacity, driver-step microseconds, and
observation microseconds. Every appended source command was independently
observed read-committed with its exact offset, key and value. No transactional
control records occurred in the source journal.

The Controller test replays the same observations with an injected clock.
Other owners and Risk/critical consumers are synthetic healthy sources;
prequalification is synthetic. Each scenario starts with a new controller.
The trace remains exogenous even after a policy pauses new orders, so this
does not model feedback from admission to arrivals. Recorded pause duration
ends at the last sample, not at a real operator reopen.

The 2s stall and 4s continuous-backlog bounds are historical component replay values,
not deployment defaults. Both apply in A2 and A3. Those replays retain the 5s source
freshness bound. A3 adds explicitly supplied Native
pressure watermarks for current input/output occupancy and pending counts.
The shared test arms use synthetic boundaries (8/16 ring slots and 8/16
pending counts) solely to prove that the guard is independently effective
before physical exhaustion. The cumulative per-owner high-watermark remains
diagnostic, not a permanent pressure latch. Recovery still requires fresh
caught-up samples below the limits and explicit operator OPEN. These synthetic
limits do not establish a calibrated high-water threshold or a real full-stack
service-level guarantee. A0/A1 are reported independently but equivalent
for this nontransactional source, not independent historical-policy proof.
The separate real Broker `AdminKafkaVisibilityIntegrationTest` exercises all
four Controller arms with an in-flight transaction, the same Topic IDs,
actual zero commits, RU end 1 and RC LSO 0. It verifies that A0 pauses while
A1–A3 remain open. The other source facts and prequalification are synthetic;
this is not a reconstruction of the original deployment failure.

## Five-owner RF3 component trace

`fleet-progress.tsv` captures 171 complete five-owner cohorts (855 of 1,080
measured samples) from run `sm-fleet-cal-f2865fb8a9`, source
`fe70b37f497b9e41b402e39e2378a0256feaad9d`, with temporary Native measurement
patch SHA-256 `a2c67d485f545e74d4bcdbada01aa45b776f83231b740345cfdd89b675afb3bb`.
The measurement-only fixture was removed and the original Native target rebuilt.

Raw trace SHA-256:
`adc9eb5f2d3b19ebf9071e5a0c6ffd6491bf121e77fa05afa6f41851348eea00`.
Selected trace SHA-256:
`ebfd29f9654ef270e14374536b31661995e092f61bda78a83fd42be1844ce514`.

Each row contains phase, wave, and sample index, followed by five owner groups
in partition order. Each group contains relative sample-start and completion
milliseconds, committed-next, command end, input occupancy/high-watermark,
output occupancy/high-watermark, pending inputs/publications, and driver-step
milliseconds. The capacities were 1,024, 1,048,576, and 819,201 respectively.
The native driver processes one atomic command per step. All source records
were nontransactional and independently read back byte-for-byte with
`read_committed`; the physical command end is valid for this trace only.

The real component run used five concurrent Drivers, 400 synthetic books per
owner, three pinned Kafka 4.4.0 brokers with RF3/minISR2, and five independent
15-second Leases on a disposable API-only k3s 1.36.1 fixture. Two healthy
250-IOC rounds (five owners, ten waves of 25) preceded idle-owner stall and
overload controls. All five groups reached committed-next/end 156/156;
775 unique committed-visible IOC cancellations were verified. The two topic
IDs remained XmyHcWyZTXOZG3evd7Jqvg and QFhdN63RTy6KrTOV8X9r6w. All five Lease
UIDs remained unchanged and holders were released.

Healthy cohorts align sample ordinals within each wave. Idle and stall use
one sample per owner at each common observation point. Overload uses the first
and last measured samples per owner per wave; the stalled owner takes one
step while the others drain five. Partial recovery/drain cohorts are not
fabricated. The replay uses the earliest sample start and latest completion
as collection bounds, with individual measured owner completion timestamps.
Risk, critical consumers, and the initial three qualification samples are
synthetic, and the relative clock origin is fixed. This is not a live
Gateway collection or a closed-loop public FIX test.

Measured healthy maximum wave drain was 3.015 s; maximum per-owner query
duration 0.507 s, maximum healthy cohort span 1.469 s, and maximum healthy
driver step 34.186 ms. The observed healthy gap was at most five offsets.
Owner 0 stalled at 101/106, then advanced from 106 to 116 while its source
end grew to 156 (maximum gap 41). Sampled current ring and pending counts
were zero; lifetime input/output peaks were 1/2. Queries paced processing,
so this evidence does not measure an unpaced service-rate or an early
Native pressure threshold.

In both healthy rounds A0/A1 paused once (34.124/34.109 s through the final
sample); A2/A3 stayed OPEN. All arms stayed OPEN on idle. A2/A3 paused at
3.503 s after the first stall report and 2.508 s after the first overload
report, both on the stalled-progress guard. The RF1 trace independently
exercises continuing progress faster than the stall window until the
continuous-backlog deadline expires. Pause duration is only the remaining
trace duration. The 2s/4s bounds and synthetic Native pressure limits remain
test-only. The Local controller uses physical capacity bounds and 8s freshness,
8s stall and 12s continuous-backlog windows, accounting for the bounded
3s collection and 1s fixed delay. See the Gateway README for the timing rationale.
Live full-stack observation budget and final deployment approval remain unverified.
