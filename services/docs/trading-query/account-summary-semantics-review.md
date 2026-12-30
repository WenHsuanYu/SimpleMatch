# Account Summary and Daily Capacity

Trading Query projects Account-owned facts; it never owns admission, reservation,
position or cash authority. The two reads deliberately describe different data.

## Reservation summary

`GET /api/v1/accounts/{accountId}/summary` returns the selected fields of the last
successfully applied reservation lifecycle event for the Account. Its reserved
amount, remaining quantity, state and reason describe one reservation, not the
sum of all reservations or a rejection of the Account itself. Its observation
timestamp is not an authoritative account-wide revision. Neither an absent summary
nor a reservation event establishes account opening status.

## Daily buy capacity

`GET /api/v1/accounts/{accountId}/capacity` returns the latest applied full
Account-owned daily limit snapshot for the configured trading day. It requires
an explicit Account Grant before reading Query-owned PostgreSQL. The data contains
AccountID, trading day, revision, approved, reserved, utilized and available
notional, source event ID and source update timestamp. Notional amounts are
decimal strings with four fractional digits, preserving the exact
`NUMERIC(38,4)` aggregate range rather than narrowing it to signed 64-bit units.

[AccountLimitLedger](../../account-service/src/main/java/com/simplematch/accountservice/authority/AccountLimitLedger.java)
owns the invariant `available = approved - reserved - utilized`.
[AccountAuthorityTransitions](../../account-service/src/main/java/com/simplematch/accountservice/reservation/AccountAuthorityTransitions.java)
reserves buy notional and sell inventory under existing transactions. A buy fill
moves the corresponding reservation into utilized notional with execution-price
adjustment; release restores only unused reserved authority. Sell operations do
not replenish daily buy capacity. Cash balances, settlement, funding and withdrawal
eligibility are outside this contract.

For example, reserving 200 against an approved 1,000 leaves 800 available. Filling
at that reserved notional leaves 200 utilized, zero reserved and 800 available,
not 600. Actual order admission still requires Account's atomic reserve operation.

## Publication and projection

Account inserts a capacity-only `AccountLifecycleEvent` in its existing outbox
inside the same transaction as a daily limit insert or update. The snapshot
carries the AccountID and trading day and the source ledger revision, not a
reservation ID or a synthetic Query-local version. Reservation lifecycle events
and the Reserve RPC keep their original meaning. Both events use the existing
`account.lifecycle` topic and Account key; no additional CDC pipeline is needed.

Query applies capacity snapshots to its separate Account/day projection, checks
the Kafka key against the capacity event's AccountID and uses the existing
transactional inbox, payload identity and checkpoint. An initial full snapshot
may establish an existing ledger revision; subsequent new events must advance
by exactly one revision on the same source. Exact retries use the inbox contract;
a conflicting event, skipped revision or source mismatch rolls back, records
recovery-required state and stops consumption without acknowledging the failed
offset. A previous day's snapshot cannot establish the selected day's capacity.

Data and recorded freshness share a short repeatable-read snapshot.
`NO_GAP_RECORDED` does not prove source catch-up or immediate authority.
The source timestamp and revision identify the applied ledger state, not an
account-wide or cross-day ordering. External publication and strict client
monotonicity across response races, replicas or restores remain separately
approved contracts.

## Initialization boundary

An actual Account limit insertion publishes its initial snapshot even before
reservation activity. Query does not synthesize capacity from configuration,
reservation summaries or old-day amounts. No snapshot for the selected day
returns the same 404 as a denied Account; missing selected-day authority fails
closed. Direct SQL fixture or legacy limit insertion without outbox publication
does not establish capacity in Query. The authorized new-session initialization
and deployed two-session proof belong to #383 and #387 respectively.

See [Trading Query](README.md), [security specification](security-external-access-spec.md)
and [open decisions](security-decision-register.md).
