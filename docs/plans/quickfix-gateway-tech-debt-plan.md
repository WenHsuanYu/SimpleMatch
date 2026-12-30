# `quickfix-gateway` Technical Debt Assessment & Phased Execution Plan

**Scope:** `GRPC-03` (`P2`), `DATA-06` (`P5`), `TEST-07` (`P5`) in `services/quickfix-gateway`
**Status:** Completed (`GRPC-03`, `DATA-06`, and `TEST-07` all completed and verified)
**Completion Summary:**
- `GRPC-03` (**Completed** — commits `5856cc8d`, `11356463`, `1e9fec5a`, `1772a0e1`): `com.simplematch.proto.*` imports in `src/main/java` are isolated strictly to the gRPC/Kafka edge adapters (`GrpcRiskSubmissionClient`, `GrpcRiskReconciliationClient`, `GrpcTradingSessionCloseClient`, `RiskCommandMapper`, `ProtobufMatchingEventDecoder`).
- `DATA-06` (**Completed** — commit `3b2088f3`): Standard reads and single-row queries across `wal/`, `store/`, and `kafka/` migrated to fluent `JdbcClient`; `DATA-04` batch writes (`batchUpdate`) and `SET LOCAL transaction_timeout` retained on `JdbcTemplate`.
- `TEST-07` (**Completed** — commit `c163c913` + final Batch 2 commit): All 7 multi-scenario test suites (10+ methods each) refactored into JUnit 6 `@Nested` groups with 100% test preservation; naming streamlined in commit `31ce7a20`.
**Baseline (Pre-Execution):** 20 main files imported `com.simplematch.proto.*`; 10 main files referenced `JdbcTemplate` (0 used `JdbcClient`); 0 test files used `@Nested`.

---

## 1. `GRPC-03` (`P2`) — Protobuf Messages Leaking Into Domain / Persistence *(Completed)*

### 1.1 Leakage Inventory

#### Allowed Edge Adapters (Keep Protobuf Here)
- `risk/GrpcRiskSubmissionClient.java` — gRPC stub wrapper
- `risk/GrpcRiskReconciliationClient.java` — gRPC stub wrapper
- `risk/GrpcTradingSessionCloseClient.java` — gRPC stub wrapper

#### Leaking Interfaces & Public Signatures (`risk/`, `matching/`, `store/`, `wal/`)

| Package | File | Leaking Protobuf Symbols / Signatures |
| :--- | :--- | :--- |
| `risk/` | `RiskSubmissionClient.java` | `submitNewOrder(NewOrderCommand)`, `submitCancel(CancelOrderCommand)` |
| `risk/` | `RiskCommandMapper.java` | `public NewOrderCommand toNewOrder(WalRecord)`, `public CancelOrderCommand toCancelOrder(WalRecord)`; imports `Currency`, `EventMetadata`, `SessionState`, `VenueInstrument`, `OrderType` |
| `matching/` | `FinalMatchingEventFixDeliveryPlanner.java` | Consumes `FinalMatchingEventEnvelope` (`MatchingEvent`) directly; imports `Side`, `OrderRested`, `OrderTerminal`, `TradeLeg` |
| `store/` | `FinalFixDeliverySqlValues.java` | `static int sideCode(Side)`, `static Side side(int)` |
| `wal/` | `WalCommand.java` | `record Cancel(String symbol, Side side)` |
| `wal/` | `WalOrderTerms.java` | `record WalOrderTerms(..., Side side, ..., OrderType orderType, TimeInForce tif)` |
| `wal/` | `WalRecord.java` | `public Side side()`, `public OrderType orderType()`, `public TimeInForce tif()` |
| `wal/` | `FixCommandIntent.java` | Imports `OrderType` in compact constructor |
| `wal/` | `DurableIntentStore.java` | Imports `OrderType`, `Side`, `TimeInForce` for `ResultSet` reading (`valueOf`) and SQL inserts (`.name()`) |

> **Hidden Blast Radius in `fix/` & `config/`:** 7 files in `fix/` (`FixOrderSnapshot`, `OrderSessionState`, `FixWireValues`, `FixExecutionReportMapper`, `FixInboundFieldValues`, `FixInboundOrderRejection`, `FixInboundCommandFactory`) and `config/QuickFixGatewayIntegrationConfiguration.java` also import `com.simplematch.proto.v1.{Side, OrderType, TimeInForce}`. `store/FinalFixDeliveryIntentRowMapper` transitively depends on `FixOrderSnapshot`'s `Side` field. Removing Protobuf enums from `wal/` and `store/` requires replacing those 3 shared enums across `fix/` as well.

### 1.2 Persistence & Binary Compatibility

Verified against `V1__create_current_quickfix_gateway_schema.sql` and `V2__persist_fix_command_intents.sql`:

| Table / Store | Actual Stored Format | Compatibility Strategy |
| :--- | :--- | :--- |
| `fix_command_intents` (`wal/DurableIntentStore`) | **SQL `TEXT` enum-name strings** (`side`, `order_type`, `tif`) — **not** binary Protobuf blobs. | Introduce domain enums (`OrderSide`, `OrderType`, `TimeInForce`) with an internal persistence codec inside `wal/` that maps enum values to/from the exact existing strings (e.g., `SIDE_BUY`, `ORDER_TYPE_LIMIT`, etc.). Zero DB migration, zero replay breakage, zero extra allocation. |
| `fix_delivery_intents` (`store/FinalFixDeliverySqlValues`) | **`SMALLINT`** (`1` = buy, `2` = sell; `CHECK (side >= 1 AND side <= 2)`). | Switch `sideCode(OrderSide)` / `side(int)` to the domain `OrderSide` enum using an exhaustive `switch`. Preserves exact integer encoding with zero schema change. |
| `matching_event_inbox` (`store/FinalFixDeliveryInboxStore`) | **`BYTEA` `raw_payload`** (exact Kafka payload bytes) + `SHA-256` hash. | `FinalFixDeliveryInboxStore` never deserializes Protobuf; keep raw bytes untouched. |
| `matching/` (`FinalMatchingEventFixDeliveryPlanner`) | Reads Protobuf `MatchingEvent` from `FinalMatchingEventEnvelope` (calling `.getTradeId().toByteArray()` only for hex formatting). | Keep `MatchingEvent.parseFrom(...)` / `toByteArray()` strictly in a Kafka/edge decoder that produces an immutable sealed domain record (`FinalMatchingEvent`: `OrderRested`, `TradeExecuted`, `OrderCancelled`, `OrderExpired`). Planner and tests stay Protobuf-free; one shallow record allocation per event is negligible compared to the enclosing Postgres transaction. |

### 1.3 Phased PR Roadmap

1. **Phase 1 — `risk/` boundary isolation (lowest blast radius, ~4 files):**
   - Update `RiskSubmissionClient` to accept `WalRecord` (or dedicated immutable `RiskNewOrderRequest` / `RiskCancelRequest` records) instead of `NewOrderCommand` / `CancelOrderCommand`.
   - Move `RiskCommandMapper` usage inside `GrpcRiskSubmissionClient` (package-private edge adapter) and simplify `RiskCommandSubmitter`.
   - **Exit criteria:** Zero Protobuf types in `RiskSubmissionClient` or `RiskCommandSubmitter`.
2. **Phase 2 — `matching/` event boundary (~2–3 files):**
   - Introduce a sealed domain record `FinalMatchingEvent` with a single edge decoder (`fromEnvelope(FinalMatchingEventEnvelope)`).
   - Switch `FinalMatchingEventFixDeliveryPlanner` to consume `FinalMatchingEvent`.
   - **Exit criteria:** Zero `com.simplematch.proto.*` imports in `FinalMatchingEventFixDeliveryPlanner`.
3. **Phase 3 — Shared domain enums across `wal/`, `store/`, and `fix/` (~13 files):**
   - Introduce immutable domain enums (`OrderSide`, `OrderType`, `TimeInForce`) without `*_UNSPECIFIED` leakage where domain invariants forbid it (keep `WalCommand.Cancel` using `Optional<OrderSide>` or sealed context instead of `SIDE_UNSPECIFIED`).
   - Add small, exhaustive persistence codecs in `DurableIntentStore` (exact existing `TEXT` names) and `FinalFixDeliverySqlValues` (`1`/`2` `SMALLINT`).
   - Update `fix/` mappers (`FixWireValues`, `FixInboundFieldValues`, `FixExecutionReportMapper`) and `GrpcRiskSubmissionClient` edge mapper.
   - **Exit criteria:** `com.simplematch.proto.*` imports restricted strictly to gRPC/Kafka edge adapters (`Grpc*`, `RiskCommandMapper`, `FinalMatchingEvent` decoder).

---

## 2. `DATA-06` (`P5`) — Verbose `JdbcTemplate` / `RowMapper` for Standard Queries *(Completed)*

### 2.1 Audit of All 10 `JdbcTemplate` Files

#### Pass-Through Wiring / Facade (No Direct SQL — 4 Files)
1. `config/QuickFixGatewayConfiguration.java`
2. `config/QuickFixGatewayFinalMatchingEventConfiguration.java`
3. `config/QuickFixGatewayOperationsConfiguration.java`
4. `store/JdbcFinalFixDeliveryStore.java` (delegator only)

#### SQL Adapters & Operation Classification (6 Files)

| File | `JdbcTemplate` Call Sites | Eligible for `JdbcClient` | Keep on `JdbcTemplate` (Reason) | `GRPC-03` Synergy |
| :--- | :--- | :--- | :--- | :--- |
| `kafka/JdbcQuickFixFinalMatchingEventQuarantineStore.java` | `:25 update`, `:44 query`, `:62 update` | `:44 query` → `.query(DeliveryPosition.class)` (or simple mapper); `:25`, `:62` optional for uniformity | — | None |
| `store/JdbcGatewayOperationAuditStore.java` | `:21 update` | Optional (write-only single insert; low gain) | — | None |
| `store/FinalFixDeliveryInboxStore.java` | `:18 update`, `:33 queryForObject` | `:33` scalar `byte[]` read; `:18` optional | — | None |
| `store/FinalFixDeliveryIntentStore.java` | `:32 batchUpdate`, `:39 query`, `:55 update`, `:68 queryForObject` | `:39 query` (replaces `FinalFixDeliveryIntentRowMapper` or simplifies binding), `:68` count, `:55` update | **`:32 batchUpdate`** (`DATA-04` batch insert) | **Yes** — `FinalFixDeliveryIntentRowMapper` depends on `FinalFixDeliverySqlValues.side(...)` (`Side`) |
| `store/FinalFixDeliveryProgressStore.java` | `:20 update`, `:31 query`, `:45 query`, `:74 update`, `:75 query`, `:96 batchUpdate`, `:97 query`, `:132 queryForList` | `:31` boolean check, `:45` offset map, `:132` `Integer` list | **`:96 batchUpdate`** (`DATA-04` batch pin); keep `:75`/`:97` `FOR UPDATE` locking queries together if co-locating lock logic | None |
| `wal/DurableIntentStore.java` | `:167 query`, `:174 update`, `:200 update`, `:219 queryForObject`, `:228 query`, `:279 execute` | `:167` optional read (without `FOR UPDATE` or with fluent `.query(...)`), `:219` `EXISTS`, `:228` recovery list | **`:279 execute`** (`SET LOCAL transaction_timeout`) | **Yes** — `:167` & `:228` map via `read(ResultSet)` using `Side`, `OrderType`, `TimeInForce` |

### 2.2 Incremental Strategy

1. **Batch 1 (no `GRPC-03` dependency):** Migrate `JdbcQuickFixFinalMatchingEventQuarantineStore` (`:44` → `JdbcClient.query(DeliveryPosition.class)` with named params), and optionally `FinalFixDeliveryInboxStore` (`:33`). Keep `JdbcGatewayOperationAuditStore` and `FinalFixDeliveryProgressStore` batch writes untouched unless also cleaning up nearby code.
2. **Batch 2 (after `GRPC-03` Phase 3):** Migrate read queries in `FinalFixDeliveryIntentStore` (`:39`, `:68`) and `DurableIntentStore` (`:167`, `:219`, `:228`) to `JdbcClient` so they map directly into domain `record`/enum types.
3. **Rule of thumb:** Do **not** migrate `DATA-04` `batchUpdate(sql, List<Object[]>)` calls or `SET LOCAL transaction_timeout` purely for `DATA-06` style consistency. Do **not** refactor the 4 pass-through wiring/facade files until their inner stores adopt `JdbcClient` as a constructor dependency.

---

## 3. `TEST-07` (`P5`) — Flat Test Classes for Multi-Scenario Suites *(Completed)*

### 3.1 Suite Audit

Scanning `services/quickfix-gateway/src/{test,integrationTest}/` finds **7** classes with **10+** `@Test`/`@ParameterizedTest` methods (and 2 additional large integration tests that are **below** 10 methods):

| Rank | Test Class | Layer | Lines | Methods | Proposed `@Nested` Groupings |
| :---: | :--- | :---: | :---: | :---: | :--- |
| 1 | `FixAuthenticationAdmissionTest` | `integrationTest` | 361 | 12 | `LogonAndCredentials`, `AccountAuthorization`, `CancelOwnershipAndRevocation`, `BrokerValidation` |
| 2 | `AdminKafkaAdmissionClientTest` | `test` | 299 | 14 | `ProfileAndGroupReads`, `CommittedVisibleEnd`, `CrossedOffsetRecheck`, `TopicRecreationAndPartitionExpansion`, `MissingOrInvalidCommits` |
| 3 | `MatchingBacklogAdmissionTest` | `test` | 717 | 18 | `LocalBacklogPolicy`, `NonLocalStrictPolicy`, `DrainAndStallDeadlines`, `QuarantineAndProtectionLog`, `NativeCapacityExhaustionAndFaults` |
| 4 | `MatchingSourceProgressHistoryTest` | `test` | 565 | 25 | `BaselineAndReset`, `OffsetAndTimestampMonotonicity`, `TopicAndOwnerReplacement`, `ExpirationAndFreshness`, `NativeCapacityAndHighWatermarks` |
| 5 | `InboundFixMessageHandlerTest` | `integrationTest` | 1,351 | 29 | `NewOrderBaselineAndForms`, `CancelRoutingAndOwnership`, `IdempotencyAndReplay`, `WalAndPostgresFailures`, `AdmissionPauseAndInterrupts`, `PreWalValidationRejections` |
| 6 | `LiveObservationCollectorTest` *(formerly `LiveTradingSystemObservationCollectorTest`)* | `test` | 778 | 33 | `HealthyAndIdleObservations`, `NativeCapacityAndRingPressure`, `MalformedAndStaleSources`, `DurableQuarantinePreemption`, `CriticalConsumerProgressAndGenerations` |
| 7 | `GatewayOperationalControllerTest` | `test` | 1,256 | 39 | `ExplicitOpenAndAuditAtomicity`, `PreOpenQualificationAndClocks`, `CollectionFailuresAndGenerations`, `QuarantineAndPauseStickiness`, `StalenessAndSessionClose` |

*Large suites under the 10-method threshold (optional / lower priority):*
- `FinalMatchingEventFixConsumerTest` (`integrationTest`, 789 lines, **8 methods**) — only worth nesting if adding scenarios (`RollbackAndReplay`, `TopicPinning`, `QuarantineHandling`).
- `QuickFixCertificationEvidenceTest` (`integrationTest`, 830 lines, **5 methods**) — end-to-end certification scenarios; keep flat unless split by scenario category.

### 3.2 Execution Order & JUnit 6 / Framework 7 Guidance

1. **Quickest wins (pure unit tests, small fixtures):** `AdminKafkaAdmissionClientTest` → `MatchingSourceProgressHistoryTest` → `MatchingBacklogAdmissionTest`.
2. **Small integration test:** `FixAuthenticationAdmissionTest` (verify shared fixture lifecycle before nesting).
3. **Largest pure unit tests:** `LiveTradingSystemObservationCollectorTest` → `GatewayOperationalControllerTest` (move per-group clock/port/source builders into `@Nested`-local `@BeforeEach` methods instead of repeating setup prefixes).
4. **Most complex integration test:** `InboundFixMessageHandlerTest` (do **after** `GRPC-03` Phase 3 if modifying shared `WalRecord`/`Side` helpers so you avoid touching 1,351 lines twice).
