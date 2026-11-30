# Matching CommandSession Deepening 與 Admission Correctness

狀態：**設計已確認；尚未實作、尚未驗收**。
確認日期：2026-11-28。設計來源基準：`3997b4da96dec6c6b68e4007de53f67dad3efa62`。
使用者已確認 Grill with Docs Q1–Q26；此確認授權設計文件，不授權實作、提交或部署。
架構決策見 [ADR 0014](../adr/0014-matching-command-tracking-before-publication.md)。
領域術語見 [GLOSSARY.md](../../GLOSSARY.md) 與 [CONTEXT.md](../../CONTEXT.md)。

## 1. 範圍與不可變契約

04A 是 behavior-preserving refactoring；04B 是獨立的 admission correctness 改善。
04A 驗收完成後，才以其實際原始碼為基準設計落地 04B。兩者各自保存 baseline、測試、
診斷差異與審查證據；不得以 04B 修復掩蓋 04A 的行為回歸。

維持 [ADR 0009](../adr/0009-kafka-journaled-lmax-matching.md)、
[ADR 0010](../adr/0010-fixed-matching-fleet-and-admission.md)、
[ADR 0011](../adr/0011-native-disruptor-sequencing.md) 與
[ADR 0012](../adr/0012-atomic-kafka-publication-with-downstream-convergence.md) 的既有邊界：

- Kafka assigned partition 為權威 journal；此 2026-11-28 設計的
  behavior-preserving 04A 基準採 15 owners 與 pinned trading session identity。
  後續 accepted ADR-0018 已將全域目標改為 5 owners、每 owner 400 books；
  原 15-owner 假設不是新工作可直接繼承的不可變目標，實作前必須另行校準 profile。
- 保留雙 SPSC Rings、單一 ingress producer、單一 Matching Writer、Core 的固定容量及無 I/O、無新增配置/鎖契約。
- 保留 Kafka at-least-once、ACK-before-commit、contiguous completion、deterministic replay、
  wire bytes、event/trade identity、output ordering、PVC schema、readiness/status 與外部協定。
- 不改 Gateway Operational Admission、Lease deadline、external-effect admission、broker fencing、
  Strict P0、Kafka Transactions、Command Completion Protocol、Order Book 演算法或 Disruptor primitives。
- ADR 0012 的 atomic publication 是已接受但未啟用的設計要求；本次不宣告該要求或 Strict P0 已實現。
- 不新增 hot-path allocation、lock、virtual dispatch、Thread、Ring、Kafka operation；
  不以原有 Core 無配置契約誤稱整個 ingress 原先無配置。
- 不修改 canonical cluster/registry、secrets、現行 CI 或靜態分析政策。不新增 branch/worktree，不 push。

## 2. 現況證據與問題定義

以下行號屬於上述設計來源基準，實作前必須重新定位：

| 原始碼 | 已核對的現行行為 |
|---|---|
| `partition_replay_coordinator.cpp:300–409` | 驗證後先 submit/reserve，再 append ledger、登記 fingerprint/offset/pending/active |
| `matching_runtime.cpp:46–69` | submit 發布 Ring 後消耗 InputSequence；duplicate reserve 不占 Ring slot |
| `input_offset_ledger.cpp:19–46` | 固定容量 append；拒絕錯序、錯 offset 及不可表示 next 值 |
| `partition_publication_lifecycle.cpp:50–65` | pending input 建立需配置；現行 emplace 結果未檢查 |
| `partition_replay_coordinator.cpp:435–496` | 驗證 output frames/EOI，seal、Open/Close transition、完成追蹤 |
| `partition_recovery.cpp:175–247` | 固定範圍 suppressed replay；驗證 EOI/locator/contiguous watermark 再 restore |
| `disruptor.hpp:114–195,285–344,401–410` | producer-only preflight；abandoned Claim 發布 poison slot，不可視為取消 |
| `partition_ownership_permit.cpp:130–142` | processing permission 與 external-effect admission 分別檢查 |

InputOffsetLedger 是 process-local、預配置的 InputSequence → Kafka offset 對應與完成追蹤；
不是 durable journal。InputSequence 是每個 process incarnation 的本機流水號，
與 Disruptor 的 signed ring cursor 不同。Duplicate 使用前者，不使用後者。
Kafka offset 的連續性是 SimpleMatch 目前的 journal 契約，不是一般 Kafka 消費的普遍保證。

現行缺口：Writer 可能在完整 tracking 建立前看到新 command；其後 ledger 拒絕、
map 配置例外或登記不成功，會使該 partition 無法安全繼續。
正常容量不足已具 backpressure 防護，不是上述正確性錯誤。
目前是 source-level 可達性分析；未證明正式環境曾發生、發生頻率或實際 RED。
第一筆有效 Open Barrier 使用 INT64_MAX offset 是可測的邊界反例候選：
現行 submit 在 ledger 的 max-offset 拒絕之前，並非已證實 Kafka 實際產生此 offset。

## 3. 04A — CommandSession Deepening

### 3.1 State ownership

| Module | 唯一責任 |
|---|---|
| Private CommandSession | decoder/encoder、distinct budget、fingerprints、expected offset、active command、Open Barrier offset、Session state、failure reason |
| PartitionPublicationLifecycle | InputOffsetLedger、pending inputs/publications、delivery IDs、ACK、contiguous commit |
| Recovery | retained discovery、固定 replay range、完整 recovery verification、restore/seek 契約 |
| MatchingRuntime | InputSequence、雙 SPSC transport、Core execution、output frames/EOI |
| Coordinator | immutable assignment/identity、Module composition、public facade |
| Driver / Supervisor / Permit | poll/retry、lifecycle、writer、ownership、external effects |

CommandSession 以值語意存於 Coordinator；不使用 Pimpl、額外 heap allocation 或新的公開服務。
依賴方向為 Coordinator composition → 各 concrete Modules；Session 使用 Runtime/Publication 的窄化 operations。
避免永久保存指向自身或其他成員的 reference 所造成的 move/lifetime 問題；核對既有 constructor、
copy/move availability、destruction order 與借用壽命。不擴大既有可用的 public Interface，
不引入額外 virtual dispatch。所有跨 Module 狀態更新經具名 operation，不提供 mutable getter。

### 3.2 Private Interface

以下為 semantic Interface，不要求逐字實作函數名稱或增加不必要的類別。

| Operation | 契約 |
|---|---|
| admit | guard、classification、duplicate 或 distinct acceptance；結果保持既有 public enum |
| advance_inline / drain_outputs | 同步 Core step 或 threaded output drain；驗證 frame 與 EOI |
| matches_open_barrier | const predicate；共用 pinned identity/open metadata 規則，不修改 dedupe/session/cursor |
| can_begin_recovery / begin_replay | 驗證初始狀態及設定 replay start；不決定 replay range |
| replay_execution_complete | 驗證 locator、無 active input、非 terminal；不宣告完整 recovery success |
| observation | 唯讀 Session observation；不暴露 mutable state |
| failure operations | 唯一寫入 terminal state/reason；保持各既有路徑的 reason/result 契約 |

保留現有 inline ingest、threaded ingest、continue/drain、recovery、publication/commit 等有實際使用的 seams。
內部以 `enum class ExecutionMode { Inline, Threaded }` 和獨立 `PublicationMode { Live, Suppressed }`
取代模糊布林值；在既有 facade 轉換，不增加四套實作。

### 3.3 Admission classification 與優先順序

private typed result 可表示 Rejected、Retry、Duplicate、NewCommand；攜帶必要 owned values。
分類與消費必須在同一個 ingress caller 的 operation 內完成，不公開可延遲使用的 plan/token。
04A 保留以下優先順序與所有可觀察結果：

1. terminal guard → ownership → active command backpressure。
2. assignment/record shape → expected offset → decode → key → pinned context。
3. identity fingerprint 查詢；相同 ID 不同 bytes 先 fail-closed。
4. 相同 fingerprint 的 duplicate：input capacity、reserve sequence、ledger、offset、pending、completion。
   不受 distinct budget、output capacity、Closed 或 repeated Open 的新 command 限制。
5. distinct budget → AwaitingOpen/Open/Closed 規則 → Open Barrier metadata。
6. output capacity → input capacity → Runtime submit；成功後依原順序 append、fingerprint、offset、pending、active。
7. Inline 才立即 drive；Threaded 由既有 Driver drain。

04A 不改第 4/6 步的不可逆順序，即使該順序是 04B 的改善目標。
不得把 ledger duplicate 與 business duplicate 混為一談，不允許以跳過 journal record 來去重。
保留 `record_runtime_failure()` 對已 terminal reason 的保留行為；其他現有寫入路徑的語意不統一成 first-failure-wins。
既有異常 result、例外傳播、Driver 進度、保留紀錄重試與 late EOI/failure guards 不得悄悄改變。

### 3.4 Execution Completion 與 Recovery

Open Barrier 是 pinned Session 的開始及重播基準；Close Barrier 結束 Session 並由 Core 到期處理 ROD。
接受 Barrier 不代表已完成；正常 Open/Close transition 只發生於合法 EOI。
保留 frame 的 input sequence、runtime output index、Core event output index、EOI count 驗證，
包括 partial drain 時保存 output count。FailedClosed 不得被 late EOI 恢復。

Live 路徑 seal 完整 output set，等待必要 ACK 後才 completion；無外部輸出的 command 不需 ACK。
Suppressed Recovery 仍驗證所有 frames/EOI，但不再次發布 committed effects。
保留最新合法 retained Open Barrier discovery、Kafka committed next C 為 exclusive end、
有效 stale PVC locator、無效/超前 baseline 拒絕、固定 range、callback completed/stop、
verified contiguous watermark 後 restore 並 seek C；不以 Session observation 取代 Recovery 權威。

### 3.5 檔案範圍

新增 `matching-engine/src/partition_command_session.cpp`；在現有
`matching-engine/include/simplematch/matching/runtime/partition_replay_coordinator.hpp`
宣告 private Module。調整 `partition_replay_coordinator.cpp`、`partition_recovery.cpp`、
`partition_publication_lifecycle.cpp` 與根 `CMakeLists.txt`。
測試優先使用 `partition_replay_coordinator_test.cpp`、`matching_partition_runtime_driver_test.cpp`。
不增加 public CommandSession header、test-only getter 或抽象框架。
04A 不修改 generic transport；新增檔案應加入實際 build 與完整分析 TU 清單。

### 3.6 Acceptance Criteria — 04A（未驗收）

每一項須有原始碼/測試/量測證據；已有足夠覆蓋者重用，不以新增測試數量為目標。

| ID | 可驗收條件 | 證據 |
|---|---|---|
| AC1 | assignment、record、key、pinned identity、offset 及競合錯誤優先順序與基準一致 | 正常/拒絕/多條件 characterization |
| AC2 | exact duplicate 不再執行；conflict 優先；Closed、distinct/output 滿的 duplicate 語意維持 | duplicate/conflict/capacity tests |
| AC3 | Open/Close 只由合法 EOI 轉移；partial drain、zero-output、late EOI 不破壞狀態 | inline/threaded EOI 與 terminal tests |
| AC4 | threaded retained record 不被跳過；backpressure retry 不新增 sequence/offset | fake consumer/publisher driver tests |
| AC5 | failure reason/result、first-runtime-failure 保留、exception propagation 與終止行為一致 | failure-path characterization |
| AC6 | 固定 replay range、suppression、locator、callback stop、restore/seek 完全維持 | recovery regression、bytes 比較 |
| AC7 | EOI 不等於 ACK；亂序 ACK 不越過未完成 input；retry/commit 結果維持 | publication、ledger、broker tests |
| AC8 | 原雙 SPSC、sole ingress/Writer、ownership 與 external-effect guards 無回歸 | caller audit、threaded tests、TSan |
| AC9 | Core 無新增配置/鎖；ingress 不增加配置、鎖、virtual dispatch 或 broker work | source audit、allocation/performance comparison |
| AC10 | 全受影響 TU 零新增診斷、Google changed-line 格式、獨立 Spec/Standards review 無未解 P0–P2 | before/after diagnostic mapping、review |

## 4. 04B — Admission Correctness

### 4.1 Selected design: A+B Hybrid

Invariant：凡 Writer 可觀察的 distinct command，必須已具合法 ledger mapping、fingerprint、
pending input、expected offset 更新與 active execution tracking。Duplicate 必須完成對應追蹤，
但不發布至 Ring。此 invariant 是 process-local safety，不是 Kafka durability 或 strict owner authority。

採 SPSC producer-only preflight 加 reversible tracking preparation。維持原 Disruptor primitives：
sole producer 看到至少一個可用 slot，且無 outstanding claim/reentry，consumer 的單調 gating
只會增加可用容量；`remaining_capacity` 同時檢查 signed ring cursor exhaustion。
因此在沒有其他 producer/claim 時，最終一個 push 不會因容量不足失敗。
此證明不涵蓋 Lease revocation 或非預期程式錯誤。

拒絕只做 ledger preflight（未處理其餘配置與登記）、通用 cancellable Claim、
額外 Writer visibility gate、複製整份 Ledger/Session、跨呼叫保存 prepared token。
RAII Claim 現有 abandonment 會 release-publish poison，不作為普通取消機制。

### 4.2 Runtime 與 Ledger 窄化 Interface

| Operation（暫定） | 契約 |
|---|---|
| Runtime prepare_input | 檢查 domain sequence representability、Ring space（distinct only）；取得未消耗的候選 sequence |
| Ledger validate_append | 與 append 共用檢查；容量、sequence/order、offset/order、max boundary；不修改資料 |
| Session preparation | 在唯一 caller stack 內建立暫時 fingerprint/pending/active values，保存可撤銷資源 |
| Runtime publish_prepared_input | 僅在 tracking finalization 後發布；無 allocation、無 callback、無可能拋出例外的正常操作 |
| Runtime accept_duplicate_input | 完成 tracking 後消耗候選 sequence，無 Ring push |

實際 Interface 應利用 private access 或最窄的 friend seam，避免 public peek/commit primitives 被誤用。
現有 standalone Runtime/Supervisor submit/reserve caller 的契約保持不變；稽核所有呼叫端，
確保 production coordinator 不能繞過新流程。候選值不是 Ring Claim 或 ownership token，
不得跨 caller、存入 queue 或延遲使用。Runtime sequence 與 ledger sequence 必須一致，
不可用 signed Ring cursor 代替 domain sequence。

### 4.3 Reversible preparation

採用原有 map 的暫時插入，而不是 detached node handles 或 scratch maps。
RAII guard 在第一次 mutation 前建立；只保存本次成功插入的 iterator，
以 noexcept cleanup 擦除本次資料，不以 key 再查找或刪除先前存在的 entry。
Publication Lifecycle 仍擁有 pending input map；以窄化 rollback ownership/operation
合作，不交出 map 的 mutable access。guard 不可複製；若不需要移動，優先禁止移動；
若需要則 move-only 且移轉唯一 cleanup 責任。

檢查 fingerprint/pending emplace 的結果；unexpected key collision 是 terminal invariant failure。
暫時 entry 在單一、不可 reenter 的 caller operation 內不可被其他 caller 當作正式接受。
所有可能 throw 的配置、value construction、比較與 permit check 完成前，不推進 Ledger、
expected offset 或 Runtime sequence，不 publish Ring，不 mark complete，不呼叫 adapter。
使用現有容器與既有配置次數：目前新 command 的結構性配置為 fingerprint node、
pending node、PendingInput；duplicate 沒有 fingerprint node。這不是跨 STL 實作的精確
總配置次數保證，需用同 workload/binary/allocator 比較量測。

### 4.4 Finalization 與 failure boundaries

Distinct command 正常路徑：

1. 維持 04A classification precedence，確認 resources、sequence/offset representability 及 ledger append 合法性。
2. 可撤銷準備 fingerprint/pending/active；確認所有登記成功。
3. 在原有 ownership check 契約內重新確認 processing permission。
   既有 permit 可能 throw；此操作仍屬可撤銷階段，不假定 noexcept。
4. 成功 append ledger 後，立即以 non-throwing operation 解除可撤銷 map 登記的 rollback 責任；
   更新 expected offset、active command、消耗相同候選 InputSequence。
   此後正常路徑不得再配置、throw、callback、等待、重新分類或被其他 producer 插入。
5. 使用現有 SPSC release publication 讓 Writer 看見完整 command，完成 acceptance。
   high-watermark accounting 維持既有語意。之後才可 inline drive 或返回 threaded acceptance。

有兩個不同的邊界：ledger 成功更新是 ingress 不可任意重試的 finalization 起點；
Ring release publication 是 Writer visibility boundary。成功後不得 rollback 已接受的 command。
若 append 拒絕且無 mutation，guard 清除暫時 entries，再 fail-closed。
若在 ledger 已更新後發現理論上不應發生的 push failure，必須 terminal fail-closed，
不得回傳普通 backpressure、再 submit 或任意回滾已前進的 ledger。
guard 在 ledger 成功更新時已解除 rollback 責任：保留已登記 tracking 供 terminal 診斷，
不能誤刪正式 entries。此狀態禁止新 admission、publication/commit；依既有程序終止/重啟恢復。
不承諾回滾任意記憶體損毀，也不承諾 terminal finalization failure 後繼續營運。

Duplicate 路徑：不查 Ring/output capacity，不建立 active command、不插入新 fingerprint；
準備 pending，驗證 ledger/offset、recheck ownership，append 成功即解除 rollback guard，
完成 offset/sequence 後接受，然後 mark_completed（completion 可能釋放 pending iterator）。
保留已完成與 earlier unACKed input 的連續水位規則；無新 Core events/EOI/Kafka output。
不得將 duplicate-after-close 變成 new command 或將 completion failure 當成可重試接受。

### 4.5 Failure policy

| 條件 | 處理 |
|---|---|
| 正常 Ring/Ledger/output capacity 不足 | Backpressure；保留原 record；不消耗 sequence、offset、fingerprint budget |
| 準備階段 ownership denial | rollback；回傳 ownership denied；不 publish 或 consume sequence |
| identity conflict、sequence/offset 不一致、不可表示 Kafka next offset | fail-closed；不發布拒絕的 command |
| allocation/other preparation exception | RAII 清除本次資料；維持既有 terminal/exception propagation，不轉為自動 retry |
| 未預期 insertion failure | fail-closed；不覆蓋既有 entry |
| finalization invariant failure | fail-closed；不重試、不推進 broker commit |

Ring/domain sequence exhaustion 不允許 wrap；保留既有 Runtime public 拒絕語意。
若要更改永久 sequence exhaustion 的對外結果或告警策略，須另行確認，不將其默默視為一般容量恢復。
錯誤處理本身可能配置診斷字串；驗證在診斷配置失敗時仍停止該 session/process，
不能因建立 reason 失敗而繼續 admission。不要以 blanket noexcept 導致不明確的 terminate。

### 4.6 Concurrency、ownership 與 proof obligations

實作前重新驗證 04A 後的所有 caller、producer ownership、無 callback/reentry、
monotonic consumer gate、ring/domain sequence 邊界與 stable preflight。
確認所有 finalization types/operations 的 nothrow 性質（必要時 static_assert，
並以 source proof 補足 STL 未宣告 noexcept 但具操作保證的部分）。
Ledger append 只用預配置 storage；避免在最終尾段使用可能配置的 map emplace、字串或 permit call。
保留 Core 最大 output burst + EOI 的 pre-pop capacity gate。

Final ownership recheck 與 Ring publish 之間仍可能有非同步 revocation；本方案不提供
跨節點線性化或 broker fencing，不保證已通過 snapshot check 的工作在失效瞬間可被撤銷。
已觀察到 denial 必須拒絕；Writer 及 external effects 仍各自檢查 permission。
不為此變更 Lease lock scope，也不新增 hot-path lock。既有 self-fencing 契約與
[Lease safety design](matching-lease-deadline-and-clock-safety-20261120.md) 的待驗證限制不變。

### 4.7 檔案與測試設計

04B 以 04A 後的 `partition_command_session.cpp`、Coordinator private declarations、
`partition_publication_lifecycle.cpp`、`matching_runtime.hpp/.cpp`、
`input_offset_ledger.hpp/.cpp` 為預期最小範圍。測試使用現有 coordinator、runtime、ledger、
driver seams。若故障注入需要隔離 executable，可新增專用 test translation unit 與 CMake registration；
不修改 production generic Disruptor，也不增加 production failure injection flags。
任何額外檔案/介面須以驗收所需的具體理由審查。

主要 RED：在沒有 running Writer 的 threaded ingest seam，建立 pinned 且有效的第一筆
Open Barrier，offset 為 INT64_MAX。先確認基準返回 ledger append failure，
但 `runtime().input_size()` 可觀察到 1；真正 regression test 要求 0。
04B GREEN 必須證明同樣拒絕但 Ring 空、無 Core/EOI/output、無新增 commit。
此反例只建立 code-level safety 證據，不當作正式 Kafka 故障頻率證據。

Allocation failure：參考既有獨立 `matching_core_allocation_test.cpp` global-new counting pattern，
優先使用隔離 executable 的 thread-local one-shot allocation ordinal failure。
在 arm 前完成 fixture；在拋出/斷言之前解除 injection；以實測 allocation sweep
涵蓋 fingerprint node、PendingInput、pending map node，以及 duplicate 的對應配置。
證明沒有本次 Ring publish、sequence/offset advancement、部分 tracking 或 broker progress。
若 public status 無法觀察完整 rollback，採最窄的 private unit-test seam 或同一 helper 的測試 harness，
不增加 production mutable getters。驗證 recovery/restart 的正常 input 可重建相同事件 bytes。
測試 global new 不涵蓋 direct malloc/custom allocators；不以計數器 alone 宣告完整 allocation proof。

Threaded 測試使用有界同步/同步點與獨立 oracle，避免以 sleep/timing 機率證明 invariant。
Ring full 用實際可達的 public Runtime/Driver seam；不以第二 producer 或非法 reentry 製造反例。
針對 Ledger append 拒絕、capacity、duplicate、wrap、sequence/offset 邊界、ownership denial、
allocation exceptions 及 ACK/recovery 分別提供測試；只有具獨立 regression value 的案例保留。

### 4.8 Acceptance Criteria — 04B（未驗收）

| ID | 可驗收條件 | 證據 |
|---|---|---|
| B-AC1 | Ledger/其他 tracking 登記拒絕時，該 command 不進入 Input Ring | INT64_MAX public-seam RED→GREEN；拒絕原因與 ring occupancy |
| B-AC2 | Writer 只能觀察完整 tracking 的 command；無先執行後登記 | finalization source ordering proof、threaded/TSan regression、EOI/事件對應 |
| B-AC3 | 正常 input/ledger/output backpressure 保留同一 record，無 sequence/offset/budget 消耗 | 各資源壓力與成功 retry；無重複或缺失 |
| B-AC4 | 可撤銷階段的每個配置/登記失敗與 denial 清除本次資料，不影響既有 entries | isolated allocation sweep、rollback tests、既有 tracking oracle |
| B-AC5 | Duplicate 不占 Ring 或 output budget；接受後完整登記並依 contiguous watermark completion | duplicate after close/at capacity、earlier unACKed case |
| B-AC6 | 準備期間已觀察到 ownership loss 時取消、不發布；既有 Writer/effect gates 保留 | controlled permit denial/exception、ownership regression；不主張 strict P0 |
| B-AC7 | Kafka next offset、domain sequence、signed ring cursor 均無 overflow/wrap | boundary tests、UBSan、source type/representability proof |
| B-AC8 | 普通準備取消不產生 poison、sequence gap 或 phantom pending；finalization invariant failure 終止且不重試/commit | SPSC proof、existing poison tests、retry/failure checks |
| B-AC9 | Live/Recovery wire bytes、event IDs/order、EOI、ACK-before-commit 與 verified replay/seek 不變 | byte comparison、recovery/driver/broker regression |
| B-AC10 | 不增加 Core/ingress hot-path allocations、locks、virtual dispatch、broker operations；零新增診斷 | allocation/performance comparison、source audit、full TU scan、review |

## 5. 獨立執行與驗收流程

兩個切片皆依 [development workflow](../development/development-workflow.md) 與
[Native static analysis](../reference/native-static-analysis.md)：

1. 保存各切片 task-start HEAD、working tree/source hashes、compiler/preset、實際 TU closure、diagnostic ledger。
   確認與其他工作不重疊，不重用過時結果，不覆寫並行 WIP。
2. 04A characterization tests 先在基準通過；04B 先證明真實 RED，再最小修復 GREEN；不製造人工失敗。
3. 執行 focused CTest、dev-debug、ci-fast、ci-sanitize (ASan/UBSan)、full-native-dev 與適用 selected TSan。
   記錄實際 PASS/FAIL/SKIP、skip 原因及 source alignment；無 broker 測試不能宣告已驗證 broker 契約。
4. 比較等 workload 的 command/event bytes/order、allocation counts、Core/ingress latency/throughput 與 capacity。
   不以單次噪音宣告改善；報告量測環境、樣本與限制。04A 不得引入回歸；04B 只接受已批准的失敗路徑改善。
5. 完整 clang-tidy policy/TU closure 比較；以實際 source identity/check/message/cause
   做行號遷移與新增檔案對應，不能用減少其他 warnings 抵銷新增診斷。
   不批次 clang-tidy -fix、全專案格式化或 blanket NOLINT。
6. 獨立 Spec Review（正確性/契約）及 Standards Review（C++/design smells/資源/ABI 邊界），
   解決 P0–P2 後再驗收。優先 RAII、強型別、值語意、constexpr、經證明的 noexcept；
   避免 primitive obsession、feature envy、shotgun surgery、speculative generality 與 God Object。
7. 完成 Retro、文件、owning Issue 對齊及適用 graphify update；保留 source-aligned evidence。
   如需完整 Local acceptance，依當時 runbook 執行 verifyAll 與 run-owned isolated runtime；
   focused native 結果不等同 complete-local 或 production certification。任何部署另行授權。

每項 AC 都需記錄 evidence 路徑、結果與限制；尚未執行或失敗者不得標 PASS。
若 04A 失敗，不進入 04B。若 04B 新增行為超出本規格或 proof obligations 不成立，
停止該切片並重新確認，不改通用 transport 或 fencing 契約作為捷徑。

## 6. Decision ledger（已確認的 Q1–Q26）

| Round | 已接受決策 |
|---|---|
| 1 | Q1 Behavior-preserving Deepening；Q2 A+B private CommandSession；Q3 保留有價值的 test seams；Q4 零新增診斷與完整回歸 |
| 2 | Q5 唯一狀態所有權；Q6 typed classification/不可逆點；Q7 duplicate/precedence；Q8 強型別 modes；Q9 failure semantics；Q10 EOI transition；Q11 Module authority |
| 3 | Q12 private Interface；Q13 最小檔案配置；Q14 04A/04B 分離；Q15 TDD 與 AC1–AC10 |
| 4 | Q16 A+B preflight/staging 並保留 Disruptor；Q17 retry/terminal 區分；Q18 duplicate path；Q19 fencing 獨立；Q20 B-AC1–B-AC10 |
| 5 | Q21 reversible RAII；Q22 preflight/final publication；Q23 non-throwing tail；Q24 最小成本例外安全；Q25 RED/GREEN/fault injection；Q26 獨立順序與驗收 |

## 7. 設計審查狀態與未驗證事項

- 04A 比較 state-owning Session、typed staged classification、caller-first policy extraction；
  選前兩者的 hybrid，避免將 Driver orchestration 移入 Session。
- 04B 兩份獨立初始報告支持 sole-producer preflight 並拒絕修改 generic Claim。
  Reversible Transaction worker 啟動逾時；後續由 Preflight reviewer 完成補充分析，
  支持原有 map/iterator RAII、duplicate disarm-before-completion 及隔離 allocation failure test。
  這是設計審查，不是實作後的兩軸 Code Review。
- 初始架構 HTML `/tmp/architecture-review-20261127-144900-170647.html` 不在工具核准目錄，
  未讀取；設計以 repository 原始碼、ADR 與使用者確認為依據。
- 實際 04A 後 caller graph、nothrow proof、allocation/performance、RED/GREEN、broker/TSan、
  全 TU 診斷及 complete-local 驗證均待實作階段。未指定 owning Issue 編號，不推測或修改其他 Issue。
- 本文件的 method names、測試檔案安排及 guard 是否需要 move 是 implementation latitude；
  不可變契約、scope 與 acceptance criteria 已確認。
- 目前沒有 C++、測試、build、CI 或部署變更；不宣告可執行功能已交付。
