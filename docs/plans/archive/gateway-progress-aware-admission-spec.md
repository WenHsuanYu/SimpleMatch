# Gateway Progress-aware Admission — 方案 B 設計規格（DRAFT）

狀態：**設計草案／已選方案 B、未核准實作與任何交易准入放寬**。日期：2026-12-08；調查基準：本地單一 `master`、`dc3551fa60e57d3284966ff95ff3e6a40b511863`。Local-only **toy project**，尚未接入真實客戶資金或對外提供交易所等級 SLA，五個固定 Matching Owner、每 Owner 最多 400 Books。優先證明正確性與可重現的安全背壓，不套用 production SRE/market-surveillance 的長期營運範圍。不得從本草案推論 #267 Gate 4、#268 Gate 5 或完整 `verifyAll` 已 PASS。本規格與 [ADR-0010](../../adr/0010-fixed-matching-fleet-and-admission.md)、[Matching Local 安全與驗收](../matching-local-safety-and-verification.md) 一起閱讀；需要變更已接受的 ADR／Issue AC 時，**先取得獨立設計核准**，不可默默改寫原契約。

## Problem Statement

Local #267 的實際五 Owner FIX 壓力測試曾觀察到 Gateway 在 2026-12-08 08:48:27.539 UTC 因 `MATCHING_PARTITION_0_LAGGING` 自動 `PAUSE_NEW_ORDERS`，使後續公開 FIX 新單被拒。實際證據見 [#267 issuecomment-7511502973](https://github.com/WenHsuanYu/SimpleMatch/issues/267#issuecomment-7511502973)；後續 [根因消融 checkpoint](https://github.com/WenHsuanYu/SimpleMatch/issues/267#issuecomment-7516975359) 已證實 Kafka 正常追加與 Consumer committed-next 推進間可以短暫出現 lag，但**原本實機故障當刻的同步 offset/Owner/Kafka transaction 證據不存在**，尚無法認定是合理瞬態、真正卡住或跨時取樣偏差。

現行 Gateway 對所有 Matching partitions 與 Critical Consumers 共用 `committedOffset < endOffset => PAUSE_REQUIRED`；單一 snapshot 不能區分正常在途處理、Broker/transaction visibility gap、持續停滯、過載或取樣競態。對 Matching 與下游套用完全相同規則也掩蓋原本 ADR-0010 訂立的最舊待處理事件 30 秒警告／120 秒暫停政策。`OPEN` 的正常非同步流量因此可能造成全域自我暫停。反面而言，`lag = 0` 本身也不能證明 Owner 持有合法 Lease、資料身分正確或整條交易路徑可用。

源碼已核對的邊界：`TradingSystemComponentAssessment.assessOffsets`、`MatchingFleetReadinessAssessment`、`CriticalConsumerReadinessAssessment`、`GatewayAdmissionAutomation`、`GatewayOperationalState`、`AdminKafkaAdmissionClient`、`GatewayLiveStatusClient`、`StatusDocumentDecoder`、Matching runtime metrics、Risk `CdcLagBackpressurePolicy`／`admitCancel`。目前使用 `Admin.listOffsets(OffsetSpec.latest())` 與各 Matching group committed offsets 的獨立請求，並**未形成同一時間點的 Kafka 一致快照**。`committed > end` 可由時間競態產生，不能僅憑單次值推定真實資料進度倒退。

### 現況核對：十二個業界問題（已實作 ≠ 完成正式驗收）

本表依 **2026-12-08 當前程式、測試與接受的 ADR** 分類。「部分」表示已有具體機制，但無法對被問到的完整行為給出保證；「未證實」不代表程式不存在，而是尚未找到相符的契約／實測。來源以程式路徑作**調查定位**，不是要求未來介面依賴這些檔名。

| # | 專業問題 | 現有考量與來源 | 判定 | toy project 要做到的程度 |
| --- | --- | --- | --- | --- |
| Q01 | FIX 接單成功承諾什麼？ | `AcceptedNewOrderResponder` 於 Risk 接受後回 `PendingNew`；`RiskSubmissionResponder` 在 Risk 結果 **UNKNOWN** 時也可能回 `PendingNew`，加上 `SYSTEM_ERROR`。Gateway README 明言 UNKNOWN 對帳後**不保證**後續 FIX 回報。Risk `AdmissionLifecycleTransactions` 以獨立 PG transaction 完成 terminal + outbox。 | **部分，語意有定義但對客戶仍可能歧義** | 保留既有 FIX wire contract、不把 `PendingNew` 說成執行完成；用兩類測試區分 confirmed Risk accepted 與 transport unknown，記錄 Risk durable terminal → Matching source committed-next → FIX terminal 的可追溯時點。後續 UNKNOWN 發送保證另立票，不擴進 B。 |
| Q02 | 最長等待時間／SLO？ | Matching 有 Native CPU-only capacity benchmark（p50/p99/p99.9），`KubernetesFiveOwnerStress` 設 **300 秒全批測試預算**；尚未找到 client-visible 的 Risk→Matching→FIX 完成延遲目標或 live transaction tail 基準。 | **未定義端到端產品 SLO** | 定義 Local **測試 deadline 和觀測指標**，量測最慢一筆、p50/p95/p99（樣本足夠時），不要把 300 秒 fixture timeout 說成「每筆訂單 SLA」，不承諾 production p99.9。 |
| Q03 | Consumer 有進度但 backlog 持續增長？ | `CdcLagBackpressurePolicy` 已檢查 Risk outbox backlog 和 metric freshness；Local `maximum-cdc-lag-events=10000`、`maximum-metric-age=30s`。Native Matching Ring/pending 有界；Gateway 對 Matching/critical **zero-lag 全局暫停**，尚無正常非零 backlog 的持續進度／容量分層政策。 | **部分，已有多層背壓但判定不一致** | 使用既有容量/進度指標判定持續超載；經實測定義有限 hard cap 和 stall deadline，不引入動態分散式配額或自動擴縮。不得以 `committed-next` 仍增加就推論永遠安全。 |
| Q04 | 等待過久的 Account reservation？ | `AccountReservationApplicationService.reserve()` 原子保留、`applyFill()` 和 `release()` 處理 Matching 結果；`FinalMatchingAccountEffectApplicationService` 依 terminal Matching Event 釋放未使用額度。調查的正式路徑未找到僅按「持有年齡」自動釋放且可證實不會晚到成交的機制。 | **部分，基本生命週期完整；逾時治理未證實** | **不新增 TTL 自動解凍**，因晚到 Matching fill 可能導致憑空可用額度；Local 測試於延遲／恢復後，reserved funds 不提前釋放、terminal/replay 後最終收斂。超過期限僅警告／暫停新曝險／要求權威 reconciliation。 |
| Q05 | 背壓期間取消單保證？ | `GatewayAdmissionGate` 在 `NEW_ORDERS_PAUSED` 允許 cancel，但 Risk `OrderAdmissionApplicationService.admitCancel()` 在 journal 前同樣呼叫 `backpressure.check()`；ADR-0010 已公開這個端到端落差。 | **已識別、尚未修補** | 最小驗收：允許 durable cancel 時必須有 Risk journal；拒絕／未知時不能偽稱取消已完成，且不破壞既有 FIX/Idempotency。是否調整 Risk cancel 背壓屬**獨立安全決策**，不隱藏在 B 的零 lag 改動。 |
| Q06 | 正常 Lag／真正 Stall 的誤判預算？ | Gateway 已記錄 operation/audit reason，#267 有實際 `MATCHING_PARTITION_0_LAGGING` 失敗；未找到明確誤暫停率、真故障偵測時限或兩者 trade-off 的驗收。 | **部分，已有故障證據、缺決策品質標準** | 本次固定 250 public FIX 正常負載下 **非預期自動暫停=0**；對注入真故障，於經核准的有限 window 內 PAUSE，已知 hard safety 仍立即處置。報告兩者數字，不需要長期 production 99.99% 可用性指標。 |
| Q07 | 三次 READY 真是新證據？ | `GatewayOperationalState.report()` 每次 `OPEN_ELIGIBLE` 就累計，沒有檢查新 sample ID；`GatewayOperationalControllerTest.openingRequiresThreeConsecutiveFullyReadyObservations` 重送**相同 observation 三次**並期望 OPEN。已存在 sticky quarantine 的特殊舊證據防護，但不足以涵蓋一般重複觀測。 | **明確缺口** | 用最小 collection-sequence/monotonic observed-at 及 source freshness 證明三次**獨立完成的採樣**；原重播 fixture 必須由肯定改成拒絕，保持 operator-only OPEN 和 quarantine 保護。空閒 partition 無需 offset 增長才能被重新認證。 |
| Q08 | Offset end 是 HW／LSO／物理 LEO？ | `AdminKafkaAdmissionClient` 使用 `listOffsets(OffsetSpec.latest())` **未顯式宣告 isolation options**；`KafkaCommittedVisibleBacklogReader` 明確 `read_committed`，而 Gate 4 的 `kafka-get-offsets.sh --time latest` 用於物理 journal 完整性驗收。 | **部分，部分來源有語意，Gateway end 未明示** | 明確固定該 Kafka 4.4 Java Admin 呼叫的 isolation/default 行為；Gateway 的 in-flight 壅塞採用可消費邊界，Gate 4 的原 broker end 完整性 oracle 不更動。offset gap 不當作筆數。 |
| Q09 | `committed > end` 是實際矛盾？ | `AdminKafkaAdmissionClient` 在不同 future 讀 group commit 與 end，`TradingSystemComponentAssessment` 單次看到 `committed > end` 就 `INTERRUPT_REQUIRED`，沒有相同 source/time bracket 或重採樣。 | **明確取樣設計風險，實機發生與否未證實** | 純比較先判 `INCONSISTENT_OBSERVATION`；依固定 owner/topic identity 作 bounded re-read，仍未知就 PAUSE，只有權威資料確證異常才 INTERRUPT。以 deterministic future ordering 測試保證沒有假性 market interrupt。 |
| Q10 | 每秒觀測是否干擾 Kafka？ | `GatewayLiveObservationReporter` 預設每 1000ms；Kafka Admin 讀五 consumer groups；下游 `KafkaCommittedVisibleBacklogReader` 用單獨 `read_committed` Consumer 由 durable next 掃描至 visible end，已有 **bounded timeout、no concurrent scan**。未找到量測查詢量／掃描耗時對業務的影響證據。 | **部分，有保護但缺成本證據** | 先量測現有 collector 的工作量；依使用者新增需求，另用低頻 Prometheus scrape 現成指標，OTel 專注 tracing。不得讓 Prometheus/Grafana 查詢代替 Gateway 每次權威觀測，也不得為每筆指令額外啟動 Kafka scan。 |
| Q11 | 最舊待處理命令的真正年齡？ | `CriticalConsumerProgressTracker.recordPending()` 記錄**已被程序看到**的 Kafka record timestamp，並且 pending 是 process-local；未被 poll 到的 broker backlog 和重啟後的舊 pending 不一定出現在 age。Matching runtime 曝露 Ring/pending 數字和 status time，未曝露經驗證的最舊 source command 年齡。 | **部分，下游有近似值；Matching age 未具備** | 嚴格區分 `oldestObservedInFlightAge`、`firstObservedBacklogDuration` 與**真正 oldest source record age**，不得互相冒名。toy B 第一階段以已驗證進度停滯時間 + 有界容量防止無限接單；真正 record age 只能以現有可信 Kafka source evidence 取得後才作硬時效裁決，未驗證時 FAIL SAFE。 |
| Q12 | 250 完成是否等於可用性正常？ | `KubernetesFiveOwnerStress` 保留 5×50／10 波×25 public FIX，`awaitWaveDrained()` 每波排空並允許 `reopenAfterDrained()`；`KubernetesGatewayAdmissionAudit.requireLoadTransitions()` **明確允許** Matching-lag pause → operator reopen；#267 實際仍 FAIL。 | **功能驗證已有、可用性語意不足** | 保留 250、原全部 durable/oracle 和正式 Gate 次序；另加**獨立** `unexpectedPauseCount=0`、`operatorReopenCount=0`（正常負載期）、最慢 receipt/進度與 audit 分析。人工 reopen 可做 fault-recovery oracle，但不能替代正常負載穩態通過。 |

**總結：** 12 個問題中，不應把「已有一個類別／測試」算作整題解決。現行最直接的 B 缺口為 Q03／Q06／Q07／Q08／Q09／Q11／Q12；Q01／Q04／Q05 必須保留端到端業務安全語意，但未知回報後的主動 FIX 補發、reservation timeout 自動 release 及 cancel 路由重設不屬於零 lag policy 的最低必要改動；Q02／Q10 先量測、不要先建大型框架。

## Solution

採用 **方案 B：Progress-aware／Latency-aware／Capacity-bounded Admission**。保留單一全域 Gateway Admission Gate 與所有硬安全條件，只重新定義「非同步處理期間何時需要暫停新單」的決策：

1. **安全性（hard safety）**：交易日、Risk/Matching pinned identity、Kafka topic/partition/profile、單 Owner/Lease/ownership、recovery completeness、durable quarantine、event identity conflict、confirmed source regression 與必要依賴失效，維持現有 fail-closed 行為，不因 lag 低或最近有進度就降低優先級。
2. **資料可信度（evidence validity）**：來源身分、來源 epoch、timestamp、觀測開始／結束時間、可見性語意與完整性先過關；資料不完整、時效逾期、跨世代比較不合法時保守 `PAUSE_REQUIRED`，但只有經權威證實的資料完整性違例才升級 `INTERRUPT_REQUIRED`。
3. **正常負載（progress + latency + capacity）**：允許有界的 `committed-next < visible-end`；由可驗證的 durable source progress、**進度停滯時間**、已知 Ring/pending 容量、可得的 source oldest-age 證據，以及 Kafka／Risk／Critical Consumers 各自的壅塞契約共同決定是否安全接單。完整 command-to-commit latency 與真正 oldest source age 若目前無來源，列為本次可觀察性缺口，不得以其他近似數據冒充已具備。
4. **明確恢復**：若自動暫停，仍維持顯式 operator OPEN、必要連續新鮮資格觀測、無自動重新開放，不強制改動 FIX 訊息或外部網路契約。

先以影子評估（shadow/dry-run）加上相同 trace 的離線 policy ablation 決定門檻及故障偵測能力，沒有量測證據前不得啟用放寬後的正式准入策略。

## User Stories

1. As a FIX trader, I want a healthy asynchronous Matching backlog not to reject unrelated new orders, so that ordinary activity does not look like an outage.
2. As a FIX trader, I want an accepted order's durable outcome to remain queryable and replay-safe, so that delayed processing never silently discards accepted business effects.
3. As a FIX trader, I want a cancellation to be durably accepted or explicitly rejected, so that a Gateway-level cancellation permission never falsely implies execution or persistence.
4. As a market operator, I want PRE_OPEN qualification to verify the actual barriers, pinned identity and recovery, so that an incomplete startup never opens.
5. As a market operator, I want post-fault OPEN to remain an explicit privileged action with new evidence, so that there is no unintended auto-resumption.
6. As a market operator, I want a pause audit to tell me whether it is an integrity fault, stale observation, confirmed stall or capacity exceedance, so that troubleshooting is actionable.
7. As an SRE, I want all offset readings to report their precise Kafka isolation/visibility semantics, so that Replica LEO, HW, LSO, and consumer committed-next are not conflated.
8. As an SRE, I want enough timestamp and origin identity evidence to reject cross-epoch snapshots, so that read skew is not confused with a data-integrity failure.
9. As an SRE, I want backlog age and progress to distinguish idle partitions from stalled ones, so that no-message/no-progress does not falsely alarm.
10. As an SRE, I want separate latency/traffic/errors/saturation views, so that the root cause is distinguishable from the customer-facing symptom.
11. As a Kafka engineer, I want source committed-next to remain Broker-authoritative under Matching atomic publication, so that Native pending candidates cannot certify completed transactions.
12. As a Kafka engineer, I want transaction markers, aborted records and visibility boundaries excluded from naive business-command counting, so that offset gaps are not interpreted as missing accepted orders.
13. As a Matching engineer, I want per-Owner ring and pending capacity assessed against proven limits, so that backpressure responds to real resource saturation.
14. As a Matching engineer, I want incomplete, ambiguous or fenced command commits to remain fail-closed, so that policy changes never change atomic publication or deterministic replay.
15. As a Risk engineer, I want the CDC outbox delivery budget to remain independent of Matching command backlog, so that one control loop does not hide another overloaded queue.
16. As an Account/Persistence engineer, I want critical downstream progress checked against durable PostgreSQL cursors and committed-visible history, so that application-level convergence remains authoritative.
17. As a QA engineer, I want a deterministic minimal reproduction through the actual Gateway admission seam, so that a regression test catches unexpected automatic pause and a genuinely stalled Owner.
18. As a QA engineer, I want fault-injection negative controls and the unchanged 250-FIX business workload, so that better availability is never bought by weakening safety oracles.
19. As a maintainer, I want one small policy seam and transport-specific adapters behind it, so that Kafka timing fixes do not leak into the FIX and Risk business modules.
20. As a reviewer, I want source-bound evidence and explicit unresolved parameters, so that a DRAFT design cannot be mistaken for implementation or certification.
21. As an operator, I want a Grafana dashboard showing per-owner Matching progress, bounded pressure, gateway pause reasons and Risk CDC health, so that ordinary load and genuine stalls can be distinguished without manually correlating many logs.
22. As an SRE, I want Prometheus to scrape existing Micrometer and safely exported Native metrics, so that observation is low overhead and can be inspected independently of the admission controller.
23. As a developer, I want OpenTelemetry trace correlation across the practical Gateway/Risk/Account synchronous path, so that I can locate a latency bottleneck without treating sampled spans as authoritative business receipts.
24. As a developer, I want the entire telemetry backend to be disposable and non-critical, so that a collector, Prometheus, trace store or Grafana outage never interrupts FIX acceptance by itself.

## Implementation Decisions

### Toy project 的完成線與投資上限（控制性範圍）

SimpleMatch 是 Local 教學／驗證性交易系統，但 **toy ≠ 可以放寬金融交易資料正確性**。目的在學會正確異步設計，並用真實 Kafka/PG/FIX 的一個可重現案例證明，而不是建一個生產交易所或 SRE 平台。

**本次必做的最小充分改動：**

1. **一個正確的准入決策 seam**：沿用 `TradingSystemStatusEvaluator` 與 `GatewayOperationalController`，把硬安全事件、無效證據、正常有界 backlog、確定的 stall/容量超限分開；所有仍屬全域 Gate，不另建協調者／分區閘門。
2. **一條可信進度時間序列**：固定五個 Owner 的 Broker committed-next、可消費來源 end、Topic/Owner/觀測世代與取樣時間；保存小而有界的最近狀態（例如前一可信樣本與本次樣本，數量依單元測試需求決定），驗證空閒 ≠ stall、可比較進度不得倒退、重啟/來源變更須重建證據。無須將全部外部資料統一成全球原子快照；不可信就保守 PAUSE。
3. **最小背壓與時效 guard**：實際 Matching runtime 已有 Ring capacity/occupancy/pending，讓 Gateway 看見所需的**少量**可信欄位；超過既有可驗證的硬限制 PAUSE，新單正常短暫 Lag 在進度與容量可信時可繼續。第一階段採 bounded no-progress window（只對真正 pending 起算）作 stall guard；它是**觀測停滯時間**，非精確最舊命令年齡。避免為此再造交易時效資料庫、每個 record 的 Kafka scan、PID 控制器、ML forecasting 或多層參數框架。
4. **修正三次 READY 的證據真實性**：連續三次需來自三個獨立完成的 collection，而非同一份舊 observation 重覆 report；允許 idle 分區的 offset 數值不變，且不需要跨主機時鐘精確同步。現有 quarantine 發生後的新證據條件不能削弱。
5. **明確區分業務結果**：不修改既有 FIX 欄位、Risk/Account/Matching 協定；對已確認 accepted、UNKNOWN、實際 Matching terminal、取消請求 durable receipt 分別寫測試。保留 Account reservation 直到**權威**成交／取消／終結事件確認；逾時只做診斷／保守停新單，不憑 timer 自動解凍。
6. **一次充分的 source-aligned 驗證**：一個 deterministic RED→GREEN 的 Controller test seam、一組來源語意/取樣交錯 focused Kafka tests、一組真 fault negatives，再沿用**唯一既有**五 Owner 真 FIX 250 工作量、原全部業務 oracle 與正式 unfiltered verifyAll；只新增「正常流量沒有非預期 pause/人工 reopen」的獨立 verdict，不重造平行 E2E 工具。

**本次新增的觀測性要求：** 使用者明確選擇 **Prometheus、OpenTelemetry、Grafana**。以單一 Local 非關鍵 telemetry overlay 建立可直接查詢的 Metrics／Traces 示範；可以使用 **OpenTelemetry Collector + Grafana Tempo 單程序 Local trace backend**，因為 OpenTelemetry 是訊號協定與工具鏈，不是可以讓 Grafana 查詢的持久追蹤儲存。先重用現有 Micrometer metrics，避免為每筆指令另建資料庫或 instrumentation 框架。完整細節見「VII. Local Observability Stack」。

**仍有條件才做：** 若 300 秒真實 Local workload 顯示 `KafkaCommittedVisibleBacklogReader` 的掃描明顯占用觀測 deadline，才在現有 adapter 內做有界重用或減少重複掃描；若既有來源的 Kafka record timestamp 可以經驗證且無額外全歷史掃描，再補真正 oldest-source-age 警告。無量測問題時不擴大到另一套 per-command trace schema、centralized log pipeline、alert fleet 或高可用的監控基礎設施。

**延後至真實上線需求才做：** 帳戶逾時強制平倉／自動解凍、持續 24×7 金融 SLO/error budget、客戶賠付承諾、跨區域 HA、跨所有 PID 故障排列組合、每命令全鏈分散式追蹤及 Kafka transaction micro-optimization。這些不應無端成為 #267/#268/#269 的新必跑門檻。

**範圍守衛：** 不改現行 250 FIX payload/批次／5×50、hard negative oracles、三 Kafka Broker RF3/minISR2、單一 Fresh Kind 正式週期、不移除 unfiltered verifyAll，無 WIP/branch/worktree/push/secret/canonical 操作。本 DRAFT 的新增測試只有在**同一正式驗收不增加多個 Fresh Cluster**的前提下納入實作。

### I. 不變量與分類

| 輸入／狀況 | 決策 | 不可退讓的條件 |
| --- | --- | --- |
| 確定的 Trading Identity／Open Barrier／Schema／Artifact／Routing 衝突、事件 identity conflict、durable quarantine | `INTERRUPT_REQUIRED`（既有相應事件契約） | 不受 progress、capacity 或時間緩衝影響 |
| Owner 缺席、未 READY、失去 ownership permission、Lease 未能確認、recovery 未完成；Kafka／必要共用依賴不可用 | `PAUSE_REQUIRED`，原本較嚴格條件仍優先 | 不可以正常小 lag 為理由忽略 |
| 觀測過期、缺來源身分、source epoch/Topic ID 不符、必要數值無法驗證、觀測時間序列缺口 | 保守 `PAUSE_REQUIRED`；對明確完整性衝突依既有規定 interrupt | 不得猜測空資料或回填 `endOffset` 為正確進度 |
| `committed-next < visible-end`，且證實 owner 健康、連續進度、時間／容量均在界線內 | `OPEN_ELIGIBLE`，必要時 warning | backlog ≠ 已證實故障 |
| 有待處理命令，但長於**已核准**進度期限未推進；或最舊命令 age／硬容量超標 | `PAUSE_REQUIRED` | 不得以平均速度掩蓋超時尾端命令 |
| 單次 `committed-next > end`，但 end/commit 取自不同觀測時刻 | evidence inconsistent → 再採樣／`PAUSE_REQUIRED` | **不能立即宣稱** source regression 或市場中斷；同 source epoch + 權威一致取樣仍矛盾時才升級 |

選擇方案 B **不啟用分區局部接單**（方案 C）。目前任一需要暫停新單的 Matching Owner 仍使全域 Gate 暫停；這是本次保留的交易日權限模型。`MARKET_INTERRUPTED` 和 `CLOSED` 的既有閉鎖語意不變。`NEW_ORDERS_PAUSED` 的 Gateway-level cancellation permission 保留，但跨到 Risk 的實際 durable accept 必須另作契約驗收，不能以取消未成功卻宣稱通過。

### II. Offset 語意及一致性

- 明確區分 **Replica LEO**（副本本地 append 邊界）、**HW**（消費可見的複寫水位）、**LSO**（`read_committed` 交易可見端）與 **Consumer Group committed-next**（持久化恢復位置）。Kafka `Admin.listOffsets(OffsetSpec.latest())` 的數值名稱、查詢 `IsolationLevel` 和服務端實際語意須在固定 Kafka 4.4.0／Java client 實測確立，**不可預設它就是 Replica LEO**。在 Matching commands 以能處理的 committed-visible 來源邊界作為 backlog 的主要參考；另保留 Broker physical-end 供來源完整性／驗收，不把它直接當成未完成業務命令數。
- `offsetGap = max(0, visibleEnd - committedNext)` 只代表**offset 位置距離**，不是精確 record count。transaction marker、aborted transaction 或 log gap 可能占 offset。若需要精確 pending-business-command 數，使用有定義的 runtime/cursor 訊號，而非直接改名。
- 一次 Kafka `listOffsets` 與 group commit 查詢**不是原子快照**。Observation 包含 source topic ID、partition、matched owner identity/incarnation、query isolation、每個取樣的開始／結束時間、status observedAt；對來源 identity 改變、世代切換、倒退或交錯值不得直接做同世代差值。若 broker/source range bracket 或重採樣不能證明一致性，保持保守拒絕，但不誤報已確定資料毀損。
- 只承認 Kafka 持久化的 Matching source committed-next；Native `next_commit_offset` 是 pending candidate，不得替代 Broker 權威。下游 Critical Consumer 仍使用 PostgreSQL durable source cursor 和獨立 `read_committed` visibility oracle，不能退化為 Kafka group offset 或 process-local cache。
- 取樣時序、Clock skew、collection duration 和 freshness 應有界；相同舊樣本重複 report **不可構成新的三次 OPEN 資格**。最小做法是完整 collector 一次完成後的單調 collection generation/sequence，再驗證所有必要 source 的最新身分與有效 observedAt；不能以 `report()` 呼叫次數作新證據。空閒狀態值可相同。已知 quarantine 之後的舊 evidence 不得清除 sticky fault。超時、缺資料、未驗證來源不推定安全。

### III. 初始 OPEN、穩態交易及故障恢復

- **PRE_OPEN／Fresh startup**：維持既有五 partition Open Barrier、session/artifact/image/profile、唯一 Owner/Lease/PVC、完成 recovery 的嚴格證據，不以新的 progress policy 當作 startup readiness 的替代。若啟動時存在歷史資料與需要 replay，必須先達到受信任的已恢復來源邊界。
- **OPEN／穩態**：只有在 safety/evidence 可信且 latency/capacity/forward progress 符合門檻時，允許正常有界 backlog；每個監控 epoch 不要求 `offsetGap=0`。一旦過載或失去進度即進入既有 PAUSE，不採用自動 reopening。
- **暫停後 operator OPEN**：必須證明導致暫停的根因已消除、有足夠**新的**完整觀測及穩定恢復、通過原三次新鮮資格驗證，並由 operator 明確下達 OPEN。若取消單持續寫入造成新 backlog，則以可驗證安全容量和進度判定恢復，而非無法達到的永久零 lag 目標。任何 hard fault／quarantine 恢復需滿足原既有更嚴格條件。
- **回滾**：新政策開關及門檻是 immutable deployment configuration，禁止交易日內 hot-change；若需還原為保守舊行為，要經受控 redeploy／重新驗證、留下操作審計，不得直接對已開始的 command 改變回放與提交語意。

### IV. Forward Progress、時效、容量

- 規格化 Matching per-partition `sourceCommittedNext(t)`、`visibleEnd(t)`、`firstObservedBacklogAt`、`lastCommittedProgressAt`，以**相同來源身份與連續獨立新樣本**驗證 commit 單調。僅當 backlog 確實存在時檢查 stall；空閒分區 committed-next 不變是正常現象；持續提交但新增量長期大於完成量仍屬持續過載，必須由 backlog／容量 hard cap 擋下。
- **區分 Age 的三種證據**：`oldestObservedInFlightAge`（process 已 poll 的 record）、`firstObservedBacklogDuration`（Gateway 第一次觀察到 backlog 後的時間）以及 `oldestSourceRecordAge`（真的 Kafka 最舊未消費 record 年齡）。目前 CriticalConsumerProgressTracker 只知道 recordPending 後的本地 age，Matching 沒有完整 source age；`firstObservedBacklogDuration` 對源頭最舊命令年齡只可能提供**下界，不是上界**。toy 第一版以來源與 pending 可信時的 stall deadline + bounded capacity 來保護，不聲稱已有 per-command 最大等待 SLA。若既有 adapter 能低成本得出可靠 oldest source age，才將之納入硬判定；無證據不得推導為零。Owner restart／epoch change 後不沿用不可信的 process-local 計時。
- **Capacity** 先使用既有 `input_ring`、`output_ring` 的 occupancy/capacity、`pending_inputs`、`pending_publications`、可觀察的本機 queue/in-flight 限額及依賴 CDC delivery-lag。Kafka transaction commit latency 先量測，不需要第一版新增完整分散式 trace。區分 soft warning、hard pause；容量硬界線不得比可證明的 bounded runtime 容量更寬，亦不得只看單一 Ring 已滿才注意在 Kafka 等候的 backlog。以實際系統中的秒與具名容量定義閾值，絕不以單一任意 `lag=100` 作安全憑據。
- **進度判定**：一個以上可比較的有效樣本才可以證明 progress trend；必要的取樣 window 因新 Owner 或觀測中斷而失效，先保守暫停。`deltaCommitted=0` 在無 pending 時不構成 stall，在 pending > 0 時需要同時評估 age、transaction state、capacity 與已校準的 stall deadline。防止短暫噪音震盪可以使用只作用於**可用性 warning/pressure** 的有界持續時間；**不得**延遲 known hard safety fault。
- **分開設定門檻**：Matching 的進度停滯 deadline 不繼承 Critical Consumer 的 30 秒／120 秒。Critical Consumer 的 30 秒 warning／120 秒 pause 只能在**真正能覆蓋欲判定的 pending record**且年齡可信時宣稱具備時效保證；既有 `recordPending` 只觀察到已 poll 記錄，不能默認涵蓋 broker 上未 poll 的 backlog。toy 可保留為 best-effort warning，當關鍵 pending-age 無權威時仍由已驗證的進度／容量／未知來源保護，不能拿年齡欄位缺失當成無 backlog。所有測試 deadline/soft-hard limits 必須從固定 Local 工作量與真 fault detection budget 校準，未校準前正式政策保持保守，不能預設 Production SLA。

### V. Deep Module / Seam 決策（限必要改動）

保留單一 `TradingSystemStatusEvaluator` 作為 Gateway-readiness 的 domain **interface**，並保留 `GatewayOperationalController` 作 state transition 與審計的高階測試 seam。`GatewayOperationalState` 管理有界、逐筆證據驗證的歷史 window；Kafka/Matching/Consumer adapters 只供應具名、不可猜測來源的 normalized facts。內部將 **integrity/identity** 與 **progress/pressure** 的判斷分開，使外部 domain policy 仍維持簡潔、純粹，避免在 QuickFIX handler、Kafka adapter、Risk 和 test harness 各實作一次 policy。**不引入獨立 coordination module、不新增新的全域 Gate、不重新定義 Kafka 原子提交**。實作時以 refactoring 不改既有 FIX interface 為原則；在必要前不得為測試新增多層透傳型 shallow modules。

### VI. Observability / Audit

每個必要 source-bound epoch 保留**決策所需的最小診斷**：Gateway decision/reason/audit actor、sample sequence/start/end、Topic/Owner/partition identity、Kafka end 的 query isolation、Broker committed-next、offset gap 可信度、最近兩次可比進度、可確認的 Ring/pending/hard limit 與是否存在可信 oldest-age；若已經量測則附 transaction latency。未提供欄位標 `UNKNOWN/UNVERIFIED`，不得補零或替換成待提交的 candidate offset。將不必要的全欄位每秒日誌改成狀態變化／故障時的 bounded diagnostic；真實驗收計算 collector 持續時間、timeout 次數與掃描成本。**上述權威 admission facts 不依賴 Prometheus、Collector、Tempo 或 Grafana 的可用性；telemetry 只能鏡像或彙整既有判斷，不能反過來成為 Gateway 的決策輸入。**

### VII. Local Observability Stack — Prometheus / OpenTelemetry / Grafana

**目標與既有基礎**：沿用 [canonical observability target](../../../services/docs/platform/observability.md)。Java 模組已使用 Spring Boot Actuator 和 Micrometer；`MicrometerDeliveryMetrics` 已提供 delivery events/observations，Risk CDC、Account、Persistence、QuickFIX consumers 共用其 adapter。Kubernetes base 的部分 Java Pod 有 `OTEL_SERVICE_NAME`、`OTEL_RESOURCE_ATTRIBUTES` 和 `OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318`，但**僅有環境變數不等於已啟用 OpenTelemetry SDK/exporter**。Native Matching 以約每秒一次的 runtime JSON 提供 Ring/pending/identity；目前 Local Kustomize 沒有部署完整 Prometheus、Grafana、OTel Collector 或 trace store。這是**既有訊號接線與必要最小增補**，不是重新設計 Matching hot path。

**觀測拓撲**（所有權歸 Local observability overlay，不改 live business source）：

| 遙測訊號 | 來源 → 收集／儲存 → 查詢 | 最小實作決策 |
| --- | --- | --- |
| Metrics | Java Micrometer `PrometheusMeterRegistry` → **Prometheus scrape** → **Grafana Prometheus data source** | Spring Boot 4.1 額外加入相容的 Prometheus registry、在內部 management port 開啟對應 scrape endpoint；QuickFIX 目前 base-path `/`、path mapping 和其他 Spring Pod 不同，**必須依實際 endpoint 驗證**，不可盲設所有為 `/actuator/prometheus`。不重複經 OTLP 與 Prometheus 各送一份同名 metrics。 |
| Matching runtime metrics | 既有 Native JSON → **低頻、唯讀 exporter／既有 status adapter** → Prometheus → Grafana | 只映射 Ring capacities、occupancies、pending inputs/publications、owner runtime status；重用既有 1s snapshot，**不能在 matching hot path 做 network push、阻塞或每筆寫檔**。無合適 exporter seam 時先用既有 Gateway/Native 狀態欄位，另票完成，不造脆弱側車。 |
| Traces | 選定 Java 模組的 **OpenTelemetry SDK/Micrometer Tracing** → **OTLP/HTTP** → **OpenTelemetry Collector** → **Tempo single-binary Local** → Grafana Tempo data source | OpenTelemetry 本身不是 trace backend。Tempo Local 單程序、檔案或短期 ephemeral storage，不部署 microservices/object storage/Kafka-based observability pipeline。先追蹤 Gateway → Risk → Account 的同步 RPC 與 Kafka publish 準備階段，**跨 CDC/Kafka/Native 的不連續 trace 先以既有 durable IDs/logs 關聯**，不能假裝已有 single complete trace。 |
| Logs | 現行結構化 ECS stdout + Gateway durable operation audit → `kubectl logs`／Source-bound Issues evidence | 本期**不新增 Loki 或 Elasticsearch**；少量 traceId/spanId 可在不外洩身份的情況下補入現有日誌，不把原始 FIX payload、token 或 Account 敏感欄位送往 telemetry。 |

**先有可證明的 business facts，再有 dashboard**：只建立一份最小 Grafana Dashboard，Panel 涵蓋：Gateway global state/自動 pause 事件次數與 `reason_class`；五 Owner 的 `committed-next` 和相應 **有註記的 visible-end／gap**；Source sample freshness、collector latency/failures；Matching Ring occupancy/pending；Risk CDC 已有 durable lag/age；Critical Consumer progress/quarantine；FIX accepted/rejected/unknown counts 及受限延遲分布。**短暫 Gateway PAUSE 不能只靠每 10–15 秒 scrape 的 state gauge，必須有累計 transition counter**；真正的市場轉移證據仍是 Gateway durable audit。`committed-next` 為位置 **gauge** 而非經任意重啟永不回退的業務 counter；source epoch 改變時 dashboard 必須顯示觀測 invalid/unknown，不把零值當作已完成。

**Instrumentation 原則**：Metrics 最少只需 bounded `service`、`owner_partition`（本 profile 0–4）、`status`、`reason_class`、`dependency` 這類列舉值；必要的 `topic` 只能使用固定業務 topic，禁止 `orderId`、`ClOrdID`、`commandId`、`traceId`、session/token、動態 `symbol`、實際 UUID/Topic ID 或任意 exception message 作 Prometheus labels。Latency 使用標準秒數 histogram，不為每筆指令建立獨立 time series。OpenTelemetry resource identity 使用目前既有 service namespace/environment 約定；用受控 tracing sample ratio（預設沿用 Spring 官方低採樣，必要的測試可明確覆蓋），tracing **永遠不能**當成 100% durable order accounting。只做有實際 callback/adapter 支援的 instrumentation，不同時啟用 Java agent 與 SDK 的重複自動追蹤。

**Isolation／資源／安全**：

- 新增 opt-in `Local observability` Kustomize overlay（或在同一 run 中顯式套用的 additive Kustomize），資源只屬於**該次 disposable run-owned Kind**；以單 Replica Prometheus、Collector、Grafana、Tempo monolithic 為上限，採用清楚的 image/version pin、resources requests/limits、單一小容量 retention window、必要時 emptyDir；不得影響核心服務既有 RF3/minISR2、Topic IDs、Lease/PVC、owner topology、K8s probe 和正式 `verifyAll`。
- Prometheus metrics/OTLP receiver/Grafana 僅允許同 namespace Pod／明確 NetworkPolicy；Grafana 使用本機 `kubectl port-forward`，**不設外部 LoadBalancer/Ingress**。Production 需要獨立的 auth/TLS 設計，本次不照抄 Local 不安全設定至 staging/production。
- **Collector、Tempo、Grafana 或 Prometheus 失效**：觀測資訊短暫遺失或查不到可以接受，但 Gateway 真實交易狀態、Risk CDC、Owner readiness、Quarantine、Kafka source commit 不得因此改變；exporter 非阻塞且有固定隊列/timeout，故障不會造成業務 queue 無界增長。監控 backend 就緒**不能**成為 `OPEN` hard prerequisite。
- 簡短 run 的觀測資料經 Grafana 截圖或儀表板匯出，只能當**輔助 evidence**；正式 source-of-truth 是固定 source/image/run、Kafka/Admin/DB/FIX 及原 Gate 安全收據。使用者既有要求保留：精簡證據貼回相關 GitHub Issues、精確清理 owned resources、移除本機 `out/` 驗證產物；不做大量永久 Grafana PVC。

**部署策略**：第一個切片只做 Java Prometheus `/metrics` 和一個可用 dashboard；第二個切片導入 OTel SDK + Collector + Tempo 的有限 Java trace。Native exporter 是否值得另開 Ticket，須以目前 status JSON 類型能否不破壞既有讀取方式實證。不要把「可在 Grafana 找到 latency」當作放寬交易安全閘的前置理由，也不讓完整 TraceID 穿越 Kafka／Native 成為新業務協定。

### VIII. 已發布 Tracer-bullet Tickets 與執行順序

`/to-tickets` 已於 2026-12-08 發布 [GitHub 新規格主票 #319](https://github.com/WenHsuanYu/SimpleMatch/issues/319) 及六張工作票。主票／子工作票是已建立的追蹤資源，**不是**生產安全政策的實作授權或任何 Gate PASS；本檔仍是 DRAFT。本地只在現有 `master` 工作樹進行逐票 `/implement`（TDD → Standards/Spec）及 `/retro`，不採用建立 integration branch/worktree 的平行實作路徑。

| GitHub 工作票 | 垂直交付（獨立可驗證） | Blocked by |
| --- | --- | --- |
| [#320 B1：可信 Kafka Observation + 新鮮 OPEN](https://github.com/WenHsuanYu/SimpleMatch/issues/320) | 實際 Gateway Controller 測試能捕捉跨時間 Kafka Offset 誤判與舊 READY 重複資格；可信觀測語意 RED→GREEN，零 Lag 政策此票不放寬 | 無 |
| [#321 B2：進度與容量感知全域 Gate](https://github.com/WenHsuanYu/SimpleMatch/issues/321) | 正常小 Lag 不再立即 PAUSE；真實 pending stall、容量上限、Lease/quarantine 仍 fail-closed；採信 source-bound 量測 | #320 |
| [#322 O1：Prometheus + Grafana 最小 metrics](https://github.com/WenHsuanYu/SimpleMatch/issues/322) | 既有 Java Micrometer/Native JSON 真實訊號 → Local Prometheus → Grafana 一頁 dashboard；可核對短暫 Gateway PAUSE Audit，collector 不參與准入 | **無**，可與 #320 並行；不需要等待新 Policy 指標才能展示現有訊號 |
| [#323 O2：OTel + Collector + Tempo tracing](https://github.com/WenHsuanYu/SimpleMatch/issues/323) | Local Grafana 可查看 Gateway→Risk→Account 同步 Trace；不承諾 CDC/Native 完整追蹤；Exporter 故障不改交易結果 | #322 |
| [#324 B3：同 Trace 消融／負向控制](https://github.com/WenHsuanYu/SimpleMatch/issues/324) | A0–A3 同 source trace、誤暫停、真 stall、容量、身份衝突、quarantine 等 fail-closed 回歸，Gate 資料不依賴 Metrics Backend | #321；**不以** #322/#323 作安全依賴 |
| [#325 B4：原 Gate 單一 Fresh Kind 整合驗收](https://github.com/WenHsuanYu/SimpleMatch/issues/325) | 同一個潔淨、run-owned Fresh Kind 週期保留 #267→#268→#269 的原 AC，250 FIX 真實業務、零非預期暫停、無 interwave reopen、完整 `verifyAll` 與監控隔離負向控制 | #324、#323；正式 Gate 仍依 #267 PASS → #268 PASS → #269 驗收 |

首先可並行的 frontier 為 **#320 與 #322**，兩者不能使用新的 branch/worktree 隔離提交而造成與既有 `master` WIP 混票；應按工作樹和檔案 ownership 順序調度。**方案 C、變更 FIX/Matching 公開契約、增加第二個正式 Fresh Cluster 都不允許**。#267、#268、#269 仍是權威驗收 Owner，新 #325 不會取代或提前關閉它們。

## Testing Decisions

### RED-capable 目標與目前限制

先在**真正會改變 Gateway 接單狀態的 seam** 架設 deterministic regression：使用已存在的 `TradingSystemStatusFixtures`、`TradingSystemStatusEvaluator`、`GatewayOperationalController`、fake Clock 和 audit recorder；先 OPEN 再送出某一 Matching Owner 的短暫可信 offsetGap、持續遞增 committed-next、age/capacity 未超標的連續樣本。現行程式應令 Gateway `PAUSE_NEW_ORDERS`（RED），方案 B 期望仍 OPEN（GREEN）。反向同一 seam：Owner 不進度且有 pending、硬容量超限、資料/Lease 錯誤、quarantine、clock/sample 串流斷裂，必須 PAUSE/INTERRUPT。

目前既有 Gate 4 真實 log 證明直接 pause，但**缺少其當下完整 source trace**，因此不能稱該事件的 underlying root cause 已被複製／判決。已存在的單元測試也沒有覆蓋完整的受壓後連續進度判斷；上述 RED loop、source-bound sampling 及最小化測試是實作的必做第一項。單純 Kafka CLI 看見 `lag=1` 不是正確 Gateway bug seam；完整 Fresh Kind 也不適合當每次程式修改的 RED loop。

### 固定測試矩陣

| Case | 輸入與干擾 | 預期觀察／結果 |
| --- | --- | --- |
| T01 | 無任何新指令且 committed-next/end 均穩定 | OPEN eligible，沒有虛構 stall |
| T02 | 有限的正常 Kafka append→Matching atomic commit 間隙，連續進度與 bounded capacity 正常，觀測來源可信 | OPEN 保持，不因單一 offset gap 自動 PAUSE；未知真正 oldest-age 不得被標為已達成 SLO |
| T03 | READ_COMMITTED LSO、READ_UNCOMMITTED HW 與物理 LEO 不同；marker/aborted transaction | 不把 offset count 當業務指令數；不假報 transaction completion |
| T04 | end / commit 查詢交錯，出現 `committed > end` | 不誤認 confirmed regression；重採樣失敗時保守 PAUSE |
| T05 | Matching P0 backlog 持續且 committed-next 長時間無進展；對照 idle 沒有 pending 的同樣 `delta=0` | 前者於核准的 fail-closed deadline 內 PAUSE；後者不誤判 stall；即使 runtime READY 仍遵守來源進度 |
| T06 | output ring／pending publications 達硬上限；Native producer transaction timeout | 立即 capacity PAUSE，保持原子 committed-next、不重複 event |
| T07 | Owner Lease identity／permit 失效，owner duplicate，session/artifact conflict | 保留既有 fail-closed／INTERRUPT 分類，不由改善計時掩蓋 |
| T08 | source Kafka topic ID/partition、incarnation 更換、缺 snapshot、stale/Clock skew | 不以舊進度解鎖，新資料不足則 PAUSE |
| T09 | Critical Consumer 短暫且有界 backlog；已 poll 且 age 可確認、broker 尚未 poll、consumer restart 三種情況 | 正常小 backlog 不立即 PAUSE；30s warning/120s PAUSE 僅在該 record age 真可信時作為證據；未觀測到 pending 不等於沒 backlog；quarantine 仍 INTERRUPT |
| T10 | 已確定的 Account/Persistence/QuickFIX durable quarantine，後續舊 READY 混入 | sticky interruption 不消失、不自動開放 |
| T11 | `NEW_ORDERS_PAUSED` 下的公有 FIX cancel，Risk CDC backlog 在上限 | 規格化 durable accept／explicit reject，不假稱 Gateway allow 等於已持久化成功 |
| T12 | 三次不同 collector generation 的 READY、同一份 READY 重播三次、idle source offset 不變、Quarantine 前後交錯、人工 OPEN／pause／day close | 只有**三次新採樣**才取得資格；重播不得累加；idle 可認證；qualified operator 才可開，CLOSED 不 reopen，audit 保留 |
| T13 | 250 真實 FIX IOC，五 Owners 各 50、10 波 ×25；Kafka RF3/minISR2 | 250/250 完整業務＋Kafka＋Account＋Persistence＋Query＋QuickFIX receipt、各 sourceNext=51，正常負載下不發生無根據自動暫停；不能只靠 interwave operator reopen 充當成功 |
| T14 | 故障注入 Owner SIGKILL/controlled replacement／critical Pod 故障／UMD 可選依賴故障 | 符合既有 #268、#315 的安全／恢復，optional UMD 不擋核心交易 |
| T15 | FIX 新單確認 Risk durable ACCEPTED、Risk transport UNKNOWN、Matching terminal 各階段 | 分清 `PendingNew` 與 Matching completed；UNKNOWN 路徑不得假冒確認成功，不修改既有 FIX wire contract |
| T16 | Account reservation 長時間保留、Matching terminal 延遲、SIGKILL/replay 後重送 | 未經權威終態不得因 timer 釋放資金；最終 terminal/applied/released 僅有一次正確業務效果 |
| T17 | 相同正常工作量下，Gateway collector scan/timeout cost 與 end-to-end latency 分開觀察 | 以同 run 的 bounded counter／duration 記錄；collector 負擔明顯過重才重構，不能直接以 `monitorIntervalMillis=1000` 判為可承載 |
| T18 | Spring Boot 4.1 `/metrics` 與 `/actuator/prometheus`（實際 Gateway/Java port mapping 分別驗證）、Prometheus scrape | 原已存在的 delivery gauges/counters 可被 scrape，最小 Gateway／Owner gauge/counter 可讀，labels 固定；不把不存在 exporter 或斷線匯出誤判為 READY |
| T19 | 當 Gateway 每秒 OPEN→PAUSE→reopen 比 Prometheus scrape 間隔更短 | Transition counter／durable audit 可顯示每個暫停，單獨 gauge 漏掉不視為 PASS；Grafana Panel 與權威收據可核對 |
| T20 | Java OTel sync trace → Collector → Tempo → Grafana；trace sampling、缺 span／collector 失效 | 至少一條 Gateway/Risk/Account trace 可查詢；未被抽樣或跨 Native/CDC 未串接部分明確標 unknown；Collector/Tempo OFF 時 FIX/Risk/Matching outcome 不改變、export 非阻塞 |
| T21 | 低 cardinality／資源壓力／短期保存與精確清理 | 0–4 Owner 和列舉 reason labels，無 orderId/ClOrdID/token/TraceID 作 metrics label；scrape/telemetry overhead 有界；owned Kind 刪除後 Prometheus/Grafana/Collector/Tempo 無殘留 |

### 消融與判定

在**相同 source/recorded trace** 下比較 A0 零 lag policy、A1 時序／語意修正、A2 forward-progress + **first-observed backlog duration（非最舊 source age）**、A3 加硬容量 guard；獨立的 fault negatives 驗證 owner stalled、Lease 失權、資料衝突、quarantine、時間過期與事件重播。避免把不同 Cluster、不同負載下的減少 pause 歸因給單一策略。toy 最小報告：正常負載 unexpected pause 次數/持續時間與人工 reopen 次數、故障 PAUSE latency、FIX receipt min/max + p50/p95（樣本允許再報 p99）、Owner commit 進度／最大可信 backlog/capacity、250 FIX 真實業務 oracles、fencing/replay invariants。無足夠樣本**不承諾** p99.9、日常錯誤預算或延遲 SLA；可以報原始測得分布，不將單次工作量當作統計上可信的 production performance benchmark。量測證據未足不能啟用新策略。

驗證順序為現有 Unit/Controller seam RED→GREEN → focused Kafka 4.4.0 read-committed/Admin semantics → critical Risk/FIX backward compatibility → source-bound disposable Local shared Fresh Kind 全套 Gate（**同一個正式 Fresh Cluster 週期**，不得每 Gate 重建）→ 原本未過濾 `verifyAll` → Standards/Spec 雙軸審查＋retro＋精確 run-owned cleanup。所有驗證資料最終應以精簡 source-bound 收據存 GitHub Issues，不在 `out/` 長期保留；嚴格遵守既有 Gradle/CI、no canonical resource、no secrets、no unsafe git action。

## Out of Scope

方案 C 的分區局部接單、交易日內 hot-change、無授權的 Kafka／Lease／Risk／Account／Matching transaction 協定改動、批次化原子提交／性能大重構、放寬簽署的 250 FIX 工作負載、弱化 failed/replay/inbox oracles、Multi-region HA、Staging/Production 和既有未核准的 upstream TV1/TV2 測試範圍。也不在本票新增 UNKNOWN outcome 的永久背景 FIX 補送保證、reservation TTL 自動 release、繞過 Risk CDC 的強行 cancel accept、每指令跨服務完整 trace、高基數 Metrics、全量 Loki/ELK logging、Production HA telemetry、長期 Production availability SLO／99.9%/99.99% 認證。這些有真需求再單獨設計，不能藉 B 偷渡。不把 Local 案例假稱 Production 性能認證；除本規格明確選定的**小型、可移除 Local 觀測堆疊**之外，不再引入第二套 coordinator 或監控平台。

## Further Notes — 專業設計反問與未決定事項

以下是實作**不得偷偷決定**的產品／安全選擇；建議先以 source-bound 量測做決策，不要任意填預設數字：

| 優先 | 專業人士會問的問題 | 影響／建議決策證據 |
| --- | --- | --- |
| P0 | **「接單成功」是哪一個不可逆時點？** FIX PendingNew、Risk terminal、Account reservation、CDC publication、Matching atomic commit，彼此代表什麼？ | 定義端到端 receipt 和接單後最長可容忍等待；避免 Gateway 假稱 Order 已完成 |
| P0 | **當 Kafka 來源未讀、讀入 Ring、已 match、publish in-flight、transaction commit 未確認，各自如何量測？** | 設計單調 checkpoint 與可驗證 age；單一 committed-next 不描述全部階段 |
| P0 | **可以接受新單最長等待多久？** 正常、尖峰、重啟/replay、異常分别是多少？ | SLO 與 stop deadline 的事實來源；決定 latency threshold，而非任意 lag count |
| P0 | **當 backlog 仍有進度但增長比處理速度快，何時必須開始拒單？** | 應由輸入速率 λ、實測 μ、bounded in-flight、保留期限與 worst-case 消費能力決定 |
| P0 | **端到端取消單在 Risk CDC backpressure 下是否必須 durable accept？若不能，正確 FIX 回覆為何？** | 現行 ADR-0010 明示 Gateway 與 Risk 契約落差；不能用取消單高優先策略繞過持久化或安全 |
| P0 | **什麼情況是真正資料毀損、什麼只代表取樣時間錯開？** `committed > end` 是否一定有同 epoch、一致查詢證據？ | 禁止假性 INTERRUPT；確認疑似衝突時先 PAUSE 加權威重採樣 |
| P0 | **遇到缺資料、clock skew、Admin timeout，允許保守等待多久？** | 目前 stale 5s、collector 3s，控制迴路易受短暫依賴抖動影響；不能延遲已證實安全事件 |
| P0 | **故障中的舊 Owner 仍 READY 或進度仍有動態時，是否可能越權 commit？** | 既有 Lease/transaction fencing 和 quorum/UID 仍是 hard safety；progress 不能代替 ownership |
| P1 | **Matching command source 與 matching.events 的資料可見邊界是否相同？** | 指明 topic、producer transactional/非transactional、LSO/HW/markers；不能跨 topic 比同一 offset |
| P1 | **監控查詢自身佔用多少 Broker/Admin/PG 工作量？** 特別是每秒 5 owner group queries + downstream read_committed history scan | 需 bounded collection、觀測者不得令業務 Kafka throughput 降級，也不能因查詢超時一直 pause |
| P1 | **有負載時需要幾次可信 sample 才算 forward progress？無負載時 0 進度如何證明健康？** | 防止 idle 誤報、sample 重複、隨機過場現象；不以平滑平均掩飾最舊命令過期 |
| P1 | **來源被保留期限截掉、Broker leader epoch 改變或 consumer group 丟失，如何區分 recoverable 與 fatal？** | 必須保留 Open Barrier / replay / no offset reset 的安全契約 |
| P1 | **同時十波 25 筆成功，是否代表 250 符合可用性 SLO？** 是否記錄測試期間 pause/open 人工次數？ | 應把「全數完成」與「正常負載無非預期暫停」當成兩個獨立的 assert；原 Gate4 audit 容許 interwave pause/reopen |
| P1 | **壅塞由 Kafka transaction commit、Match execution、Risk/Account 還是 CDC 所造成？** | 必須先有 command-to-event 的階段延遲分布，否則可能治錯模組 |
| P1 | **失敗後以同 run／source 重播 trace 是否真的可重現現象？** | 歷史 #267 缺 pause 時刻同步 offset，下一次觀測設計要保存足夠可歸因 timestamp |
| P2 | **正常 backlog 的恢復門檻和阻止震盪的 hysteresis 對運營有何成本？** | 可作用於 warning/pressure，但硬安全事件不能用多次確認延遲 |
| P2 | **先做方案 B，未來是否仍需要方案 C 的分區局部准入？** | 目前維持全域，只有明確跨 Owner 隔離證據後另立規格 |

### 提案應先核准的參數（留空而非虛構）

toy 第一版**只要求核准三組新決策**，其他沿用現有硬限制或純觀測欄位，避免每一個訊號都生成一個新的外部 configuration surface：

1. `matching_stall_pause_after`：有**可信非零待處理來源**且沒有 Broker committed-next 推進的最長安全觀察窗；不能從空閒 partition 起算，監控資料丟失時保持舊 fail-closed。
2. `matching_capacity_high_watermark`：沿用 Native 已知的 Ring／pending hard capacities 作上界，再以真 Local stress 確定提前背壓的有限 threshold；是否單一水位或多個內部閾值由最小實作驗證決定，不要求公開十多個 knobs。
3. `observation_validity_budget`：Kafka source identity/visibility、取樣交錯與 collector freshness 可以安全比較的有限期限；既有 5s stale、3s collection、1s polling 先作約束，非實測證明不需更動。

另需**一次性的規格決策而非新程式參數**：A. `PendingNew`/Risk confirmed vs UNKNOWN 的承諾定義；B. toy FIX 延遲以何種量測起訖點與結果報告，300 秒是整批測試上限、非 per-order SLO；C. cancel 的 durable accept/reject/unknown 語意（是否改 Risk 的 CDC backpressure 在獨立票決定）；D. reservation 不自動按時間解凍；E. 三次開盤必須是三個新的完整來源採樣。各設定需記錄 measured baseline、fail-safe 行為與審查結論。**沒有已核准參數之前，生產 Gateway 不可啟用更寬鬆的策略。**

### Primary references

- [Apache Kafka 4.4 KafkaConsumer JavaDoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)：committed position、manual partition、transaction LSO/HW、markers and gaps。
- [Apache Kafka 4.4 ListOffsetsOptions](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/admin/ListOffsetsOptions.html)：Admin isolation semantics 必須顯式核對。
- [Apache Kafka 4.4 KafkaProducer JavaDoc](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)：`sendOffsetsToTransaction` 和原子提交。
- [Spring Boot 4.1 Actuator Metrics](https://docs.spring.io/spring-boot/4.1/reference/actuator/metrics.html)：Prometheus Registry／endpoint、OTLP metrics。
- [Spring Boot 4.1 Tracing](https://docs.spring.io/spring-boot/4.1/reference/actuator/tracing.html)：OpenTelemetry starter、OTLP exporters、trace sampling。
- [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/configuration/)：receivers/processors/exporters 和 OTLP。
- [Grafana Tempo Local single-binary](https://grafana.com/docs/tempo/latest/set-up-for-tracing/setup-tempo/plan/)：monolithic mode 不需要 observability Kafka 微服務佇列。
- [Prometheus Metric and Label Naming](https://prometheus.io/docs/practices/naming/)：有界 labels/cardinality、命名與單位。
- [Google SRE — Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/)：symptom vs cause、latency/traffic/errors/saturation。
- [Google SRE — Service Level Objectives](https://sre.google/sre-book/service-level-objectives/)：小量可解釋的 SLI、完成時間分布，避免過量目標和統計假承諾。
- [FIX Trading Community — Trading workflow](https://www.fixtrading.org/wp-content/uploads/download-manager-files/FIX-Latest-Specification-Trade.pdf)：`OrdStatus` 與 `ExecType` 不可混淆，不以 `PendingNew` 當成完成成交。
- [#267 容量驗收與失敗診斷](https://github.com/WenHsuanYu/SimpleMatch/issues/267)：仍須正式真實驗收。
