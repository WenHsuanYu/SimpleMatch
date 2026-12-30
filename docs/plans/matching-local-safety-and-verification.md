# SimpleMatch Matching：Local 安全、功能與驗收

本文件規範 Matching Ownership、Kafka publication/replay 與 Kubernetes 恢復的現行 Local 需求及驗收標準。名詞以 [GLOSSARY.md](../../GLOSSARY.md) 為準。未完成事項及里程碑證據由 owning GitHub Issues 維護；若既有 Issue AC 與現行規格衝突，結案前須明確對齊，不得默默略過。驗收依 [L0–L3 政策](../verification/local-production-like-certification.md#spec-level-acceptance-policy)。

**適用範圍**：尚未正式上線、沒有需保護的歷史客戶交易資料之 SimpleMatch Local，目標為五個固定 Matching owners／五個 Kafka partitions、每 owner 的 Book count 由核准 Artifact 決定、單一 Market Data。使用現行來源、實際隔離 Kafka/PostgreSQL/CDC/QuickFIX 與明確擁有的 Kind 環境。**不宣稱**跨區域 HA、Production EOS、無停機升級、實際交易所接入或完整跨 Owner Broker fencing。驗收的是現實可維護的本機系統，而非故障排列組合。

## 2026-12-18 核准的架構減法目標

[ADR-0023](../adr/0023-native-matching-lifecycle-and-kafka-recovery.md) 記錄 #421 已核准的目標：以正常 StatefulSet/Kubelet 生命週期及 Kafka 原生交易恢復取代自製 Lease 授權、五秒 self-fence、predecessor attestation、Matching PVC locator 與強制 shutdown drain；不新增替代協調或 checkpoint 機制。以下安全性、功能與 LV-01–07 已依此目標整合；設計核准或部分驗證不能視為完整實作／驗收。原有業務、來源、隔離、Session Close 與 L0–L3 gate 不變。

本次 #421 里程碑：R01（#422）完成，共用 group、全新 offset 初始化及 retention 配置有對應驗證；Local risk-command PASS，三個 Broker 的生效 retention 均已讀回。R02（#423）已結案，獨立程式碼審查 GO，Native 真 Broker CTest 通過（1 driver test、3 fixture steps）。#425（R04）已完成。R03（#424）與 R05（#426）尚待驗收。實際來源 SHA、詳細證據及結案以 owning Issues 為準，不由本段推導整合 L3 PASS、完整 delayed-RPC 安全性或 TV2 認證。

## 驗收範圍與環境

各實作票依必要 L0–L2 驗收，Spec 以 L3 完整後端部署及代表性業務結果結案。依 owning Issue／Spec 選擇原生驗證入口，不強制 Fresh Kind 或冷建置。首次部署須建立必要全新依賴狀態；故障恢復須保留 authoritative state，不得 reset 共享資料或 offset。依 [Local runbook](../verification/local-production-like-certification.md) 使用授權的 simplematch-local 與 run-owned namespace，固定 verification-local tag，同一 Docker daemon 序列執行，使用原生生命週期及 cache。必要 fixture 缺失須失敗。不得碰 canonical 資源。

不以記憶體量測、靜態預算、NMT、cgroup/RSS 或自製 build/test receipt 作為驗收前置條件。保留業務所需的 Pod/container、Kafka、PG、artifact/session 身分與失敗斷言，以及 Kafka/PG 等必要持久化儲存；不要求 Matching 專屬 Lease/PVC oracle。正常 Kubernetes readiness 足以承擔 control-plane readiness；證據路徑失效不得阻止獨立擁有的資源清理。每日工件透過 Immutable ConfigMap 交付。Testcontainers 部分啟動失敗須證明原生清理後才可移除自製 inventory。

### Trading Query R18/R19

正常 Local R18/R19 信任健康、隔離 Kubernetes 的 graceful scale-down、bounded Pod deletion wait、零 desired replicas／無 Trading Query Pods、rollout。無需 CRI/PID、CNI 或舊 HTTP 連線獨立證明；不涵蓋緊急斷線、強制刪除或網路分割。Matching 的獨立安全與恢復驗收依下列契約。

R18 保留實際業務讀取及成交證據。Matching ACK、source pin 與 checkpoint 由既有真 Broker listener 回歸驗證。R19 保留 V1/V2/V3 各自授權語意與所有舊憑證拒絕，兩次 replacement 均正常 scale-to-zero／無 Pods／rollout；只在 V3 執行一次代表性 Account 停機發布與精確 durable catch-up。

R19 的 Account 來源驗收採既有 Fresh-state、已收斂 fixture：在 V3 停機後以完整
Kafka latest 原生列比對 READY checkpoint 候選，發布兩個
已知 seed 後、重啟前確認五個 partition 的完整預期邊界（seed 各加一，
其他不變）。不解析 Kafka offset CLI；不把 PG 候選當作來源權威。
保留恢復後 checkpoint、inbox、業務及授權 oracle。此為
測試 fixture 範圍，不宣稱驗收任意保留
前綴、初始 backlog、同時有其他 Account 發布或外部管理操作重建 Account
topic 的情境。Account topic generation 不變是隔離 fixture 的前提，不是額外驗收。

## 一、Local 必須實現的安全性與功能性

### 安全性（不得降低）

- **單一有效寫入者與故障拒絕**：同一 Matching partition 不得有兩個獲授權的活躍 writer。信任正常 StatefulSet/Kubelet 程序排他性及獨立 Kafka producer fencing；manual assign 不構成排他鎖。前代存活不明不得強制接手（含 force-delete、Node 刪除及 out-of-service 操作），不要求自動跨節點容災。Control Plane 失聯本身不要求五秒停機；仍須維持實際依賴與 Gateway readiness/freshness 契約。固定 transactional ID 並不單獨證明延遲 RPC 安全；不可逆終止 fenced、未知 commit 或 fatal error 的程序。Reverse fencing 僅可造成暫時不可用，不得造成無權提交、遺失、重複權威效果或 offset 倒退。
- **程序終止**：SIGTERM 停止 intake、撤銷 readiness，終止執行緒與 Kafka clients；不要求 pending commands 全部提交才退出。SIGKILL、fatal error 與正常重啟使用相同的 Kafka 恢復流程。Trading Session Close 是獨立業務完成及 finalization 契約，仍須保留。
- **來源進度與重播**：穩定 Kafka Broker committed-next C 是唯一 Matching 恢復進度權威；不可倒退或以其他 checkpoint、Kafka log-end 取代。驗證 Open Barrier、session、artifact、route、image、schema、topic identity、retention 與實際 topology；維持雙 SPSC rings、單 writer、deterministic replay [0,C)，不重新發布已提交輸出。相同 EventID／payload 重送不得生成重複業務效果，衝突則拒絕。
- **Kafka 保證的界線**：#317 已在正式 Matching Driver 導入命令級 Kafka transaction，將 0／1／N outputs 與 source next-offset 一起提交；維持下游 inbox、checkpoint、reconciliation 及 PostgreSQL commit-before-ACK。Native Broker 測試並不等於任意舊 Owner RPC、跨 Broker 故障或完整 Local EOS 已獲認證。不得允許已知雙寫、資料遺失、進度倒退或非法放行。
- **下游資料與權限**：Risk/Account Outbox→CDC→Kafka、Trade Ledger、Trading Query、FIX、Market Data 的業務身份、交易結果、冪等性與 durable progress 必須一致；需持久化的 Kafka 消費流程在 PostgreSQL commit **之後**才 ACK source。Risk/Account 等必要交易授權依賴失效時 fail-closed；Trading Query／非關鍵 Market Data 故障不能擅自阻擋核心交易。保持 least privilege、mTLS/Secret、無安全退路、禁止憑空 reset shared slot/offset。
- **Gateway Q6**：健康 Matching incarnation 改變本身不撤銷既有 OPEN；須符合 fresh business readiness、Risk、recovery、identity、Kafka/critical progress、quarantine 及一致性要求。保留必要 incarnation 觀測一致性，不將它當作獨立 admission lock。已觀測的 unsafe/stale evidence 按既有規則 pause/interrupt，只有 authoritative reconciliation、fresh qualifying observations 及人工 OPEN 可恢復；Gateway 重啟不得恢復 OPEN。Telemetry 不授予或撤銷交易權威。

### 功能性（Local 實際使用）

- 部署隔離、具明確所有權的 Local 5/400、PostgreSQL/Flyway、三個 Kafka Broker（RF3/minISR2）、Kafka Connect/CDC、五個 Matching Owners、Gateway 及必要下游服務；首次部署驗證必要全新狀態，啟動 Open Barrier 並確認必要資源健康。Kind Nodes 可安全重用。
- 真實 public FIX BUY/SELL、resting/cancel/IOC 等適用的業務場景，結果能在 Kafka 事件、資料庫投影與 FIX receipt 中交叉確認；重送不得造成重複交易。
- **正常 Pod replacement** 在正常 Kubernetes 生命週期及原有 Kafka/PG/session 狀態下恢復 Order Book 與 READY，不覆寫 offset，並成功處理後續 FIX 命令。若 Gateway 確實已 pause/interrupt，須人工 OPEN；健康 replacement 不強制觸發 pause。
- **非受控失敗（SIGKILL、容器重啟）** 不得為了可用性偷越安全契約。現行必跑 `BackendAcceptanceKubernetesTest` 也要求同 Pod 重啟後安全恢復至 READY；若做不到，必須如實列為**可用性驗收失敗**。是否允許改為人工恢復屬未來獨立產品決策，現階段不能直接跳過測試。
- 必須能查到被拒絕的權限／依賴、恢復卡住的原因、Kafka 與 Pod/container 身分；所有驗證資源必須隔離且精確清理，不碰 canonical cluster/registry。

## 二、對應的 Local 驗證標準

- **LV-01 — 源碼與環境**：使用實際 source/image-bound、隔離的 Local deployment；確認五 owner／五 partitions／routing artifact／session 與 image identity，Kafka 3/3、RF3/minISR2、各 Broker 生效 offset retention 90 天與 journal retention 30 天、PostgreSQL/CDC、Flyway、Secret/網路與必要 Pod 健康。驗證授權 fresh-session 初始化明確零進度且不覆寫既有進度。禁止以不相容或失效證據代替本次驗證。
- **LV-02 — Native 安全契約**：執行既有 C++ Runtime/Driver 回歸，覆蓋原子 0/1/N outputs 與 source next-offset commit/abort、確認後才推進本地 completion、未知結果、fenced/fatal terminal stop、確認後本地 ACK 失敗時不可繼續、禁止原程序 producer reinitialization。保留 SIGTERM 停止 intake/readiness 及資源終止與正常 publication/backpressure 契約，不要求強制 drain。必要負向測試不得以 happy path 取代。
- **LV-03 — Broker 與恢復來源**：以 pinned 真 Kafka Broker／既有 CLI 或客戶端及 Native recovery seam 核對單一 group 的獨立 partition offsets、明確零、missing/invalid offset 拒絕、穩定 C、來源 pin、retained replay、無歷史 republication、無遺失/重複及 committed-next 單調；普通 recovery 不重設進度。使用協定證據與既有真 Broker seam 評估支援的正常生命週期與延遲 RPC，具體資料安全缺口仍阻擋驗收。固定 ID、process termination 或 group metadata 不能單獨證明任意 Broker fencing。
- **LV-04 — 正常受控接手**：非 force Pod replacement；查舊／新 Pod UID、新程序身分、runtime READY、原 Kafka/PG/session 與 replay 狀態，以實際 FIX 新命令及 Kafka/下游結果驗證。Local 正向驗收不額外要求部署級 ACK／commit timeout 故障注入矩陣，但 LV-02 的 deterministic 負向測試仍必須通過。
- **LV-05 — 非受控重啟**：沿用既有 SIGKILL 與 restart 業務測試；核對同 Pod 新 container ID、exit/restart、runtime readiness、原 Kafka/PG/session、source replay 與後續 FIX/下游效果。若安全拒絕但無法在既有測試預期內恢復，分類為**安全拒絕、可用性 FAIL**，不可回報整體 Kubernetes PASS。
- **LV-06 — 業務及下游**：執行 public FIX、Risk/Account CDC、Trade Ledger/Trading Query/MDS replay、critical 依賴故障拒絕、optional Market Data 故障時交易持續、冪等及完整性斷言；不以 mock 或 synthetic probe 代替現有必要場景。保留 Gateway 既有 readiness/controller 與 Kafka Admin seam：健康 incarnation 維持 OPEN、actual unsafe/stale pause/interrupt 後人工 OPEN、Gateway restart 不恢復 OPEN、來源/交易身分及獨立 critical consumer 防護。
- **LV-07 — 完整驗證與清理**：維持 `:tests:architecture:test :services:trading-query:test`、`verifyOutboxPublicationAndRecovery`、Native、Java、`check -x test`、manifest、Kubernetes 的原生 owner，依 Spec 範圍完成適用驗收及 L3 實際部署。精確清理所擁有的暫時資源；dirty worktree 的結果只對該次來源有效。

**驗收結論的規則**：單一正常接手場景可單獨記為「已驗證」；只要本次必跑測試仍有 FAIL，就不能宣告 `:tests:kubernetes:kubernetesTest` 或完整 Local PASS。沒有實測的要求標「未驗證」，設計目標不能冒充既有實作。#317 的已啟用 transaction 不推導 TV2／任意故障情境已認證，也不額外要求 Fork 或新服務；任何實際無權寫入、offset regression 或重複業務效果均須阻擋。

## 三、Matching 故障恢復契約（#315）

- **故障範圍**：保留正常 SIGTERM／Pod replacement 與同 Pod SIGKILL 的安全自動恢復；信任正常 Kubernetes 程序生命週期，禁止前代存活不明時的強制接手。已終止前代的 Kafka 在途效果仍需納入支援範圍的安全評估；不新增 Node loss、網路分割或未確認前代終止的跨節點自動接手認證矩陣。
- **簡化原則**：在功能、安全、公開契約及必要驗證等價時，優先刪除不再需要的邏輯、複用既有深模組及縮小介面，而非疊加新程式碼、雙路徑或抽象；不以行數下降為理由降低 fail-closed 或業務正確性。既有路徑僅在替代方案通過對應驗收後才退休，不保留不必要的永久相容分支。
- **#315 原生工具替代**：全面追溯因 #315 在 `tools/` **新增的自製程式碼**（包含已提交的版本），目標是**移除這些程式碼**，使用 Kubernetes／`kubectl`、Kafka CLI、PostgreSQL／`psql`、Gradle／CTest 或其他原生、由上游維護的標準能力代替，減少本專案的自製工具維護成本。僅將邏輯搬到其他自製 helper、wrapper 或另一個 `tools/` 模組**不算完成替代**。應逐項盤點起源、必要驗證、其他 Issues 的呼叫者及替代後的可觀測證據；原有、非 #315 引入的測試與程式不得誤刪。Open Barrier／source next、topic/container identity、read-committed 可見歷史、獨立 oracle 與 fail-closed 等契約**不得降級或移除**；若現有原生工具不足以建立等價證據，應留下明確未解 blocker、保持 Issue／驗收 OPEN，而非保留新增自製 verifier 當作已達成原生替代，也不得禁用既有 blocking gates。五項 upstream deferred scenarios 必須仍有可追蹤的 scenario-only 記錄，維持 NOT RUN／NON-BLOCKING，可改在 Issue／規格中記錄，不必保留 #315 新增的 Java scaffold。
- **Kafka 身分與固定分區**：每個邏輯 Matching partition 使用固定 `transactional.id`（`simplematch.matching:matching.commands:<partition>`），跨程序重啟不變，每個程序複用一個 persistent producer；manual `assign()` 不使用 Group Rebalance／Assignment Listener。共用 `matching-partition-consumer`，offset 仍按 group/topic/partition 區分。Broker `offsets.retention.minutes=129600`（90 天），journal retention 30 天；有效 Session 必須完整保留必要歷史。只有授權 fresh-session provisioning 可在全新空來源上初始化各 partition committed-next=0，不可覆寫已有進度。
- **統一啟動與恢復**：正常生命週期及固定 assignment → 初始化交易 → 取得穩定且明確存在的 committed-next C → 驗證 identity、retention、Open Barrier → deterministic replay [0,C)，抑制歷史 outputs → seek C → live，符合業務前提後 READY。C=0 為已初始化的空 committed prefix，不代表 Open Barrier 前已 READY。缺失、無效、越界、不穩定 offset、查詢失敗、歷史缺失及 identity conflict 均 fail-closed；不使用 earliest reset、隱式零、snapshot 或 checkpoint 替代，不新增 watcher、generation store 或獨立 Activation Gate。
- **交易與錯誤恢復**：partition 同時最多一筆交易，每一命令完整的 0／1／N outputs 及 source next-offset 同一交易提交；Produce ACK 並非權威完成，只有確認 transaction commit 才推進 live completion。僅依 Kafka Client 明確允許的同一操作重試語義，在有界期限內重試；未知結果、fenced producer 或不可恢復錯誤須不可逆停止並退出。不得猜測 commit/abort、繼續使用可能已超前的 Order Book、重新初始化原程序 producer、另發獨立 authoritative source commit 或新增 rollback/snapshot 機制。由原生 restart/backoff 進入相同恢復流程。
- **開發期 Local-only 切換**：本階段沒有上線客戶、歷史資料或既有資料遷移問題；驗證使用明確擁有、相容且符合所需初始狀態的 Local 5/400 環境。設計不承擔既有 live session 升級、歷史資料相容／遷移、舊新 Producer 混用、雙寫、永久 feature flag 或 Migration Service；不觸碰 canonical 叢集或 registry。上述限制不改變現行公開 FIX／Proto／Event ID、業務正確性、必要 CI 與 Local 驗收契約。
- **必要驗證及精簡**：依 LV-01–LV-07 與 L0–L3 政策，保留 Native Runtime/Recovery、真 Kafka、BackendAcceptanceKubernetesTest 及 FIX／下游業務 seam。Kafka physical offsets 不單獨證明 read_committed 可見歷史、event key/bytes、PG inbox/checkpoint/topic pin 或 rolling digest。依 #315 原生替代要求，無等價原生能力時保留必要安全判斷，標示替代 BLOCKED，不宣稱完成原生替代。

#### 非阻擋的上游 Kafka 情境

| 情境 | 未來必須驗證的情況及可觀測條件 | 執行前提 |
|---|---|---|
| KIP-890／TV2 舊 epoch 寫入 | 固定 `transactional.id` 的 B 以新 epoch 提交 outputs 與 source next=105，延遲的 A Produce／TxnOffsetCommit 均遭拒；核對 PID／epoch／實際 TV2 negotiation、read_committed 及 `__consumer_offsets`，不得倒退到 next=100 | 能確認 TV2 的 Broker／Client 與舊 epoch request hold/release |
| KIP-890／TV2 延遲前代封包 | 前一交易的延遲 Produce／TxnOffsetCommit 不得加入下一交易或造成重複可見事件、回退 committed-next；涵蓋 0／1／N outputs 及適用的 abort、retry | 可捕捉 EndTxn PID／epoch lineage 並精確延遲交易邊界封包 |
| KAFKA-21700 Sender force-close | 舊 Java Producer 的 `InitProducerId` 尚未送出時以 `Duration.ZERO` 關閉，B 用相同 ID 接手提交後，A 不得送出舊初始化或反向 fence B；已送出 request 不在此修正範圍 | 已修復 client 與能在 Sender 邊界暫停的故障注入 |
| KAFKA-20357 epoch 輪替 | Producer epoch 32766/32767 邊界切換 Producer ID，Coordinator 在 metadata commit 後／reply 前故障；重試不得誤 fence 新 owner 或授權舊 owner，亦不得產生重複提交 | 可控制 epoch 邊界及 Coordinator failover 的 Broker fixture |
| KAFKA-20734 離線事件分區 | 交易在 EndTxn marker 傳遞期間失去 event partition leader，恢復後 commit/abort 必須有唯一終局；核對 marker、LSO、可見事件及 source next，而非只看 ACK | RF3、多 Broker、可控制 leader outage 與 bounded marker observation |

以上五項情境均 NOT RUN／DEFERRED／NON-BLOCKING；僅在具備上游版本、可重現 fault injection 與獨立 Broker 證據時進行，不新增測試 scaffold。Pinned Kafka 4.4.0/librdkafka 2.14.2 的 TV1 延遲同 epoch RPC family 屬延後的上游協定故障範圍，不新增封包攔截或故障矩陣，也不從普通 Broker 測試推導 TV2 negotiation 或完整 fencing 認證。支援的正常生命週期若發現具體 late-write、offset regression、重複權威效果或其他資料安全缺口，仍阻擋退休及驗收；reverse fencing 僅在維持資料安全時容許暫時不可用。

### Gate 4 代表性負載（#267/#325）

Gate 4 使用 50 筆真實 FIX IOC（五 Owner 各 10 筆、兩波各 25 筆）。Open Barrier 後最終每個分區 physical end 與 durable committed-next 均須為 11。保留每筆 FIX、Risk、Account、Matching、Trade Ledger、Trading Query、MDS 及原生 source baseline 斷言。正常負載只觀察 OPEN / OPEN_ELIGIBLE；任何意外 pause 或 interwave reopen 均 FAIL。刻意注入的 critical failure 須 fail-closed，由 operator 明確重新 OPEN。

每波須取得 terminal receipts 及 interwave admission audit／OPEN 觀察；只在最終執行完整 convergence，原生 CLI 完整行比對五個 partition next=11，獨立 stable committed-next、read-committed source、業務效果和 fleet identity 均保留。Topic durability 由 provisioning Job 驗證；不重複驗證一般業務階段的 metadata 或 topic ID。Matching 正常替換／SIGKILL 等來源敏感恢復由同一既有 Broker Admin observation session 核對 commands/events topic identity，其他必要 runtime/source pin 驗證不變。不新增 parser、依賴或額外部署案例，不宣稱 sustained throughput 或中間 zero-lag。

Risk credential denial 在移除 run-owned immutable Secret 前，先 native
scale-to-zero 並等待原 Pod 完全刪除，以免舊 Pod 引用仍維持 kubelet cache；
仍須驗證無憑證的替代 Pod 未啟動，以及恢復後同一替代 Pod UID Ready。

## 四、未來要提升至 Staging／Production 的實際補強方向

- **先定產品假設與 SLO**：決定真實資金／客戶資料是否存在、交易重複與延遲容忍度、RTO/RPO、可用性與恢復是否允許人工介入；由風險與事故影響決定故障認證範圍，而非先建立所有競態的笛卡兒乘積。
- **授權與舊 Writer 隔離**：驗證 Node loss、SIGKILL、長時間 pause、API/Kafka 非對稱斷線和 delayed in-flight RPC。在確實需要自動跨 Owner 恢復時，選擇由**受保護資源能驗證**的 generation/fencing、經證明的 drain barrier 或等價協定；Kubernetes Lease 本身不是 Kafka Broker fence。證明無晚到舊 Owner 權威結果、source 進度不倒退及 B 不被 reverse-fence。
- **Kafka 原子發布（另有已接受設計目標）**：評估 Kafka transaction 將一筆 Matching command 的完整 outputs 與來源 next-offset 同一交易提交；要求 `read_committed`、abort/timeout、producer epoch／consumer generation、Broker failover、overlapping producers 的真 Broker 正反測試。若 pinned Kafka／librdkafka 無法支援，保留未認證狀態並評估其它具體架構，不為單一協定版本開長期自製 Fork。
- **端到端交易正確性**：在 Kafka transactional visibility、部分輸出、0/N 輸出、重送、checkpoint、CDC/PG/FIX 重啟、交易結果 reconciliation 下，證明權威歷史一致且無重複可見業務效果；不要要求所有微服務同步 ACID。
- **平台與營運品質**：帶真實用量／失敗演練的資源容量、p99、背壓、備份與恢復、故障監控與告警、金鑰輪換、最小權限、Supply-chain image/source provenance、變更回滾及獨立環境部署；再由 Staging 訓練 Production promotion 的獨立授權與 Gate。
- **逐階段投資**：以修復 Local 已知的 SIGKILL 安全恢復可用性為首要目的，允許提前驗證所需最小 Broker fencing／Atomic Matching Publication；其餘 Producer/commit ambiguity 與完整故障認證依事故模型、明確 SLA、安全性與業務風險逐步擴充。既有 deterministic fail-closed 負向能力始終保留。

### 相關 Kafka KIP：目前適用性（不是另一組 Local Gate）

- **[KIP-98](https://cwiki.apache.org/confluence/display/KAFKA/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)**：定義 Kafka producer idempotence 與 transactions 的基礎。#317 已啟用 Matching Kafka transaction；仍不得由此推導跨服務或任意故障情境的 Kafka EOS 已認證。
- **[KIP-447](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103093950/KIP-447%2BProducer%2Bscalability%2Bfor%2Bexactly%2Bonce%2Bsemantics)**：交易式 source-offset 提交可攜帶真正的 consumer-group generation/member metadata；目前 Native consumer 使用直接 `assign()` 而不是已驗證的 group membership，不能把共用 group 當作已具備 group-generation fencing。未來採用前須同時審核 consumer assignment 與 transaction protocol。
- **[KIP-890](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/235834631/KIP-890%2BTransactions%2BServer-Side%2BDefense)**：Kafka 4.4 Broker 支援強化的 transaction protocol；**Broker 支援不等於 pinned librdkafka 2.14.2 或 SimpleMatch 已使用 TV2**。目前缺少現行 Native client negotiation、producer epoch、fault recovery 的 source-aligned 認證，故不能把 TV2 計入 Local 已實現能力；如要提升到更強的 Broker fencing，先驗證受支援 client 版本及真實協定，再評估成本。
- **[KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)**：改善 consumer group 協調；不會自動為直接 `assign()` 與固定 Owner 建立 group-generation fencing。Local 不為此擅自更換分區 ownership 模型。

以上是本主題目前的 **Proposal → 客戶端能力 → 實作使用 → 已驗證** 差異盤點，不是完整 Kafka KIP 目錄，也不是升級指令。其它 Kafka KIP 是否適用，應由具體問題及已釘選的 Client/Broker 實測決定，不新增平行驗收計畫。
