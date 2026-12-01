# Self-maintained librdkafka TV2 Fork — gated engineering specification

Archived applicability (2026-12-01): **HISTORICAL / CONDITIONAL RESEARCH,
NOT_SELECTED for the current Local verification contract**. The existing native
build still uses the stock vcpkg librdkafka port, not this proposed Fork.
The original G0/G1 experiments and closed engineering tickets do not prove
Strict P0, activate TV2 publication or deliver G6; incomplete Gate checkboxes
are not current Local `verifyAll` prerequisites. A future Fork integration
requires a fresh explicit owner decision, version/ABI assessment and five-owner
400-book topology re-baseline. Retain all dated experiments below unchanged.

日期：2026-11-25\
狀態：Draft / Conditional GO for G1；A–C 均納入規格，但後續 Gate 尚未獲得實作授權。\
適用：SimpleMatch Native Matching、既有 WenHsuanYu/librdkafka Fork。\
基線：SimpleMatch HEAD `0693ba51`（有 56 項既有 WIP）；不得以本規格覆寫其內容。\
決策來源：2026-11-25 Conditional GO 研究結論及 G0 真實 Reference Verification。

**Current-contract boundary (2026-12-01):** This proposal predates the accepted
[ADR-0018](../../adr/0018-single-five-owner-topology-and-unified-market-data.md).
Its references below to a fixed 15-owner fleet, 15 physical partitions, and
150-book sizing record the **original 2026-11-25 Standard baseline and G0–G6
study fixtures**; they are not the accepted target for new SimpleMatch work.
ADR-0018 selects five Matching owners with 400 books each for the successor
topology. Any future TV2 integration must explicitly reconcile partition,
capacity, recovery, and validation requirements against that accepted contract
before gaining a new authorization. The historical G0 measurements and the
unapproved G1–G6 scope remain unchanged.

## Problem Statement

原始 2026-11-25 設計基線的 SimpleMatch 依賴 librdkafka 2.12.0；其既有 Native 路徑使用 idempotent publication 與獨立
Source Offset Commit。Kafka Transactions Version 2（TV2，KIP-890）提供更強的 Kafka
transaction fencing，但不會自動將 Kubernetes Lease 轉為 Kafka Producer Authority。

以每筆 Matching Command 重新初始化 Producer 達成 fencing 的候選設計成本過高：
R6 隔離 RF1 實測（35 次／組，排除前 5 次）Persistent median 4.8025 ms、mean
10.0033 ms、p95 28.178 ms；Fresh Init median 61.974 ms、mean 270.5096 ms、
p95 510.860 ms。這是 legacy Native cost screen，不是 TV2 的效能驗收。

目標是保留 Persistent Producer，使昂貴的 ownership retirement、fencing、transaction
resolution 和 recovery 留在所有權切換路徑，不新增永久 Publisher Service、額外 Standby
Matching Pods 或自訂 Broker 作為預設依賴。只有在實驗證據持續支持安全性與維護成本時，
才從 Prototype 升級到長期維護和正式整合。不能為了保留此架構偏好而降低 Strict P0。

## Solution

在既有 GitHub Fork 上規劃可與 upstream 同步的 TV2 開發路線，依序完成層級 A（可執行
Prototype）、層級 B（可維護 Fork）、層級 C（SimpleMatch Strict P0 整合）。
通用 Kafka Protocol 實作在 Fork；Matching Partition Ownership Permit、Lease 與 deterministic
replay 留在 SimpleMatch。正式引入依賴時，優先驗證 Git Subtree + vcpkg Overlay Port；
只有在明確失敗或成本證據支持時，才切換至 Git Subtree + CMake add_subdirectory。

各層級均為目標範圍，不是一次性投入的承諾。每個 Gate 產出可查驗證據、修正假設、
更新工時與剩餘風險，並有回退、停止、等待 upstream 或重新選擇架構的出口。

### 現有契約（不得弱化）

- 固定 15 Matching Pods；`matching-N` 直接對應 command/event partition N。保留雙 SPSC
  Disruptor rings、single writer、既有 backpressure；Matching Core 不執行 Kafka 或 Lease I/O。
- 既有 Matching Event / Trade identity、key、payload、output order、Trading Session、
  Routing Policy 與 Open/Close Barrier 語義不變。
- 每個已接受 Source Command 的完整 0..N 個 deterministic Matching Events 與 O+1
  Source Group next-offset 必須同一 Kafka transaction 提交；abort 不得推進權威 K。
  零輸出也必須有正確 offset-only transaction；歷史 replay 只重建狀態，不重新發布。
- 舊 Owner 在 Formal Lease Handover 後不得提交新的權威 Event、降低 Source Group K
  或 reverse-fence 後任。單獨的 local deadline、group generation 或 shared transactional.id
  不滿足這個要求。
- 不允許 premature offset commit/PVC checkpoint，unknown outcome 不猜測為 abort 或成功。
  所有關鍵消費者須在 read_committed、既有 inbox、PostgreSQL 及 FIX replay 下收斂到
  deterministic baseline；Kafka 原子 commit decision 不等於所有 partition 同時可見，
  更不自動證明跨資料庫或 FIX 外部效果原子性。
- 維持現行 ACK-before-commit 契約，直到正式 Atomic Transaction 路徑通過驗收；
  不在同一 live partition/session 混用兩種權威發布方式。
- 遵守 ADR-0009、ADR-0010、既有 L2/P0 規格及五秒 self-fencing 設計。不把 Formal
  Lease Handover 重新定義為 READY 之後；不將自我 fencing 當作撤銷已送出網路請求。
  尚未核准的 ADR 更新必須在 G4/G6 取得獨立審查及開發者批准。

## User Stories

1. 作為交易系統開發者，我希望在投入長期 Fork 成本之前，以真實 Kafka 和 Java
   Reference Client 確認 TV2 的可行性。
2. 作為 Fork 維護者，我希望在既有遠端 Fork 上清楚分離 upstream mirror 與 TV2 patch，
   避免無法追蹤的 vendor 修改。
3. 作為 Native 開發者，我希望使用同一個 Persistent Producer 連續提交多筆交易，
   不需逐筆重新初始化。
4. 作為 Native 開發者，我希望 Client 確認 TV2 feature finalized，而不是只看 RPC
   version，並在無法取得所需 protocol 時 fail closed。
5. 作為交易系統開發者，我希望 zero/multi-output command 和 Source Offset
   共享一個 transaction，避免遺漏或部分提交。
6. 作為 Fork 維護者，我希望正常 EndTxn 回覆的 PID/Epoch 變化與 rollover 正確繼承，
   且不引入自動採納新未授權 Init 身分的行為。
7. 作為系統維運者，我希望舊 Owner 的未完成交易在接管前得到安全解析。
8. 作為系統維運者，我希望 stale Producer 不能 reverse-fence 新 Owner、使 K 倒退，
   或在 Formal Handover 後產生新權威交易。
9. 作為系統維運者，我希望 timeout、fenced、unknown outcome 有明確狀態及恢復路線，
   不因自動重新初始化而破壞 authority。
10. 作為系統維運者，我希望 Coordinator/Leader failover、expiry 和 delayed reply
    都有 regression evidence。
11. 作為系統維運者，我希望安全地判斷 terminal markers 及 stable K，並在不足時保持
    NOT_READY，而非猜測 K=0。
12. 作為 Matching 開發者，我希望所有權切換不引入額外常駐服務，也不修改撮合演算法。
13. 作為 Native 建置維護者，我希望延續既有 vcpkg/CMake target 與 presets，
    避免兩套 librdkafka 同時連結。
14. 作為 CI 維護者，我希望任一 vendor source 變動均反映在 ABI Cache、Docker image
    及 Kubernetes source fingerprint，而非悄悄使用舊二進位。
15. 作為 CI 維護者，我希望原本 CI 繼續執行，新增的 TV2 regression suite 不被
    mock-only 測試取代。
16. 作為 downstream 開發者，我希望 replay、physical offset gaps、事件身分與
    inbox/outbox 處理可被實際驗證，且不引入重複業務效果。
17. 作為交易系統開發者，我希望看到真實 TV2 的 steady-state latency、throughput
    與 recovery latency，據以評估是否值得繼續。
18. 作為 Fork 維護者，我希望有可重現的 upstream 同步、版本 pinning、授權、
    ABI 相容性、資安修補及 rollback 政策。
19. 作為專案決策者，我希望每次驗證失敗都能修正後續規格、估算與 Gate，而非讓
    後續工作無條件繼續。
20. 作為專案決策者，我希望 KAFKA-20734 的原始反例及測試規格保留，即使研究階段
    暫緩重跑，也不使正式驗收失去該要求。
21. 作為專案決策者，我希望所有 G0–G6 的證據明確區分 Reference、Native、
    整合與 Production Certification，不將有限正面測試升級為無條件安全證明。

## Implementation Decisions

### D1. 層級與投入模型

| 層級 | 交付目標 | Gate | 原始估算（工程人日） |
|---|---|---|---:|
| A | 獨立 TV2 Prototype，通過真實 Broker 主要路徑，證實可採用的 Client state machine | G1；G2/G3 早期 feedback | 9–17 |
| B | 可維護通用 TV2 Fork，完整 differential correctness、效能及限制式 lifecycle 能力 | G2–G4 | 27–55（含 A） |
| C | SimpleMatch Strict P0 整合、Subtree packaging、跨系統及正式驗收 | G4 合成義務；G5–G6 | 額外 21–44 |

原始條件式總估算 48–99 人日（B+C，不重複加計 A）。Subtree packaging 早期估算
3–6 人日，作為 G5/C 預算內的待核對 work package；不要再機械式加計到總數。
這些不是實際工時、承諾或核准預算。G1 後依實際 diff、回歸失敗、upstream 差距與
實作時間重新估算；若超出原估算上界或安全假設失效，提交 scope/cost 重新決策。
A/B/C 工程層級與後述 A/B 包裝方案是兩個獨立分類。C 是目標，不是 G0 的既成結果。

### D2. Fork Repository 與 upstream 同步

已核對 2026-11-25 遠端：

- Fork：https://github.com/WenHsuanYu/librdkafka
- Upstream：https://github.com/confluentinc/librdkafka
- GitHub metadata：isFork=true，parent=confluentinc/librdkafka，default branch=master。
- Fork 當時唯一 branch master 與 upstream master 指向同一 commit
  `bf8a2f30b722ac007eb7f1847ea76d78455cd422`。
- upstream v2.16.0 tag ref 為 `c6c9973cf1b25394c58e0cade13a36f386856f77`；
  此為 tag ref，G1 必須解析實際 commit、核對 upstream tag/branch 與 TV2 能力，
  不能直接當成已核准開發基線或當前最新發布。

目前尚未 clone 到本地端（依開發者提供資訊）。本規格不執行 clone、建立 branch、
push 或 subtree import。G1 獲准後才取得獨立 Fork clone（與 SimpleMatch 工作區分開，
在已授權位置），設定 origin 指向既有 Fork、upstream 指向官方 repo。建議
Fork master 作純 upstream mirror，另設獨立 TV2 開發線（名稱待批准），以固定 release
commit 為候選基線，先比較原始研究基準 2.12.0 與實際重新核定的 Local 依賴版本，再到該 release 的 ABI、feature、dependency 與
交易管理差距；不以 moving master 作發布基線。SimpleMatch 仍為單一 master worktree，
Fork 專用 branch 不代表授權在 SimpleMatch 建 branch。

通用 TV2 patch 與限制式 lifecycle API/政策分離；只在確有必要時擴充公開 C API/C++
wrapper，預設不破壞既有行為、signature、ABI；如不能相容，須記錄版本邊界和遷移驗收，
另行批准。維持 upstream C 實作風格，不改寫成 C++。Fork 不得理解 Kubernetes、
Lease、Trading Session、Matching Event 或 domain state。

每次 sync 記錄 upstream old/new SHA、patch inventory、conflict、security fix、
測試結果、package version、vendor tree SHA，先跑 relevant upstream regression 和
Fork differential suite 再發布固定 revision。避免只修改 SimpleMatch vendored copy
造成 divergence。初期 sync 成本估計：無關變更 0.5–1 日、一般 sync 1–3 日、
transaction 變更 3–10 日，重大變更未知；B 層級至少一次可重現 sync rehearsal，
再用實際工時建立維護策略。若 upstream 已加入合適 TV2，優先比較替代/縮小 patchset，
不因已有 Fork 而維持重複實作。

### D3. TV2 Client contract

Fork 必須具備明確 required-TV2 mode（介面名稱待 G1 決定），依 ApiVersions
finalized features 確認 transaction.version=2 及所有使用的協定版本、Coordinator
能力與 broker verification enabled 前提；不可靜默退回 TV0/TV1。既有非 TV2 mode
維持相容。

G1 以官方 pinned Kafka 4.3.1 Java Client differential reference 實作必要 wire
codec、feature negotiation、transaction manager、implicit participant registration、
TxnOffsetCommit、EndTxn reply、PID/Epoch 與 per-partition sequence migration、
Abort/empty transaction、retry 與 error classification。4.3.1 的 prior source
review 標出 Produce v12、TxnOffsetCommit v5、EndTxn v5、InitProducerId v4
basis、ApiVersions v3+；實際版本和欄位由 pinned upstream protocol schemas
核對，不因只支援某 RPC version 宣稱 TV2 已啟用。

正常 EndTxn 成功時只接受其合法 transaction lineage；處理 epoch advancement、
rollover、重送和 delayed/lost reply，防止將未授權 Init response 當合法 EndTxn
lineage。Once-granted Handle 只能沿合法 EndTxn lineage 演進，不採納新的
Init 身分；公開 init 呼叫一次不代表 wire retry 只有一次。必須覆蓋 internal
retry、reconnect、metadata expiry、fatal state、callback 和 destructor 路徑。

INVALID_PID_MAPPING、PRODUCER_FENCED、無法安全解析的 unknown outcome 等狀態
須以明確 error/state 傳遞。對未知 commit 不得假設 abort 並重新發布；fatal
restricted Handle 不可自動恢復到可交易狀態，不得為了 Liveness 自動建立新
Producer identity、降低 protocol version 或獨立 commit offset。一般 upstream
mode 的相容恢復策略與 restricted mode 分開。

### D4. SimpleMatch Ownership / Transaction composition（候選，非已批准的 P0 替代）

將每個 granted Process Incarnation 的 immutable、non-reused transactional.id
與 durable authority record 綁定。Record 至少以 Kafka cluster/log lineage、
Matching partition、Lease UID、monotone ownership generation、incarnation、
admission state 及 predecessor IDs 表達；resourceVersion 是 CAS token，
不是 Kafka 可直接理解的數值 generation。Pod UID 不能代替 Process Incarnation。
具體 schema、retention、recreation/ABA 與 concurrent recoverer CAS 設計在 G4 決定。

Candidate 的正常路徑：authorized persistent Handle → begin → produce 完整
0..N deterministic events → all ACK → stage O+1 → EndTxn → adopt legitimate
TV2 lineage。EndTxn ACK 代表 transaction decision 的 RPC 結果，不是所有 marker
materialization 完成的證明；不能以此作為 recovery certificate 或提前 checkpoint。
同一 partition 的連續 K 不得越過未完成 command；批次化、transaction concurrency、
預取等優化須另有完整原子性證明。初始 G1 先做一 command 一 transaction，
G3 依實測回饋，不先改業務契約。

Candidate 的 recovery 順序（G0 prototype 得出的決策模型）：

```text
ACTIVE(g,A)
  -> RETIRING(g,A)             irreversible durable CAS; no fresh grant
  -> Kafka Fresh Init(A ID)    retire all preexisting granted A lineage
  -> terminal resolution       every participant; explicit stable K
  -> reconstruct to K          verified deterministic replay, no republish
  -> initialize distinct B ID  ungranted; no business effects
  -> post-init CAS / formal handover to B
  -> ACTIVE(g+1,B)             only now new owner effects admitted
```

A 的已 accepted transaction 可能在完整 barrier 之前完成，不代表可在 formal
handover 後產生新 commit。Recovery fencer Handle 不執行業務交易。遲到的舊 A Init
即使獲得自己 ID 的新 PID，也不能得到 authority；不同 ID 防 reverse-fencing，
但本身不防跨 ID 的 source offset regression。所有允許產生 effect 的 incarnation
都要被 durable record 所涵蓋；未知 lineage 或無法確認的重建不得激活 B。
B 的 formal Lease Handover 必須晚於 predecessor fence/terminal/K 證明，
不容許先交付正式 Lease 再以 NOT_READY 當作免責條件。

G4 須審查與現有 L2-F（broker-boundary monotone generation enforcement）的等價性：
stock Kafka 檢查 PID/Epoch 而非 Kubernetes ownership generation；現有 G0.12
只提供 conditional reasoning。必須證明 accepted in-flight work、late Init/EndTxn
reply、rollover、partition guard expiry、Coordinator/Leader migration、
unknown outcome、concurrent recoverers/crash/restart、Lease/log recreation
均不破壞 strict invariants。測試只補充 source-backed proof，不以有限模型通過替代。
若等價性無法成立，停止正式整合，呈報是否需要 broker-side enforcement 或重選方案；
本規格不預先核准變更 Strict P0 或建立 Broker fork/Permanent Publisher。

保留既有 5s 自最後有效續租確認起算的 local admission deadline、CLOCK_BOOTTIME
與永久 self-fence 契約；Contender 需滿足 15s + certified drift margin、
UID/RV CAS 與有效回覆重檢。G0 的 isolated API 不是 production clock proof。
無法確認時 NOT_READY；不能將無限等待視為 practical Liveness PASS。
Normal-path 禁止每 command Fresh Init、遠端 Lease CAS、額外持久 journal/網路
fencing round-trip；現有必要 local permit check 不移除。所有 deadline、
timeout、maximum command output、backpressure、recovery SLA 必須經 G3/G4
量測與開發者核准。

### D5. 包裝優先序：Git Subtree + vcpkg Overlay Port（方案 A）

優先理由：目前 Native Messaging 使用 vcpkg manifest messaging feature 的
librdkafka 及 `find_package(RdKafka CONFIG REQUIRED)` / `RdKafka::rdkafka++`；
Docker runtime 亦從 vcpkg install tree 取得 libraries。Overlay Port 可維持
現有消費者 interface、dependency resolution、triplet 與 package export，
而不將整個 upstream C build graph 混入 SimpleMatch C++ project。

G1/G2 允許先做最小隔離 packaging spike（只在獲准的 disposable 目錄，不導入正式
Subtree）。G5 才導入固定的 Fork revision 到單一 vendor tree，建議放在
`third_party/librdkafka`；overlay recipe 建議放在獨立的 `third_party/ports/librdkafka`。
名稱與目錄屬 proposed，正式確定於 G5。整合時使用經審查的 subtree import/update
策略（是否 squash 待批准）；記錄 upstream SHA、fork SHA、vendor tree SHA
及 port version，避免 vendor 與 Fork 各自維護一套 patch。

Overlay Port 必須從已 pin、實際 vendored source 建置，而非重新下載 stock release。
保留 upstream vcpkg port 的必要 features/dependencies、C/C++ export target、
header/package config、license/copyright、TLS/Compression/SASL feature parity
與 Debug/Release/runtime 產物。不得以關閉原先使用的 feature 換取 build 成功。

Cache 風險：vcpkg ABI hash 會考慮 port directory 等輸入，但不能假定 port directory
以外的 subtree 自動進入 ABI hash。候選方法是由 deterministic vendor manifest/hash
作為 port ABI 追蹤輸入，建置前驗證 vendored source 對 manifest；評估 pinned vcpkg
版本的 VCPKG_HASH_ADDITIONAL_FILES 或其他官方支援機制。任何 actual source
變動（含新增、刪除、dirty tree）必須使已安裝 package 失效或明確拒絕 build，
不可只改外層 CI cache key。不要使用 developer-specific absolute path/未追蹤環境值
作為唯一來源證明。驗證 port checksum、ABI info、resolved library、runtime
linked version/feature 與 image fingerprint；冷 cache、warm cache、source
change A→B、rollback B→A 均需實測。不同 fork revisions 不能被誤認為同一 package。

建置/交付必須同步覆蓋 full-native-dev、messaging-enabled sanitized build、
現行 ci-fast/ci-sanitize、clang-tidy 與 Docker matching/fixture-publisher；
ci-fast 當前不含 messaging，不能冒充 TV2 CI。保持現有 core-only closure。
目前 .dockerignore 排除 third_party，Docker configure 尚未指定 overlay；
必須精確納入 vendor/port build inputs 而不放寬 credentials exclusions。
CI native 監看 third_party，但現有 cache keys 不含它；clang-tidy filters 也要檢查。
Kubernetes runtime/verification fingerprint 目前未選取 vendor/port source
及 CMakePresets.json；G5 要證明正確 invalidation 且不誤用舊 image。

### D6. 包裝後備：Git Subtree + CMake add_subdirectory（方案 B）

僅當方案 A 的隔離 spike/G5 驗證顯示不可接受的 cache correctness、ABI/export、
runtime packaging 或維護成本，且 A 的最小修正已評估後才考慮 B。不得僅因 B
配置較短而跳過 A。B 直接用 vendored librdkafka 的 CMake targets；root project
目前 LANGUAGES CXX，需在 messaging 啟用時引入 C 工具鏈並隔離 upstream options、
warning policy、install/test targets、include dirs 和 sanitizer flags。

B 必須移除或避開 vcpkg stock librdkafka 的重複 dependency resolution/link，
但仍可用 vcpkg 管理其 OpenSSL、compression 等依賴。必要的 target compatibility
adapter 僅置於一個 build seam；不改 Matching 所有 call sites。驗證 C/C++ ABI、
Debug/Release、static/shared（以現行支援設定為準）、runtime libraries、license、
CI/cache/fingerprint 與 A 相同的驗收；不得同時維護兩種正式 backend。
由 evidence 記錄 A 的 failure、B 的實際結果、預估維護差距及選擇理由，再核准切換。

| 比較 | 方案 A | 方案 B |
|---|---|---|
| 與現行 vcpkg/CMake/Docker 形狀 | 高相容，優先 | 改動較廣 |
| 來源與 cache 正確性 | 額外 ABI/source binding 必須實證 | CMake dependency graph 仍須實證，不能假定安全 |
| Upstream C build | 封裝於 package | 進入本專案 build graph |
| Runtime install | 維持既有 vcpkg 交付模式 | 重新確認 targets、install、library closure |
| 本規格決策 | 優先驗證，尚未通過 build spike | 有條件後備，尚未採用 |

### D7. 模組和測試 Seam

- Fork seam：既有 librdkafka 公開 C/C++ transaction APIs + 必要的最小 explicit
  capability/lifecycle surface；用官方 Java Client 作 observable behavior reference。
  真實 Broker 測試為主要 oracle，不暴露 internal state 只為方便測試。
- SimpleMatch seam：現有 messaging adapter、Partition Replay Coordinator /
  Driver、Partition Ownership Permit / Lease adapter 的 interface。集中交易 lifecycle
  與 authority composition，避免 business Core、Rings、所有 consumer 各自理解
  Kafka transaction internals。新增 interface 只有在既有 seam 不足且能降低
  caller knowledge 時才核准。
- Integration seam：公開 Kafka read_committed、explicit stable OffsetFetch、
  producer/transaction admin observations、真實 Kubernetes UID/RV CAS；
  使用 synthetic 及 deterministic Matching Command fixtures，最終透過 FIX/critical
  consumers 的可觀察結果和既有驗證入口完成。
- Build seam：唯一 RdKafka provider selection，compile/link/runtime provenance；
  真實 package test 不使用 stock binary 冒充 fork。

## Testing Decisions

### G0 baseline — 已完成有界研究；不得重寫歷史

| Gate | 2026-11-25 結果 | 證據邊界 |
|---|---|---|
| G0.1 | REFERENCE_PASS | Persistent TV2 40 sequential transactions |
| G0.2 | REFERENCE_PASS | 同 PID epoch 0→40 |
| G0.3 | REFERENCE_PASS | 8 zero / 8 multi；abort 後 K40、event oracle unchanged |
| G0.4 | REFERENCE_PASS | Fresh Init resolve unresolved transaction |
| G0.5 | REFERENCE_PASS | RF3 coordinator failover、old handle fenced |
| G0.6 | REFERENCE_PASS | RF3 Event Leader failover、ISR 恢復 |
| G0.7 | REFERENCE_PASS | Live A 舊 handle 及正常 EndTxn lineage 被拒絕 |
| G0.8 | SKIPPED_KNOWN_UPSTREAM_DEFECT | KAFKA-20734；先前實際 FAIL，僅此研究例外 |
| G0.9 | REFERENCE_PASS | selective offset marker hold；EndTxn ACK 不足 |
| G0.10 | REFERENCE_PASS | 真實 RF1 32769 transactions；PID3/e32766→PID4/e0；B K32770 |
| G0.11 | REFERENCE_PASS | transaction ID metadata expiry；舊 handle fatal |
| G0.12 | PARTIAL | bounded model 75 states / 122 edges / 0 violations；PID cache expiry witness；conditional proof only |
| G0.13 | REFERENCE_PASS | 實際 Kubernetes API/etcd + RF1 Kafka CAS/retirement/activation；有限時序 |

合計 11 REFERENCE_PASS / 1 PARTIAL / 1 SKIPPED；不是 full G0/Strict P0 PASS。
G0.10 的 50.814s workload 大部分為 offset-only，不能作 production latency；
G0.13 的 A initial ACTIVE 是 bootstrap fixture、舊 A commit 拒絕在 B activation
之前，沒有 post-handover delayed-request、競爭 Recoverer/crash/restart 或真實
Native timing proof。G0.12 的實際 PID cache expiry 無 leader migration/held wire
frame；正面 witness 並未覆蓋所有 concrete interleavings。舊測試源已依清理要求
移除，保留的 hashes/logs 是歷史證據，不是 executable test suite。

### G0.8 — KAFKA-20734 retained regression specification

只允許略過此專屬 regression scenario 的研究重跑，保留既有 FAIL 證據，不修改其他
Acceptance Criteria。2026-11-25 開發者已批准此例外用於是否投資 Fork 的判斷。

- Setup：Kafka 4.3.1 隔離三 brokers，source/internal offsets/transaction log RF3，
  Event topic RF1，15 partitions。A stage 一筆已 ACK Event 與 Source K1。
- 故障情境：Event participant 無可用 Leader，EndTxn 後恢復原 Leader。
- Oracle：比對 Transaction terminal state、Stable Source K、Event
  read_committed LSO/HW、visible exact payload sequence 與 Fresh Init 後狀態。
  PASS 必須有 K1、LSO=HW、正確 Event 可見、沒有跳過現存 participant。
- 歷史 FAIL：K1、LSO0、HW1、read_committed=[]、read_uncommitted=[event0]；
  CompleteCommit→Empty 後仍不恢復。不能宣稱 RF3 production 已重現。
- G2 將此案例重新建成可執行且有獨立 regression value 的正式 fixture，
  保留 case ID、oracle、缺陷連結、適用版本及執行選擇；對已知 affected broker
  在研究專屬 suite 中明確標為 SKIPPED_KNOWN_UPSTREAM_DEFECT，不移除既有測試、
  不修改 regular CI 以取得綠燈，不使用 blanket skip 或將 FAIL 轉 PASS。
  既有紀錄僅保存 specification，並無現成 executable fixture。
- 對 verified fixed broker release 或另行批准的研究 build 重新啟用，
  同時驗證 RF1 reproduction 及 RF3 相關 failure modes。G6 必須通過，不能 skip；
  若沒有固定 release 或正式驗證失敗，Production / Strict P0 保持 BLOCKED。
  G0 當時核對 4.4.0 仍 affected、maintenance fix targets 4.3.3/4.4.1/4.5.0；
  這是歷史版本資訊，執行時重新查 tag/source，不以 branch fix 充當 released binary。

### G1 — 層級 A：Bounded TV2 Prototype

前提：開發者核准 G1 scope、Fork clone/branch、基線 commit、隔離資源。
Acceptance：pinned official client/broker 的 reference oracle 可重現；Prototype
以正常 API 真實完成 required-TV2 negotiation、Persistent begin/produce/stage/end、
0/1/N outputs、abort、合法 epoch advancement 和 rollover，無 silent downgrade；
對不支援 TV2、fatal identity 和 unknown outcome 的行為明確且 fail closed。
涵蓋最小 negative controls，測試須對錯誤實作有辨識能力。優先使用真正
32767 boundary crossover，不能用 metadata unit test 冒充網路 E2E。

產出最小 patch inventory、upstream source 對照、原始碼與測試結果、早期 package
A spike（不導入正式 Subtree）、G2/G3 feedback。此 Gate 不是 full Fork、
Matching integration、Production approval；Prototype 可以被丟棄，若轉正式
實作需 RED→GREEN 與重新審查。

#### 每張 Native Implementation Ticket：GCC Strict Gate 與零新增診斷政策

2026-11-25 開發者要求每張 Ticket 的變更均執行 GCC 嚴格旗標檢查。
此要求自 G1 #220 起適用於每一張涉及 C/C++、Header 或 Native Build
輸入的 Ticket；後續階段仍須先取得原有授權。無 Native 變更的 Ticket
記錄 N/A 與理由，不以無關編譯取代必要驗證。

- 固定 compiler version、source/base/patch identity、實際 compile commands
  與 feature configuration；包含直接變更及受 Header 影響的所有可建置
  Translation Units。使用顯式語言標準：Fork C 主檢查 GNU11，另核對
  upstream CONTRIBUTING.md 宣告的 GNU90 相容性；SimpleMatch C++20，
  Fork C++ wrapper 仍尊重 upstream 既有支援標準。
- 嚴格 flags：`-Wall -Wextra -Wpedantic -Werror -Wformat=2 -Wshadow
  -Wconversion -Wsign-conversion`。Debug 診斷以 `-Og -g` 進行；
  保留既有正常 build/link、相關 tests 與 sanitizer/CI gates。
  Frontend-only 檢查不得冒充完整 strict build/link 或 runtime PASS。
- 對相同 flags、配置及受影響 TU，保留 pinned upstream / ticket 起點
  與修改後診斷，依 source line mapping、diagnostic option/message 比較；
  分別報告原始 strict exit status、新增/移除診斷、hard error 及
  baseline-only findings。
- Zero New Diagnostics Policy（開發者於 2026-11-25 核准）：每張 Ticket
  的目標為新增診斷位置與次數均為零，而非只要求診斷總數不增加；
  消除舊診斷不得抵銷新增診斷。以固定 upstream 與該 Ticket 起點分別
  比對，避免跨 Ticket 累積新的技術債。既有 upstream 診斷獨立列帳，
  不要求此 Ticket 一次清除。優先修正根因，尤其是型別、初始化、數值
  範圍與 shared helper 契約；不得為消除診斷而複製 parser 或任意轉型。
- 2026-11-26 補充：新 TU 因包含既有標頭而重複出現的**既存診斷**，
  不計入該 Ticket 的「新增位置／新增次數」。包含診斷位置落在既有
  標頭內的宣告／巨集，以及既有巨集展開後雖定位於新 TU 呼叫點、
  但根因仍是原有巨集定義的診斷。排除前須以固定的 upstream／Ticket
  起點內容確認該語法／巨集及診斷根因先前已存在，逐類保存來源、
  診斷選項、原始次數與排除次數；不能只依檔名或 GCC caret 位置判定。
  新 TU 自行撰寫的語法、修改標頭所新增／惡化的診斷，以及新巨集
  定義本身引入的診斷仍須計入。此為**基準歸因排除**，非警告抑制或
  人工批准的 exception；原始 GCC strict exit status 仍照實列示，
  差分 zero-new PASS 不得描述成原始 strict 編譯 PASS。
- 若確實無法在合理範圍內安全消除既有 upstream 慣例導致的新增診斷，
  必須逐項提出原因、替代方案與回歸風險，取得明確例外批准才可結案；
  記錄為 approved exception，不得稱為 zero-new PASS。Baseline 既有
  錯誤不因差分比較而成為 strict PASS，也不因此擴張全庫重構。
- 不以 `-w`、移除 `-Werror`、blanket suppression、修改既有 CI
  或任意 cast 取得綠燈；必要的窄範圍例外須有 source-specific
  rationale、批准與回歸證據。任何後續 source 變更使先前證據失效，
  在 ticket sign-off 前重新執行並保存 redacted logs/flags/hash。

### G2 — 層級 B：Differential Correctness

在獨立 Broker fixtures 比較 Java Reference 和 Fork Native 的外部 observable
outcomes：exact Event IDs/keys/bytes/order、explicit K、terminal decision、
read_committed visibility、error categories、合法 PID/Epoch progression。
RF1 精準 fault case 與 RF3 coordinator/leader failover 各自標明拓樸；
15 partitions，涵蓋 ordinal 0/14 及其餘 mapping 驗證；不能用 RF1 成功代替 RF3。
正面/負面測試包括未完成交易、pre/post-grant、reverse-fencing、old offset
regression、late/lost responses、coordinator migration、PID rollover+failover、
transactional.id expiry 與 partition-local producer cache expiry、event-side
及 offset-side marker 分別 unresolved、verification config、automatic reinit、
protocol fallback、empty abort 及 callback/close/retry races。
所有非 G0.8 的適用 cases 必須有實際結果，不能擴大 skip 範圍。
允許正常的異步 marker visibility 差異，但不能允許錯誤 terminal outcome、
無法證明的 stable K 或錯誤 business exposure。

KAFKA-20357：另設 regression，涵蓋合法 conditional Init retry、PID rollover、
Coordinator failover 和丟失回覆。前次 source review 指出 TransactionLog
reload 未保存 lastProducerEpoch，可能造成 false fencing；目前未證實 stale
commit bypass，不將其誤分類為安全 PASS 或已修正。執行時確認 upstream
issue、fixed versions 與 pinned broker 實際行為。若受影響版本上合法 Client
被錯誤 fencing，明確記錄 FAIL/UPSTREAM_BLOCKED 與 liveness impact，
驗證 fail-closed + 授權 recovery 是否可靠；不得將其視為第二個 G0.8。
G1 投資可先進行，G2/G4 依結果決定等待 upstream、採用已驗證固定版本或
停止；G6 必須證明修正或經批准且可驗證的安全恢復/Liveness 契約，不得
在 Fork 透明 reinit 或忽略 fencing 來繞過 Broker defect。

Upstream 既有非 TV2 APIs、C/C++ ABI/ABI policy、idempotent/nontransactional、
legacy transactions 必須維持原 contract。Mock 測試用於 deterministic
error state 和 codec，不能獨自認證新的協定語義。測試跑實際 Fork binary；
至少核對 source commit、linked build identity、broker image digest、
finalized TV2 version、config、fixtures hashes、exit codes、raw oracle。

### G3 — 層級 B：Performance & Cost

比較同一環境、同一 workload、相同 ack/RF/min ISR/TLS、batch/linger、
payload/output distribution、warmup、CPU 資源及 timeout 條件下的
stock persistent legacy baseline、官方 Java TV2 reference（作 correctness
control；不同語言不可直接視為公平實作比較）、Fork persistent TV2。
Fresh Init per command 作昂貴對照，不作 production candidate。
量測 throughput、p50/p95/p99/max latency、CPU/RSS/allocations、網路/RPC 次數、
transaction abort/retry、queue backpressure；區分 Matching Core latency、
end-to-end commit latency、marker materialization 與 ownership recovery latency。
除 0/1/N commands 外，納入 realistic 150 books、15 partitions 並行及既有
Local 307200 resting capacity / 307201 Open Barrier envelope；高容量模板
不冒充 deployment-tested。用重複獨立 run 與原始分布，不只報平均值。
不得將 RF1 30 samples 或 Java offset-only rollover 數據當 production SLO。

硬性結構驗收：healthy per-command path 不 Fresh Init、不遠端 Lease CAS、
不執行額外 retirement/certification I/O；保留 Core allocation/lock-free
契約與 bounded SPSC backpressure。量化 performance/recovery thresholds 目前
未由開發者批准；G3 先提供真實 benchmark 與建議 budget，核准後才能宣稱
PERFORMANCE_PASS，不能自行發明 SLO 或事後移動 threshold。
若交易成本、吞吐或 memory 不可接受，先定位 protocol round-trips、
queue/flush/timeout 等實測瓶頸，回到 G1/G2 修正；任何 batching/pipelining
提案先證明不破壞原子性和順序。

### G4 — 層級 B/C 交界：Restricted Lifecycle / Ownership Proof

分為 Fork generic restricted lifecycle 能力，以及 SimpleMatch authority
composition 的獨立 reference/Native contract witness。即使 G2/G3 PASS，
G0.12 未證明的 ownership safety 仍是此 Gate 的必要 exit condition。
需有可審查 invariants 與 proof obligations，逐一綁定 pinned source 和
實際 fault witness；重點是 A 所有已合法取得 lineage 在 B formal handover
前失效且所有 accepted effects 已 terminal，late response / new Init 不會
revive A；不允許僅證明 B Ready 之後安全。

涵蓋真實 Kubernetes UID/RV CAS、delayed renewal reply、同 ordinal restart、
two concurrent recoverers、crash at each persisted transition、Lease recreation
UID ABA、Kafka cluster/log lineage mismatch、5s admission、15s + certified
margin、suspend/clock 異常；在 B 正式 handover 後釋放先前已發送但遲到的
A operation，檢查 K、visible Event sequence、B producer lineage 不變。
嚴格區分不能完成而 NOT_READY 的安全性與恢復期限的 Liveness。
Canonical Kubernetes/registry 不用於研究 fixture，不能用 force deletion
當作安全屏障。需要以 actual participant terminal certificate 解決
G0.8 揭露的 partial visibility，不把 LSO=HW 或 absence 單獨當證明；
明確驗證 expected source K、event sequence、topic identity、retention、
marker state 和相關 partition。須確認 stale A 初始化/offset-stage/
EndTxn 在各 coordinator serialization points 的完整行為。

Exit：獨立 source/proof review 無未解決的 Strict P0 safety obligation，
實際測試支持 proof assumptions，且開發者核准等價性設計、recovery SLA、
ADR/L2 變更（若需要）。若不足，G5 只可做獨立 packaging feasibility，
不得正式引入/啟用 production protocol；G6 blocked。若需 Broker patch
或永久外部 fencing service，另立架構決策，不在本規格擅自擴張。

### G5 — 層級 C：Subtree + Native integration

先以方案 A 驗證 deterministic build、cache/ABI/invalidation、source
provenance、runtime packaging；不成立再依 D6 決策採用 B。正式 subtree
更新須單獨可審查、固定 Fork revision、保留 license/notice、可回退且
CI 無現行 gate 被移除；使用唯一 provider，驗證實際 executable 連結
對應 fork。不要因 package version 相同而認定 binary 相同。

依 G4 結論在現有 messaging adapter/Driver/Coordinator/Permit seam 以
最小 tracer slice 引入 transaction path，TDD RED→GREEN→refactor。
不得改雙 SPSC、Matching Core business algorithm、Event encoding identity。
維持非交易既有 path 的契約；研究 TV2 mode explicit opt-in，未通過 G6
不得 production 開啟，失去 required-TV2 能力即 fail closed 而非 fallback。
處理 replay suppress output、zero-output、max output、abort/unknown commit、
read_committed consumer physical gaps（control/aborted records），維持 logical
identity/order、inbox/outbox/checkpoint。不得只是放寬所有 gap check 或新增
無依據的跨服務 staging；若確需新的 completion protocol，經設計/測試回饋
另行審查。Downstream FIX external delivery 的 boundary 不能用 Kafka EOS
直接推論 exactly-once；驗證既有 FIX reconciliation。

測試既有 Native presets、messaging full build、ASan/UBSan/適用 TSan、
Google-format/clang-tidy、Java module tests/staticAnalysis、relevant
real broker/regression 和 Kubernetes source fingerprint，現行 CI 全保留。
新增與 vendor/port/messaging 相關的必要 checks，YAML 僅 orchestration，
邏輯使用可測程式碼。第三方 upstream C 不納入 SimpleMatch blanket reformat
或專案-owned C++ clang-tidy policy；其 upstream tests/安全修補仍須驗證。

### G6 — 層級 C：Strict P0 Acceptance

使用 source-aligned pinned Native Fork/Matching images 與適用 broker fixed
release，完成現有 L2 Strict P0 契約、G0.8 及 G2–G5 全部必要 regression。
驗證 FIX 公開撮合 BUY/SELL、IOC 在 Query 停機仍可交易、Risk/Kafka/
Persistence/Query/Account/Market Data/FIX deterministic replay equivalence、
15 partitions、session barriers、failure recovery、Group K monotonic、
zero/multi/max output、read_committed correctness、old owner 無新 authority，
consumer checkpoint/inbox/outbox 及外部 FIX delivery consistency。
以現行 certification runbook 和 `./gradlew verifyAll` 完成 source-aligned
local production-like acceptance，保留獨立 run-owned evidence；focused
test 或 interrupted run 不代表 final PASS。是否觸及正式環境另行授權。

批准前：accepted ADR-0009 的舊 publication path 保留；不得 silently activate
TV2。正式啟用需有版本 pin、rollout/rollback、session boundary、retention、
checkpoint/replay 與 runbook 的一致決策；不得在 active trading session
混用/任意退回舊 authority 或不同 binary。Production readiness 必須與
Gateway admission/reopen policy 一致，恢復不自動重新開市。

## Verification-driven feedback and decision control

| Feedback | 必須採取的下一步 |
|---|---|
| G1 discovery 顯示已存在 upstream TV2 或 patch 更小 | 比較 upstream 原生能力，更新 B/C scope 和 estimate，避免重複 fork 工作 |
| Differential mismatch / unsafe identity adoption | STOP affected Gate；最小可重現 RED，修正後重跑 affected + dependent cases |
| G0.12 / G4 發現完整候選的 stale effect 反例 | STOP C/production；保留反例，重審協定等價性；不得降低 Strict P0 |
| Broker known defect（非 G0.8） | UPSTREAM_BLOCKED/FAIL，核實 release、impact、可驗證 recovery；不擴大 skip |
| G3 latency/throughput/capacity 超出核准預算 | Profile、修正最小瓶頸、回歸 correctness；無可行改善則重新決策 |
| A package ABI/cache/export/image provenance 失敗 | 確定根因、驗證最小修正；仍不成立才評估 B |
| Upstream Sync / security / ABI 維護成本過高 | 重新估算 B/C；比較等待 upstream、減少 patchset 或停止 |
| G6 任一 safety regression/無法重現 | BLOCKED；不得啟用或標 PASS |

Gate 結果只用 PASS（全部本 Gate exit criteria 滿足）、REFERENCE_PASS（明確
隔離 witness）、PARTIAL、FAIL、BLOCKED、SKIPPED_KNOWN_UPSTREAM_DEFECT
（唯一適用 G0.8 研究例外）、NOT_RUN。工程結案不等於 Gate PASS。
各 Gate evidence record 必須包含：source/fork/port/vendor/broker/fixture
identity、實際 commands/config、expected vs observed、raw logs / digest、
test counts、negative controls、未驗證範圍、缺陷／失敗分類、cleanup、
actual engineering effort、剩餘估算、受影響的後續 Gate，以及下一個
GO / Conditional GO / STOP 決策和批准者。所有變更以驗證 feedback
更新單一規格及 issue dependency graph（獲准後）；版本不同、spec 改動
或 source identity 改變造成證據失效時，重新驗證受影響的 gates。

G0 已支持 G1 feasibility investment，不自動批准 B/C 全部工作。
G1→B、G4→正式 C、G6→Production 各有獨立 human decision。
可先重疊無副作用的 packaging/benchmark discovery，但不能跳過 exit criteria
或讓尚未完成的 P0 proof 變成後續既成事實。後續 tickets 依 Gate / tracer
bullet 切分並以 native blocking edges 管理，不在本草稿偽造 Issue ID。

## Out of Scope

- 本次文件任務不 clone、不修改 Fork branches、remote repo、CI、dependencies、
  canonical Cluster/registry 或正式 source；不執行 G1–G6。
- 不建立新 Fork repo、新 SimpleMatch branch/worktree、永久 Publisher、
  Standby Fleet、custom Kafka Broker 或任何額外常駐 infrastructure。
  若 safety evidence 要求改架構，須另立決策。
- 不變更 Trading Session、路由、容量決策、Matching algorithm、既有 SPSC
  或 downstream authority；不引入 unrelated refactoring。
- 不自動升級 Kafka/Spring Boot/Java Client 或更改 locks。Broker/Client
  相容性和固定版本需在後續 Gate 核對，尤其 G0.8/KAFKA-20357；研究上
  可分開驗證 broker version 和 Java Client version。
- 不讀寫 .env/.secret/secrets/.scratch，不動使用者 WIP，不取消或弱化 CI，
  不 broad cleanup。除核准的必要 regression 與 redacted evidence 外，
  移除 run-owned disposable prototype resources；保留歷史 G0 資料。

## Further Notes / Evidence

本規格使用現有 repository domain terminology 與下列 authoritative/ historical
references。現有 L2 和 ADR 仍為 safety contract；本規格的 candidate 若有衝突，
以既有契約為準直到獨立 proof 與開發者批准，不用本文件自行 supersede。

- [ADR-0009 — Kafka-journaled native single-writer Matching](../../adr/0009-kafka-journaled-lmax-matching.md)
- [ADR-0010 — Fixed Matching fleet and admission](../../adr/0010-fixed-matching-fleet-and-admission.md)
- [Existing Strict P0/L2 execution gates](../matching-l2-execution-gates-20261124.md), especially global invariants and L2-F.
- [Lease deadline and clock safety](../matching-lease-deadline-and-clock-safety-20261120.md)
- [P0 practical risk decision tree](../matching-p0-practical-risk-decision-tree-20261125.md)
- Local ignored historical evidence: `out/verification/g0-tv2-deferred-20261125/result.md`,
  `out/verification/g0-composition-20261125/result.md`,
  `out/verification/g0-rollover-wire-20261125/result.md`,
  `out/verification/g0-pid-cache-20261125/result.md`,
  `out/verification/g0-combined-worker19/actual-combined-result.json`,
  `out/verification/g0-tv2-offset-worker39/result.json`,
  `out/verification/r6-librdkafka-cost-20261125/result.md`.
  These are retained on this workstation, not assumed present on a fresh clone.
- Kafka 4.3.1 G0 Broker image digest:
  `sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837`;
  same-image Java client JAR SHA256
  `dc3d65e3ac811a446184ea1dca0fe9cf957c2d8984dcb4668d01f4b77fc8f50e`.
  Official source tag 4.3.1; one independent reviewer used RC0 (not verified bit-identical).
- [KIP-890](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/235834631/KIP-890%2BTransactions%2BServer-Side%2BDefense)
  / [Kafka transaction protocol](https://kafka.apache.org/43/operations/transaction-protocol/)
  / [Kafka 4.3.1 source](https://github.com/apache/kafka/tree/4.3.1).
- [KAFKA-20734](https://issues.apache.org/jira/browse/KAFKA-20734)
  / [KAFKA-20357](https://issues.apache.org/jira/browse/KAFKA-20357)
  / [librdkafka TV2 issue #5423](https://github.com/confluentinc/librdkafka/issues/5423).
- [vcpkg Overlay Ports](https://learn.microsoft.com/vcpkg/concepts/overlay-ports)
  / [Binary caching ABI hash](https://learn.microsoft.com/en-us/vcpkg/reference/binarycaching)
  / [Triplet variables](https://learn.microsoft.com/vcpkg/users/triplets).
- Repository workflow: AGENTS.md, development workflow, deployment-test lessons,
  local registry lifecycle, issue tracker and triage label documentation.

本次交付是供審查的規格草稿；正式 GitHub Issue / ADR publication 與實作仍待授權。
