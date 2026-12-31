# `wiretest` pre-v1 主題與抉擇紀錄（`T1`–`T16`、`D1`–`D16`）

這份文件將「討論主題（`T`）」與「使用者拍板的決定（`D`）」分開編號。`T1`–`T16` 目前已全數拍板對應至 `D1`–`D16`。對應的系統規格與元件設計見 [wiretest-design.md](./wiretest-design.md)（`S1`–`S13`）。

所有實測數據皆基準於 `feat/wiretest-stream-data-plane-unification`（PR #120，commit `ce2d70d`），並經過 `Gemini Carbon (High)` 對照實碼完成高階架構審查與複查。

## 編號規則

- **`T*`（Topic）**：架構與介面討論主題，編號固定不重編。
- **`D*`（Decision）**：使用者正式拍板的決定；後續新增主題與決定依序遞增編號。

## 總覽索引

| 主題 | 內容 | 狀態 | 對應決定 | 對應設計 |
|---|---|---|---|---|
| `T1` | 整體架構重整立場與極簡穩定 `core` 目標 | 已定案 | `D1` | `S1`–`S4` |
| `T2` | Go `net` 介面契約邊界與 Linux kernel 擬真取捨 | 已定案 | `D2` | `S4`, `S7`, `S10` |
| `T3` | 平面 IP 協定測試 vs 區網與工控探索能力 | 已定案 | `D3` | `S5` |
| `T4` | 測試策略可抽換性 | 已定案 | `D4` | `S6`, `S8`, `S9`, `S10`, `S12` |
| `T5` | 驗證分層與套件拆分（由 `T3`、`T4` 延伸） | 已定案 | `D5` | `S5`, `S7`, `S11`, `S12`, `S13` |
| `T6` | `BytePipe` 背壓規則與 `netchaos#179` 死結取捨 | 已定案 | `D6` | `S4`, `S8` |
| `T7` | `core` 串流零件形狀（成對 `NewPipePair` vs 獨立單向 `BytePipe`） | 已定案 | `D7` | `S4`, `S13` |
| `T8` | `core` 寫入排程介面與有狀態策略重試風險 | 已定案 | `D8` | `S4`, `S6.3` |
| `T9` | 歷史 API 清理細項（`NewStreamListener`、`StreamFault`、`Faults()`） | 已定案 | `D9` | `S7`, `S9` |
| `T10` | `FaultControl` 歸屬與 `explore -> wrap -> wiretest` 整合方式 | 已定案 | `D10` | `S11`, `S12` |
| `T11` | `*Host` 內部識別與多 IP／loopback 模型 | 已定案 | `D11` | `S5`, `S10` |
| `T12` | 設定 struct 形狀（平面 vs 巢狀）與零故障直連命名 | 已定案 | `D12` | `S7`, `S8` |
| `T13` | `EventHeap` 鎖歸屬與端點閘門驗證歸屬 | 已定案 | `D13` | `S2`, `S4`, `S7`, `S13` |
| `T14` | TCP Accept Backlog 語意與握手掛鉤時機 | 已定案 | `D14` | `S5`, `S6.2`, `S13` |
| `T15` | `Host.Crash` 監聽埠釋放與 `Host.Pause` 凍結範圍 | 已定案 | `D15` | `S5`, `S13` |
| `T16` | 廣播／群播兩階段策略切分與 `S6.4` 觀測事件契約 | 已定案 | `D16` | `S6.1`, `S6.4`, `S9` |

## 評估過的整體方案比較

| 面向 | 方案 A：同套件拆檔（不抽 `internal/core`，不拆 `wrap`） | 方案 B：原外部建議（抽 `internal/core` + 拆 `wrap` + 宣稱 TLA+ 只鎖 `core`） | 方案 C：三層架構 + 極簡 `core` + 可插拔策略縫 + 雙層驗證（採用） |
|---|---|---|---|
| 編譯器隔離底層鎖狀態 | 無，同在 `wiretest` 內，後續容易把策略寫回 `pipeHalf` | 有，但未將策略抽離 `core` | 有，將策略完全留在 `core` 與 `Net.mu` 外 |
| 上層換測試策略的影響 | 高，策略與 `pipeHalf` 及 `Net.mu` 耦合 | 中，換策略仍會改動 `Net` 與單槽 `SetOnPacket` | 極低，`core` 零改動，`Net` 透過四個接縫抽換策略 |
| TLA+ 驗證真實性 | 單一 `check.go`（5,396 行），改 `pipe.go` 或 `net.go` 都會震盪 | 前提不成立，`net.go` 佔 46 條 TLA+ facts 的 25 條以上 | 拆成封存的 Core TLA+ 與精簡 Switch 驗證，策略檔案不進雜湊 |
| 公開 API 純淨度 | 仍混雜 `FaultConn`、`StreamFault`、`PacketFault` | 乾淨，`wiretest/wrap` 獨立 | 乾淨，`wiretest`、`wiretest/wrap`、`wiretest/explore` 各自單一職責 |

## 已拍板的決定（`D1`–`D16`）

### `D1`（對應 `T1`）：不顧向後相容改善架構，建立極小、穩定、換策略幾乎不動的 `core`

- **決定內容**：處於 pre-v1 階段，不為向後相容妥協整體架構；若打掉部分重做能換來長期穩定的底層 `core`，直接重整。`core` 必須是極小的基礎零件，確保日後更換上層網路測試策略時，`core` 改動極少。
- **對應設計**：`S1`–`S4`。

### `D2`（對應 `T2`）：本階段對齊 Go `net` 介面契約，不模擬真實 TCP 核心，但保留未來擴充彈性

- **決定內容**：本階段不實作真實 Linux kernel TCP 內部行為（timer wheel、949 秒 RTO 表、`sk_err`、`Close()` 未讀改送 RST、`SO_SNDBUF`/`SO_RCVBUF` 拆分等），改為對齊 Go `net` 介面層可觀測的回傳與錯誤契約（承襲 `wiretest/doc.go` 原則）。設計上保留彈性，方便未來視需要以 opt-in 方式擴充。
- **對應設計**：`S4`、`S7`、`S10`。

### `D3`（對應 `T3`）：保留未來工控與區網探索彈性

- **決定內容**：主體維持平面 IP 協定測試體驗，但 `*Host` 與網路模型須保留未來做工控與區網探索的彈性（支援選配 CIDR、廣播、群播與每主機獨立綁定）。
- **對應設計**：`S5`。

### `D4`（對應 `T4`）：測試策略必須可抽換

- **決定內容**：上層測試策略不能寫死在 `core` 或 `Net` 核心鎖內，必須可替換。
- **實測依據**：`wiretest/net.go:688` 的 `SetOnPacket` 目前是單槽回呼，`wiretest/explore` 已被迫自建多工器避免互蓋，因此需要四個獨立接縫（`S6.1`–`S6.4`）。
- **對應設計**：`S6`、`S8`、`S9`、`S10`、`S12`。

### `D5`（對應 `T5`）：採納雙層形式驗證與三套件拆分作為 `D3`、`D4` 的結構延伸

- **決定內容**：採納「三層形式驗證（封存 Core TLA+、精簡 Switch 驗證與 Wrapper Teardown 驗證，策略移出雜湊）」與「拆分為 `wiretest`、`wiretest/wrap`、`wiretest/explore` 三個職責單一套件」。
- **實測依據（`ce2d70d`）**：`.agents/skills/wiretest-synchronization/scripts/check.go` 的 46 條 TLA+ facts 中有 25 條以上直接驗 `wiretest/net.go`，外加 `wiretest-fizzbee-mbt` 亦覆蓋 `net.go`；外部呼叫 `wiretest.Wrap*` 或 `StreamFault`/`PacketFault` 的 Go 程式檔共 42 個（另有 10 個 `*test/doc.go` 與 `wiretest/explore/stream.go:378`）；呼叫 `.Dialer(` 的檔案共 44 個（含 `wiretest/` 4 個）。
- **對應設計**：`S5`、`S7`、`S11`、`S12`、`S13`。

### `D6`（對應 `T6`）：`BytePipe` 採單一總量制背壓、拉高預設視窗，並提供 `Net` 層級逃生口

- **問題背景**：`wiretest/pipe.go:1580` 將 `inflightBytes` 計入 `bufMax`（預設 64 KiB）。`netchaos#179` 揭露 Go HTTP/2、gRPC、`x/crypto/ssh`、`yamux` 在抱持 `sync.Mutex` 寫入大負載且開啟 `MinDelay >= 1ms` 時，容易凍死 `testing/synctest` 虛擬時鐘；且測試端常摸不到 `http.Transport` 內部單條 `net.Conn` 去呼叫 `SetReadBufferSize`。
- **決定內容**：`core` 維持單一總量制 `ready + inflight + dead <= bufMax`（不為有限發送緩衝多背雙緩衝與 TLA+ 分支），將預設視窗拉高至 256 到 512 KiB 區間，並在 `Net`／`StreamConfig.ReadBufferSize` 提供全域調整與 `-1` 無上限逃生口。
- **對應設計**：`S4`、`S8`。

### `D7`（對應 `T7`）：`core` 串流零件採成對雙向 `core.NewPipePair`

- **依據**：實碼中 `lockHalves`（`order 0 -> 1`、`pipe.go:478`）、跨半部 RST 傳染（`pipe.go:406, 429`）、延遲 RST 同時鎖雙半部（`pipe.go:542-555`）與四半部全關觸發 `onBothClosed`（`pipe.go:322`）皆為 Core TLA+ 最核心不變量。
- **決定內容**：`core` 暴露成對雙向 `core.NewPipePair(bufMax, onBothClosed) (a, b *core.PipeEnd)`，把跨半部鎖序與關閉追蹤完全封死在 `core` 內。
- **對應設計**：`S4`、`S13`。

### `D8`（對應 `T8`）：`core` 寫入排程採單寫入者序列化下的兩段式保底提交

- **依據**：鎖內回呼會打破 `S6`「接縫皆於鎖外呼叫」鐵律並引入 AB-BA 死結風險；無保底的兩段式重試則會導致有狀態策略（PRNG、`txBusyUntil`、`CutAfterBytes`、Choice-Tape）重複抽樣或重複扣帳。
- **決定內容**：在單寫入者鎖保護下採兩段式流程：`WaitWritable` 取得並保底單次 chunk 額度 → 鎖外執行 `S6.3` 策略計算 `deliverAt` → 鎖內提交並強制夾住 `deliverAt >= lastDeliverAt` 維持 `inflight` FIFO（中途 `SetReadBufferSize` 縮小僅影響下一塊）。
- **對應設計**：`S4`、`S6.3`。

### `D9`（對應 `T9`）：全數刪除歷史妥協 API

- **實測依據（`ce2d70d`）**：獨立 `NewStreamListener` 全倉外部僅 4 處（皆在 `test/dst/`），且曾導致 PR #120 standalone 競態；`StreamConn` 上的 `StreamFault` 造成雙軌引擎與失真 `summary`，全倉外部僅 3 處；`StreamListener.Faults()` 外部僅 1 處（`test/wire/yamux_test.go:196`）。
- **決定內容**：刪除獨立 `NewStreamListener`、移除 `StreamConn` 上的 `StreamFault` 並改以 `CutAfterBytes`/`SetMaxSegment` 取代、直接刪除 `StreamListener.Faults()`（逐連線細項交給 `S9` `TraceEvent` 與 `Net.ConnInfo`）。
- **對應設計**：`S7`、`S9`。

### `D10`（對應 `T10`）：`FaultControl` 移至 `wiretest/explore`，以共用 `internal/streamctl` 閘門整合三套件

- **實測依據**：全倉所有 `FaultControl` 參考皆位於 `wiretest/explore/` 內，外部零使用；拆出 `wiretest/wrap` 後依賴鏈明確為 `wiretest/explore -> wiretest/wrap -> wiretest -> wiretest/internal/core`。
- **決定內容**：`FaultControl` 移至唯一消費端 `wiretest/explore` 定義；將 `StreamConn`、`wrap.Conn` 與 `explore.Conn` 重複的三套端點方向閘門收斂為單一共用 `wiretest/internal/streamctl` 閘門，以內部介面方法與 pre-transfer hook 取代單一全域 `streamctl.Resolve` 及 `explore` 的 450 行平行 `connGate` 輪詢狀態機。
- **對應設計**：`S11`、`S12`。

### `D11`（對應 `T11`）：`Net` 內部以 `hostID` 為鍵，支援多 IP／CIDR 與獨立 loopback

- **依據**：平面 IP 鍵值無法隔離多台主機的 `127.0.0.1`，且單 IPv4 `*Host` 會鎖死雙棧 Happy Eyeballs（`net.go:1084-1097`）與工控雙網卡主機。
- **決定內容**：`Net` 內部改用自增 `hostID` 存主機狀態、獨立 loopback 命名空間與多組 CIDR／IP（裸 IP 預設 `/32`，需要子網廣播才寫 `/24`）；`*Host` 維持 `{net, id, timeout}` 輕量值 handle（`WithTimeout` 複製不分叉狀態）。
- **對應設計**：`S5`、`S10`。

### `D12`（對應 `T12`）：維持平面 `Config` struct 與 `NewPipe*` 直連命名

- **決定內容**：`StreamConfig`/`PacketConfig` 主體維持平面 struct（保留 `cfgA == cfgB` 可比性與一行字面量簡潔，多參數進階模型如 Gilbert-Elliott 使用小型值型別欄位）；零故障直連配對維持 `NewPipePair`、`NewPipeListener`、`NewPacketPair` 命名，清楚區分「無交換器直連（Pipe）」與「虛擬網路連線（Stream）」。
- **對應設計**：`S7`、`S8`。

### `D13`（對應 `T13`）：`EventHeap` 由 `Net.mu` 持鎖；端點閘門留於 `core` 外並補小型驗證

- **決定內容**：
	- `S2` `EventHeap` 不自帶內部鎖，由呼叫端 `Net.mu` 保護，於鎖內原子完成狀態交遞並收集待派發事件，解鎖後批次派發 `S6.4`，徹底消除 AB-BA 死結與同一虛擬時刻真空窗。
	- `Fail`/`Stall`/`DropNext` 留在 `core` 之外（置於 `D10` 共用端點閘門），`core.Read` 優先檢查 `cancel`，`Net.mu` 不反鎖端點閘門鎖，並在 `S13.2` 以獨立小型 TLA+ 覆蓋端點閘門同步迴圈，避免驗證三不管地帶。
- **對應設計**：`S2`、`S4`、`S7`、`S13`。

### `D14`（對應 `T14`）：支援真實有界 TCP Accept Backlog，握手入列即掛鉤並返回 `cliConn`

- **決定內容**：支援真實有界 `backlog > 0`（如預設 128），使 `DialContext` 在握手完成入列 backlog 時即抽籤、跑 `OnHandshake` 並返回 `cliConn`（對齊真實 `net.Listen` 並消除 `OnAccept` 死結與多 `Accept` 種子不穩）；明確區分 `ln.Close()` 對 `SYN_PENDING` 回 `ECONNREFUSED`、對 backlog 內已建立連線送 `ECONNRESET`，並同步更新 `WiretestDialQueue.tla` 與 `WiretestNetDial.fizz`。
- **對應設計**：`S5`、`S6.2`、`S13`。

### `D15`（對應 `T15`）：`Host.Crash` 同步解綁監聽埠且不殘留拒絕規則；`Host.Pause` 定義為凍結網卡

- **決定內容**：
	- `Host.Crash` 同步關閉並解綁該主機所有 `StreamListener` 與 `PacketEndpoint`，避免節點重啟重綁同 port 撞 `EADDRINUSE` 或舊 goroutine 洩漏卡死 `synctest`；不殘留永久 `RefuseDials` 規則（重開 `Listen` 即代表重啟完成；若日後需阻止本機啟動則另配成對 `Host.Boot()`）。
	- `Host.Pause` 定義為「凍結主機網卡」（雙向阻斷收發，`PacketEndpoint.WriteTo` 維持非阻塞），不在同行程內硬做會牽動 Switch TLA+ 卻攔不住主機內部 timer 的假 `SIGSTOP`。
- **對應設計**：`S5`、`S13`。

### `D16`（對應 `T16`）：廣播／群播採 Pre-Fanout 與 Post-Fanout 兩階段；`S6.4` 分離 header 與 payload

- **決定內容**：
	- `S6.1` 切為 Pre-Fanout（發送端 egress，負責同步回錯如 `EMSGSIZE`）與 Post-Fanout（每接收端鏈路 `(src, dst_i)`，負責分區、延遲、掉包與 `explore` 攔截）。
	- `S6.4` 於 `Net.mu` 鎖內配發單調遞增 `Seq`，解鎖後分開傳遞「可比較的 `TraceEvent` header」與「唯讀借用的 `payload []byte`（無觀察器時零配置）」。
- **對應設計**：`S6.1`、`S6.4`、`S9`。
