# `wiretest` pre-v1 目標架構與元件設計（`S1`–`S13`）

這份文件定義 `wiretest` 重設計後的三層架構、每個元件的職責與介面契約，以及六個參考專案與前沿測試能力在本設計中的落點。全部 16 項主題與已拍板決定（`T1`–`T16`、`D1`–`D16`）見 [wiretest-decisions.md](./wiretest-decisions.md)。

## 元件總覽索引

| 編號 | 層級 | 元件名稱 | 依據決定（`D`） |
|---|---|---|---|
| `S1` | Layer 0（`wiretest/internal/core`） | `NotifyChan` 與 `WaitDeadline` | `D1`, `D4`, `D5` |
| `S2` | Layer 0（`wiretest/internal/core`） | `EventHeap` 確定性排程器 | `D1`, `D2`, `D4`, `D5`, `D13` |
| `S3` | Layer 0（`wiretest/internal/core`） | `PacketQueue` 有界封包佇列 | `D1`, `D4`, `D5` |
| `S4` | Layer 0（`wiretest/internal/core`） | `PipePair`／串流物理核心 | `D1`, `D2`, `D4`, `D6`, `D7`, `D8`, `D13` |
| `S5` | Layer 1A（`wiretest` 骨架） | `Net` 與 `*Host` 拓樸與位址模型 | `D3`, `D5`, `D11`, `D14`, `D15` |
| `S6` | Layer 1A（`wiretest` 骨架） | 四個可插拔策略與觀察接縫（`S6.1`–`S6.4`） | `D4`, `D5`, `D8`, `D14`, `D16` |
| `S7` | Layer 1A（`wiretest` 骨架） | `StreamConn`、`StreamListener`、`PacketEndpoint` 與零故障直連 | `D2`, `D5`, `D9`, `D10`, `D12`, `D13` |
| `S8` | Layer 1B（`wiretest` 策略層） | 內建預設鏈路策略與獨立 PRNG 串流 | `D4`, `D5`, `D6`, `D12` |
| `S9` | Layer 1B（`wiretest` 觀測層） | `TraceEvent`、`Net.ConnInfo` 與純標準庫 PCAPNG 匯出 | `D4`, `D5`, `D9`, `D16` |
| `S10` | Layer 1B（按需擴充） | 進階網路故障與真實世界邊界擴充 | `D2`, `D3`, `D4`, `D11` |
| `S11` | Layer 2（`wiretest/wrap`） | 真實 OS Socket 故障包裝器 | `D5`, `D10` |
| `S12` | Layer 2（`wiretest/explore`） | 自動化故障探索與灰盒 Fuzzing 策略層 | `D4`, `D5`, `D10` |
| `S13` | 驗證架構 | 三層形式驗證邊界（Core／Switch／Wrapper） | `D1`, `D5`, `D7`, `D13`, `D14`, `D15` |

## Layer 0：封存的物理與時鐘核心（`wiretest/internal/core`）

總量控制在約 750 到 850 行，由 Go 編譯器強制單向隔離（`D1`）。內部**零策略、零 PRNG、零 IP 路由、零 `StreamConfig`/`StreamFault`、零 `Fail`/`Stall`/`DropNext`、零 `explore`/`streamctl`**（`D13`）。

### `S1`：`NotifyChan` 與 `WaitDeadline`（約 40 行）

- 封裝 `testing/synctest` 友善的 close-before-replace 通道喚醒與 deadline 等待。
- 同時供 `core` 內部零件與 Layer 1（`StreamConn`、`StreamListener`、`Net`）共用，避免重複寫喚醒迴圈。

### `S2`：`EventHeap` 確定性排程器（約 150 行）

- 維護以 `(at time.Time, seq uint64)` 排序的最小堆積，確保同一虛擬時間點依序執行。
- 支援懶啟動（無延遲事件時不建背景 goroutine）、批次 `FlushDue(now)`、無空轉 `select`，以及保證退出的 `Close()`。
- **鎖歸屬（`D13`）**：`EventHeap` 不自帶內部鎖，由呼叫端 `Net.mu` 持鎖保護，於鎖內原子完成狀態交遞並收集待派發觀測事件，解鎖後統一派發 `S6.4`，徹底杜絕 AB-BA 死結與同刻真空窗。
- 共用於 UDP 延遲傳遞、TCP Keep-Alive 與黑洞 `ETIMEDOUT` 計時器、延遲重設與任意上層定時排程。

### `S3`：`PacketQueue` 有界封包佇列（約 150 行）

- 有界環形佇列，支援塞滿丟棄（UDP 交換器）與塞滿阻塞（點對點 `PacketConn`）兩種寫入模式，內建 deadline 喚醒與乾淨 `Close()`。
- 不含任何封包修改、掉包或路由邏輯。

### `S4`：`PipePair`／串流物理核心（約 450 行）

依據 `D1`、`D2`、`D4`、`D6`、`D7`、`D8`、`D13`，以成對雙向 `core.NewPipePair(bufMax, onBothClosed) (a, b *core.PipeEnd)` 封裝跨半部鎖序（`order 0 -> 1`）、跨半部 RST 傳染與四半部全關 `onBothClosed` 回呼：

- **緩衝與背壓（`D6`）**：ready FIFO 緩衝、timed `inflight` 佇列與單一總量制背壓 `ready + inflight + dead <= bufMax`（預設拉高至 256 到 512 KiB 區間），支援動態 `SetReadBufferSize` 與 `-1` 無上限逃生口。
- **可中斷阻塞與優先序（`D4`, `D13`）**：阻塞讀寫支援外部 `cancel <-chan struct{}` 中斷（回傳 `ErrCanceled` 且不消耗位元組）；`Read` 優先檢查 `cancel` 再讀 `ready` 緩衝，防止外部端點閘門的 `DropNext` 被同刻抵達資料繞過。
- **兩段式保底寫入排程（`D8`）**：在單寫入者鎖保護下，`WaitWritable` 取得並保底單次 chunk 額度 → 鎖外跑 `S6.3` 策略算 `deliverAt` → 鎖內提交並強制夾住 `deliverAt >= lastDeliverAt` 維持 `inflight` FIFO（中途 `SetReadBufferSize` 縮小僅對下一塊生效），同時根絕鎖序反轉與有狀態策略重複抽樣。
- **阻塞期排程重算（避免分區／`Hold` 時間瞬移）**：當 `blocked == true`（分區或 `Hold` 期間）寫入資料時，不可只寫死當下 `writeTime + delay` 導致長時間分區後在 `Heal()`/`Release()` 瞬間 0ns 全數抵達。`core` 區分阻塞期未送出資料與在途 `inflight`（或於解除阻斷時 `RebaseInflight`），同時替未來選配 `heal-waits-retransmission`（`S10`）留路。
- **對稱的時間化終止與雙向區分（`D2`）**：
	- `CloseRead()`：關閉讀端、丟棄未讀資料、以 `net.ErrClosed` 喚醒本端讀、以 `syscall.EPIPE` 通知對端寫，分區期間保留 `deadBytes` 帳務。
	- `CloseWriteAt(finAt time.Time)`：零值立即半關閉；非零值讓對端於虛擬時間抵達 `finAt` 後看到 `io.EOF`（支援 slow close 與延遲 FIN）。
	- `AbortPeer(err error, afterInflight bool)`：`afterInflight == false` 立即中止對端（如 `Reset`）；`afterInflight == true` 則把錯誤標記掛在 `inflight` 尾端，跟著佇列一同受 `RebaseInflight` 調整，確保延遲 RST 不反超尚未排空的資料。
	- `AbortLocal(err error)`：立即以 `err`（如 `syscall.ETIMEDOUT`）終止本端讀寫、標記本端關閉、不隔空通知被分區隔離的對端，並丟棄寫端尚未送達對端的 `inflight` 資料（保留已送達對端 `ready` 的資料）。本端顯式 `Close` 回傳 `net.ErrClosed` 優先於任何 abort 錯誤。
	- `SetBlocked(fwd, rev bool)`：控制單向與反向分區阻斷及 sticky peer 錯誤觀測。
	- `Stats() PipeStats`：唯讀回傳 `{Ready, Inflight int}`，供未來選配 `close-unread-resets` 查詢未讀位元組（`Ready > 0`）與診斷使用。註：單向回程被切時的 ACK 黑洞逾時（`S8`）不能靠 `{Ready, Inflight}` 判斷，需另追蹤最後未獲雙向暢通確認的寫入序號或時間。
	- `SetLinger` 置於上層 `StreamConn`（`S7`），不在 `core` 內。

## Layer 1A：`wiretest` 交換器骨架與四個可插拔接縫

### `S5`：`Net` 與 `*Host` 拓樸與位址模型

依據 `D3`、`D5`、`D11`、`D14`、`D15`：

- **`Net` 內部主機表（`D11`）**：以自增 `hostID` 為鍵存主機狀態、各自獨立的 loopback 命名空間與多組 CIDR／IP（裸 IP 預設 `/32`，需要子網廣播才寫 `/24`），原生支援單 IP、雙棧 Happy Eyeballs 與工控雙網卡主機。
- **`*Host` 輕量 handle（`D11`, `D15`）**：全面取代 `*Dialer`，結構僅為 `{net, id, timeout}`（`WithTimeout` 複製不分叉狀態）。提供：`Dial`/`DialContext`/`WithTimeout`、`Listen`/`ListenPacket`（接管 `:port` 與 `0.0.0.0:port` 不跨主機衝突）、`JoinGroup`/`LeaveGroup`（群播）、子網與全域廣播、loopback 隔離、`Isolate`/`Rejoin`、`Crash`（原子重設活躍連線、棄置分區未送出佇列，並同步關閉解綁該主機所有 `StreamListener` 與 `PacketEndpoint`，不留殘留 `RefuseDials` 阻礙重啟）與 `Pause`（凍結主機網卡，雙向阻斷收發且 `PacketEndpoint.WriteTo` 維持非阻塞）。
- **TCP Accept Backlog（`D14`）**：支援真實有界 `backlog > 0`（如預設 128）。握手完成入列 backlog 時即執行鏈路抽籤與 `OnHandshake` 並讓 `DialContext` 返回 `cliConn`；`ln.Close()` 對尚在 `SYN_PENDING` 者回 `ECONNREFUSED`，對已入 backlog 之連線送 `ECONNRESET`。
- **不感知 `Config` 的活躍連線走訪口**：`Net` 骨架提供對活躍 `StreamConn` 的泛用走訪方法，讓 Layer 1B 在動態調大 `ReadBufferSize` 時能通知既有連線喚醒卡在 `WaitWritable` 的寫入者，而無須讓 `Net` 依賴 `StreamConfig`。

### `S6`：四個可插拔策略與觀察接縫

依據 `D4`、`D5`、`D8`、`D14`、`D16`，四個接縫皆於 `Net.mu` 與 `core.mu` 之外呼叫，讓測試策略與觀測工具可任意組合而不互蓋：

- **`S6.1` 封包攔截鏈（Packet Policy Chain，兩階段，`D16`）**：取代單槽 `SetOnPacket`（`wiretest/net.go:688`），明確區分 **Pre-Fanout（發送端 egress）**（在廣播／群播展開前決定同步回錯如 `EMSGSIZE`）與 **Post-Fanout（每接收端鏈路 `(src, dst_i)`）**（對每個目標獨立決定延遲、修改、複製、暫留或丟棄，支援短路）。
- **`S6.2` 連線生命週期掛鉤鏈（Connection Hook Chain，`D14`）**：支援 `OnHandshake`（握手入列 backlog 前，保證 client 首包寫入前策略與追蹤已就緒）與 `OnAccept`（server 取出連線時）兩階段串接多個 hook（取得五元組與 `ConnInfo`），同時承載 ECMP 五元組篩選、切斷控制與 `explore` 追蹤。
- **`S6.3` 串流單向鏈路在途策略口（Stream Outbound Policy，`D8`）**：專責單向鏈路寫入端的在途傳輸決策（排程時間 `deliverAt`、切塊／`slicer`、鏈路頻寬與延遲、切斷門檻），不與 `Read()` 端點控制混同。
- **`S6.4` 唯讀觀察點（Observer／Tap，`D13`, `D16`）**：於 `Net.mu` 鎖內配發單調遞增 `Seq`，解鎖後批次收到最終事件（送出、丟棄、暫留、修改、重設、分區、恢復）。分開傳遞「可比較的 `TraceEvent` header」與「唯讀借用的 `payload []byte`（無觀察器時零配置）」，同時滿足 `TraceEvent` 可比性與 PCAPNG 匯出需求。

### `S7`：`StreamConn`、`StreamListener`、`PacketEndpoint` 與零故障直連

依據 `D2`、`D5`、`D9`、`D10`、`D12`、`D13`：

- **`StreamConn`**：`Net` 內唯一串流連線型別，徹底移除 `Fault()`/`SetFault()` 與 `StreamFault`（`D9`）。透過共用 `internal/streamctl` 端點閘門（`D10`, `D13`）提供正交端點控制：`Fail`、`Stall`、`DropNext`、`CutAfterBytes`、`SetMaxSegment`（含讀寫單次上限）、`Reset`、`SetLinger`、`SetReadBufferSize`、`CloseRead`/`CloseWrite`、opt-in `SetKeepAlive`/`SetKeepAlivePeriod`/`SetKeepAliveConfig`。
- **`StreamListener`**：100% 隸屬 `Net`（移除獨立 `NewStreamListener` 與 `Faults()`，`D9`），支援 `SetDeadline`、有界 backlog（`D14`）與 `Stats()`。
- **`PacketEndpoint`**：`Net` 上的 UDP 端點，底層使用 `S3` `PacketQueue` 與 `S2` `EventHeap`，對齊 Go `net.PacketConn` deadline 與關閉錯誤契約。
- **零故障直連配對（`D12`）**：維持 `NewPipePair`、`NewPipeListener`、`NewPacketPair` 命名，直接包裝 Layer 0，供不需虛擬交換器的協定單元測試使用。

## Layer 1B：內建預設策略、觀測與按需擴充（驗證雜湊之外）

所有實作放在獨立於 `Net.mu` 協調檔之外的檔案或選配子套件中，零 TLA+ 雜湊負擔（`D5`）。

### `S8`：內建預設鏈路策略與獨立 PRNG 串流

- 透過 `S6.1`–`S6.3` 提供預設的 `SetStreamConfig`/`SetLinkStreamConfig` 與 `SetPacketConfig`/`SetLinkPacketConfig`（主體維持平面 struct 保住 `==` 可比性，多參數進階模型如 Gilbert-Elliott 採小型值型別欄位，`D12`；全域 `ReadBufferSize` 支援 `-1` 無上限逃生口，`D6`）。
- 按故障種類（延遲、掉包、複製、竄改、切斷）切開獨立 PRNG 串流並採跨 Go 版本穩定的純 `Uint64()` 抽樣，確保新增故障欄位不擾動既有測試種子。
- 內建 opt-in 黑洞 `ETIMEDOUT`（另以未獲雙向暢通確認的寫入序號或時間支援單向回程被切時的 ACK 逾時）與 `HealReset`。
- 同步清理 `radiustest`/`ntptest`/`snmptest` 的 `PacketConn` 欄位命名與 `snmptest` SET 回滾對稱性。

### `S9`：觀測與診斷輸出

透過 `S6.4` 唯讀觀察點實作，預設關閉（零開銷）：

- **`TraceEvent` ring buffer 與 `Net.ConnInfo(net.Conn)`**：固定容量有界記錄、可比較 struct（`var _ = T{} == T{}`），帶明確 `Seq`、`LocalAddr`/`RemoteAddr` 與分開的抽樣／序列化／總延遲欄位（取代移除的 `StreamListener.Faults()`，`D9`）。
- **純標準庫 PCAPNG 匯出（選配子套件 `wiretest/pcapng` 或 `wiretest/trace`）**：約 250 到 350 行 `encoding/binary`，維持 root `wiretest` 零外部依賴；直接消費 `S6.4` 的 `TraceEvent` header 與借用 `payload []byte`，以虛擬時間寫出 `.pcapng` 並在每筆封包 `opt_comment` 標註故障事件（`drop`、`hold`、`corrupt`、`rst`），供 Wireshark 解碼器直接檢視失敗現場。
- **因果差異比對與 SVG 時序圖**：消費 `TraceEvent` 產生通過與失敗執行的 Lamport 因果差異或視覺化時序圖。

### `S10`：前沿網路邊界與按需擴充

以下皆為透過 `S6` 接縫外掛或 Layer 1 獨立模組即可實作的能力，**零 `core` 改動**：

- **高價值雲端與現代協定盲點**：
	- **ECMP 五元組灰障**：依 `(srcAddr, dstAddr, proto)` 雜湊至 K 條路徑只弄壞其一，重現「健康檢查綠燈但單一資料流或連線池卡死」。
	- **FoundationDB Swizzle-Clogging 與 NEAT 故障域層級**：反序／亂序解除多條被 `Hold` 的鏈路（單條 TCP 仍保序），與 `Host`/`Rack`/`AZ`/`Region` 故障域展開輔助。
	- **RFC 8305 Happy Eyeballs**：改善 `wiretest/net.go:993-1008` 循序撥號，支援 `FallbackDelay`（300ms）雙棧競速與 IPv6 黑洞測試（由 `D11` 多 IP `*Host` 原生支援）。
	- **可調 Ephemeral Port 區間與懶檢查 `TIME_WAIT`**：改善 `wiretest/net.go:1539-1560` 立即回收 port，以小 port 池加虛擬冷卻在微秒內重現 `EADDRNOTAVAIL`。
	- **Idle 連線靜默驅逐（NAT/Conntrack TTL）**、**Path MTU 黑洞（`EMSGSIZE`／超過 MTU 靜默丟棄）**與選配 **NAT Rebinding 中繼（`wiretest/nat`）**。
- **額外故障模式與工具**：`slicer` 隨機切塊與塊間延遲、TCP 機率掉塊雙端 RST、opt-in `ModeBlackhole`（dirty 標記於 `Heal` 斷線）、指數／Pareto／log-normal 延遲分布、slow close、拓樸轉分區輔助（`line`/`grid`/`tree`/`total`）、靜態 host 別名輔助、`weak.Pointer` 長跑連線清理、`TestNetLinearizable`。
- **未來可選配的 Linux kernel 擬真模式（`D2` 預留彈性）**：TCP 掉包轉倍增 RTO 延遲（`link.lossy`）、`heal-waits-retransmission`、Linux RTO／SYN 時程與 timer wheel、`sk_err` 報錯一次語意、`close-unread-resets`。

## Layer 2：伴隨套件與驗證邊界

套件依賴方向明確為有向無環：**`wiretest/explore` → `wiretest/wrap` → `wiretest` → `wiretest/internal/core`**（`D5`, `D10`）。

### `S11`：`wiretest/wrap`（外部真實 OS Socket 故障包裝器）

依據 `D5`、`D10`：

- 容納 `wrap.Conn`、`wrap.Listener`、`wrap.PacketConn`、`wrap.StreamFault`、`wrap.PacketFault`。
- 單向依賴 `wiretest`（取 `Direction`、`DropAction`、`ErrDisconnected`）與共用 `wiretest/internal/streamctl` 端點閘門（以內部介面方法取代全域 `streamctl.Resolve`）；`wiretest` 主套件完全不感知 `wrap` 存在。

### `S12`：`wiretest/explore`（自動化探索與灰盒 Fuzzing 策略層）

依據 `D4`、`D5`、`D10`，完全以 `S6` 接縫與共用 `internal/streamctl` 閘門運作，與 `core` 及 `wiretest` 主體徹底切開：

- 自行定義消費端 `FaultControl` 介面，並透過 `internal/streamctl` pre-transfer hook 移除原本 450 行的平行 `connGate` 輪詢狀態機（`D10`）。
- 保留既有能力：1-fault／2-fault BFS 探索、單行 `Replay`、`Sometimes`/`Goal`、`OpFailBefore`/`OpFailAfter`、bubble 外 stall watchdog；遇一般 `net.Conn` 時委派給 `wiretest/wrap`。
- 未來選配擴充方向（不強制現在實作）：
	- **Choice-Tape `testing.F` + `testing/synctest` 灰盒故障 Fuzzing**（搭配 Swarm 遮罩與 `MinDelay >= 1ms`）。
	- **反例縮減與排程驗證**：`ddmin`／MCS 最小因果序列縮減、重播操作形狀指紋、`-repeat` 再現率統計。
	- **進階搜索與觸發**：TigerBeetle VOPR 階段式活性排程、`ExploreAfter(fn)`、CrashTuner-lite 狀態轉換觸發、位元組特徵觸發、PCT／`IterativeBounding`、平行 `Workers(n)`、`Shard` 與 `Checkpoint`。

### `S13`：三層形式驗證邊界

依據 `D1`、`D5`、`D7`、`D13`、`D14`、`D15`，取代單一巨型 `check.go`（5,396 行）：

1. **封存的 Core TLA+**：覆蓋 `wiretest/internal/core`（`S1`–`S4`），包含成對 `PipePair` 跨半部鎖序、喚醒不遺失、`cancel` 優先序、半關閉／`AbortPeer`/`AbortLocal`、阻塞期排程重算、總量制背壓與排程活性；驗過後長期封存，不隨上層策略改動漂移。
2. **精簡的 Switch 驗證（含端點閘門小模型）**：覆蓋 `wiretest` 的 `Net.mu` 協調骨架（`S5`–`S7` 的 TLA+ 與 `wiretest-fizzbee-mbt`），聚焦有界 accept backlog（`D14`）、hold/release、接縫於鎖外呼叫、`Host.Crash`/`Host.Pause`（`D15`）與 `Net.Close`，外加一份獨立小型 TLA+ 覆蓋 `internal/streamctl` 端點閘門（`D13`），不留驗證真空區。
3. **Wrapper Teardown 驗證**：覆蓋 `wiretest/wrap`（`S11`）的 `FaultConn` 關閉與重設序列化不變量。

## 六個參考專案的功能落點對照

所有項目均已驗證對 Layer 0（`S1`–`S4`）零額外策略改動：

| 參考專案 | 本設計覆蓋元件 | 刻意不在範圍內 |
|---|---|---|
| `jpgomesr/netchaos` | 延遲／即時頻寬／背壓／分區／Reset／`ETIMEDOUT`／backlog／獨立 PRNG（`S4`, `S5`, `S8`）；`TraceEvent` 與 `ConnInfo`（`S9`）；重尾分布與靜態別名（`S10`） | TCP 機率性靜默丟包／複製／竄改、靜默丟棄式 TCP 分區、`WithPeerName(ctx)`、無 host 合成名稱、Plan 9 |
| `Shopify/toxiproxy` | `latency`/`jitter`/`bandwidth`/`down`/`reset_peer`/`limit_data`/`slow_close`/`timeout`、UDP 版 Gilbert-Elliott（`S4`, `S7`, `S8`）；`slicer` 與選配 `toxicity`（`S10`） | 獨立代理行程、HTTP API、CLI、Prometheus 指標、跨語言代理、TCP 靜默切塊丟包 |
| `kriyanshii/fuss` | `ModeReset`/`ModeDegraded` 延遲與抖動、分區形狀、原生來源歸屬、`Host.Pause`（`S5`, `S8`）；掉塊雙端 RST 與 opt-in `ModeBlackhole`（`S10`）；`ddmin` 與 `-repeat`（`S12`） | `crashfs` FUSE 磁碟故障、OS 行程 `SIGKILL`/`SIGSTOP` 管理、Porcupine／Elle 檢查器 |
| `jepsen-io/maelstrom` | 單雙向分區、UDP 掉包與亂序、統計（`S5`, `S8`）；`TraceEvent` 與 SVG 時序圖（`S9`）；指數延遲與拓樸分區輔助（`S10`） | stdin/stdout JSON 行程執行器、Knossos／Elle 檢查器、重啟後重播舊信箱佇列 |
| `prince776/go-dst-kit`（`device/simnet`） | 有向鏈路、分區、UDP、半關閉、`SetLinger(0)`、deadline、`HandshakeDelay`、`SetKeepAlive*`、可設時間 `ETIMEDOUT`、`HealReset`、`*Host` loopback 隔離與 `Crash` 棄置未送出佇列（`S4`, `S5`, `S7`, `S8`）；`weak.Pointer` 與 `TestNetLinearizable`（`S10`）；未來 opt-in kernel 擬真項預留於 `S10` | `simdisk`、時鐘跳躍 `clock.step`、OS 行程與 VM 生命週期、`dstlint` |
| `k1LoW/detest` | `FailBefore`/`FailAfter`、stall watchdog、`Sometimes`、單行 `Replay`、`ExploreAfter`、PCT／`IterativeBounding`、平行 `Workers`/`Shard`/`Checkpoint`、指紋與反例縮減（`S12`） | 記憶體內 PostgreSQL／MySQL 模擬、`detest.Mutex`、完整 goroutine DPOR 排程器、`s.Queue` |
