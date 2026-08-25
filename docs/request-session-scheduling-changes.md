# 请求与会话调度：近 30 天变更梳理

> 分析范围：`main` 分支 2026-07-26 ~ 2026-08-25（共 1182 个 commit），从中筛选出与
> **请求调度**（出/入站请求的分发、排队、重试、限流、去重、并发控制、超时）和
> **会话调度**（thread / turn / task 的准入、排队、生命周期、中断、挂起、恢复）相关的修改。
>
> 每条变更均标注短 SHA 与上游 PR 号，便于回溯。
>
> **需要代码级细节**（改了哪些类型、函数、常量、控制流）请看配套文档：
> [`request-session-scheduling-details.md`](./request-session-scheduling-details.md)。

---

## 0. 结论速览

这 30 天里，调度相关的改动集中在四条主线上：

| 主线 | 内容 | 代表 commit |
| --- | --- | --- |
| **A. 持久化用户消息队列** | 从零建立「每 thread 一条持久 FIFO 队列」的存储、服务、协议、CLI、跨进程唤醒 | `b87981a5` → `eeb82a15` |
| **B. Turn 输入准入模型统一** | 把散落各处的「开新 turn / steer 当前 turn / 拒绝」收敛为一套带类型化结果的提交 API | `bf7804c2` → `cbb7e82a` |
| **C. Turn 生命周期扩展** | 新增「中断恢复」「未完成 root turn 挂起」「中断 hook」，以及中断向下游（code-mode / Guardian）传播 | `363427b5`、`4f39251a`、`cbfd999d` |
| **D. 请求侧韧性与并发** | 重试分层与遥测、连接失败无界重试、服务档位（service tier）按 turn 覆盖、并发分发、请求合并、连接池、超时 | `1b4ea8b3`、`5a0d0929`、`ed42068c`、`eeae88d8` |

最重要的架构性成果是 **B 与 A 的结合**：一个 thread 的「下一步做什么」现在有单一权威入口
（`TurnInputRequest` + `TurnInputMode`），而「以后要做什么」有单一权威存储（SQLite 队列），
两者通过「thread 变 idle 时按 FIFO 出队」串起来。

---

## A. 持久化用户消息队列（Durable submission queue）

这是本期最大的新功能线。此前排队仅存在于 TUI 进程内存里；现在队列被下沉到 SQLite，
从而可以跨进程、跨重启、跨 CLI 存活。

### A.1 存储层

**`b87981a5` — Add durable per-thread user submission queues (#36952)**

- 新增存储中立的 `QueueStore` 接口（`codex-rs/thread-store/src/queue_store.rs`），
  底层是独立的 SQLite 库（`codex-rs/state/queue_migrations/0001_queued_items.sql`）。
- 支持入队、分页列举、编辑、删除、**原子重排**；每 thread 上限 **100** 条待处理项。
  （常量 `MAX_QUEUE_ITEMS`，定义于 `codex-rs/state/src/lib.rs`。）
- thread 被删除时级联清理其排队项。
- 测试覆盖并发插入、顺序与分页、跨 thread 隔离、队列上限、thread 清理。

**`eeb82a15` — Dispatch queued messages written by other processes (#39034)**

解决「另一个进程往队列里写了消息，本进程已加载的 idle thread 察觉不到」的问题：

- 为每个 thread 队列引入**持久 revision**（迁移 `0002_queued_thread_revisions.sql`，含存量回填），
  insert / update / delete 都会推进 revision。
- 通过轮询 SQLite 的 `data_version` + 查询 revision 来定位发生变化的队列。
- 唤醒有外部待处理消息的 idle thread；thread 加载或 resume 时主动发现排队工作；
  **每个 thread 独立重试**，避免一个阻塞的队列拖住其他队列。

### A.2 服务层与调度语义

**`bc8b25ea` — Add durable user-message queue dispatch (#37204)**

新建 `codex-rs/ext/queue` crate，把队列做成一个 extension：

- 提供 list / add / edit / reorder / delete / **显式 start** 六种操作。
- **调度语义**：turn 正常完成后 thread 变 idle 时，按 **FIFO** 出队派发；
  **被中断或失败时消息保留在队列中**（不自动继续）。
- 区分上报 hook 拒绝、task 终止、持久化失败三类结果。
- 本地图片 / 音频附件在入队前快照为经校验的 data URL，并施加输入上限。
- 变更后发出 `ThreadQueueChanged` 事件。

**`da2803c7` — Simplify queued user message admission (#38092)**

一次显著的简化（净删约 560 行）：准入不再等待 rollout 持久化完成，
只要 Core 把输入接受为「新 turn」或「steer」即视为准入成功；
删除持久化 / hook 专有的准入错误与 task 记账；被 prompt hook 拦下的消息也照样出队删除。

**`4ca1af77` — Test hook rejection for explicitly started queue items (#38361)**：
补齐「显式 start 一个被 prompt hook 拒绝的排队项」的覆盖——该项被消耗、且不发出模型请求。

### A.3 协议与客户端入口

**`9341b383` — Add experimental thread queue APIs to app server (#38456)**

暴露实验性 app-server 接口（见 `codex-rs/app-server/README.md`）：

| 方法 | 说明 |
| --- | --- |
| `thread/queue/add` | 持久化一个用户 turn，等 thread 下次 idle 时自动 FIFO 提交 |
| `thread/queue/list` | 返回一页排队 turn |
| `thread/queue/update` | 编辑排队 turn，保留其 submission ID / client message ID / 位置 |
| `thread/queue/delete` | 按 submission ID 删除 |
| `thread/queue/reorder` | 整体替换排队顺序 |
| `thread/queue/start` | thread idle 时启动队首或指定项 |
| `thread/queue/changed` | 变更通知（携带 `threadId`） |

需要 `capabilities.experimentalApi = true`。已完成 / 失败的 turn 之后自动 FIFO 派发，
**被中断后队列保持暂停**。类型经 JSON Schema 与 TypeScript 绑定导出。

**`83d01537` — Add a command to queue messages for existing sessions (#39092)**

新增 CLI：`codex queue --thread <THREAD> --message <TEXT>`，走 `thread/queue/add`。

- 支持按 UUID 或精确名字跨 interactive / exec / custom 来源解析活跃 session。
- 支持本地与显式远程 app server；遇到不兼容的 server 或配置覆盖会明确报错，而非静默改目标。
- 拒绝空消息与图片附件。

**`14a8ac89` — Prefer the most recent session when queueing by name (#39385)**：
重名不再直接报「歧义」，而是取最近的那个 session；把非交互式与 custom 来源也纳入按名查找；
优先查 state DB，再回落到扫 rollout。

### A.4 TUI 侧的排队输入

TUI 保留自己的输入队列（用于 turn 进行中键入的后续消息），本期修了一批语义问题：

- **`e1895710` — Fix TUI input queue handling during MCP startup (#35957)**：
  MCP server 启动可能比一个 turn 更久，此前它的「running」指示被当成活跃用户 turn，
  导致排队的后续消息与斜杠命令在 turn 结束后无法推进。现在：仅剩 MCP 启动时允许队列继续排空；
  review / 前台 shell 命令 / compaction 待处理或运行中时仍阻塞队列；session 选择流程关闭后恢复排空。
- **`3434c254` — Preserve queued TUI input semantics (#39604)**：
  粘贴占位符与延迟解析的斜杠命令会掩盖输入的真实含义。现在把「粘贴展开后以 `!` 开头」的输入
  在历史、队列编辑、重试、启动队列中统一按字面模型输入处理；session / model 状态不可用时延迟解析 `/plan`；
  **只有在 session 配置完成后才排空队列**；应用重放的 thread session 前抑制队列自动发送，
  避免把上一个 thread 的输入提交出去。
- **`2bc43d51`(#38907) → `1aa3a68e`(#39064)**：先让 Vim normal 模式的 history-up 在 composer 为空时
  取回最近排队消息编辑，随后**回退**该行为，仅保留专用绑定 `chat.edit_queued_message`。
- **`d7510aa4` — Preserve pending input after terminal turn errors (#40613)**：
  终止性 compaction 错误后，pending 用户输入或 agent mail 会让 regular task 立刻重启、
  反复重试失败的 turn。现在 turn 记录终止错误时停止 regular-task 续跑循环，
  并允许 turn 完成时保留 pending 输入，待问题解决后由显式请求重试。
- **`f6519a35` — Preserve TUI event ordering during active-thread draining (#39991)**：
  单次前台排空全部活跃 thread 事件会超出帧预算，且缓冲的 thread 事件可能抢在重放 / 启动事件之前，
  导致视图先切换、历史后应用。现在把活跃 thread 的排空**限制在一个目标帧间隔内**，
  剩余通知留到后续帧；**app 事件优先于活跃 thread 事件**；启动输入只因 pending 请求而阻塞。
- **`9c099e94` — Bound TUI thread replay buffers by delta size (#39081)**：
  重放缓冲此前只限事件条数，流式 agent-message delta 仍可能占用无界文本。
  现在同 thread/turn/item 的相邻 delta 合并为最多 4 KiB 的块，
  缓冲 delta 总量上限 256 KiB，单个超限 delta 直接丢弃，超限时按最旧优先淘汰，
  并在淘汰掉对应请求时同步 pending 输入与审批状态。
- **`0896bf6f` — Skip inactive TUI threads without pending user interaction (#35525)**：
  只从「事件存储报告有 pending 用户输入或审批」的非活跃 thread 收集缓冲请求。
- **`796325f1` — Rate-limit TUI frames from their actual emission time (#39057)**：
  帧调度器此前把「请求的截止时刻」记为发出时刻，迟到帧会留下过期时间戳，
  使下一帧立刻发出形成重绘突发。现在按**实际发出时刻**计时，保证 120 FPS 上限。

---

## B. Turn 输入准入与路由的统一

本期把「一条输入进入 thread 后会发生什么」彻底类型化，是最有价值的架构收敛。

### B.1 演进路径

**`bf7804c2` — Add acknowledged user message submission to core (#36385)**：
先引入 `CodexThread::submit_user_input_and_wait_for_admission` 与 `UserMessageAdmission`，
只有在输入**开启了新 turn**或**steer 了活跃 turn**时才 resolve，并返回接受它的 turn ID；
非法操作、thread 设置被拒、session 终止均返回错误，而不是把等待者悬着。

**`cbb7e82a` — Unify turn input submission and routing (#38275)**：
最终形态。新增 `TurnInputRequest` 与类型化提交结果，原子地完成「开 turn / steer / 带具体理由拒绝」；
在 `CodexThread` 上暴露 `start_or_steer_turn`、`start_turn_if_idle`、`steer_turn` 三个方法并迁移全部 Core 调用方；
app-server 的 `turn/start` 现在会 steer 活跃的 regular turn 并返回该 turn 的 ID，
且在拒绝不兼容 output schema 与不可 steer 的 turn 时**不会**应用设置、也不会入队输入。
（该 commit 新增 `codex-rs/core/src/session/turn_input.rs`，并从 `session/mod.rs`、
`session/handlers.rs`、`session/inject.rs` 中净删除大量分散逻辑。）

**`52d92184` — Allow empty input to start a turn (#38084)**：
允许 `Op::UserInput` 无 item 时通过「立即准入」开启 turn（turn 用生成的环境上下文推进，
不发出 user-message item）；「持久化准入」路径仍拒绝空输入（没有可持久化的用户消息）。

**`989a0b05` — Accept user input when starting idle turns (#36947)**：
`try_start_turn_if_idle` 泛化为接受导出的 `TurnInput`，在首个模型请求中保留用户内容与 client ID；
Plan 模式下允许非空用户输入启动 idle turn，但仍拒绝自动 response item 与空输入；
idle 用户输入走正常 user-turn 路径，从而清理 connector 选择、记录 prompt 遥测、注入引用的 skill 指令。

**`63b268c8` — Skip empty user messages for automatic idle turns (#39174)**：
自动 idle `UserInput` 请求直接开始采样，不再往输入队列塞一条空消息（自动 response-item 输入仍入队）。

### B.2 最终的调度模型（`codex-rs/protocol/src/turn_input.rs`）

**路由模式** `TurnInputMode`：

- `StartOrSteer` — idle 时开新 turn，否则 steer 活跃 regular turn
- `StartIfIdle` — 仅在 idle 时开
- `Steer { expected_turn_id }` — 仅当该指定 turn 活跃时 steer

**提交结果**（`TurnInputSubmission` / `StartIfIdleSubmission` / `SteerSubmission`）：
`Started { turn_id }` / `Steered { turn_id }` / `NotSubmitted { reason }`。
注意语义：`Started`/`Steered` 仅表示 **Core 已接受输入用于 turn 处理**，
不等待 user-prompt hook、不等待内存模型上下文更新、不等待 rollout 持久化、不等待采样。

**拒绝原因** `NotSubmittedReason` 覆盖：`NotIdle`、`PendingTriggerTurn`（让位于优先级更高的
trigger-turn mailbox 输入）、`PlanMode`、`NoActiveTurn`、`ExpectedTurnMismatch`、
`ActiveTurnNotSteerable { turn_kind }` 等。

**开 turn 选项** `TurnStartOptions`：`final_output_json_schema`（steer 时作为兼容性要求——
活跃 turn 必须使用同一 schema）、`service_tier`、`parent_turn_id`、`root_turn_id`。
这些选项**只在输入开启新 turn 时**被记录。

### B.3 相关重构

- **`35eab505` — Pass sessions directly to session tasks (#36354)**：
  在 session task 的 run / abort 接口中用 `Arc<Session>` 取代 `SessionTaskContext`；
  regular turn 期间从 `TurnContext` 读取 extension data，不再在运行中的 task 里存转一份重复引用。
- **`722784e9` — Distinguish turn-start thread persistence (#37926)**：
  给 thread-store 持久化契约加 `PersistContext`，让存储能识别「紧接模型采样之前」的持久化。
  `TurnStart` 请求可以**后台入队**（由后续 flush 与 shutdown 兜底并上报失败），
  其余持久化保持同步。该上下文只用于 regular turn 的首个输入；准入确认、steer 输入等仍走标准持久化。
- **`dc60dadc` — Enforce single-writer ownership for all thread histories (#36389)**：
  把此前只用于分页历史的**跨进程写者所有权守卫**推广到 legacy 历史：
  创建或 resume 任一模式的 thread 都获取并持有写锁；归档与删除同样检查所有权；
  初始化失败或活跃 thread 关闭时释放，允许其他进程接管。
- **`16fbfe55` — Notify running turn watchers only on count changes (#38170)**：
  在持有 thread state 锁时发布 running-turn 计数，使更新与状态变更保持有序；
  用 `watch::Sender::send_if_modified` 避免计数未变时唤醒订阅者
  （例如 turn 中途的权限请求不再唤醒 watcher）。

---

## C. Turn 生命周期：中断、挂起、恢复

### C.1 中断恢复与挂起

**`363427b5` — Add interrupted turn recovery (#38303)**：
新增 `RecoverTurnRequest` 与 `CodexThread::recover_turn_if_idle`，
用**原有 turn ID**恢复一个被中断的 regular turn，并应用更新后的 thread 设置。
恢复被独立于「自动 idle 工作」处理，因此可以在 Plan 模式下恢复而不注入空用户消息；
若另有 turn 活跃则拒绝恢复，且不应用设置、不排队输入。

**`4f39251a` — Add unfinished root turn suspension (#40038)**：
需要在**不标记完成也不标记中止**的前提下停下一个活跃 root turn，
以便另一个 runtime 之后用同一 turn ID 恢复它。
新增 `CodexThread::suspend_turn_and_shutdown` 与 `SuspendTurnOutcome`：
flush 历史、停止活跃 regular task、关闭历史写者、关闭 session，**不记录终止性 turn 事件**。
无受支持的活跃 turn，或已加载的 agent 子树仍有存活后代时拒绝挂起
（`SuspendTurnOutcome::{Suspended, NotActive, HasLiveDescendants, UnsupportedTask}`）。

**`cbfd999d` — Add hooks for interrupted turns (#40511)**：
新增 `Interrupt` hook 事件，在活跃顶层 turn 的中断 abort 事件发出**之前**运行。
调用 hook 前先 flush turn 转录，并把 session、turn、转录、工作目录、model、权限模式作为输入提供。
支持 command 与 MCP handler（含异步 command），默认超时 1 秒、最大 3 秒。
该事件贯通 hook 配置、managed 要求、app-server 通知、生成的 schema、分析与 TUI hook 视图。

### C.2 中断向下游传播

- **`50956582` — Interrupt active code-mode cells with their turn (#37483)**：
  新增默认关闭的 `code_mode_interrupt` feature；开启时中断 turn 会终止所有活跃 code-mode cell
  并把取消传播进嵌套工具调用，同时**保留可复用的 code-mode session**，其存储状态供后续 turn 使用。
- **`6143217c` — Cancel Guardian reviews with their tool calls (#40021)**：
  把工具取消令牌传入 Guardian 审批 review，使中断一个工具也中止其 pending review；
  同样应用于 server 发起的 MCP 审批 elicitation。覆盖直接工具调用、code-mode turn、
  后台 code-mode cell、MCP elicitation 四种取消路径。
- **`f141dc77` — Interrupt cyber model turns after one Guardian denial (#37190)**：
  为 catalog specialty 为 `cyber` 的 model 增加 Guardian 熔断策略——**首次** Guardian 拒绝即中断 turn，
  其他 model 保持原有拒绝阈值。
- **`6219b7c4` — Correlate image requests and explicit interrupts with turns (#36092)**：
  图片生成 / 编辑请求带上活跃 turn ID（`x-codex-image-turn-id` 头）；
  turn 分析新增 `explicit_client_interrupt_requested_at_ms`，记录**最早一次获得成功响应**的显式中断请求
  （排除被拒绝的请求）；同时跟踪 `turn/interrupt` 返回的错误以正确清理 pending 分析状态。
- **`d06c7ac0` — Clean up side conversations in the background (#35887)**：
  切走 side conversation 时立即从 TUI 本地状态移除，然后在**后台 task** 里做 interrupt 与 unsubscribe；
  原 turn 与清理竞争时用活跃 turn ID 重试中断；忽略迟到通知并拒绝已废弃 side conversation 的 server 请求。

---

## D. 请求侧：重试、限流、并发与超时

### D.1 重试分层与连接韧性

**`5a0d0929` — Keep response streams alive through connection failures (#37485)**：
把 HTTP **连接失败**与其他网络错误分类开（且不暴露请求 URL）。
对采样请求，连接失败按 **5s → 60s 指数退避**重试，并展示 `Reconnecting... waiting for network`；
等待 provider 恢复期间**保留正常的 stream 重试预算**，其他可重试错误维持原有有界重试。
（常量见 `codex-rs/core/src/responses_retry.rs`：`INITIAL_CONNECTION_RETRY_DELAY = 5s`、
`MAX_CONNECTION_RETRY_DELAY = 60s`。）

**`da898490` — Make unbounded connection retries configurable (#38601)**：
把上述行为收进稳定、默认开启的 `unbounded_connection_retries` feature；
关闭时连接失败走原有的有界重试与 transport 回落路径。已暴露到生成的配置 schema。

**`1b4ea8b3` — Add structured telemetry for response retries (#38452)**：
在每次重试延迟**之前**发出 trace-safe 的 `codex.retry` 事件，包含尝试序号、所选延迟、
**重试层级**与操作。覆盖 HTTP 请求、采样流、远程 compaction、采样连接恢复四条路径，
并把**连接恢复的尝试次数与 stream 重试预算分开计数**。
新增 `codex-rs/core/tests/suite/retry_after.rs`（约 1700 行）覆盖 HTTP / SSE / WebSocket /
远程 compaction 的重试时序与终止行为，含 rate limit、overload、连接失败与 `Retry-After` 输入。

其他重试类改动：`4c5fc230`(#38020) exec-server 启动瞬时失败重试、
`5663754f`(#39777) 初次 exec 连接期间的 registry 瞬时失败重试、
`2151d3a5`(#39852) 刷新 Noise bundle 时重置 registry 重试计数、
`4885eb6c`(#38997) Guardian 采样瞬时失败重试、
`a7b86b62`(#40523) provider auth 命令首次失败后重试、
`0fe877b4`(#40447) shell snapshot 捕获失败重试。

### D.2 服务档位与限流

**`ed42068c` — Add a turn-scoped service tier override (#40616)**（最新一条）：
`turn/start` 新增 `serviceTierForTurn`，让新开的 turn 覆盖服务档位而**不改动 thread 已保存的档位**。
`"default"` 视为标准速度；缺省或 `null` 表示继承 thread 档位；
两个字段同时给出时 `serviceTier` 对后续 turn 仍然权威；**steer 活跃 turn 时忽略**该 turn 级覆盖。

**`88ec932e` — Handle fractional rate limits in thread history projection (#36083)**：
分页 thread 历史此前会在 rate-limit 百分比被编码为浮点 JSON 时拒绝合法 rollout 记录，
导致后续最终答案无法投影。改为先经 `serde_json::Value` 反序列化再转 `RolloutLine`，
在历史材料化过程中保留浮点 rate-limit 值。

**`7cde2323` — Throttle models cache TTL renewals (#35772)**：
匹配的 model ETag 可能每个响应都到达，但新鲜的 models 缓存不必每次重写。
改为**仅当已过去超过配置 TTL 的一半**时才续期缓存时间戳（ETag 匹配仍然避免重新拉取 `/models`）。

### D.3 并发分发与请求合并

**`ee0247f9` — Extract exec-server request dispatching (#36440)**：
把 JSON-RPC 的请求 / 通知 / 响应 / 错误 / 畸形消息处理抽到专门的 `RequestDispatcher`，
连接循环只负责收事件与在 dispatch 报告终止条件时关闭连接。
（附带集成测试确认默认**串行**处理普通请求，包括阻塞的 `process/read` 会把后续请求排在其后。）

**`eeae88d8` — Add opt-in concurrent exec-server request dispatch (#36987)**：
串行分发会让一个长请求阻塞同连接上无关的健康检查与清理。新增：

- `--concurrent-requests <COUNT>`（本地与远程 exec-server 连接均可用），
  省略或设为 `1` 时保持串行。
- 启用并发前**保留 handshake 顺序**。
- 为 status / signal / terminate / close 请求**预留独立容量**，
  使普通请求容量饱和时控制类请求仍可响应。
- 断连时排空排队的 client 响应，连接关闭时取消未完成的请求 task。

**`fd34ad72` — Trace exec-server requests from receipt through completion (#39098)**：
入站 exec-server 请求的 span 从「消息进入连接队列」时开始，贯穿分发与响应处理；
记录 client 处理的网络策略回调结果（含错误与断连）；
新增 `exec_server_request_queue_duration_seconds` 直方图（按有界 route 名打标签，排除同步 route 建立时间）。

**请求合并（in-flight coalescing）**——同一时刻对同一目标的重复请求只发一次：

- **`483559cc` — Coalesce concurrent remote metadata requests (#36184)**：
  同路径的非沙箱 metadata 请求在 RPC in-flight 期间共享结果；完成与失败后移除条目使后续调用方取到新鲜数据；
  文件系统变更（**包括失败的变更**）后清空 in-flight 条目；不同路径互不影响，沙箱请求绕过共享。
- **`b6c3b515` — Coalesce concurrent Git status scans (#37151)**：
  同一 canonical 仓库根的并发 workspace metadata 请求共享一次 `git status --porcelain`；
  不同仓库彼此独立；in-flight 请求完成或失去全部消费者后开启新扫描；
  把已知仓库根传入 dirty-worktree 检测，使兄弟目录与符号链接别名使用同一 key。
- **`a998c7a1` — Deduplicate remote plugin bundle syncs with shared semaphores (#39240)**：
  共享同一 cache root 的 plugin manager 共享一个 semaphore，同时只允许一个后台 bundle sync；
  permit 持有到 spawn 的 sync task 结束，本地缓存变更成功后刷新 installed-plugin 缓存。

**并发化启动路径**：`84ccb293`(#35777) 并发解析各 MCP server 的工具 catalog（共享启动等待后
复查此前暴露过缓存工具的 server，使新就绪的 client 贡献其当前 catalog）、
`bbeee9a4`(#35675) 并发准备 MCP 与 plugin 推荐、`bb1af235`(#35779) session 启动时并发加载 thread 标题。

**`6fc6b9d6` — Prevent unread events from blocking in-process requests (#38381)**：
等待有界的消费者事件队列会在通知未被排空时卡住 in-process app-server worker，
使排在通知之后的请求响应无法送达。改为：面向调用方的 in-process 事件用**无界队列**
（command 与 embedded-runtime 队列仍有界）；按序保留所有事件，不再丢弃 best-effort 事件、
也不再在队列满时发 lag 标记；并明确文档化「调用方可以在不并发排空通知的情况下 await 请求」。

**`86b1123f` — Enable parallel tool calls for all model prompts (#38499)**：
regular 与远程 compaction prompt 一律设置 `parallel_tool_calls`，不再查 model 元数据；
从 `ModelInfo`、内置 model catalog 与相关 fixture 中移除 `supports_parallel_tool_calls`；
保留 Responses Lite 在请求构造阶段禁用并行工具调用的既有行为。

### D.4 连接池与负载下的优先级

**`66919805` — Pool Guardian sampling WebSocket connections (#38406)**：
预热 2 条 Responses WebSocket 连接并按需增长（上限 8 条），使重叠的采样可并发；
每条连接**租借给单个 sample**，完成后健康连接归还 idle 池；
替换已关闭或**存活超过 55 分钟**的连接，并在可重试 / stream 错误后重试一次 sample；
第二条预热连接打不开时 sampler 仍可用。

**`742edd6c` — Prioritize new Guardian classifications under load (#38596)**：
把采样池从 8 扩到 **16** 条 WebSocket 连接（当前代码：`INITIAL_WEBSOCKET_CONNECTIONS = 8`、
`MAX_WEBSOCKET_CONNECTIONS = 16`，见 `codex-rs/ext/guardian-v2/src/async_scorer/sampler.rs`）。
**池满时的抢占策略**：优先顶掉「最老的、已经产出过 score 的」请求，
而不是替换尚未完成的 classification；被顶掉的 classification 在 extension 中视为 no-op。
事件消费者被 drop 时停止响应 WebSocket 工作（包括在等连接锁或排空已完成 sample 期间）；
可重试的 stream 失败允许在两条初始预热连接上都重试。

**`2a452d7d` — Keep the latest Guardian risk score during concurrent sampling (#38580)**：并发采样时保留最新风险分。

### D.5 超时与容量上限

- **`8e3b5d3e` — Time out stalled code-mode host requests (#36830)**：
  host transport 卡住时 code-mode 的 `wait` / `terminate` 请求会一直 pending。
  为 `wait` 的运行时超时加 **60 秒 transport 余量**，`terminate` 用同一 transport 截止时间；
  超时返回模型可见的超时错误并使连接失效，下次执行重连。
- **`d0c8f422` — Configure the default code-mode exec yield timeout (#37352)**。
- **`9d00bb01` — Add per-session code-mode execution limits (#37114)**：
  新增 `create_session_with_limits` 与 session 级 cell 执行上限；
  把 execute / wait 的 yield 时间**钳制**到 session 的 `max_yield_time_ms` 而**不终止**运行中的 cell；
  与远程 code-mode host 协商支持并在 `session/open` 中携带非默认上限，
  同时保持无上限 session 对不支持该能力的 host / provider 兼容。
- **`6595071e` — Remove the gRPC code-mode open session limit (#38630)**：
  允许 gRPC host 注册超过 `MAX_IN_FLIGHT_REQUESTS` 个 open session；
  in-flight 请求、控制请求、活跃 cell 的上限不变。
- **`4d7e3e90` — Clamp short wait_agent timeouts to the configured minimum (#37357)**：
  低于 `min_wait_timeout_ms` 的 `wait_agent` 超时请求改为**钳制**而非拒绝，并在 wait 结果消息中说明该调整。
- **`d9e1c9cd` — Avoid blocking turns on optional MCP startup (#35742)**：
  给可选 MCP server **共享的 1 秒启动宽限**，仍 pending 的 server 从捕获的工具 catalog 中省略；
  若 turn 通过 plugin、skill 依赖或 `mcp://` mention 明确需要某 server 则继续等待
  （采样步骤之间收到的输入亦然）；pending server 被省略时把直接资源请求路由到活跃连接集，
  同时保持「全 server 资源发现」非阻塞。
- **`17df7545` — Handle late MCP startup results after lag timeout (#36895)**：
  只有 server 明确进入 cancelled 状态才报告「启动被中断」；
  lag 超时**之后**收到的完整终止性更新集合可被提升并上报（含失败与取消）。
- **`e244a9d9`(#37168) Bound remote MCP handshake HTTP requests**、
  **`74b8f8db`(#37248) Cover remote MCP discovery timeout cleanup**、
  **`c550cb3e`(#35836) Clean up cancelled MCP elicitation requests**。

---

## E. 请求血缘：parent / root turn 追踪

嵌套请求（spawn 的 agent、review、delegate 的 Codex session、inter-agent 消息）需要能追溯到
「是哪个 turn 触发的」，本期建立了两级血缘。

- **`1def0a89` — Track parent turns for nested Codex requests (#35835)**：
  把发起方 turn ID 传播进 agent spawn、后续 task、review 与 delegate 的 Codex session；
  在 Responses client 与 turn 元数据中加 `parent_turn_id`（**不进入**外部 MCP 元数据）；
  排队的 agent 消息在其触发父项无歧义时保留 parent-turn 出处。
- **`1f4ea798` — Track root turns across delegated Codex requests (#38232)**：
  `parent_turn_id` 只标识直接调用者，不标识多级链条的顶层 turn。
  新增 `root_turn_id` 到 turn 状态、submission 与 Responses API 元数据，
  并沿 spawn 的 agent、delegate 工作、review session、触发 turn 的 inter-agent 消息传播；
  后台工作无用户 turn、或组合输入使 root 有歧义时**省略** root。
- **`49880081` — Add root turn IDs to turn and tool analytics (#40486)**：
  turn 与 tool-item 分析事件加入 `root_turn_id`，在构建每个事件时从**活跃** turn 元数据读取，
  未知或有歧义时上报 `null`；把元数据传播进 control-tool 与 code-mode 完成 fact，
  使关联的与后台的 tool 事件保留正确 root。
- **`2126f936` — Route peer agent completion activity to the initiating turn (#40449)**：
  inter-agent 通信触发 turn 时记录发起 agent 的路径；
  把完成的 subagent activity 发到**该 agent 的 turn**，而不是一律用完成 agent 的父 thread；
  面向父级的完成消息行为不变。
- **`b705b6b0` — Report completed sub-agent activity on parent turns (#40437)**：
  Multi-Agent V2 的子任务可能在派生它的父 turn 之后才结束，因此其成功完成需要在通知与历史中
  仍关联到那个父 turn。`SubAgentActivityKind` 新增 `completed`，在派生的父 turn 上发出对应的
  started / completed item 事件；在 legacy 与分页历史中持久化为规范 turn item 并经 app-server 历史与 schema 暴露；
  TUI 中渲染为终态但不计为单独的 tool call 或 tool-runtime 事件。

---

## F. 会话生命周期与后台调度

- **`9873cba8` — Consolidate thread spawning behind a request object (#36862)**：
  新增 `ThreadSpawnRequest` 承载 thread 选项、认证、agent control、fork 元数据、继承状态与 shell 覆盖；
  新建 / resume / fork 三种 thread 统一走一条 `spawn_thread` 路径；
  在请求被消费时集中处理默认 session source 与环境选择。（`thread_manager.rs` 净删 135 行。）
- **`a1d4aea2` — Shut down resumed descendants when archiving thread trees (#40179)**：
  协作可以在不解归档 rollout 的情况下 resume 一个已归档后代；再次归档父级时，
  此前只准备「新标记为归档」的 rollout，因而跳过了该后代的 shutdown。
  改为在更新归档状态前**准备 spawn 子树中每一个已加载 thread**（含 rollout 已归档的后代）。
- **`4bb7ee34` — Add rollout migration tooling and background migration (#37348)**：
  新增 `codex migrate-rollouts`（默认 dry-run，`--apply` 才执行；支持 thread 过滤、
  可选 **I/O 限流**、进度输出、JSON 或 verbose 报告）；
  新增默认关闭的 `background_paginated_rollout_migration` feature，在启动时、rollout 压缩开始**之前**
  迁移 legacy 本地 session；持久化迁移 cursor 与被跳过文件的指纹，使后续启动避免全量重扫
  但仍重试变更过的文件并恢复未完成的迁移；与活跃写者协调，并为手动与启动运行发出指标。
- **`465eafac` — Harden startup rollout migration against concurrent updates (#40499)**：
  另一个 Codex 进程可能在启动迁移检查 rollout 时对其写入、归档或压缩。
  改为：等 rollout maintenance 结束后再启动后台迁移；
  在写者锁下重读「看起来为空」的 rollout；busy 的 rollout 留到后续启动重试；
  发现后路径发生变化（被归档 / 压缩）时重新定位，同时不让终止性失败阻塞启动 cursor。
- **`d1093932` — Track running unified exec processes at turn completion (#37828)**：
  新增 `codex.turn.unified_exec.running_processes` 计数器，按 turn 结束时残留的后台终端进程数递增。
- **`ca83f790` — Add running-task exit choices to local daemon sessions (#38447)**。

---

## G. 观察到的设计取向

把上面这些改动放在一起看，可以读出几个一致的取向：

1. **单一权威入口。** turn 输入（`TurnInputRequest` / `TurnInputMode`）、thread 派生
   （`ThreadSpawnRequest`）、exec-server 分发（`RequestDispatcher`）都从「多处分散判断」
   收敛为「一个请求对象 + 一处路由」。多数这类 commit 是净删代码的。

2. **拒绝要有类型化理由。** `NotSubmittedReason`、`SuspendTurnOutcome` 这类枚举取代了
   布尔或字符串错误，并且明确规定「被拒绝时不得产生副作用」（不应用 thread 设置、不入队输入）。

3. **准入与耐久性解耦。** `da2803c7` 是关键一步：准入在 Core 接受输入时即完成，
   不等 rollout 落盘；耐久性通过 `PersistContext`（`722784e9`）单独建模，
   turn-start 持久化可以后台入队、由 flush 与 shutdown 兜底。

4. **中断是一等公民且会向下传播。** 中断不再只是停 turn：它会终止 code-mode cell（`50956582`）、
   取消 Guardian review 与 MCP elicitation（`6143217c`）、触发 `Interrupt` hook（`cbfd999d`）；
   而「被中断」与「已完成 / 已中止」被刻意区分开——队列在中断后**保持暂停**（`bc8b25ea`），
   turn 可以在保留原 ID 的前提下挂起（`4f39251a`）与恢复（`363427b5`）。

5. **有界性。** 队列 100 项、replay 缓冲 256 KiB / delta 块 4 KiB、Guardian 连接池 16、
   帧率 120 FPS、TUI 排空限制在一个帧间隔内、exec-server 为控制请求预留容量——
   几乎每处并发都配了显式上限，并且明确定义了到达上限时的行为（钳制、抢占最老的已完成项、按最旧淘汰）。

6. **重试要分层、可观测、可配置。** 连接恢复与 stream 重试预算分开计数（`1b4ea8b3`）、
   无界连接重试挂在 feature 开关后（`da898490`）、每次退避前发结构化事件。

7. **跨进程正确性。** 单写者所有权推广到全部历史模式（`dc60dadc`）、
   队列 revision + `data_version` 轮询实现跨进程唤醒（`eeb82a15`）、
   启动迁移与活跃写者 / maintenance 协调（`465eafac`）。

---

## 附：本期相关 commit 清单

### 请求调度
```
ed42068c #40616  Add a turn-scoped service tier override
1b4ea8b3 #38452  Add structured telemetry for response retries
5a0d0929 #37485  Keep response streams alive through connection failures
da898490 #38601  Make unbounded connection retries configurable
88ec932e #36083  Handle fractional rate limits in thread history projection
7cde2323 #35772  Throttle models cache TTL renewals
86b1123f #38499  Enable parallel tool calls for all model prompts
eeae88d8 #36987  Add opt-in concurrent exec-server request dispatch
ee0247f9 #36440  Extract exec-server request dispatching
fd34ad72 #39098  Trace exec-server requests from receipt through completion
6fc6b9d6 #38381  Prevent unread events from blocking in-process requests
483559cc #36184  Coalesce concurrent remote metadata requests
b6c3b515 #37151  Coalesce concurrent Git status scans
a998c7a1 #39240  Deduplicate remote plugin bundle syncs with shared semaphores
84ccb293 #35777  Resolve MCP tool catalogs concurrently
bbeee9a4 #35675  Prepare MCP and plugin recommendations concurrently
bb1af235 #35779  Load thread titles concurrently during session startup
66919805 #38406  Pool Guardian sampling WebSocket connections
742edd6c #38596  Prioritize new Guardian classifications under load
2a452d7d #38580  Keep the latest Guardian risk score during concurrent sampling
8e3b5d3e #36830  Time out stalled code-mode host requests
d0c8f422 #37352  Configure the default code-mode exec yield timeout
9d00bb01 #37114  Add per-session code-mode execution limits
6595071e #38630  Remove the gRPC code-mode open session limit
4d7e3e90 #37357  Clamp short wait_agent timeouts to the configured minimum
d9e1c9cd #35742  Avoid blocking turns on optional MCP startup
17df7545 #36895  Handle late MCP startup results after lag timeout
e244a9d9 #37168  Bound remote MCP handshake HTTP requests
74b8f8db #37248  Cover remote MCP discovery timeout cleanup
c550cb3e #35836  Clean up cancelled MCP elicitation requests
4c5fc230 #38020  Retry transient exec-server startup failures
5663754f #39777  Retry transient registry failures during initial exec connection
2151d3a5 #39852  Reset registry retries when refreshing Noise bundles
4885eb6c #38997  Retry transient Guardian sampling failures
a7b86b62 #40523  Retry provider auth commands after initial failures
0fe877b4 #40447  Retry failed shell snapshot captures
796325f1 #39057  Rate-limit TUI frames from their actual emission time
```

### 会话调度
```
b87981a5 #36952  Add durable per-thread user submission queues
bc8b25ea #37204  Add durable user-message queue dispatch
9341b383 #38456  Add experimental thread queue APIs to app server
83d01537 #39092  Add a command to queue messages for existing sessions
eeb82a15 #39034  Dispatch queued messages written by other processes
14a8ac89 #39385  Prefer the most recent session when queueing by name
da2803c7 #38092  Simplify queued user message admission
4ca1af77 #38361  Test hook rejection for explicitly started queue items
bf7804c2 #36385  Add acknowledged user message submission to core
cbb7e82a #38275  Unify turn input submission and routing
52d92184 #38084  Allow empty input to start a turn
989a0b05 #36947  Accept user input when starting idle turns
63b268c8 #39174  Skip empty user messages for automatic idle turns
363427b5 #38303  Add interrupted turn recovery
4f39251a #40038  Add unfinished root turn suspension
cbfd999d #40511  Add hooks for interrupted turns
50956582 #37483  Interrupt active code-mode cells with their turn
6143217c #40021  Cancel Guardian reviews with their tool calls
f141dc77 #37190  Interrupt cyber model turns after one Guardian denial
6219b7c4 #36092  Correlate image requests and explicit interrupts with turns
d06c7ac0 #35887  Clean up side conversations in the background
35eab505 #36354  Pass sessions directly to session tasks
722784e9 #37926  Distinguish turn-start thread persistence
dc60dadc #36389  Enforce single-writer ownership for all thread histories
16fbfe55 #38170  Notify running turn watchers only on count changes
9873cba8 #36862  Consolidate thread spawning behind a request object
a1d4aea2 #40179  Shut down resumed descendants when archiving thread trees
4bb7ee34 #37348  Add rollout migration tooling and background migration
465eafac #40499  Harden startup rollout migration against concurrent updates
d1093932 #37828  Track running unified exec processes at turn completion
ca83f790 #38447  Add running-task exit choices to local daemon sessions
1def0a89 #35835  Track parent turns for nested Codex requests
1f4ea798 #38232  Track root turns across delegated Codex requests
49880081 #40486  Add root turn IDs to turn and tool analytics
2126f936 #40449  Route peer agent completion activity to the initiating turn
b705b6b0 #40437  Report completed sub-agent activity on parent turns
e1895710 #35957  Fix TUI input queue handling during MCP startup
3434c254 #39604  Preserve queued TUI input semantics
2bc43d51 #38907  Edit queued messages with Vim history-up
1aa3a68e #39064  Restrict queued-message editing to its dedicated binding
d7510aa4 #40613  Preserve pending input after terminal turn errors
f6519a35 #39991  Preserve TUI event ordering during active-thread draining
9c099e94 #39081  Bound TUI thread replay buffers by delta size
0896bf6f #35525  Skip inactive TUI threads without pending user interaction
```
