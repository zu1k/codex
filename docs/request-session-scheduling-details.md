# 请求与会话调度：逐 commit 代码级详解

> 配套文档：[`request-session-scheduling-changes.md`](./request-session-scheduling-changes.md)（主线综述）。
> 本文是它的深入版——逐个 commit 说明**具体改了哪些类型、函数、常量和控制流**。
>
> 范围：`main` 分支 2026-07-26 ~ 2026-08-25。文中的常量、类型定义与判定条件均取自 diff
> 并与当前代码核对；标注「当前代码」的地方表示该值在后续 commit 中又变过。
>
> 阅读约定：`+` 表示新增，`→` 表示「改为」，路径均相对仓库根。

---

## 目录

- [A. 持久化用户消息队列](#a-持久化用户消息队列)
- [B. Turn 输入准入与路由](#b-turn-输入准入与路由)
- [C. Turn 生命周期：中断 / 挂起 / 恢复](#c-turn-生命周期中断--挂起--恢复)
- [D. 请求侧：重试与韧性](#d-请求侧重试与韧性)
- [E. 请求侧：并发、合并与连接池](#e-请求侧并发合并与连接池)
- [F. 超时与容量上限](#f-超时与容量上限)
- [G. 请求血缘：parent / root turn](#g-请求血缘parent--root-turn)
- [H. 会话生命周期与后台调度](#h-会话生命周期与后台调度)
- [I. TUI 侧调度](#i-tui-侧调度)

---

## A. 持久化用户消息队列

### A.1 `b87981a5` — Add durable per-thread user submission queues (#36952)

**新增文件**
- `codex-rs/state/queue_migrations/0001_queued_items.sql`
- `codex-rs/state/src/model/queued_item.rs` — `QueuedUserSubmissionRecord`
- `codex-rs/state/src/runtime/queued_items.rs` — `SqliteQueueStore`
- `codex-rs/thread-store/src/queue_store.rs` — `trait QueueStore` + `LocalQueueStore`

**表结构**

```sql
CREATE TABLE queued_items (
    id TEXT PRIMARY KEY NOT NULL,      -- UUIDv7，兼作稳定 submission ID
    thread_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    queue_order INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX queued_items_thread_order_idx ON queued_items(thread_id, queue_order);
```

**`trait QueueStore`**（存储中立接口，返回 `ThreadStoreFuture`）

| 方法 | 返回 |
| --- | --- |
| `enqueue(thread_id, payload)` | `QueuedUserSubmissionRecord` |
| `list_page(thread_id, offset, limit)` | `Vec<QueuedUserSubmissionRecord>` |
| `update(thread_id, item_id, payload)` | `Option<Record>`（`None` = 该项不存在） |
| `delete(thread_id, item_id)` | `bool` |
| `reorder(thread_id, item_ids)` | `()`，非全排列时返回 `ThreadStoreError::InvalidRequest` |

**三个值得注意的实现手法**

1. **入队上限用一条 SQL 原子完成**，不用「先 count 再 insert」：

   ```sql
   INSERT INTO queued_items (...)
   SELECT ?, ?, ?,
          COALESCE((SELECT MAX(queue_order) FROM queued_items WHERE thread_id = ?), -1) + 1,
          ?, ?
   WHERE (SELECT COUNT(*) FROM queued_items WHERE thread_id = ?) < ?
   RETURNING id, thread_id, payload_json
   ```

   到达上限时 `WHERE` 不成立、没有行被插入，`fetch_one` 因此返回 `sqlx::Error::RowNotFound`。
   `LocalQueueStore::enqueue` 用 `downcast_ref::<sqlx::Error>()` 捕获这个特定错误并翻译成
   `ThreadStoreError::InvalidRequest`（本 commit 的文案是 "queue cannot contain more than
   {MAX_QUEUE_ITEMS} items"，当前代码已改为 "... submissions"），其余错误归为 `Internal`。`queue_order` 同时由 `COALESCE(MAX(...), -1) + 1` 算出。

2. **`reorder` 把新序号写到当前最大值之后**，而不是从 0 重排：

   ```rust
   let max_queue_order = rows.last().map_or(-1, |(_, queue_order)| *queue_order);
   // 第 index 项写入 max_queue_order + index + 1
   ```

   因为 `(thread_id, queue_order)` 上有 UNIQUE 索引，逐条 UPDATE 的中间状态很容易撞索引；
   整体平移到当前最大值之后就绕开了冲突，代价是 `queue_order` 单调增长（无所谓，只用于排序）。
   全排列校验方式是把现有 ID 与请求 ID 各自 `sort()` 后比较，不等则 `transaction.rollback()`。

3. `delete_thread_queue(thread_id)` 供 thread 删除时级联清理（在
   `state/src/runtime/threads.rs` 里挂上）。

**常量**：`codex-rs/state/src/lib.rs` 新增 `pub const MAX_QUEUE_ITEMS: usize = 100;`，
由 `thread-store` re-export。

---

### A.2 `bf7804c2` — Add acknowledged user message submission to core (#36385)

队列的**前置条件**：调用方需要知道「我提交的消息到底被接受成什么了」。

- `+ CodexThread::submit_user_input_and_wait_for_admission(...)`
- `+ pub enum UserMessageAdmission`，经 `codex-core-api` 导出
- 只在输入**开启新 turn**或**steer 活跃 turn**时 resolve，两种情况都返回接受它的 turn ID
- 非法操作、thread 设置被拒、session 终止 → 返回错误，而不是让 waiter 永久悬挂
  （新增 `Drop` 实现负责 `remove(&submission_id)` 清理登记表）

测试揭示的契约：`user_message_admission_reports_started_and_steered_for_concurrent_submissions`
（并发提交必然一个 Started 一个 Steered）、`..._fails_promptly_after_session_shutdown`。

---

### A.3 `bc8b25ea` — Add durable user-message queue dispatch (#37204)

新建 crate `codex-rs/ext/queue`（`src/service.rs` 394 行 + `tests/queue_service.rs` 756 行）。

**核心类型**

```rust
pub struct QueuedItemService { /* ... */ }
pub struct QueuedItem { /* ... */ }
pub enum QueueServiceError { /* ... */ }
```

**每 thread 一把派发锁**——避免同一 thread 的自动派发与显式 `start` 相互穿插：

```rust
fn dispatch_lock(&self, thread_id: ThreadId) -> Arc<Mutex<()>>;
async fn dispatch_guard(&self, thread_id: ThreadId) -> OwnedMutexGuard<()>;
```

**新的 idle 语义**（`codex-rs/ext/extension-api/src/contributors/thread_lifecycle.rs`）：

```rust
pub enum ThreadIdleCause {
    Completed,    // 上一个 turn 正常完成，可以跑自动后续工作
    Interrupted,  // 用户中断了上一个 turn
    Failed,       // 上一个 turn 以终止性错误结束
}
```

`core/src/tasks/mod.rs` 里据此推导：

```rust
let idle_cause = if matches!(abort_reason.as_ref(), Some(TurnAbortReason::Interrupted)) {
    ThreadIdleCause::Interrupted
} else if task_ended_before_persistence
    || (abort_reason.is_none() && turn_context.terminal_error.lock().await.is_some())
{
    ThreadIdleCause::Failed
} else {
    ThreadIdleCause::Completed
};
self.emit_thread_idle_lifecycle_if_idle(idle_cause).await;
```

队列 extension 的 `on_thread_idle` 第一件事就是：

```rust
if input.cause == ThreadIdleCause::Interrupted { return; }
```

**这就是「中断后队列保持暂停、失败后仍然继续」这条策略的全部实现**。

**入队前的输入加工**
- `prepare_queued_user_input(input) -> Result<TurnInput, QueueServiceError>`：
  把本地图片 / 音频附件快照成经校验的 data URL（测试
  `local_attachments_are_snapshotted_before_enqueue_and_update`、
  `invalid_local_attachments_do_not_mutate_queue`——校验失败不得改动队列）
- `validate_queued_user_input(&input)`：施加文本上限。测试
  `queued_text_limit_counts_characters_and_ignores_non_text_items` 说明上限**按字符计**且
  **跨所有 input item 累加**，非文本 item 不计入
- `non_user_input_cannot_enter_the_user_message_queue`——只有用户输入能进这条队列

**其他行为契约**（来自测试名）
- `registered_queue_lifecycle_starts_messages_in_fifo_order` — FIFO
- `stopped_turns_leave_queued_messages_in_place`
- `starting_a_selected_item_preserves_the_remaining_queue` — 显式启动非队首项不影响其余
- `rejected_queue_messages_are_consumed_without_retrying_or_blocking_followups` —
  被 prompt hook 拒绝的项**被消耗掉**，既不重试也不阻塞后续
- `invalid_head_is_skipped_and_a_live_user_turn_is_accepted` — 队首记录损坏时跳过它
- `queued_input_and_unique_event_ids_round_trip`

同时在 core 侧加了 `submit_user_input_and_wait_for_persisted_admission`、
`UserMessageAdmissionError`、`PendingUserMessageAdmission`，以及
`handle_task_abort` 中通过 `task.input_persisted.take()` 向等待者回送
`TryStartTurnIfIdleRejectionReason::TaskEndedBeforePersistence`。

---

### A.4 `da2803c7` — Simplify queued user message admission (#38092)

**净删 559 行**（41 增 / 600 删），把 A.3 里那套「等持久化」的机制整体拆掉：

- 删除 `codex-rs/core/src/user_message_admission.rs` 中约 199 行的持久化等待逻辑
- 删除 `hook_runtime.rs` 中 87 行 hook 专有准入错误路径
- `session/state/turn.rs` 移除相关 task 记账字段
- `handle_task_abort` 签名从 `mut task: RunningTask` 回到 `task: RunningTask`
  （不再需要 `take()` 那个 sender）

**新语义**：Core 接受输入为「新 turn」或「steer」即算准入成功，不等 rollout 落盘；
被 prompt hook 随后拦下的消息也照样从队列删除。
新增测试 `resumed_idle_dispatches_input_without_a_loaded_manager`。

> 这是本期我认为最值得注意的一次简化：把「准入」和「耐久性」这两个此前纠缠在一起的概念
> 拆开，耐久性后来由 `PersistContext`（见 [H.3](#h3-722784e9--distinguish-turn-start-thread-persistence-37926)）
> 单独建模。

---

### A.5 `9341b383` — Add experimental thread queue APIs to app server (#38456)

**协议层**（`app-server-protocol/src/protocol/v2/thread.rs` +115 行）新增 7 组类型：

```
QueuedSubmission
ThreadQueueAddParams / AddResponse
ThreadQueueListParams / ListResponse
ThreadQueueUpdateParams / UpdateResponse
ThreadQueueDeleteParams / DeleteResponse
ThreadQueueReorderParams / ReorderResponse
ThreadQueueStartParams / StartResponse
ThreadQueueChangedNotification
```

**新增处理器** `app-server/src/request_processors/thread_queue_processor.rs`（336 行），
其中几个内部函数值得点出：

- `fn service(&self) -> Result<&QueuedItemService, JSONRPCErrorError>` — 能力门控入口
- `async fn require_thread(...)`
- `fn ensure_direct_input_allowed(...)` + 常量
  `DIRECT_INPUT_TO_UNLOADED_SUBAGENT_ERROR` — 禁止直接往未加载的 subagent 塞输入
- `fn submission_into_turn_input(...)`、`fn api_queued_submission(QueuedItem) -> QueuedSubmission`

**集成测试** `app-server/tests/suite/v2/thread_queue.rs`（978 行），测试名即接口契约：

```
queue_requires_experimental_handshake
queue_crud_preserves_identity_order_and_notifications
queue_list_returns_ordered_pages_and_lightweight_notifications
queue_rejects_messages_after_reaching_its_capacity
idle_queue_dispatch_preserves_client_id
cold_thread_resume_dispatches_a_persisted_queued_submission
interrupt_preserves_queue_and_queue_start_can_resume_a_non_head_item
queue_start_while_active_returns_busy_and_preserves_the_queue
queue_start_without_id_starts_the_head_when_idle
a_new_turn_preserves_queued_messages_until_it_completes
```

注意两条：`thread/queue/changed` 通知是**轻量的**（只带 `threadId`，不带内容，客户端自己回查）；
`queue/start` 在 turn 活跃时返回 **busy** 且不动队列。

---

### A.6 `eeb82a15` — Dispatch queued messages written by other processes (#39034)

跨进程唤醒。分两层。

**存储层：全局单调 revision + SQLite 触发器**

`0002_queued_thread_revisions.sql`：

```sql
CREATE TABLE queued_thread_revisions (
    revision INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id TEXT NOT NULL UNIQUE
);
-- 存量回填
INSERT INTO queued_thread_revisions (thread_id)
SELECT DISTINCT thread_id FROM queued_items ORDER BY thread_id;
```

三个 `AFTER INSERT / UPDATE / DELETE ON queued_items` 触发器，每个都做同一件事：

```sql
INSERT INTO queued_thread_revisions (thread_id) VALUES (NEW.thread_id)
ON CONFLICT(thread_id) DO UPDATE
SET revision = (SELECT COALESCE(MAX(revision), 0) + 1 FROM queued_thread_revisions);
```

即：revision 是**全库单调递增**的，某个 thread 一有变动就把它的 revision 抬到全局最大值 +1。
于是「自 revision X 以来哪些 thread 变过」就是一次 `WHERE revision > X` 查询。

**两个新 API**

```rust
/// 通过一条固定连接观察队列库的提交
pub async fn change_version(&self) -> anyhow::Result<i64>
/// 只返回给定（已加载）thread 的变更
pub async fn changes_since(&self, revision: i64, thread_ids: &[ThreadId])
    -> anyhow::Result<Vec<(ThreadId, i64)>>
```

`change_version` 读 `PRAGMA data_version`。这里有个必须如此的细节：`data_version` 只反映
**其他连接**的提交，且必须在**同一条连接**上反复读才有意义，所以结构体里存了
`change_version_connection: Arc<Mutex<Option<SqliteConnection>>>`，
首次用 `self.pool.acquire().await?.detach()` 取一条连接**脱离池**长期持有，`close()` 时单独关闭。

`changes_since` 用 `QueryBuilder` 拼 `revision > ? AND thread_id IN (...)`，
**只查已加载的 thread**——没加载的 thread 不需要唤醒。

**服务层：`watch_external_messages(service: Weak<Self>)`**

```rust
let mut interval = tokio::time::interval(Duration::from_secs(/*secs*/ 10));
```

每轮循环：

1. `Weak::upgrade` 失败即退出（服务或 thread manager 已销毁）；
   manager 尚未初始化时用 1ms sleep + `interval.reset_immediately()` 快速自旋等待
2. 从 `manager.subscribe_thread_created()` 广播通道 `try_recv` 收集新加载的 thread；
   遇到 `TryRecvError::Lagged` 就退化为 `manager.list_thread_ids().await` 全量补齐
3. 合入 `resumed_threads`（`Arc<StdMutex<HashSet<ThreadId>>>`，`drain()` 取出）
4. **先查便宜的 `change_version()`**；若版本未变且没有新加载的 thread，直接 `continue`
5. 版本变了 → `changes_since(last_revision, &thread_ids)`；
   有新加载的 thread → 对它们额外做一次 `changes_since(0, &created_threads)`（从头扫）
6. `dispatches.retain(|_, d| !d.is_finished())`，然后**为每个变更 thread 起独立的
   `tokio::task::JoinHandle`** ——注释写得很直白：
   *"Independent dispatch tasks keep a blocked or failed thread from starving other queues."*

---

### A.7 `83d01537` — Add a command to queue messages for existing sessions (#39092)

- `+ codex-rs/cli/src/queue_cmd.rs`（`QueueCommand`），在 `cli/src/main.rs` 注册为
  `Subcommand::Queue`，走 `thread/queue/add`
- `+ codex-rs/tui/src/session_queue_commands.rs`（137 行）——按 UUID 或精确名解析活跃 session
- `codex-rs/tui/src/named_session_lookup.rs`、`session_archive_commands.rs` 扩展为
  跨 interactive / exec / custom 来源查找
- `+ codex-rs/cli/tests/queue.rs`（271 行）覆盖远程提交、校验、不支持的 server、本地 daemon 路由

拒绝空消息与图片附件；遇到不兼容的 app server 或配置覆盖时报错而非静默改目标。

### A.8 `14a8ac89` — Prefer the most recent session when queueing by name (#39385)

`session_archive_commands.rs` 的查找策略改了三处：重名从「报歧义」→「取最近的」；
把非交互式与 custom 来源纳入按名查找；**先查 state DB 再回落到扫 rollout**
（测试特意验证 state DB 命中时不会去 import 一个 legacy rollout）。

### A.9 `4ca1af77` — Test hook rejection for explicitly started queue items (#38361)

纯测试（`ext/queue/tests/queue_service.rs`，24 增 6 删）。补上「显式 `start` 一个被 prompt hook
拒绝的项」这条路径：该项被消耗、且**不发出模型请求**；同时把自动派发那个测试的关注点收窄为
「消耗掉被拒项后允许后续排队输入继续」。

---

## B. Turn 输入准入与路由

### B.1 `cbb7e82a` — Unify turn input submission and routing (#38275)

本期最大的架构收敛。`core/src/session/mod.rs` −218 行、`session/handlers.rs` −254 行、
`session/inject.rs` −147 行、`session/tests.rs` −544 行，换来
`+ session/turn_input.rs`（581 行）和 `+ session/turn_input_tests.rs`（433 行）。

**`CodexThread` 上的三个新入口**

```rust
pub async fn start_or_steer_turn(...)    // idle 则开新 turn，否则 steer
pub async fn start_turn_if_idle(...)     // 只在 idle 时开
pub async fn steer_turn(...)             // 只在指定 turn 活跃时 steer
async fn submit_turn_input_with_mode(...) // 三者共用的实现
```

**内部关键结构**

```rust
struct PreparedTurnInputSettings { /* ... */ }
impl PreparedTurnInputSettings {
    async fn prepare(...);
    fn required_active_final_output_json_schema(&self) -> Option<&Value>;
    fn would_enter_plan_mode(&self) -> bool;
    async fn apply_started(...);   // 只有开新 turn 才应用 start options
    async fn apply_steered(self, session: &Session, submission_id: String) -> CodexResult<()>;
}
```

`apply_started` / `apply_steered` 分开，正是「**被拒绝时不得应用设置**」这条不变量的落点——
设置的应用被推迟到已经确定接受之后。

其他新增：`clear_reserved_idle_turn`、`steer_input`、`has_nonempty_user_input`、
`merge_additional_context_input`、`pending_turn_input`。

**app-server 侧**：`turn/start` 现在会 steer 活跃的 regular turn 并返回**那个 turn 的 ID**
（测试 `turn_start_steers_active_turn_and_returns_active_turn_id`）。

**测试名给出的完整拒绝矩阵**

```
accepted_input_applies_thread_settings
start_only_rejects_active_turn_without_injecting
start_only_rejects_plan_mode_without_injecting
start_only_accepts_user_input_in_plan_mode
start_only_rejects_empty_user_input_in_plan_mode
start_only_rejects_pending_trigger_turn_without_injecting
steer_only_requires_active_turn
steer_only_enforces_expected_turn_id
rejects_non_regular_turns
turn_input_submission_applies_thread_settings_only_after_accepted_input
start_or_steer_turn_requires_matching_active_output_schema
```

`without_injecting` 这个后缀反复出现，说明「拒绝时不入队输入」是被逐条守住的。

### B.2 最终协议形态（`codex-rs/protocol/src/turn_input.rs`）

```rust
pub enum TurnInput {
    UserInput { content: Vec<UserInput>, client_id: Option<String> },
    ResponseItem(ResponseItem),
    InterAgentCommunication(InterAgentCommunication),
}

pub enum TurnInputMode {
    StartOrSteer,
    StartIfIdle,
    Steer { expected_turn_id: String },
}

pub struct TurnStartOptions {
    pub final_output_json_schema: Option<Value>,  // steer 时降级为「兼容性要求」
    pub service_tier: Option<String>,
    pub parent_turn_id: Option<String>,
    pub root_turn_id: Option<String>,
}

pub enum NotSubmittedReason {
    NotIdle,
    PendingTriggerTurn,                                  // 让位于 trigger-turn mailbox
    PlanMode,
    NoActiveTurn,
    ExpectedTurnMismatch { expected: String, actual: String },
    ActiveTurnNotSteerable { turn_kind: NonSteerableTurnKind },
}
```

`TurnInputSubmission::{Started, Steered, NotSubmitted}` 的文档注释明确划了界：
*"Started and Steered only mean Core accepted the input for turn processing. They do not wait for
user-prompt hooks, updating the in-memory model context, rollout persistence, or sampling."*
`Steered` 分支还额外说明：**不记录血缘元数据**（因为没有新 turn）。

### B.3 空输入与 idle 输入

**`989a0b05` — Accept user input when starting idle turns (#36947)**
- `try_start_turn_if_idle` 泛化为接受导出的 `TurnInput`，在首个模型请求中保留用户内容与 client ID
- Plan 模式下允许非空用户输入启动 idle turn，但保留对**自动 response item** 与空输入的拒绝
- idle 用户输入改走正常 user-turn 路径 → 清理 connector 选择、记录 prompt 遥测、注入引用的 skill 指令
- `+ core/tests/suite/pending_input.rs`（137 行）

**`52d92184` — Allow empty input to start a turn (#38084)**（2 文件，101 增）
- 立即准入路径允许 `Op::UserInput` 无 item 时开 turn：turn 用生成的环境上下文推进，
  **不发出 user-message item**
- 持久化准入路径继续拒绝空输入（没有可持久化的用户消息）
- 测试：`user_message_admission_starts_turn_for_empty_input` /
  `persisted_user_message_admission_rejects_empty_input`

**`63b268c8` — Skip empty user messages for automatic idle turns (#39174)**
只改 `session/turn_input.rs` 3 行：自动 idle `UserInput` 请求直接开始采样，
不再往输入队列塞空消息；自动 **response-item** 输入仍然入队。

---

## C. Turn 生命周期：中断 / 挂起 / 恢复

### C.1 `363427b5` — Add interrupted turn recovery (#38303)

```rust
// protocol/src/turn_input.rs
pub struct RecoverTurnRequest {
    pub turn_id: String,                              // 必须是已记录的那个 ID
    pub thread_settings: ThreadSettingsOverrides,
    pub trace: Option<W3cTraceContext>,
}
// core/src/codex_thread.rs
pub async fn recover_turn_if_idle(...) -> ...
```

文档注释点明设计意图：*"Sampling restarts under `turn_id`, which must be the ID already recorded
for that turn."*

关键在于**恢复不是「自动 idle 工作」的一种**——它单独走一条路径，因此可以在 Plan 模式下恢复
而不必注入一条空用户消息（`recover_turn_if_idle_preserves_id_and_resumes_plan_mode`）。
另有 turn 活跃时拒绝，且不应用设置、不入队输入
（`recovery_rejects_active_turn_without_injecting_or_applying_settings`）。

### C.2 `4f39251a` — Add unfinished root turn suspension (#40038)

解决的问题（commit 原文）：*"An active root turn needs to be stopped without marking it complete
or aborted before another runtime can recover the same turn ID."*

```rust
// protocol/src/turn_input.rs
pub enum SuspendTurnOutcome {
    Suspended { turn_id: String },
    NotActive,
    HasLiveDescendants,   // 已加载的后代在 root 交接后仍会继续运行
    UnsupportedTask,
}
// core/src/codex_thread.rs
pub async fn suspend_turn_and_shutdown(&self) -> CodexResult<SuspendTurnOutcome>
```

`+ core/src/session/turn_suspension.rs`（120 行）。动作序列：flush 历史 → 停止活跃 regular task
→ 关闭历史写者 → 关闭 session，**全程不记录终止性 turn 事件**。
这是它与普通 abort 的根本差别，也是之后能用原 ID 恢复的前提。
`+ core/tests/suite/abort_tasks.rs`（141 行）验证挂起保留未完成历史，且在后代守卫解除后
可用原 ID 恢复。

### C.3 `cbfd999d` — Add hooks for interrupted turns (#40511)

新增 `Interrupt` hook 事件，在活跃顶层 turn 的 abort 事件发出**之前**运行。

- `codex-rs/hooks/src/events/interrupt.rs`：`InterruptRequest` / `InterruptOutcome`
- `HOOK_EVENT_NAMES` 从 11 → **12**（`into_matcher_groups` 的返回类型也随之变成
  `[(HookEventName, Vec<MatcherGroup>); 12]`，编译期强制所有分支补齐）
- `HookEventName::Interrupt => "interrupt"`
- `preview_interrupt()` / `run_interrupt(request) -> InterruptOutcome`
- 超时：默认 **1 秒**、最大 **3 秒**（`interrupt_mcp_tool_hooks_are_supported_and_timeout_is_clamped`、
  `interrupt_normalizes_timeout_and_supports_async_execution`）
- `core/src/hook_runtime.rs` 在调用前 flush 转录，失败只 warn 不阻断：
  ```rust
  tracing::warn!("failed to flush transcript before Interrupt hook: {err}");
  ```
- hook 输入包含 session、turn、转录、cwd、model、权限模式
- 贯通面：hook 配置、managed 要求（`managed_hooks_requirements_default_interrupt_to_empty`）、
  app-server 的 `HookStartedNotification` / `HookCompletedNotification`、生成的 JSON schema、
  analytics events、TUI hook 视图快照

**行为测试**
```
interrupt_hook_runs_before_turn_aborted_and_records_payload
timed_out_interrupt_hook_fails_before_turn_aborted
async_interrupt_hook_runs_without_delaying_turn_aborted
self_aborted_turn_runs_interrupt_hook_before_turn_aborted
startup_interrupt_without_active_turn_does_not_run_interrupt_hook
select_handlers_ignores_interrupt_matchers
```

注意最后两条：没有活跃 turn 时的中断**不触发** hook；且 `Interrupt` 的 matcher 不参与
常规 handler 选择。

### C.4 中断向下游传播

**`50956582` — Interrupt active code-mode cells with their turn (#37483)**
- `+ Feature::code_mode_interrupt`（`features/src/lib.rs`，默认**关闭**，写进 `config.schema.json`）
- `core/src/tasks/mod.rs` +12 行：中断时若 feature 开启，终止所有活跃 code-mode cell
- `core/src/tools/code_mode/delegate.rs` / `mod.rs`：新增
  `struct InterruptedNestedToolObserver`，实现 `on_tool_start` / `on_tool_finish`
  把取消传播进嵌套工具调用
- **保留可复用的 code-mode session**，其存储状态供后续 turn 使用
- 测试 `code_mode_interrupt_terminates_active_cells_and_nested_tools`（209 行）验证
  活跃与后台 cell 都被移除、session 状态保留

**`6143217c` — Cancel Guardian reviews with their tool calls (#40021)**（22 文件）
把取消令牌一路传下去：`tools/approvals.rs`、`tools/orchestrator.rs`、`tools/sandboxing.rs`、
`tools/network_approval.rs`、`tools/handlers/{apply_patch,mcp}.rs`、
`tools/handlers/unified_exec/exec_command.rs`、`tools/runtimes/zsh_fork/unix_escalation.rs`、
`unified_exec/mod.rs`、`session/mcp.rs`、`guardian/review.rs`。
测试用 `enum Cancellation` 参数化四条取消路径（直接工具调用、code-mode turn、
后台 code-mode cell、MCP elicitation），另有
`interrupt_aborts_server_initiated_mcp_guardian_review`。

**`f141dc77` — Interrupt cyber model turns after one Guardian denial (#37190)**
- `+ pub const MODEL_SPECIALTY_CYBER: &str = "cyber"`（`protocol/src/openai_models.rs`），
  供 core / protocol / app-server / TUI 共用，替掉各处硬编码字面量
- `guardian/mod.rs` 熔断器：catalog specialty 为 `cyber` 的 model **首次**拒绝即中断 turn，
  其他 model 保持原阈值
- 测试 `guardian_rejection_circuit_breaker_interrupts_cyber_models_after_one_denial`（单元）
  + `cyber_model_guardian_denial_interrupts_turn_immediately`（端到端，验证被拒命令未执行）

**`6219b7c4` — Correlate image requests and explicit interrupts with turns (#36092)**
- `+ const X_CODEX_IMAGE_TURN_ID_HEADER: &str = "x-codex-image-turn-id"`，
  图片生成与编辑请求都带上活跃 turn ID（`ext/image-generation/src/{backend,tool}.rs`）
- `+ struct PendingTurnInterruptState`（`analytics/src/reducer.rs` +82 行）与
  turn 分析字段 `explicit_client_interrupt_requested_at_ms`
- 语义：记录**最早一次获得成功响应**的显式中断请求；被拒绝的请求不计入；
  `turn/interrupt` 返回错误时清理 pending 状态
- 测试：`accepted_turn_interrupt_records_requested_at_on_turn_event`、
  `accepted_turn_interrupt_retries_preserve_earliest_requested_at`（重试保留**最早**时间戳）、
  `rejected_turn_interrupt_does_not_tag_interrupted_turn_event`、
  `rejected_turn_interrupt_removes_pending_analytics_request`

---

## D. 请求侧：重试与韧性

### D.1 `5a0d0929` — Keep response streams alive through connection failures (#37485)

**新增错误分类**（`http-client/src/error.rs`、`transport.rs`）：

```rust
#[error("connection failed: {0}")]
Connection(#[source] HttpError),
```

分类顺序很关键——`is_connect()` 必须在 `is_timeout()` **之前**判断：

```rust
if err.is_connect() {
    TransportError::Connection(err.without_url())   // without_url() 剥掉 URL
} else if err.is_timeout() {
    ...
```

`err.without_url()` 就是「不暴露请求 URL」的落点
（测试 `connection_failures_are_classified_without_exposing_request_urls`）。

**重试状态从裸计数器升级为结构体**（`core/src/responses_retry.rs`）：

```rust
const INITIAL_CONNECTION_RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_CONNECTION_RETRY_DELAY: Duration = Duration::from_secs(60);

pub(crate) struct ResponsesStreamRetryState {
    retries: u64,
    connection_retry_delay: Duration,   // Default = 5s
}
```

函数签名 `retries: &mut u64` → `retry_state: &mut ResponsesStreamRetryState`。

**连接失败分支插在 `retries >= max_retries` 检查之前，并且直接 `return Ok(())`：**

```rust
if matches!(request, ResponsesStreamRequest::Sampling)
    && matches!(err.details(), CodexErrorDetails::ConnectionFailed(_))
    && !turn_context.session_source.is_internal()
    && !turn_context.provider.info().is_amazon_bedrock()
{
    let retry_delay = retry_state.connection_retry_delay;
    sess.notify_stream_error(turn_context, "Reconnecting... waiting for network", err).await;
    tokio::time::sleep(retry_delay).await;
    retry_state.connection_retry_delay =
        retry_delay.saturating_mul(2).min(MAX_CONNECTION_RETRY_DELAY);
    return Ok(());          // ← 完全不碰 retry_state.retries
}
if retry_state.retries >= max_retries { /* 原有逻辑 */ }
```

**这个 early return 就是「保留 stream 重试预算」的全部机制**——连接等待期间
`retries` 一次都不增加。四个 guard 条件也值得记住：只对 `Sampling`、只对
`ConnectionFailed`、**排除内部 session source**、**排除 Amazon Bedrock**。

### D.2 `da898490` — Make unbounded connection retries configurable (#38601)

3 文件 20 增。给 D.1 的行为套上 feature 开关：

```rust
// features/src/lib.rs
/// Keep active sampling turns alive until a failed network connection recovers.
UnboundedConnectionRetries,
FeatureSpec {
    id: Feature::UnboundedConnectionRetries,
    key: "unbounded_connection_retries",
    stage: Stage::Stable,
    default_enabled: true,
}
```

判定条件前置一个 `.enabled(...)`：

```rust
if turn_context.config.features.enabled(Feature::UnboundedConnectionRetries)
    && matches!(request, ResponsesStreamRequest::Sampling)
    && ...
```

关闭时连接失败落回原有的有界重试与 transport 回落路径。同步写进 `core/config.schema.json`。

### D.3 `1b4ea8b3` — Add structured telemetry for response retries (#38452)

**新增 `RetryOperation` 与 `record_retry!` 宏**（`codex-client/src/retry.rs`）：

```rust
pub enum RetryOperation { HttpRequest, Sampling, RemoteCompactionV2 }

#[macro_export]
macro_rules! record_retry {
    ($attempt:expr, $delay:expr, $operation:expr $(,)?) => {{
        let (layer, operation) = match $operation {
            RetryOperation::HttpRequest       => ("http",   "request"),
            RetryOperation::Sampling          => ("stream", "sampling"),
            RetryOperation::RemoteCompactionV2 => ("stream", "remote_compaction_v2"),
        };
        ::tracing::event!(
            target: "codex_otel.trace_safe",
            ::tracing::Level::TRACE,
            event.name = "codex.retry",
            retry.attempt   = $attempt,
            retry.delay_ms  = ($delay).as_millis() as u64,
            retry.layer     = layer,
            retry.operation = operation,
        );
    }};
}
```

用宏而不用函数，是为了让事件带上**调用方的源码位置**；target 走
`codex_otel.trace_safe` 因而不进普通 OTEL 日志。发出点在 `sleep` **之前**：

```rust
let retry_attempt = attempt + 1;
let delay = backoff(policy.base_delay, retry_attempt);
crate::record_retry!(retry_attempt, delay, RetryOperation::HttpRequest);
tokio::time::sleep(delay).await;
```

**连接恢复计数与 stream 重试预算分开**（`responses_retry.rs`）：

```rust
connection_retries: u64,     // 新字段，独立于 retries
retry_state.connection_retries = retry_state.connection_retries.saturating_add(1);
codex_client::record_retry!(retry_state.connection_retries, retry_delay, operation);
```

**`+ core/tests/suite/retry_after.rs`（1728 行）**——用自建的
`RetryTelemetryLayer` / `RetryTelemetryCapture`（实现 `tracing` 的 `Layer`，
通过 `RetryTelemetryVisitor` 抓字段）断言退避时序。测试名构成了完整的重试策略矩阵：

| 通道 | 情形 | 行为 |
| --- | --- | --- |
| HTTP | 有 `Retry-After` | **仍用本地退避**（`responses_http_uses_local_backoff_despite_retry_after`） |
| HTTP | overload 无 `Retry-After` | 耗尽 request 重试预算 |
| SSE | 流失败 | 本地退避；无 `Retry-After` 时耗尽 **stream** 预算 |
| SSE | rate limit 消息 | **采用服务端建议延迟** |
| SSE | overload（有/无 `Retry-After`） | **终止**，不重试 |
| WebSocket | connection limit | 本地退避重试 |
| WebSocket | rate limit / overload（含嵌套 `Retry-After`） | **终止** |
| 远程 compaction v2 | 同 SSE 一组 | 同上 |
| 任意 | 连接失败 | 计入遥测但**不消耗重试预算** |

断言用的时序常量（测试内）：
`FIRST_RETRY_MIN/MAX_DELAY = 180/220ms`、`SECOND_RETRY_MIN/MAX_DELAY = 360/440ms`
——即基础退避约 200ms 翻倍，带 ±10% 抖动。

### D.4 其余重试家族

| commit | 具体改动 |
| --- | --- |
| `4c5fc230` #38020 | exec-server 启动瞬时失败重试。测试名点出关键约束：`retryable_startup_failure_does_not_burn_environment`——重试**不消耗 environment** |
| `5663754f` #39777 | 初次 exec 连接的 registry 重试，新增三个常量：`INITIAL_REGISTRY_MAX_RETRIES = 4`、`INITIAL_REGISTRY_REQUEST_TIMEOUT = 6s`、`INITIAL_REGISTRY_OPERATION_TIMEOUT = 14s`（单请求超时 + 整体操作超时两级）。明确区分可重试状态码与 `does_not_retry_permanent_registry_errors`；`does_not_retry_malformed_successful_responses`（成功但格式错误不重试）；`noise_session_resume_leaves_offline_retries_to_recovery`（resume 路径把离线重试交给 recovery 层，不自己重试） |
| `2151d3a5` #39852 | 初始 registry 重试耗尽后**刷新 Noise bundle 并重置重试计数**再来一轮（`initial_noise_connection_refreshes_bundle_after_exhausting_initial_retries`）。净删 233 行测试脚手架，换成 `OfflineThenReadyNoiseConnectProvider` |
| `4885eb6c` #38997 | Guardian 采样瞬时失败重试，`+ const MAX_SAMPLING_RETRIES: usize = 2`、`async fn retry_after_failure(...)`。`sampler_limits_transient_recovery_attempts` 守住上限 |
| `a7b86b62` #40523 | provider auth 命令首次失败后重试；`+ fn has_refreshable_external_auth(&self)`，且「无外部 provider 时 unauthorized 恢复仍要求可刷新的 auth」 |
| `0fe877b4` #40447 | shell snapshot 捕获重试：`+ const SNAPSHOT_RETRY_BACKOFF: Duration = 1s`、`+ const MAX_SNAPSHOT_ATTEMPTS: usize = 3`。测试 `snapshot_failure_retries_are_bounded_and_single_flight`——**有界且 single-flight**（并发调用共享同一次重试，不各自重试） |

---

## E. 请求侧：并发、合并与连接池

### E.1 `ee0247f9` — Extract exec-server request dispatching (#36440)

`exec-server/src/server/processor.rs` −208 行 → `+ server/request_dispatcher.rs`（219 行）。
把 JSON-RPC 的请求 / 通知 / 响应 / 错误 / **畸形消息**处理全部搬进 `RequestDispatcher`；
连接循环只剩「收事件」+「dispatch 报告终止条件时关连接」。

附带 `fn request_span(span_name, request) -> tracing::Span` 与
`fn request_result(&Option<RpcServerOutboundMessage>) -> &'static str`；
测试 `request_span_uses_bounded_name_wire_method_and_inbound_trace_parent` 说明 span 名是
**有界的**（避免用户可控字符串炸开指标基数）。

基线行为由 `exec_server_runs_ordinary_requests_serially_by_default` 固定。

### E.2 `eeae88d8` — Add opt-in concurrent exec-server request dispatch (#36987)

**新增类型**

```rust
pub enum RequestDispatchMode {
    Inline,
    Concurrent { max_concurrent_requests: ConcurrentRequestLimit },
}

pub struct ConcurrentRequestLimit(usize);
impl ConcurrentRequestLimit {
    /// 只接受真正能开启并发、且 Tokio semaphore 放得下的值
    pub fn new(max_concurrent_requests: usize) -> Option<Self> {
        if !(2..=Semaphore::MAX_PERMITS).contains(&max_concurrent_requests) {
            return None;
        }
        ...
    }
}
```

0 和 1 都被拒（1 的语义由独立的 `Inline` 变体表达），`FromStr` 让 CLI 直接 parse：
`"1".parse() == Ok(RequestDispatchMode::Inline)`。

**双泳道**——这是「为控制类请求预留容量」的实际做法：

```rust
struct RequestLanes {
    ordinary: Arc<Semaphore>,
    control:  Arc<Semaphore>,
}
// 两条泳道各自拿到完整的 max_concurrent_requests 个 permit
ordinary: Arc::new(Semaphore::new(max_concurrent_requests.get())),
control:  Arc::new(Semaphore::new(max_concurrent_requests.get())),
```

即控制请求有**自己独立的一整份配额**，普通请求把 `ordinary` 打满也影响不到它。

**准入逻辑**（`request_dispatcher.rs`）：

```rust
let Some(RequestLanes { ordinary, control }) = &self.lanes else {
    // Keep requests ordered when concurrent dispatch is not enabled.
    return task.await;
};
// Finish the handshake before concurrent requests can observe session state.
if method == INITIALIZE_METHOD || !self.initialized {
    return task.await;
}
// Reserve capacity for health checks and cleanup while ordinary requests are blocked.
let admission = if matches!(method,
    ENVIRONMENT_INFO_METHOD
    | ENVIRONMENT_STATUS_METHOD
    | EXEC_SIGNAL_METHOD
    | EXEC_TERMINATE_METHOD
    | FS_CLOSE_METHOD
) { Arc::clone(control) } else { Arc::clone(ordinary) };

self.tasks.spawn(async move {
    let Ok(_permit) = admission.acquire_owned().await else {
        return RequestTaskResult::ConnectionClosed;
    };
    task.await
});
```

三点值得注意：`Inline` 与 handshake 阶段都是 `task.await`（**串行、保序**）；
控制泳道就是那 5 个方法的白名单；`self.tasks` 是 `JoinSet`，
`shutdown()` 用 `abort_all()` + 排空 `join_next()` 取消未完成请求。
断连时另有 `fn complete_queued_client_responses(...)` 排空排队的 client 响应
（测试 `disconnect_completes_queued_network_policy_response`）。

CLI：`--concurrent-requests <COUNT>`（`cli/src/main.rs`）。
测试 `exec_server_rejects_pipelined_requests_before_initialized`、
`exec_server_keeps_control_requests_live_during_long_reads_and_queued_requests`。

代码里留了一条 TODO 值得留意：
`// TODO(anp) bound queued request bytes without blocking later responses or cleanup.`
——排队请求的**字节数**目前还没有上限。

### E.3 `fd34ad72` — Trace exec-server requests from receipt through completion (#39098)

- span 从「消息进入连接队列」时开始（`exec-server/src/rpc.rs` +105 行、`connection.rs` +64 行），
  贯穿分发与响应处理；测试 `inbound_request_span_stays_open_until_event_consumption`
- `+ struct ClientRequestOutcome`，带 `fn complete(&mut self, result: &'static str)` 和
  `Drop` 实现——**用 Drop 保证即使提前返回或 panic 也记录结果**（含错误与断连）
- `+ const REQUEST_QUEUE_DURATION_METRIC: &str = "exec_server_request_queue_duration_seconds"`，
  按**有界 route 名**打标签，排除同步 route 建立时间
  （测试 `request_queue_waits_for_dispatcher_admission_before_recording_telemetry`
  说明计时起点是 dispatcher 准入，不含前面的同步准备）

### E.4 `6fc6b9d6` — Prevent unread events from blocking in-process requests (#38381)

2 文件、98 增 **345 删**。问题：等待有界的消费者事件队列会卡住 in-process app-server worker，
使排在通知后面的请求响应送不出去。

改动：面向调用方的 in-process 事件队列改为**无界**（command 与 embedded-runtime 队列仍有界）；
**删掉整套 best-effort 丢弃 + lag marker 机制**（这就是那 345 行删除的来源），改为按序保留所有事件。
并在 `in_process.rs` 文档里明确写下新契约：调用方可以在**不并发排空通知**的情况下 await 请求。
回归测试 `unread_lossless_notifications_do_not_block_in_process_requests`
（capacity-1 客户端灌满未读通知 → 后续请求仍能完成 → 通知随后仍可按序读出）。

### E.5 请求合并（in-flight coalescing）

**`483559cc` — Coalesce concurrent remote metadata requests (#36184)**
- `exec-server/src/remote_file_system.rs`：`+ async fn get_metadata_uncached(...)`，
  同路径的**非沙箱** metadata 请求在 RPC in-flight 期间共享同一个结果
- 完成与失败后都移除条目（后续调用方取新鲜数据）；文件系统变更后清空 in-flight 条目，
  **包括失败的变更**
- 测试：`concurrent_remote_metadata_requests_share_only_in_flight_results`、
  `concurrent_remote_metadata_errors_are_shared_but_retried`（错误也共享，但之后允许重试）、
  `remote_metadata_starts_fresh_after_intervening_filesystem_mutation`、
  `remote_metadata_requests_do_not_cross_path_or_sandbox_boundaries`

**`b6c3b515` — Coalesce concurrent Git status scans (#37151)**

用 `futures` 的 `Shared` + **弱引用**做共享，是本期最干净的一处合并实现：

```rust
struct GitStatusKey { /* git 可执行文件路径 + canonical repo root */ }

fn git_status_runs() -> &'static Mutex<HashMap<GitStatusKey, WeakShared<GitStatusFuture>>> {
    static RUNS: OnceLock<Mutex<HashMap<GitStatusKey, WeakShared<GitStatusFuture>>>> = ...;
}
async fn share_git_status_run<F, Fut>(key: GitStatusKey, run: F) -> Option<bool>;
pub async fn get_has_changes_in_repo(cwd: &Path, repo_root: &Path) -> Option<bool>;
```

存 `WeakShared` 而不是 `Shared`：所有消费者都 drop 之后弱引用自然失效，
下一个调用方拿不到就重新扫描——**不需要显式的失效或清理逻辑**。
`get_has_changes_in_repo` 多收一个 `repo_root` 参数，使兄弟目录与符号链接别名归一到同一 key。

测试把边界都钉住了：
```
concurrent_status_requests_share_one_repository_scan
status_requests_do_not_share_different_repositories
status_requests_from_sibling_directories_use_the_known_worktree_root
status_keys_coalesce_symlink_aliases_of_the_same_worktree
completed_status_requests_start_fresh_scans_and_prune_expired_entries
completed_status_requests_are_not_reused_while_a_consumer_retains_them
canceling_one_consumer_preserves_the_shared_status_scan
canceling_the_last_consumer_allows_a_fresh_status_scan
```

**`a998c7a1` — Deduplicate remote plugin bundle syncs with shared semaphores (#39240)**
- `+ static REMOTE_INSTALLED_PLUGIN_BUNDLE_SYNC_GATES: OnceLock<...>`——按 cache root 索引的
  共享 semaphore，同一 cache root 同时只允许一个后台 bundle sync
- permit **持有到 spawn 出去的 sync task 结束**（不是函数返回就释放）
- `remote/remote_installed_plugin_sync.rs` −111 行：原先的去重逻辑被 semaphore 取代
- 成功改动本地缓存后刷新 installed-plugin 缓存
- 测试 `background_remote_installed_bundle_sync_stays_deduped`（两个共享 Codex home 的
  plugin manager 各自发起 sync，只应产生一次请求）

### E.6 并发化启动路径

| commit | 改动 |
| --- | --- |
| `84ccb293` #35777 | `codex-mcp/src/connection_manager/tool_catalog.rs`：`list_all_tools` 与 binding capture 并发解析各 server 的工具 catalog。**共享启动等待之后**复查此前暴露过缓存工具的 server，使新就绪的 client 贡献其当前 catalog 与可调用 client。测试用 `create_gated_async_managed_client` 门控，验证「多个 server 的 catalog 都已开始、才释放任一 server」 |
| `bbeee9a4` #35675 | MCP 发现与 endpoint plugin 推荐重叠执行（`mcp_discovery_overlaps_endpoint_plugin_recommendations`）；并且 `interrupting_concurrent_step_preparation_prevents_sampling`——并发准备期间中断必须阻止采样 |
| `bb1af235` #35779 | 1 文件 8 增 8 删：session 启动时并发加载 thread 标题 |

### E.7 `86b1123f` — Enable parallel tool calls for all model prompts (#38499)

26 文件、**3 增 40 删**。`session/turn.rs`、`compact_remote_request.rs`、
`compact_remote_v2_attempt.rs` 一律设置 `parallel_tool_calls`，不再查 model 元数据；
从 `ModelInfo`、内置 model catalog 与全部 fixture 中删除 `supports_parallel_tool_calls`。
Responses Lite 在请求构造阶段禁用并行工具调用的既有行为保留不变。

### E.8 Guardian 采样连接池

**`66919805` — Pool Guardian sampling WebSocket connections (#38406)**

```rust
const INITIAL_WEBSOCKET_CONNECTIONS: usize = 2;   // 后由 #40403 改为 8
const MAX_WEBSOCKET_CONNECTIONS: usize = 8;       // 后由 #38596 改为 16
const MAX_WEBSOCKET_AGE: Duration = Duration::from_secs(55 * 60);

struct PooledConnection { /* ... */ }
struct ConnectionLease { /* ... */ }
impl ConnectionLease { fn reuse(self); }          // 健康连接归还 idle 池

impl LunaSampler {
    async fn open_connection(&self) -> Result<PooledConnection, LunaSamplerError>;
    async fn lease_connection(&self) -> Result<ConnectionLease, LunaSamplerError>;
}
```

租借模型：每条连接一次只服务一个 sample；`ConnectionLease::reuse` 归还；
超过 **55 分钟**或已关闭的连接被替换（55 分钟大概是为了抢在服务端 1 小时空闲断连之前）。
第二条预热连接打不开时 sampler 仍可用（`sampler_remains_available_when_second_prewarm_fails`）。

**`742edd6c` — Prioritize new Guardian classifications under load (#38596)**

池上限 `8 → 16`，并引入抢占：

```rust
struct ActiveRequest {
    supersede: oneshot::Sender<()>,
    scored: Arc<AtomicBool>,
}
active_requests: Mutex<VecDeque<ActiveRequest>>,
```

准入时：

```rust
active_requests.retain(|request| !request.supersede.is_closed());   // 清理已消失的
if active_requests.len() == MAX_WEBSOCKET_CONNECTIONS {
    let oldest_scored = active_requests
        .position(|request| request.scored.load(Ordering::Relaxed));   // 最老的「已出分」请求
    if let Some(oldest) = active_requests.remove(oldest_scored) {
        let _ = oldest.supersede.send(());
    }
}
```

即池满时**优先顶掉「最老且已经产出过 score」的请求**，而不是牺牲一个尚未完成的
classification——因为已出分的那个至少已经有可用结果了。
`+ LunaSamplerError::Superseded`，extension 侧把被顶掉的当 no-op。

采样循环用 `select!` 同时等 `superseded`：

```rust
_ = &mut superseded => return Err(LunaSamplerError::Superseded),
// 另一处：已出分且有输出时仍然返回结果，而不是丢弃
_ = &mut superseded => {
    return if scored.load(Ordering::Relaxed) && !output.is_empty() { ... }
```

重试上限绑定到预热连接数：`if retries < INITIAL_WEBSOCKET_CONNECTIONS`
——即「在两条初始预热连接上各试一次」。
消费者被 drop 时停止响应 WebSocket 工作（`codex-api/src/endpoint/responses_websocket.rs`），
包括等连接锁或排空已完成 sample 期间。

**`77b30a21` — Prewarm more Guardian sampling WebSockets (#40403)**
初始池 `2 → 8`（当前代码 `ext/guardian-v2/src/async_scorer/sampler.rs`：
`INITIAL_WEBSOCKET_CONNECTIONS = 8`、`MAX_WEBSOCKET_CONNECTIONS = 16`）。
其余测试改为**从初始池大小推导期望值**，只有池增长与恢复测试仍固定在两连接场景。

**`2a452d7d` — Keep the latest Guardian risk score during concurrent sampling (#38580)**
新增通用的条件插入原语：

```rust
pub fn insert_if<T>(&self, value: T, should_insert: impl FnOnce(Option<&T>) -> bool) -> bool
```

测试 `conditional_insert_keeps_the_newest_concurrent_value` 用 `CALLER_COUNT = 16` 并发验证
「最新值胜出」。

---

## F. 超时与容量上限

### F.1 `8e3b5d3e` — Time out stalled code-mode host requests (#36830)

```rust
const DEFAULT_HOST_WAIT_TRANSPORT_TIMEOUT: Duration = Duration::from_secs(60);
async fn with_transport_deadline<T>(...)
```

`code-mode/src/remote_session/connection.rs`：`wait` 的**运行时超时之上再加 60 秒 transport 余量**
（运行时超时是模型请求的，transport 超时是防传输层卡死的，两者叠加而非替代），
`terminate` 用同一 transport 截止时间。超时后返回**模型可见**的超时错误并使连接失效，
下次 code-mode 执行时重连。
测试：`queued_remote_wait_times_out_and_invalidates_the_connection`、
`queued_remote_termination_times_out_and_invalidates_the_connection`、
`code_mode_wait_timeout_reconnects_on_next_exec`。

### F.2 `d0c8f422` — Configure the default code-mode exec yield timeout (#37352)

`+ const DEFAULT_CODE_MODE_EXEC_YIELD_TIME_MS: u64 = 30_000;`（11 文件），
并让 code-mode 配置变更反映到 exec 工具描述里（`code_mode_config_updates_exec_description`）。

### F.3 `9d00bb01` — Add per-session code-mode execution limits (#37114)

```rust
pub const SESSION_RESOURCE_LIMITS_CAPABILITY: &str = "session-cell-execution-resource-limits";
pub struct CodeModeSessionCellExecutionLimits { /* 领域类型 */ }
pub struct WireSessionCellExecutionLimits { /* 线格式，双向 TryFrom */ }

fn create_session_with_limits<'a>(...)          // trait 方法，三处实现
pub fn with_delegate_and_limits(...)
fn resolve_yield_timeout(&self, yield_time_ms: u64) -> Duration
```

`resolve_yield_timeout` 把 execute / wait 的 yield 时间**钳制**到 session 的
`max_yield_time_ms`，且**不终止运行中的 cell**
（`execute_and_wait_clamp_yield_grace_without_stopping_the_cell`）。
测试 `resolve_yield_timeout_applies_grace_before_session_limits` 点明顺序：
**先加 grace，再套 session 上限**。

能力协商：非默认上限才写进 `session/open`
（`open_session_serializes_optional_cell_execution_limits`、
`open_session_includes_nondefault_cell_execution_limits`），
无上限 session 对不支持该能力的 host / provider 保持兼容
（`session_resource_limits_are_negotiated_when_optional_or_required`）。
另有 `session_cell_execution_limits_reject_heap_sizes_that_exceed_usize` 与
`session_execution_limits_are_isolated_on_a_shared_process_host`（共享进程 host 上互不影响）、
`zero_yield_limit_is_immediate_and_scoped_to_its_session`。

### F.4 `6595071e` — Remove the gRPC code-mode open session limit (#38630)

`code-mode-host/src/grpc/session.rs` **删 5 行**：允许注册超过 `MAX_IN_FLIGHT_REQUESTS`
个 open session。in-flight 请求、控制请求、活跃 cell 三个上限保持不变——
即「open session 数」本来就不该复用「in-flight 请求数」这个上限。

### F.5 `4d7e3e90` — Clamp short wait_agent timeouts to the configured minimum (#37357)

`core/src/tools/handlers/multi_agents_v2/wait.rs`：低于 `min_wait_timeout_ms` 的请求
从**拒绝**改为**钳制**，并在 wait 结果消息中说明这次调整（`fn from_outcome` 承担这个组装）；
工具输出 schema 同步更新。测试 `multi_agent_v2_wait_agent_clamps_timeout_below_configured_min`。

### F.6 MCP 启动与握手的时间边界

**`d9e1c9cd` — Avoid blocking turns on optional MCP startup (#35742)**

```rust
const OPTIONAL_MCP_STARTUP_GRACE: Duration = Duration::from_secs(1);
pub async fn current_binding_with_required_servers(...)
async fn required_mcp_servers_for_input(...)
fn turn_user_input(input: &[TurnInput]) -> Vec<UserInput>
```

可选 MCP server 有**共享的 1 秒**启动宽限（不是每个 server 各 1 秒），
之后仍 pending 的从捕获的工具 catalog 中省略。
但若 turn 通过 plugin、skill 依赖或 `mcp://` mention **明确需要**某 server 则继续等待
——`required_mcp_servers_for_input` 就是从 turn 输入里算出这个必需集合的，
并且**采样步骤之间收到的输入**也走同一判定。
pending server 被省略时，直接资源请求路由到活跃连接集，全 server 资源发现保持非阻塞。
测试：`capture_binding_skips_pending_optional_servers_after_one_shared_startup_grace`、
`explicitly_requested_mcp_waits_for_startup`（用 `enum ExplicitMcpRequest` 参数化三种明确请求）、
`apps_enabled_turn_skips_pending_optional_mcp_without_cached_tools`。

**`17df7545` — Handle late MCP startup results after lag timeout (#36895)**
只有 server **明确进入 cancelled 状态**才报告「启动被中断」（此前把「仍在启动」或「尚未上报」
也当成取消，产生误导性警告并掩盖最终结果）；lag 超时**之后**收到的完整终止性更新集合
可被提升并上报，含失败与取消。

**`e244a9d9` — Bound remote MCP handshake HTTP requests (#37168)**
`+ struct InitializeDeadlineGuard`，带 `Drop` 实现——用 RAII 保证 handshake 截止时间
在任何退出路径上都被清理。测试
`streamable_http_handshake_timeout_unblocks_remote_executor`。

**`74b8f8db` #37248**（远程 MCP 发现超时清理覆盖）、
**`c550cb3e` #35836**（清理已取消的 MCP elicitation 请求）。

### F.7 `7cde2323` — Throttle models cache TTL renewals (#35772)

`models-manager/src/cache.rs` 改 5 行：**仅当已过去超过配置 TTL 的一半**时才续期缓存时间戳。
匹配的 model ETag 仍然避免重新拉取 `/models`——这里省掉的是「每个响应都重写一次缓存文件」的写放大。
测试：`matching_models_etag_does_not_rewrite_recent_cache`、
`matching_models_etag_renews_cache_after_half_its_lifetime`。

### F.8 `88ec932e` — Handle fractional rate limits in thread history projection (#36083)

`rollout/src/local/thread_history_materialization.rs` 改 4 行：rollout 行先经
`serde_json::Value` 反序列化再转 `RolloutLine`，从而在历史材料化过程中保留浮点
rate-limit 百分比。此前浮点值会让整条合法 rollout 记录被拒，导致**后续的最终答案也投影不出来**。
测试覆盖 fractional / integral / 极小 / 极大浮点值，且同时覆盖 catch-up 材料化与后续 history append。

### F.9 `ed42068c` — Add a turn-scoped service tier override (#40616)

21 文件、86 增。`turn/start` 新增 `serviceTierForTurn`：

- 落到 `TurnStartOptions::service_tier`（见 [B.2](#b2-最终协议形态codex-rsprotocolsrcturn_inputrs)），
  因此**只在开新 turn 时生效**
- `"default"` → 标准速度；缺省或 `null` → 继承 thread 档位
- 与 `serviceTier` 同时给出时，`serviceTier` 对后续 turn 仍然权威（前者不改 thread 保存值）
- **steer 活跃 turn 时忽略**该覆盖
- 贯通 `session/turn_context.rs`、`codex_delegate.rs`、`guardian/review_session.rs`、
  `exec/src/lib.rs`、`tui/src/app_server_session.rs`，以及 JSON schema 与 TS 绑定

---

## G. 请求血缘：parent / root turn

### G.1 `1def0a89` — Track parent turns for nested Codex requests (#35835)

34 文件、635 增。把发起方 turn ID 沿嵌套调用链传播：

- `agent/control.rs`、`agent/control/{legacy,spawn}.rs` — agent spawn 与后续 task
- `codex_delegate.rs` — delegate 的 Codex session
- `guardian/review_session.rs` — review
- `+ CodexThread::submit_with_id(&self, mut sub: Submission)` — 带 ID 提交
- Responses client 与 turn 元数据新增 `parent_turn_id`，但**不进入外部 MCP 元数据**

`+ struct PendingMailboxCommunication`：排队的 agent 消息只在其触发父项**无歧义**时
保留 parent-turn 出处。测试 `input_queue_requires_one_unambiguous_trigger_parent` 与
常量 `QUEUED_MESSAGE = "queue-only context from an earlier parent turn"` 说明了反例——
纯粹来自队列、没有明确触发者的消息不认领 parent。

测试辅助 `with_parent_turn(...)` / `assert_parent_turn(body, expected)` 覆盖
spawn、resume、nested、review、delegate、WebSocket 六种请求元数据。

### G.2 `1f4ea798` — Track root turns across delegated Codex requests (#38232)

38 文件、470 增。问题（commit 原文）：*"`parent_turn_id` identifies the immediate caller of a
nested request, but not the top-level turn that initiated a multi-level chain of work."*

- turn 状态、submission、Responses API 元数据新增 `root_turn_id`
- 沿 spawn 的 agent、delegate 工作、review session、**触发 turn 的 inter-agent 消息**传播
- 两种情况**省略** root：后台工作没有用户 turn；组合输入使 root 有歧义
- `+ assert_root_turn(body, expected)` / `assert_turn_id(body, key, expected)`

### G.3 `49880081` — Add root turn IDs to turn and tool analytics (#40486)

```rust
pub trait TurnAnalyticsMetadata: Send + Sync {
    fn root_turn_id(&self) -> Option<String>;
}
```

关键设计：**在构建每个事件时从活跃 turn 元数据读取** root，而不是在事件排队时快照——
这样 steering 使 root 变得有歧义后，后续事件会如实报告 `null` 而不是沿用陈旧关联。
测试名把这点讲得很清楚：`turn_and_tool_events_read_current_trusted_root`，
以及「live root 失效后，排队中的与后续的事件都报告 `null`」。
元数据同时传播进 control-tool 与 code-mode 完成 fact，使**关联的**与**后台的**
tool 事件都保留正确 root。

### G.4 `2126f936` — Route peer agent completion activity to the initiating turn (#40449)

`session/mod.rs` +66 −20、`tasks/mod.rs` +12、`turn_metadata.rs` +10。
inter-agent 通信触发 turn 时**记录发起 agent 的路径**；完成的 subagent activity 发到
**那个 agent 的 turn**，而不是一律用完成 agent 的父 thread。面向父级的完成消息行为不变。
回归测试 `multi_agent_v2_peer_followup_completion_notifies_initiating_turn`（290 行）
构造了「兄弟 A 请求兄弟 B 做后续工作」的场景。

### G.5 `b705b6b0` — Report completed sub-agent activity on parent turns (#40437)

问题：Multi-Agent V2 的子任务可能**在派生它的父 turn 结束之后**才完成。

- `SubAgentActivityKind` 新增 `completed`，在派生的父 turn 上发出对应的 started / completed item 事件
- 在 legacy 与分页历史中都持久化为规范 turn item，并经 app-server 历史与 schema 暴露
- TUI 渲染为终态，但**不计为单独的 tool call，也不算 tool-runtime 事件**
  （`completed_sub_agent_activity_is_not_a_tool_runtime_event`、
  `completed_sub_agent_activity_stops_running_liveness`）
- `completed_sub_agent_activity_updates_completed_parent_turn` —— 允许**迟到更新已完成的父 turn**
- 终止性子错误**不**发出 completed activity

---

## H. 会话生命周期与后台调度

### H.1 `9873cba8` — Consolidate thread spawning behind a request object (#36862)

单文件 `thread_manager.rs`：**130 增 265 删**。

```rust
struct ThreadSpawnRequest { /* thread 选项、认证、agent control、fork 元数据、
                               继承状态、shell 覆盖 */ }
impl ThreadManager {
    async fn spawn_thread(&self, request: ThreadSpawnRequest) -> CodexResult<NewThread>;
}
```

新建 / resume / fork 三条路径合并为一条；默认 session source 与环境选择集中在
「请求被消费时」处理，而不是三处各自决定。

### H.2 `35eab505` — Pass sessions directly to session tasks (#36354)

```rust
// 之前：fn abort<'a>(&'a self, ctx: SessionTaskContext, ...) -> BoxFuture<'a, ()>
   fn abort<'a>(&'a self, session: Arc<Session>, ctx: Arc<TurnContext>) -> BoxFuture<'a, ()>;
```

`SessionTaskContext` 被 `Arc<Session>` 取代（`tasks/{mod,compact,regular,review,user_shell}.rs`
共 36 增 106 删）；regular turn 期间从 `TurnContext` 读 extension data，
不再在运行中的 task 里存一份重复引用。

### H.3 `722784e9` — Distinguish turn-start thread persistence (#37926)

```rust
// thread-store/src/store.rs
pub enum PersistContext {
    /// Standard persistence makes the thread and all queued items durable and readable.
    Standard,
    /// A turn is about to begin sampling after its input has been recorded.
    TurnStart,
}
pub async fn persist(&self, context: PersistContext) -> ThreadStoreResult<()>;
fn persist_thread(...);   // trait 方法，多处实现同步改签名
```

`TurnStart` 请求**可以后台入队**——前提是后续的 flush 与 shutdown 会**围栏（fence）**它
并上报任何失败；其余持久化保持同步。该上下文只用于 regular turn 的**首个输入**，
准入确认、steer 输入等仍走标准耐久性。
另外：turn-start 持久化之前先 flush pending 元数据，且**该元数据更新失败时仍要尝试 shutdown**。
测试 `default_turn_start_persists_developer_and_user_input_before_model_request` 固定住
「默认分页历史 thread 上，developer 指令与用户输入在模型请求完成前已持久化」。

### H.4 `dc60dadc` — Enforce single-writer ownership for all thread histories (#36389)

16 文件、241 增 **367 删**（删的多是各测试里手写的绕过逻辑）。
此前跨进程写者所有权守卫只用于分页历史，legacy 历史没有。

- `+ async fn acquire_writer_locks(...)`、`+ pub async fn restart(...)`
- 创建或 resume **任一模式**的 thread 都获取并持有写锁
- 归档与删除同样做所有权检查
- 初始化失败或活跃 thread 关闭时释放，允许另一个进程接管
- 测试 `live_writers_reject_cross_process_create_and_resume`、
  `thread_resume_rejects_legacy_writer_owned_by_another_process`，
  并抽出 `assert_thread_resume_rejects_writer_owned_by_another_process(...)` 对两种模式复用

### H.5 `16fbfe55` — Notify running turn watchers only on count changes (#38170)

单文件 `app-server/src/thread_status.rs`，30 增 3 删。两处改动：

1. **在持有 thread state 锁时**发布 running-turn 计数，使 watch 更新与状态变更保持有序
2. 用 `watch::Sender::send_if_modified` 替代无条件 `send`，计数未变时不唤醒订阅者

测试 `running_turn_watch_notifies_only_when_count_changes` 验证 turn 启动与关闭会通知，
而 turn 进行中的**权限请求不会**（它改变 thread 状态但不改变运行中 turn 的数量）。

### H.6 `d21794d6` — Reload Multi-Agent V2 children through their parent (#40477)

15 文件、1074 增。问题：V2 子 thread 在运行时**归父 thread 所有**，
直接冷 resume 会用调用方给的设置重建它，而不是父的当前权威配置。

```rust
pub async fn ensure_multi_agent_v2_child_loaded(...)
fn validate_loaded_v2_child(...)
const COLD_RESUME_ERROR: &str = "cannot resume an unloaded multi-agent v2 sub-agent through \
    its parent; resume the parent first, or use thread/read to inspect it";
```

- 子 thread 的重新加载**路由经其已加载的直接父**；父不可用时**拒绝**直接冷 resume
- 保留子自己记录的 model、provider、reasoning effort、role
- **继承**父的执行策略与 MCP extensions；缓存环境要对着父校验；
  本地权限 profile 取**交集**；陈旧的 remote 或 workspace-root 配置直接拒绝
- 附接到重新加载的子时保留分页冷 resume 的 token 用量归属
- 测试用 `enum V2ReloadRoute` / `enum ResidencyReload` 参数化，覆盖 owner 校验、
  嵌套父重载、权限与环境变更、role 指令恢复、分页用量重放、app-server 子 resume 行为，
  以及 `ensure_v2_child_loaded_preserves_evicted_parent_authority`（父被驱逐后仍保权威）

### H.7 `a1d4aea2` — Shut down resumed descendants when archiving thread trees (#40179)

`app-server/src/request_processors/thread_processor.rs` 改 6 行 + 178 行测试。
协作可以在**不解归档 rollout** 的情况下 resume 一个已归档后代；再次归档父级时，
原逻辑只准备「**新**标记为归档」的 rollout，于是跳过了那个后代的 shutdown。
改为在更新归档状态前，准备 spawn 子树中**每一个已加载 thread**，包括 rollout 已归档的后代。
测试 `thread_archive_shuts_down_resumed_archived_descendant` 验证归档父级会卸载整个子树。

### H.8 `4bb7ee34` — Add rollout migration tooling and background migration (#37348)

21 文件、1569 增。两块。

**CLI `codex migrate-rollouts`**（`+ cli/src/migrate_rollouts.rs`，369 行）
```rust
const TTY_PROGRESS_INTERVAL: Duration = Duration::from_millis(250);
const NON_TTY_PROGRESS_INTERVAL: usize = 1_000;    // 非 TTY 按条数而非时间刷新
const MAX_EXCEPTION_DETAILS: usize = 20;
enum ProgressOutput { /* ... */ }
struct MigrationProgress { begin/update/finish/elapsed/line }
struct MigrationCounts { observe(status) / skipped() }
```
默认 dry-run，`--apply` 才执行；支持 thread 过滤、**I/O 限流**（`fn new(max_mib_per_second: Option<u64>)`）、
进度输出、JSON 或 verbose 报告。

**后台启动迁移**
```rust
const LEGACY_TO_PAGINATED_MIGRATION_ID: &str = "legacy_to_paginated_v1";
const EMPTY_SKIP_REASON: &str = "empty";
pub struct RolloutMigrationCursor / RolloutMigrationState / RolloutMigrationSkippedRollout
get_rollout_migration_state / advance_rollout_migration_state
list_rollout_migration_skipped_rollouts / record_rollout_migration_skip / remove_rollout_migration_skip
pub async fn migrate_rollouts_on_startup(&self) -> ThreadStoreResult<()>
```
`+ Feature::background_paginated_rollout_migration`（默认**关闭**），在启动时、
**rollout 压缩开始之前**迁移 legacy 本地 session。
持久化「迁移 cursor + 被跳过文件的指纹」，使后续启动避免全量重扫，
但仍**重试变更过的文件**并恢复未完成的迁移；与活跃写者协调；为手动与启动运行发指标。

### H.9 `465eafac` — Harden startup rollout migration against concurrent updates (#40499)

问题：另一个 Codex 进程可能在启动迁移检查某个 rollout 时对它写入、归档或压缩，
使已发现的路径变陈旧，或让进行中的 rollout 看起来「空」或「忙」。

- 等 rollout maintenance 结束后再启动后台迁移
- **在写者锁下重读**看起来为空的 rollout（区分「真空」与「正在被写」）
- busy 的 rollout 留到后续启动重试
- 发现之后路径变了（被归档 / 压缩）时重新定位
- 终止性失败不阻塞启动 cursor 前进
- 测试覆盖：maintenance 争用、写者持有的空 rollout、归档与压缩移动后的 busy 重试、
  永久失败跳过、pending 恢复、发现后路径移动

### H.10 其他

**`ca83f790` — Add running-task exit choices to local daemon sessions (#38447)**（9 文件 593 增）
本地 daemon session 里 Ctrl-C 弹出「后台退出」菜单。测试名给出完整决策表：
```
daemon_ctrl_c_shows_background_exit_menu_and_escape_dismisses_it
cancel_task_interrupts_without_exiting
run_in_background_detaches_without_interrupting_main_or_side_threads
exit_interrupts_before_requesting_shutdown
daemon_ctrl_c_closes_running_side_thread_and_returns_to_parent
daemon_ctrl_c_hides_background_exit_for_running_background_side_thread
daemon_ctrl_c_hides_background_exit_with_queued_follow_up      ← 有排队后续时不显示
daemon_ctrl_c_during_mcp_startup_does_not_show_background_exit_menu
daemon_ctrl_c_during_paste_burst_does_not_show_exit_menu       ← 粘贴突发期间不误弹
daemon_ctrl_c_with_draft_preserves_composer_cancellation
non_daemon_ctrl_c_keeps_interrupt_behavior
```

**`d1093932` — Track running unified exec processes at turn completion (#37828)**
`tasks/mod.rs` +6 行、`otel/src/metrics/names.rs` +2 行：新增
`codex.turn.unified_exec.running_processes` 计数器，按 turn 结束时**残留的后台终端进程数**递增。

---

## I. TUI 侧调度

### I.1 `e1895710` — Fix TUI input queue handling during MCP startup (#35957)

问题：pending 的 MCP server 启动可能比一个 agent turn 更久，而它与 turn 共用「running」指示器；
把它当作活跃用户 turn 会导致排队的后续消息与斜杠命令在 turn 完成后**永远推进不了**。

改动集中在 `tui/src/chatwidget/input_flow.rs`（+20）、`chatwidget.rs`（+8）、
`app/event_dispatch.rs`（+3）：仅剩 MCP 启动为活跃时允许队列排空；
review / 前台 shell 命令 / compaction 待处理或运行中时仍阻塞；session 选择流程关闭后恢复排空。

七个测试逐条固定边界：
```
pending_mcp_startup_does_not_block_queued_follow_up          ← 允许
pending_mcp_startup_dispatches_queued_slash_commands         ← 允许
pending_mcp_startup_does_not_reject_queued_compaction        ← 允许入队
pending_mcp_startup_does_not_drain_follow_up_before_review_starts   ← 阻塞
pending_mcp_startup_does_not_unblock_external_review                ← 阻塞
pending_mcp_startup_does_not_unblock_foreground_shell               ← 阻塞
pending_mcp_startup_does_not_unblock_foreground_compaction          ← 阻塞
```

### I.2 `3434c254` — Preserve queued TUI input semantics (#39604)

10 文件、519 增。核心问题：**粘贴占位符**与**延迟解析的斜杠命令**会掩盖输入的真实含义——
一段以 `!` 开头的粘贴文本被当成 shell 命令执行，或 `/plan` 丢掉 plan 语义。

- 把「粘贴展开后以 `!` 开头」的输入标记为**字面模型输入**，并在历史、队列编辑、重试、
  启动队列**全部路径**上保持该标记
- `const PLAN_PREFIX: &str = "/plan "`；session 或 model 状态不可用时**延迟解析** `/plan`，
  之后以 plan 模式提交并**禁用 shell 转义**
- **只有在 session 配置完成后才排空队列**；初始 prompt 提交失败时后续排队 prompt 保持 pending
- 应用重放的 thread session 前**抑制队列自动发送**，避免把上一个 thread 的输入提交出去

测试矩阵覆盖 direct / recalled / edited / interrupted / rejected / startup-queued / plan-mode
七种粘贴流，外加占位符碰撞（`rejected_hidden_shell_paste_preserves_colliding_draft_paste`）
与 `rejected_initial_image_does_not_submit_later_queued_prompt`。

### I.3 `2bc43d51` → `1aa3a68e` — 排队消息编辑绑定的一次回退

- `2bc43d51` (#38907)：composer 为空且处于 Vim normal 模式时，让配置的 history-up 绑定
  取回最近的排队后续消息编辑；取回时**从队列移除**，使提交编辑后的版本是替换而非新增；
  composer 有文本或弹窗激活时保持正常历史导航；尊重重映射的 Vim 绑定
- `1aa3a68e` (#39064)：**完整回退**上述行为（4 文件、2 增 108 删，与前者恰好相反），
  只保留专用绑定 `chat.edit_queued_message`

> 两周内的一次「加了又撤」。原因大概是把编辑排队消息重载到通用历史导航键上，
> 与 Vim 用户对 history-up 的既有预期冲突。

### I.4 `d7510aa4` — Preserve pending input after terminal turn errors (#40613)

`core/src/tasks/regular.rs` **只加 5 行**，配 217 行测试。

问题：终止性 compaction 错误之后，pending 的用户输入或 agent mail 会让 regular task
**立刻重启**，于是反复重试那个已经失败的 turn，而不是让它结束并保住 pending 输入。

改动：turn 记录终止错误时**停止 regular-task 的续跑循环**；
turn 完成时允许保留 pending 输入，待问题解决后由显式请求重试。
测试用 `enum CompactionFailurePoint`（turn 前 / turn 中）× `enum PendingInputAfterFailure`
（steered 输入 / 排队的 agent mail / 会触发 turn 的 mail）参数化。

### I.5 `f6519a35` — Preserve TUI event ordering during active-thread draining (#39991)

两个问题：单次前台排空全部活跃 thread 事件会**超出帧预算**；
缓冲的 thread 事件可能**抢在**重放与启动 app 事件之前，导致视图先切换、历史后应用。

- 活跃 thread 排空**限制在一个目标帧间隔内**，剩余通知留到后续帧
- **app 事件优先于活跃 thread 事件**，保证重放状态先于缓冲闭包或其他 thread 通知被应用
- 启动输入**只因 pending 请求**阻塞，而不因「在帧截止点让出的普通排队通知」阻塞
- 选中的 side thread 关闭交给前台事件循环处理

测试 `active_thread_drain_yields_after_frame_deadline_without_dropping_events`
——让出但**不丢事件**是关键约束。

### I.6 `9c099e94` — Bound TUI thread replay buffers by delta size (#39081)

此前重放缓冲只限**事件条数**，而流式 agent-message delta 仍可能在 thread 非活跃期间
累积无界文本。

```rust
const MAX_COALESCED_AGENT_MESSAGE_DELTA_BYTES: usize = 4 * 1024;    // 4 KiB
const MAX_BUFFERED_AGENT_MESSAGE_DELTA_BYTES: usize = 256 * 1024;   // 256 KiB
fn evict_overflowing_events(&mut self);
```

- 同 thread / turn / item 的**相邻** delta 合并成最多 4 KiB 的块
  （`thread_event_store_coalesces_only_adjacent_matching_agent_message_deltas`——
  只合并相邻且三元组匹配的）
- 缓冲 delta 总量上限 256 KiB；**单个**超过该限的 delta 直接丢弃；
  任一上限被突破时按最旧优先淘汰
- 淘汰移除了对应请求时，同步清理 pending 输入与审批状态，包括清除 side-thread 状态指示

### I.7 `796325f1` — Rate-limit TUI frames from their actual emission time (#39057)

单文件 `tui/src/tui/frame_requester.rs`，34 增 1 删。
帧调度器此前把「请求的截止时刻」记为发出时刻；一个迟到的帧因此留下**过期时间戳**，
使下一帧可以立刻发出，形成重绘突发。改为在发送 draw 通知时记录**当前时刻**，
让 120 FPS 上限（`MIN_FRAME_INTERVAL`）从实际发出时间起算。
回归测试 `test_late_draw_still_limits_the_next_frame` 用 paused time 提交一个逾期 draw，
断言下一帧仍需等满 `MIN_FRAME_INTERVAL`。

### I.8 `0896bf6f` — Skip inactive TUI threads without pending user interaction (#35525)

`tui/src/app/thread_routing.rs` +3 行：只从**事件存储报告有 pending 用户输入或审批**的
非活跃 thread 收集缓冲请求。避免离开 side conversation 后，把无关的动态工具请求
也当成待处理交互浮上来。

### I.9 `d06c7ac0` — Clean up side conversations in the background (#35887)

`tui/src/app/side.rs` +77 行。切走 side conversation 时**立即**从本地状态移除，
然后在后台 task 里做 interrupt 与 unsubscribe（此前要同步等这两个请求返回）。
原 turn 与清理竞争时，用**活跃 turn ID** 重试中断；忽略迟到通知并拒绝已废弃 side
conversation 的 server 请求。
测试 `background_side_cleanup_removes_local_state_and_ignores_late_events`。

---

## 附录：一眼看全的常量与阈值

| 常量 | 值 | 位置 | 来源 commit |
| --- | --- | --- | --- |
| `MAX_QUEUE_ITEMS` | 100 | `state/src/lib.rs` | `b87981a5` |
| 队列外部变更轮询间隔 | 10 s | `ext/queue/src/service.rs` | `eeb82a15` |
| `INITIAL_CONNECTION_RETRY_DELAY` | 5 s | `core/src/responses_retry.rs` | `5a0d0929` |
| `MAX_CONNECTION_RETRY_DELAY` | 60 s | 同上 | `5a0d0929` |
| `INITIAL_REGISTRY_MAX_RETRIES` | 4 | exec-server | `5663754f` |
| `INITIAL_REGISTRY_REQUEST_TIMEOUT` | 6 s | 同上 | `5663754f` |
| `INITIAL_REGISTRY_OPERATION_TIMEOUT` | 14 s | 同上 | `5663754f` |
| `MAX_SAMPLING_RETRIES` | 2 | guardian-v2 | `4885eb6c` |
| `SNAPSHOT_RETRY_BACKOFF` / `MAX_SNAPSHOT_ATTEMPTS` | 1 s / 3 | shell snapshot | `0fe877b4` |
| `INITIAL_WEBSOCKET_CONNECTIONS` | 2 → **8** | `guardian-v2/src/async_scorer/sampler.rs` | `66919805` → `77b30a21` |
| `MAX_WEBSOCKET_CONNECTIONS` | 8 → **16** | 同上 | `66919805` → `742edd6c` |
| `MAX_WEBSOCKET_AGE` | 55 min | 同上 | `66919805` |
| `DEFAULT_HOST_WAIT_TRANSPORT_TIMEOUT` | 60 s | code-mode | `8e3b5d3e` |
| `DEFAULT_CODE_MODE_EXEC_YIELD_TIME_MS` | 30 000 | code-mode | `d0c8f422` |
| `OPTIONAL_MCP_STARTUP_GRACE` | 1 s（共享） | core MCP | `d9e1c9cd` |
| `Interrupt` hook 超时 | 默认 1 s / 最大 3 s | hooks | `cbfd999d` |
| `MAX_COALESCED_AGENT_MESSAGE_DELTA_BYTES` | 4 KiB | tui | `9c099e94` |
| `MAX_BUFFERED_AGENT_MESSAGE_DELTA_BYTES` | 256 KiB | tui | `9c099e94` |
| TUI 帧率上限 | 120 FPS | `tui/src/tui/frame_requester.rs` | `796325f1`（既有上限，修的是计时） |
| `ConcurrentRequestLimit` 有效区间 | `2..=Semaphore::MAX_PERMITS` | exec-server | `eeae88d8` |
| models 缓存续期阈值 | TTL 的 1/2 | models-manager | `7cde2323` |

## 附录：本期新增的 feature 开关

| Feature key | 默认 | 作用 | commit |
| --- | --- | --- | --- |
| `unbounded_connection_retries` | **开**（Stable） | 连接失败时无界重试保活采样 turn | `da898490` |
| `code_mode_interrupt` | 关 | 中断 turn 时一并终止 code-mode cell | `50956582` |
| `background_paginated_rollout_migration` | 关 | 启动时后台迁移 legacy rollout | `4bb7ee34` |
