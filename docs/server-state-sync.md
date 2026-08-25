# Codex 与服务端的 session / thread / turn 状态同步

> 本文回答一个具体问题：**Codex 客户端和服务端之间，关于 session / thread / turn 的信息与状态
> 是怎么同步的？** 并在此基础上**从客户端代码反推后端的行为**。
>
> 所有结论都标注了依据。为了避免把推断当成事实，全文用三档标记：
>
> - **【实】** 代码里直接读到的事实（附文件与行号/符号）
> - **【推·高】** 高置信推断：客户端这样写，只有后端具备某行为时才说得通
> - **【推·低】** 合理猜测，代码只提供了间接线索
>
> 代码基线：`main` @ `e16d098c`（2026-08-25）。

---

## 0. 一句话结论

**本地会话的 thread / turn 状态不上传服务端。** 服务端看到的是每次推理请求上附带的一组
**身份标签 + 环境标签**（headers 与 `client_metadata` 双通道），它用这些标签做路由、计费、
限流和分析聚合；会话历史本身只作为 `input` 传给推理，且显式 `store: false`。

有四类例外，是真正的「状态同步」：

| 状态 | 权威方 | 同步方向与机制 |
| --- | --- | --- |
| 用量 / 计费 | **服务端** | 客户端按 `thread_id` / `turn_id` 反查（`thread_usage/query`、`turn-costs`） |
| 限流配额 | **服务端** | 随每个响应的 header 推送 |
| 模型目录 | **服务端** | ETag 随每个响应推送，变了才拉 `/models` |
| 托管配置 | **服务端** | 15 分钟拉一次 config bundle |

另外还有**一个完全不同的世界**：Codex Cloud 任务（`wham/tasks`）里，thread/turn 的权威方是
服务端，客户端只是查看与应用方——见 [§8](#8-第二个世界codex-cloud-任务)。

---

## 1. 标识符体系：哪些上服务端，哪些不上

先把命名理清，否则后面全是歧义。

| 标识符 | 含义 | 生成方 | 是否发给服务端 |
| --- | --- | --- | --- |
| `session_id` | **整棵 agent 树共享的身份**（root thread + 所有子 agent / review / delegate） | 客户端 | ✅ header `session-id` + metadata |
| `thread_id` | 树中**单个** thread 的逻辑身份 | 客户端 | ✅ header `thread-id` + metadata |
| `rollout_id` | 一个 thread 的**物理历史文件** | 客户端 | ❌ **从不发送** |
| `turn_id` | thread 内的一个 turn | 客户端 | ✅ metadata（`Memory` 请求除外） |
| `window_id` | `"{thread_id}:{window_number}"`，压缩代次 | 客户端 | ✅ header `x-codex-window-id` |
| `context_window_id` | 每个压缩窗口一个 UUIDv7 | 客户端 | ✅ metadata |
| `parent_turn_id` | 嵌套请求的**直接**调用者 | 客户端 | ✅ metadata（**不进外部 MCP 元数据**） |
| `root_turn_id` | 多级链条的**顶层**发起 turn | 客户端 | ✅ metadata |
| `response_id` | 一次 Responses 调用 | **服务端** | ⬅️ 由服务端返回 |
| `installation_id` | 安装实例 | 客户端 | ✅ header `x-codex-installation-id` |

两个容易搞混的点，代码里有明确注释：

**`session_id` ≠ `thread_id`**（`core/src/session/session.rs:644`）：

```rust
/// Returns the identity shared by the root thread and all descendant threads.
pub(crate) fn session_id(&self) -> SessionId
```

所以一个 Guardian review 子 thread 有自己的 `thread_id`，但和父 thread 共享 `session_id`。

**`rollout_id` 是纯本地概念**。`thread/revert` 会保留 `thread_id` 而新建一个不可变 rollout
（`4ef836f8` #38127），因此一个 thread 可以对应多个 rollout 文件。这个 ID 不在
`responses_metadata.rs` 的任何 key 里——**【实】** 服务端不知道本地历史文件的存在。

**`window_id` 的构造**（`core/src/session/mod.rs:3839`）：

```rust
pub(crate) async fn current_window(&self) -> (String, Uuid) {
    let window_number = state.auto_compact_window_number();
    let context_window_id = state.auto_compact_window_ids().window_id;
    (format!("{thread_id}:{window_number}"), context_window_id)
}
```

配合 `AutoCompactWindowIds { first_window_id, previous_window_id, window_id }`
（`core/src/state/auto_compact_window.rs`）——**【推·高】** 后端能据此把「同一个 thread 经历过
多次自动压缩」重建成一条窗口链，用于分析上下文压缩的效果。客户端把链上的前驱 ID 一并带上，
否则只发当前窗口 ID 就够了。

---

## 2. 客户端 → 服务端：每次请求携带什么

身份信息走**两条冗余通道**。

### 2.1 通道 A：HTTP headers

来自 `core/src/client.rs` 与 `codex-api/src/requests/headers.rs`：

| Header | 内容 |
| --- | --- |
| `session-id` / `thread-id` | 会话与 thread 身份 |
| `x-codex-installation-id` | 安装实例 |
| `x-codex-window-id` | 压缩代次 |
| `x-codex-parent-thread-id` | 父 thread |
| `x-openai-subagent` | 子 agent 类型（`review` / `compact` / `memory_consolidation` / …） |
| `x-codex-turn-metadata` | 上面那一大坨 metadata 的 JSON（**精简版**，见下） |
| `x-codex-turn-state` | 服务端给的粘性路由令牌，见 [§3](#3-x-codex-turn-state粘性路由契约) |
| `x-codex-routing-hint` | `model={model};tier={tier}` |
| `x-codex-beta-features` | 本会话启用的 beta feature key |
| `x-openai-memgen-request` | 记忆整理请求标记 |
| `x-oai-attestation` | 证明 |
| `traceparent` / `tracestate` | W3C 分布式追踪上下文 |

### 2.2 通道 B：请求体的 `client_metadata`

`ResponsesApiRequest.client_metadata: Option<HashMap<String, String>>`，键见
`core/src/responses_metadata.rs`：`session_id`、`thread_id`、`turn_id`、`agent_name`、
`window_id`、`context_window_id`、`request_kind`、`compaction`、`parent_turn_id`、
`root_turn_id`、`forked_from_thread_id`、`parent_thread_id`、`subagent_kind`、
`thread_source`、`sandbox`、`sandbox_mode`、`auto_review_enabled`、
`node_repl_auto_review_required`、`node_repl_disabled`、`workspaces`、
`tool_namespaces_info`、`turn_started_at_unix_ms`。

### 2.3 为什么是两条通道

代码里有直接答案（`responses_metadata.rs:321`）：

```rust
pub(crate) fn compatibility_headers(&self) -> ApiHeaderMap {
    // Direct x-codex-turn-metadata is compatibility output. Keep the unbounded tool inventory
    // in client_metadata only so HTTP and WebSocket compatibility headers remain bounded.
    if self.has_turn_metadata()
        && let Ok(turn_metadata_json) = to_ascii_json_string(&CodexTurnMetadataPayload {
            tool_namespaces_info: None,          // ← header 版本剥掉工具清单
            ..self.turn_metadata_payload()
        })
```

**【实】** header 版本刻意剥掉 `tool_namespaces_info`（体积无上限的工具清单），只有 body 里是全量。
header 被称为 "compatibility output"。

**【推·高】** 后端有**两层**在读这些信息：
- **边缘/路由层**只能看 header（还没解 body，或者不该解），所以身份必须冗余成 header，且必须有大小上限；
- **推理/分析层**读 body 的 `client_metadata`，可以承受大 payload。

`x-codex-turn-metadata` 叫「compatibility」**【推·低】** 说明它是较早的接口形态，
`client_metadata` 是后来的主通道，但边缘层仍依赖 header，所以不能删。

### 2.4 不同请求类型携带的身份不同

```rust
pub(crate) enum CodexResponsesRequestKind { Turn, Prewarm, Compaction(..), Memory }

fn has_turn_identity(self) -> bool {
    !matches!(self, CodexResponsesRequestKind::Memory)
}
```

**【实】** `Memory`（记忆整理）请求**刻意不带** `session_id` / `thread_id` / `agent_name` / `turn_id`。
**【推·高】** 记忆整理在后端是跨会话的数据处理，刻意与具体会话解耦——这是有意的隐私/隔离边界，
不是遗漏（`has_turn_identity` 是专门写的一个函数，且 `RESERVED_METADATA_KEYS` 禁止 app-server
客户端伪造这些键）。

### 2.5 客户端不能覆盖的键

```rust
// App-server clients can specify additional metadata in the `responsesapi_client_metadata` param
// when submitting a turn, but they must not override fields owned by core.
const RESERVED_METADATA_KEYS: &[&str] = &[ /* 上面全部身份键 */ ];
```

**【实】** 上层客户端（VS Code 扩展等）可以加自己的 metadata，但核心身份键被保留。
**【推·高】** 后端信任这些字段做计费与配额归属，因此必须防止上层伪造。

---

## 3. `x-codex-turn-state`：粘性路由契约

这是本文最值得单独讲的一条机制。`core/src/client.rs:277` 的文档注释把契约写得很完整：

```rust
/// Turn state for sticky routing.
///
/// This is an `OnceLock` that stores the turn state value received from the server
/// on turn start via the `x-codex-turn-state` response header. Once set, this value
/// should be sent back to the server in the `x-codex-turn-state` request header for
/// all subsequent requests within the same turn to maintain sticky routing.
///
/// This is a contract between the client and server: we receive it at turn start,
/// keep sending it unchanged between turn requests (e.g., for retries, incremental
/// appends, or continuation requests), and must not send it between different turns.
turn_state: Arc<OnceLock<String>>,
```

**【实】** 三个要点：

1. **来源**：服务端在 turn 的首个响应上以 header 下发。SSE 路径从 HTTP 响应头取
   （`codex-api/src/sse/responses.rs:62`）；WebSocket 路径还能从 `response.metadata`
   事件内嵌的 headers 里取（`fn header_turn_state_value_from_json`）；
   `responses/compact` 端点同样会捕获它（`endpoint/compact.rs:58`）。
2. **`OnceLock`**：turn 内只设置一次，之后不再更新。
3. **turn 边界严格**：`ModelClient::new_session()` 每个 turn 造一个新的 `OnceLock`，
   注释明确说跨 turn 复用会「violates the client/server contract and can cause routing bugs」。

**【推·高】** 后端对一个 turn 内的多次请求有**亲和性需求**。最可能的原因是 KV / 前缀缓存：
一个 turn 内的连续请求共享极长的公共前缀，命中同一台持有该缓存的实例能省掉重算。令牌不透明
（客户端只当字符串搬运）**【推·高】** 说明它编码的是后端拓扑信息（分片、实例、缓存位置），
不打算让客户端理解。

**【推·高】** 「不得跨 turn 发送」意味着后端会**信任**这个令牌去路由。跨 turn 复用会把新 turn
路由到一个持有过期缓存的实例上——这解释了为什么注释说会「cause routing bugs」而不只是「性能下降」。

---

## 4. `store: false` + `previous_response_id`：服务端到底存不存历史

这两件事看起来矛盾，值得掰开。

### 4.1 `store` 恒为 false

`core/src/client.rs:952`：

```rust
let request = ResponsesApiRequest {
    ...
    store: false,
    ...
};
```

**【实】** 无条件 `false`。最近的 `46c32685`（#38060）还把最后一个例外（Azure 的
provider-specific 检查）删掉了，commit 说明写着 "Set `store` to `false` for every Responses
request, including requests sent through Azure providers."

**【推·高】** Codex 不依赖 Responses API 的服务端持久化。会话的**唯一权威副本在本地**。

### 4.2 但 WebSocket 上会用 `previous_response_id`

`core/src/client.rs:1245` 的 `get_incremental_items`：

```rust
/// Checks whether the current request is an incremental extension of the previous request.
/// We only reuse an incremental input delta when non-input request fields are unchanged and
/// `input` is a strict extension of the previous known input. Server-returned output items
/// are treated as part of the baseline so we do not resend them.
```

判定逻辑：

```rust
// 基线 = 上次请求的 input ++ 上次响应新增的 output items
let previous_items_len = previous_request.input.len()
    .checked_add(response_items.len())?;
let (request_items_to_compare, incremental_items) =
    request.input.split_at_checked(previous_items_len)?;
// 逐项比对基线部分必须完全一致（忽略内部 metadata）
// 剩下的 incremental_items 就是要发的增量
```

然后带上 `previous_response_id`（`prepare_websocket_request`）。

**【实】** `previous_response_id` **只在 WebSocket 路径出现**——
`From<&ResponsesApiRequest> for ResponseCreateWsRequest` 里硬编码 `previous_response_id: None`，
唯一的生产者是 `prepare_websocket_request`。HTTP 路径永远发全量 input。

**【推·高】** 后端在**一条活跃的 WebSocket 连接内**按 `response_id` 保有该 turn 的上下文，
生命周期与连接绑定，而不是 `store: true` 那种可跨请求检索的持久化。所以：
- **服务端不持久化会话**（`store: false`），
- 但**在连接内缓存 response 链**，允许客户端只发增量。

这两者不矛盾：一个是持久存储语义，一个是连接内的临时状态。

**【实】** 另一个细节：`responses_request_properties_match` 用**穷尽析构**比较除 `input` /
`client_metadata` 外的所有字段，并且注释解释了为什么不用 `PartialEq`：

```rust
// Keep the destructuring exhaustive so new request fields require an explicit reuse decision.
```

**【推·高】** 任何非 input 字段变化（模型、tools、reasoning、service_tier、prompt_cache_key…）
都会让后端的链失效，所以客户端必须退回全量。用穷尽析构是为了让**新增字段时编译器强制作者
做出决定**——说明这条契约踩过坑。

### 4.3 连接跨 turn 复用，令牌不跨 turn

`new_session()`（`client.rs:507`）：

```rust
pub fn new_session(&self) -> ModelClientSession {
    ModelClientSession {
        client: self.clone(),
        websocket_session: self.take_cached_websocket_session(),   // ← 连接搬过来
        turn_state: Arc::new(OnceLock::new()),                     // ← 令牌重新开始
    }
}
```

**【实】** WebSocket 连接（连同 `last_request` / `last_response` 增量基线）跨 turn 复用；
`turn_state` 每 turn 重置。**【推·高】** 因此 turn N+1 的首个请求**可以**是 turn N 末尾请求的
增量延伸——连接内的 response 链不以 turn 为边界，但路由亲和性以 turn 为边界。这是两个独立的
服务端概念。

### 4.4 item ID 的处理

```rust
fn prepare_response_items_for_request(&self, input: &mut [ResponseItem]) {
    for item in input {
        if item.id().is_some_and(|id| !id.is_prefixed()) {
            item.set_id(/*new_id*/ None);      // 无前缀 ID 一律抹掉
        }
        ...
```

`ResponseItemId` 有 `from_server(String)` 与 `new(prefix)` 两个构造器，注释说
"New IDs require an explicit prefix; deserialization remains permissive so legacy rollouts can
still be read."

**【推·高】** 后端只接受自己认得的 ID 形态（带前缀，如 `resp_` / `msg_` / `rs_`）；
历史遗留的无前缀 ID 发过去会被拒或误解，所以客户端主动清空让服务端重新分配。

---

## 5. `prompt_cache_key`：前缀缓存的分桶策略

`core/src/client.rs:490`：

```rust
fn prompt_cache_key(&self, responses_metadata: &CodexResponsesMetadata) -> String {
    if let Some(prompt_cache_key) = &self.prompt_cache_key_override {
        return prompt_cache_key.clone();
    }
    if let SessionSource::Internal(source) = &self.state.session_source
        && let Some(parent_thread_id) = responses_metadata.parent_thread_id
    {
        return format!("{source}:{parent_thread_id}");
    }
    responses_metadata.session_id.clone()
}
```

加上 Guardian 的覆盖（`core/src/guardian/review_session.rs:298`）：

```rust
pub(crate) fn prompt_cache_key_override_for_review_session(...) -> Option<String> {
    // 仅 Guardian reviewer 子 agent
    Some(format!("guardian:{parent_thread_id}"))
}
```

于是分桶规则是：

| 场景 | cache key |
| --- | --- |
| 普通 thread（含其全部子 thread） | `session_id` |
| 内部子 agent（compact / memory / …）且有父 thread | `{source}:{parent_thread_id}` |
| Guardian reviewer | `guardian:{parent_thread_id}` |

**【实】** 注意默认用的是 `session_id` 而不是 `thread_id`——**整棵 agent 树共用一个桶**。

**【推·高】** 后端用 `prompt_cache_key` 做前缀缓存的分区键。客户端的分桶策略反映了它对
「哪些请求前缀相似」的判断：同一棵树的 agent 共享 system prompt 与工具定义，值得同桶；
而 Guardian review 与 compact 有各自固定的 prompt 形态，与主对话差异大，单独分桶避免互相冲刷。
**【推·低】** 分桶键也很可能同时是缓存**隔离**边界（不同用户/会话的 key 不同，防止跨会话命中）。

---

## 6. 服务端 → 客户端：一个 turn 内推送的全部信号

`codex-api/src/common.rs:76` 的 `ResponseEvent` 是完整清单。挑出与状态同步相关的：

```rust
/// Emitted when the server includes `OpenAI-Model` on the stream response.
/// This can differ from the requested model when backend safety routing applies.
ServerModel(String),

/// Emitted when the server recommends additional account verification.
ModelVerifications(Vec<ModelVerification>),

/// Emitted when the server includes moderation metadata for first-party turn presentation.
TurnModerationMetadata(TurnModerationMetadataEvent),

/// Emitted when `X-Reasoning-Included: true` is present on the response,
/// meaning the server already accounted for past reasoning tokens and the
/// client should not re-estimate them.
ServerReasoningIncluded(bool),

Completed { response_id: String, token_usage: Option<TokenUsage>, end_turn: Option<bool> },

SafetyBuffering(SafetyBuffering),
RateLimits(RateLimitSnapshot),
ModelsEtag(String),
```

逐条反推：

**`ServerModel`** —— **【实】** 注释直说 "can differ from the requested model when backend
safety routing applies"。**【推·高】** 后端会**静默改写模型**，客户端必须以响应为准而不是以
请求为准。这也解释了为什么 turn 的分析事件要单独记录 model。

**`ServerReasoningIncluded`** —— **【实】** `X-Reasoning-Included: true` 表示
"the server already accounted for past reasoning tokens and the client should not re-estimate them"。
**【推·高】** 这是一次明确的**记账责任移交**：推理 token 的计量在客户端和服务端都能做，
双方通过这个 header 协商由谁负责，避免重复计算。**【推·低】** 它按响应而非按会话下发，
说明后端这个能力可能是按模型/按部署逐步铺开的。

**`SafetyBuffering { use_cases, reasons, faster_model }`**，配合 header
`x-codex-safety-buffering-enabled` / `x-codex-safety-buffering-faster-model`
（`codex-api/src/safety_buffering.rs`）——**【推·高】** 后端会因安全审查而延迟输出，
并主动**建议一个更快的替代模型**（字段线格式名叫 `retry_model`）供客户端重试。

**`Completed { token_usage }`** 与压缩窗口基线的关系（`core/src/state/auto_compact_window.rs:105`）：

```rust
/// Records the request-input side of the first server usage sample.
pub(super) fn ensure_server_observed_prefill_from_usage(&mut self, usage: &TokenUsage) {
    if matches!(self.prefill_input_tokens, Some(AutoCompactWindowPrefill::ServerObserved(_))) {
        return;                                    // 已有服务端观测值就不动
    }
    self.prefill_input_tokens = Some(AutoCompactWindowPrefill::ServerObserved(
        usage.input_tokens.max(0),
    ));
}

pub(super) fn set_estimated_prefill(&mut self, tokens: i64) {
    if matches!(self.prefill_input_tokens, Some(AutoCompactWindowPrefill::ServerObserved(_))) {
        return;                                    // 服务端值优先，估算不覆盖
    }
    ...
}
```

**【实】** `ServerObserved` 一旦写入就是粘性的，且 `Estimated` 永远不能覆盖它。
字段注释：*"server-observed usage replaces estimated resume/recompute baselines when available."*

**【推·高】** 客户端的 token 估算只是**服务端权威值到达之前的占位**。这直接影响调度：
自动压缩的触发阈值算在这个基线上，所以后端返回的 `input_tokens` 会实际改变客户端何时压缩。

**`ModelsEtag`** —— **【实】** 服务端把当前模型目录的 ETag **搭在每个 Responses 流上**下发，
客户端只在 ETag 变化时才去拉 `/models`（`models-manager/src/manager.rs:201`
`refresh_if_new_etag`）。配合 `7cde2323`（#35772）——ETag 匹配时也只在超过 TTL 一半后才
重写本地缓存时间戳。

**【推·高】** 这是一条零额外开销的**缓存失效通道**：后端不需要推送机制，客户端也不需要轮询，
目录变更通过既有的推理流量捎带传播。**【推·低】** 说明后端的模型目录变更频率足够低，
搭车传播即可满足新鲜度要求。

**`RateLimits`** —— 见下节。

---

## 7. 服务端权威的四类状态

### 7.1 限流配额：header 推送 + 动态发现

`codex-api/src/rate_limits.rs`。header 命名是**按 limit id 动态拼**的：

```rust
let prefix = format!("x-{normalized_limit}");   // 默认 limit_id = "codex"
// x-codex-primary-used-percent / -primary-window-minutes / -primary-reset-at
// x-codex-secondary-used-percent / -secondary-window-minutes / -secondary-reset-at
// x-codex-limit-name
```

而且客户端会**扫描响应里所有 header 名**来发现自己不认识的 limit 族：

```rust
for name in headers.keys() {
    if let Some(limit_id) = header_name_to_limit_id(&header_name)
        && limit_id != "codex" { limit_ids.insert(limit_id); }
}
```

测试里出现了 `codex_secondary`、`codex_bengalfox` 这种 limit id。

**【推·高】** 后端可以**在不更新客户端的前提下引入新的计量维度**——客户端不持有固定列表，
按命名约定自动发现并展示。`bengalfox` 这种代号 **【推·低】** 像是某个实验性配额的内部代号。

还有 credits 快照（`has_credits` / `unlimited` / `balance`）与
`x-codex-rate-limit-reached-type`。另有独立端点可读/兑换配额重置额度：
`get_rate_limit_status`、`list_rate_limit_reset_credits`、
`consume_rate_limit_reset_credit(redeem_request_id, credit_id)`
（`backend-client/src/client/rate_limit_resets.rs`）——**【实】** 兑换请求带幂等键
`redeem_request_id`，**【推·高】** 说明这是一次有副作用的扣减操作，后端按该键去重。

### 7.2 每 thread 用量：客户端反查，不自己记账

`backend-client/src/client/thread_usage.rs`，端点 `POST /api/codex/usage/thread_usage/query`：

```rust
/// Reads authoritative estimated totals without maintaining a second usage ledger.
pub async fn get_thread_usage(&self, thread_id: &str) -> Result<ThreadUsage, RequestError>
```

请求体 `{ thread_ids: [<id>] }`，响应：

```rust
pub struct ThreadUsage {
    pub thread_id: String,
    pub estimated_usage_credits_micros: i64,
    pub estimated_usage_usd_micros: Option<i64>,
    pub groups: Vec<ThreadUsageBreakdownGroup>,   // 按 model / reasoning_effort / speed 分组
}
```

`ThreadUsageBreakdownGroup` 里有 `net_new_input_tokens`、`cached_input_tokens`、
`input_tokens`、`output_tokens`、`total_tokens`。

**【实】** 文档注释明说客户端**不维护第二份账本**，服务端是权威。

**【推·高】** 这是**最有力的一条后端行为证据**：后端把所有 Responses 请求按
`client_metadata.thread_id` 聚合成了一个可查询的 per-thread 账本，并且按
model × reasoning_effort × speed 三维拆分。也就是说 §2 里那些身份标签不是只写不读的日志字段，
后端有真正的索引在用。`cached_input_tokens` 单独一列 **【推·高】** 也印证了 §5 里
`prompt_cache_key` 确实在后端生效，且缓存命中会影响计费。

### 7.3 每 turn 成本：异步定价 + 客户端轮询

`backend-client/src/client/turn_usage.rs`，端点 `POST /v1/analytics/codex/turn-costs`
（注意它会把 host 换成 `api.chatgpt.com`）：

```rust
pub enum ApiKeyTurnCostStatus { Pending, Priced }

pub struct ApiKeyTurnCost {
    pub turn_id: String,
    pub status: ApiKeyTurnCostStatus,
    pub total_usd: Option<String>,
    pub event_count: Option<u64>,
    pub responses: Option<Vec<ApiKeyResponseCost>>,   // { response_id, total_usd }
    pub model: Option<String>,
    pub speed: Option<String>,
    pub reasoning_effort: Option<String>,
}
```

客户端侧的轮询策略（`app-server/src/turn_cost_worker.rs`）：

```rust
const POLL_INTERVAL: Duration = Duration::from_secs(150);
const MAX_STALLED_POLL_ATTEMPTS: u8 = 5;
const MAX_QUERY_TURNS: usize = 100;
const MAX_TRACKED_TURNS: usize = 4_096;
```

**【实】** `Pending` / `Priced` 两态 + 客户端每 150 秒轮询、最多 5 次后放弃
（"dropping turn cost event after repeated unsuccessful polls"）。

**【推·高】** 后端的定价是**异步管道**，不是请求路径上的同步计算：
- turn 结束时价格还没算出来（否则不需要 `Pending`）；
- 延迟量级在**分钟级**（150s × 最多 5 次 ≈ 12 分钟的容忍窗口）；
- 后端按 `turn_id` 把多次 Responses 调用（每个有自己的 `response_id`）归并成一个 turn 的成本，
  `event_count` **【推·低】** 大概是参与定价的计量事件条数，可用于判断是否收全。

**【推·高】** 这条路径只在 API-key 认证下使用（类型名都是 `ApiKey*`），
ChatGPT 订阅认证走的是 §7.1 的 credits/配额模型。两套计费体系并存。

### 7.4 托管配置：定期拉取

`cloud-config/src/service.rs`：

```rust
const CLOUD_CONFIG_BUNDLE_TIMEOUT: Duration = Duration::from_secs(15);
const CLOUD_CONFIG_BUNDLE_MAX_ATTEMPTS: usize = 5;
const CLOUD_CONFIG_BUNDLE_CACHE_REFRESH_INTERVAL: Duration = Duration::from_secs(15 * 60);
```

端点 `GET /api/codex/config/bundle`（或 `/wham/config/bundle`）。
`070a26a1`（#37908）之后，后台刷新会更新**内存**中的 bundle，使**后续新建的 session**
用上新配置，刷新失败则保留上一份成功的。

**【推·高】** 后端持有 per-account / per-org 的托管策略（managed config + requirements），
15 分钟的刷新间隔说明策略变更的生效延迟是**分钟级而非实时**——后端没有向客户端推送配置的通道。

---

## 8. 第二个世界：Codex Cloud 任务

以上讨论的都是「本地驱动的会话」。`cloud-tasks-client` 描述的是完全相反的模型。

端点：`wham/tasks`（create / list）、`wham/tasks/{id}`（details / diff / messages / text）。

```rust
pub struct TaskSummary {
    pub id: TaskId,
    pub status: TaskStatus,              // Pending | Ready | Applied | Error
    pub environment_id: Option<String>,
    pub summary: DiffSummary,
    pub is_review: bool,
    pub attempt_total: Option<usize>,    // best-of-N 的尝试数
}

pub struct TurnAttempt {
    pub turn_id: String,
    pub attempt_placement: Option<i64>,
    pub created_at: Option<DateTime<Utc>>,
    pub status: AttemptStatus,           // Pending | InProgress | Completed | Failed | Cancelled
    pub diff: Option<String>,
    pub messages: Vec<String>,
}
```

**【实】** 这里 thread/turn 的权威方**是服务端**：客户端拿到的是 `turn_id`、状态、diff、消息，
自己不生成也不持久化这些。`ApplyOutcome { applied, status, skipped_paths, conflict_paths }`
是客户端把服务端产出的 diff 应用到本地工作区的结果。

**【推·高】** 后端为云任务实现了完整的 turn 编排，包括
**best-of-N 多次尝试**（`attempt_total` + `attempt_placement`）——这是本地会话完全没有的概念，
客户端没有任何其他途径能知道 attempt 的编号和总数。**【推·低】** `attempt_placement` 是排名
或次序，用于在 UI 里排列候选结果。

**所以「Codex 如何与服务端同步 thread/turn 状态」有两个截然不同的答案，取决于哪个世界。**

---

## 9. 无状态转换端点

有三个端点看起来像「服务端持有会话」，其实是纯函数式的转换：

| 端点 | 输入 | 输出 | 是否留存 |
| --- | --- | --- | --- |
| `responses/compact` | `CompactionInput { model, input: &[ResponseItem], instructions, tools, … }` | `{ output: Vec<ResponseItem> }` | ❌ |
| `memories/trace_summarize` | `MemorySummarizeInput { model, traces, reasoning }` | `Vec<MemorySummarizeOutput>` | ❌ |
| `alpha/search` | 查询 | 结果 | ❌ |

**【实】** `responses/compact` 的请求体带全量 `input`，响应只有 `output`
（`codex-api/src/endpoint/compact.rs:86`：`struct CompactHistoryResponse { output: Vec<ResponseItem> }`）。
客户端发全量、收压缩结果、自己存回本地。

**【推·高】** 后端在压缩上不持有会话状态——它是一次「给我一段历史，还我一段更短的历史」的调用。
唯一的例外是它**也会捕获 `x-codex-turn-state`**，说明压缩请求参与同一个 turn 的路由亲和性
（合理：压缩请求的前缀和主对话高度重合）。

有一个真正带服务端状态的：`/backend-api/codex/alpha/notes/v2/thread_hint`
（`ext/history-notes/src/backend.rs`），请求体注入：

```rust
arguments_object.insert("context".to_string(), json!({
    "session_id": session_id,
    "current_agent_name": current_agent_name,
}));
```

返回一段 `text`，作为 `PromptSlot::ContextWindow` 的 fragment 注入提示词
（上限 `MAX_THREAD_HINT_BYTES`）。**【推·高】** 后端持有**跨会话的用户历史记忆**，
并能针对当前 session 生成一段提示。这是唯一一处后端主动向提示词注入内容的通道。

---

## 10. 本地权威的部分

为完整起见，明确列出**不**同步给服务端的：

| 状态 | 存储 |
| --- | --- |
| 会话历史（rollout） | `$CODEX_HOME/sessions/`（归档在 `archived_sessions/`），JSONL |
| thread 元数据、标题、section、归档状态 | 本地 SQLite（state DB） |
| 待发送用户消息队列 | 本地 SQLite（独立的 queue 库，见调度文档） |
| 记忆条目 | 本地（`memory_migrations` + `memories/{read,write}`） |
| 权限 profile、审批策略、环境选择 | 本地配置 + turn context |
| `rollout_id` | 纯本地 |

**【实】** `backend-client` 里**没有任何**上传 thread 标题、历史或元数据的方法——
`workspace-messages` 是 GET，`settings/user` 是账户级设置，`tasks` 属于云任务世界。

**【推·高】** 因此后端**无法枚举**用户的本地 thread。它只能看到「有过哪些 `thread_id` 发过请求」
（用于 §7.2 的用量聚合），看不到 thread 的内容、标题或结构。这也解释了为什么
`thread_usage/query` 需要客户端**传入** `thread_ids`——服务端没有「列出我的 thread」这个接口，
因为它没有权威的 thread 列表。

---

## 11. 遥测：单向上报

`/backend-api/codex/analytics-events/events`，事件类型见 `analytics/src/events.rs` 的枚举，
覆盖 thread 初始化/归档、turn、turn steer、各类工具调用、compaction、goal、hook run、
plugin 生命周期、file change、web search、image generation 等，每条都带
`thread_id` / `turn_id`（部分带 `root_turn_id`、`parent_thread_id`、`guardian_thread_id`）。

**【实】** 这是 fire-and-forget 的上报，没有响应体被消费。
**【推·高】** 后端有一套按 thread/turn 维度建索引的分析仓库，与 §7.2 的计费账本很可能同源或
下游同库——否则 `root_turn_id`（`49880081` #40486 专门加的）没有消费者。

注意 OTEL 的 `/v1/traces` 是**用户自配**的 OTLP 端点（`otel` crate），默认不导出，
不是 OpenAI 的接口。但 W3C `traceparent` / `tracestate` **会**随 Responses 请求发给后端
（`codex-api/src/common.rs:337`）——**【推·高】** 后端会 join 客户端的 trace，
所以内部有跨客户端/服务端的分布式追踪视图。

---

## 12. 汇总：由客户端代码推出的后端行为

| # | 推断的后端行为 | 依据 | 置信 |
| --- | --- | --- | --- |
| 1 | 按 `thread_id` 聚合权威用量账本，按 model×effort×speed 分组，单列 `cached_input_tokens` | `thread_usage/query` + "without maintaining a second usage ledger" | 高 |
| 2 | 按 `turn_id` 归并多次 `response_id` 的成本，**异步**定价（分钟级） | `ApiKeyTurnCostStatus::Pending` + 150s 轮询 | 高 |
| 3 | 对 turn 内请求有路由亲和性需求，用不透明令牌表达后端拓扑 | `x-codex-turn-state` 的 `OnceLock` + 契约注释 | 高 |
| 4 | 不持久化会话（`store:false`），但在活跃 WS 连接内按 `response_id` 缓存链 | `previous_response_id` 仅 WS 路径 | 高 |
| 5 | 用 `prompt_cache_key` 分区前缀缓存；缓存命中影响计费 | 分桶策略 + `cached_input_tokens` | 高 |
| 6 | 可静默改写实际服务模型（安全路由） | `ServerModel` 注释 | 高 |
| 7 | 可因安全审查缓冲输出，并建议更快的替代模型 | `SafetyBuffering.retry_model` | 高 |
| 8 | 与客户端就「谁计推理 token」逐响应协商 | `X-Reasoning-Included` | 高 |
| 9 | 可不改客户端就新增计量维度 | 限流 header 按命名约定动态发现 | 高 |
| 10 | 有两层消费请求身份：边缘读 header（有大小上限），推理/分析读 body | header 剥掉 `tool_namespaces_info` 的注释 | 高 |
| 11 | 记忆整理管道刻意与具体会话解耦 | `Memory` 请求不带 turn identity | 高 |
| 12 | 无法枚举用户本地 thread | 无上传接口 + `thread_ids` 必须客户端传入 | 高 |
| 13 | 云任务侧实现了完整 turn 编排，含 best-of-N | `attempt_total` / `attempt_placement` | 高 |
| 14 | 持有跨会话用户记忆并可注入提示词 | `notes/v2/thread_hint` | 高 |
| 15 | 参与客户端的分布式追踪 | `traceparent` 透传 | 高 |
| 16 | 托管配置变更生效是分钟级，无推送通道 | 15 分钟拉取间隔 | 高 |
| 17 | ChatGPT 订阅与 API-key 是两套独立计费体系 | credits 快照 vs `ApiKey*` 类型族 | 高 |
| 18 | 模型目录变更频率低，搭推理流量传播即可 | ETag 捎带 + TTL 半程续期 | 低 |
| 19 | `x-codex-turn-metadata` 是较早接口形态，边缘层仍依赖 | 被称为 "compatibility output" | 低 |
| 20 | 前缀缓存的分桶键同时是跨会话隔离边界 | 分桶键都含 session/parent thread | 低 |

---

## 13. 这些推断的边界

需要说清楚**代码看不出**什么：

- **后端如何实现**这些行为一概不可见。「按 thread_id 聚合」是从查询接口反推的，
  真实存储可能是流式聚合、批处理或按需扫描。
- **`x-codex-turn-state` 的内容**完全不透明。它承载路由信息是从「必须原样回传、
  不得跨 turn」推出的最合理解释，但也可能同时编码了配额、实验分组等。
- **`store: false` 之下服务端保留多久**不可知。只知道客户端不依赖它。
- **数据保留策略**：客户端发出的 metadata 在后端存多久、谁能访问，代码里没有任何线索。
- **`event_count`、`attempt_placement`、`bengalfox`** 这类字段只有名字，语义是猜的。
- 本文只覆盖 OpenAI/ChatGPT 后端。Azure、Amazon Bedrock、自定义 provider 走
  `model-provider` 的不同路径，很多 Codex 专有 header 会被跳过
  （见 `build_routing_hint_header` 里那一串 provider 判定）。
