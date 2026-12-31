# 为 HTTP 服务配置连接限额与流式接口

本文面向使用 `qubit-web` `^0.5`（Rust 1.100.1 或更新版本）的 Rust 服务开发者。我们用一个具体服务串起完整流程：接收有大小上限的 JSON 请求，通过 SSE 推送进度，可选地提供 WebSocket 回显，并由宿主控制关闭。示例里的 prompt 和 token 都是演示数据；它不会运行 Agent，演示 token 也不能用于生产认证。

先看[中文版 README](../README.zh_CN.md)了解项目范围和 feature 选择；也可查看[英文 README](../README.md)。阅读顺序是：准备可移植依赖、运行完整示例确认响应，再按需把路由和长连接 policy 接入自己的 Axum 应用，最后根据验证结果和故障现象排查。公开 API 细节可查[在线 API 文档](https://docs.rs/qubit-web)和 crate Rustdoc；[英文指南](user_guide.md)记录同一组事实。

## 配置并启动监听器

如果要把 `prompt_stream` 示例移植到独立项目，直接依赖必须覆盖示例实际导入的 crate。以下版本和 feature 与仓库示例一致：

```toml
[dependencies]
axum = "0.8"
futures-core = "0.3"
qubit-web = { version = "^0.5", features = ["json", "ws"] }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time"] }
```

这里列的是移植场景所需的直接依赖；只运行仓库自带示例时，Cargo 会使用仓库 manifest 中已有的依赖。启用 HTTPS 时按需给 `qubit-web` 增加 `tls`。只有希望把应用显式提供的 `qubit_config::Config` 转成服务配置时才需要 `config`；若代码直接引用 `qubit_config::Config`，还要在应用 manifest 中单独声明 `qubit-config`。`ConfiguredWeb` 不会替应用读取文件或全局配置。

先运行仓库里的完整示例，确认服务能启动并观察最小成功结果：

```sh
cargo run --example prompt_stream --features "json ws"
```

服务监听 loopback 地址，默认是 `127.0.0.1:3001`。另开终端提交 JSON：

```sh
curl -i -H 'content-type: application/json' -d '{"prompt":"demo"}' http://127.0.0.1:3001/prompt
```

预期为 HTTP 200，响应 JSON 含 `job_id: "demo-1"` 和提交的 prompt。启用 `json` feature 后，`BoundedJson` 接受 `application/json` 和符合 token 语法的 `application/*+json` subtype；畸形 subtype 会在 handler 执行前返回 HTTP 415。完整响应式流与关闭检查见后文“运行、观察和关闭”；完成这一步后，再按下文将 handler、state 和连接策略接入自己的 Router。

连接额度按每个服务实例分别计算。默认上限是 1024；文件描述符、TLS 握手成本或内存预算较紧时，可以调小，但必须大于零：

```rust
use qubit_web::{ServerOptions, WebServer};

let options = ServerOptions::new("127.0.0.1:3001".parse()?)
    .with_max_transport_connections(256)?;
let server = WebServer::bind_http(options).await?;
let context = server.context();
```

传输连接数与短请求并发数必须处于 `1..=tokio::sync::Semaphore::MAX_PERMITS`；传入 0 或更大值会得到 `WebServerError::InvalidConfig`。额度覆盖已接受的 socket、TLS 握手和 HTTP 连接 future；HTTP transport future 结束后，升级出的 WebSocket 不再占用这项额度，由 `WsUpgradePolicy` 管理。SSE 仍占用 HTTP transport 额度。

批量配置原生 listener 选项后，可调用 `validate_detailed()` 获取首个无效字段和稳定原因码；错误不会暴露配置值。检查顺序为停服期限、请求头期限、传输空闲期限、传输连接容量、HTTP/1 解析缓冲区和 HTTP/2 header-list 预算。现有 `validate()` 仍返回 `WebServerError::InvalidConfig`，绑定时也会继续执行自己的检查：

```rust,ignore
let options = ServerOptions::new("127.0.0.1:3001".parse()?)
    .with_request_header_timeout(Duration::ZERO);
if let Err(error) = options.validate_detailed() {
    eprintln!("invalid {} ({})", error.field(), error.code());
}
```

连接在没有活跃请求或响应体时，默认空闲 30 秒后关闭。部署需要其他回收周期时，可设置一个大于零的期限：

```rust
use std::time::Duration;

let options = ServerOptions::new("127.0.0.1:3001".parse()?)
    .with_transport_idle_timeout(Duration::from_secs(45));
assert_eq!(options.transport_idle_timeout(), Duration::from_secs(45));
```

handler 正在运行或响应体仍活跃时，空闲计时会暂停，因此长时间 SSE 不会被此期限关闭。它也会回收尚未开始处理请求的 HTTP/2 连接；HTTP/2 PING 不算请求活动。启用 `config` 后，`transport.idle_timeout_ms` 可设置同一期限，缺省为 `30000`；期限必须为正且能构造 Tokio deadline，不能设为 0 或 `Duration::MAX` 这类不可表示值。`request_header_timeout` 仍是独立的 10 秒 HTTP/1 请求头和 TLS 握手期限。

每条 HTTP/2 连接默认向客户端通告最多同时 200 个流。创建服务时可设置每连接上限：

```rust,ignore
let options = ServerOptions::new("127.0.0.1:3001".parse()?)
    .with_http2_max_concurrent_streams(32)?;
```

启用 `config` 后，`transport.http2_max_concurrent_streams` 接受 `1..=u32::MAX`，缺省为 200。该值只控制每条 HTTP/2 连接的流数，与传输连接、路由并发和会话限额相互独立；它不是进程级请求数、header 字节或内存上限。`request_header_timeout` 仅适用于 HTTP/1 请求头和 TLS 握手，不为 HTTP/2 header block 计时。

## 传输与协议请求头预算

除非显式设置可选预算，否则继续使用 Hyper 的协议默认值。`ServerOptions::with_http1_max_buffer_bytes` 接受至少 8192 字节，`http1_max_buffer_bytes()` 默认返回 `None`。该值限制 HTTP/1 解析缓冲区，不是精确的 header list 字节数。`ServerOptions::with_http2_max_header_list_bytes` 接受正 `u32`，`http2_max_header_list_bytes()` 默认也为 `None`；Hyper 将它用于解压后的 HTTP/2 header list。它不限制动态表状态、流数、连接数、请求体或整个进程内存。这两项预算都适用于 HTTP 与 HTTPS。超出预算时 Hyper 可能拒绝请求或连接，不保证使用同一种应用层 HTTP 状态码。

启用 `config` 时，可设置可选键 `transport.http1_max_buffer_bytes`（至少 `8192`）和 `transport.http2_max_header_list_bytes`（正 `u32` 字节）。构造 Hyper builder 前会校验数值；配置无效时指出字段且不回显输入值。

启用 `config` feature 后，可以拆分监听设置和路由限额：

```rust,ignore
let configured = ConfiguredWeb::from_config(&config)?;
let (server_options, http_limits) = configured.into_parts();
let server = WebServer::bind_http(server_options).await?;
```

配置必须包含 `address`；`shutdown_timeout_ms` 缺省为 30000，`transport.max_connections`、`transport.idle_timeout_ms`、`transport.request_header_timeout_ms` 和 `transport.http2_max_concurrent_streams` 分别缺省为 1024、30000、10000 和 200。请求头期限必须大于零且能构造 Tokio 截止时间，同时控制 HTTP/1 请求头和 TLS 握手；它不限制 HTTP/2 请求头块。HTTP/2 流数必须是正的 u32。可选键 `transport.http1_max_buffer_bytes` 和 `transport.http2_max_header_list_bytes` 缺省时沿用 Hyper 默认值。`http.*` 配置只生成 `HttpLimits`，不会自动装到 Router：Controller 短路由已有 `HttpLimits::default()`，将配置值传给 `with_http_limits` 可替换该策略。原生 Axum 短路由需在选定分支安装 `RequestLimitLayer`；`WebServer` 不会修改 Router。解析错误可通过 `ConfigOptionsError::field()` 定位字段；无效值会指出对应原键，错误不会回显输入值。

流接纳策略有独立的可选解析入口。`stream_admission_limits_from_config` 不要求 `address`，不改变 `ConfiguredWeb::from_config`，返回限额时也不会创建 state 或安装 layer。省略键时使用 `StreamAdmissionLimits::default()`：

| 配置键 | 类型 | 缺省值 |
| --- | --- | --- |
| `stream_admission.max_body_bytes` | `u64` | 1 MiB |
| `stream_admission.max_concurrent_admissions` | `u64` | 256 |
| `stream_admission.admission_timeout_ms` | `u64` | 10000 ms |

先独立解析策略，再显式将一个 state 安装到各个消费者。克隆 state 可让 Controller 长连接路由和原生 Axum 分支共享同一容量域：

```rust,ignore
use axum::{Router, routing::get};
use qubit_config::Config;
use qubit_web::config::stream_admission_limits_from_config;
use qubit_web::{ControllerRoutes, StreamAdmissionLayer, StreamAdmissionState};

let config = Config::new();
let limits = stream_admission_limits_from_config(&config)?;
let state = StreamAdmissionState::new(limits);
let controller_routes = ControllerRoutes::new()
    .with_stream_admission_state(state.clone()); // add 前设置
let native_routes = Router::new().route(
    "/events",
    get(|| async { "ok" }).layer(StreamAdmissionLayer::from_state(state)),
);
```

类型错误、整数转换错误、零值、越界值或无法表示的期限会返回 `ConfigOptionsError`；`field()` 指向对应的完整键名，错误文本不包含拒绝的配置值。解析器不加载文件或全局设置，也不会拒绝无关键。

## 装配普通接口与长连接

Controller 短路由默认使用每个请求体 1 MiB、每个 builder 共享 256 个并发请求、handler 工作及响应体传输 30 秒的预算。添加 Controller 前调用 `with_http_limits` 可替换该策略。原生 Axum 路由不会继承 Controller 限额，需在选定的普通短路由分支显式安装 `RequestLimitLayer`。`WebServer` 按原样服务调用方提供的 Router，不会添加路由 layer。限额约束被读取的请求体数据、处理中的 handler 并发数和所选分支的请求期限。handler 超过期限时 layer 返回 `504 Gateway Timeout`。无法表示的绝对请求期限会以 `WebServerError::InvalidConfig` 拒绝；若运行时期限异常，layer 返回 HTTP 500 和代码 `invalid_configuration`。期限执行依赖 Tokio 调度：不让出执行权的同步工作会延迟检查和清理，也可能在期限后成功完成。响应头已经发出时，只有超时被观察到后 layer 才会丢弃应用响应体并归还短请求许可，且无法更改状态码。启用响应体诊断时，即使传输不再轮询响应体，期限触发时也会发出超时事件；body error 本身仍要等之后再次轮询才会观察到。慢客户端或传输背压可能推迟客户端观察到该错误的时间。此期限不会关闭 TCP 或 HTTP/2 连接，连接仍由独立的传输策略管理。对于没有超限 `Content-Length` 的流式短请求，layer 只会在 handler 返回前观察到超限信号时将状态转换为 413。如果 handler 先返回尚未读取完的请求体供后续消费，响应状态不会再被追溯更改；响应体到达超限帧时会报告读取错误。需要稳定拒绝状态时，应用应先完整读取并验证请求体。handler 仍可能在观察到超限帧前产生副作用，后续 413 不会回滚这些副作用。若业务要求先验证完整请求体再产生副作用，应先完整读取并验证 body。

```rust
use std::time::Duration;
use axum::{Router, routing::{get, post}};
use qubit_web::{HttpLimits, RequestLimitLayer};

let http_limits = HttpLimits::default()
    .with_max_body_bytes(1024 * 1024)?
    .with_max_concurrent_requests(128)?
    .with_request_timeout(Duration::from_secs(20))?;
let app = Router::new()
    .route("/prompt", post(submit).layer(RequestLimitLayer::new(http_limits)))
    .route("/events", get(progress))
    .route("/ws", get(websocket));
```

片段中的 `submit`、`progress` 和 `websocket` 是应用自己的 handler；完整组合可参考 [`examples/prompt_stream.rs`](../examples/prompt_stream.rs)。Controller 短路由已有默认限额；调用 `ControllerRoutes::with_http_limits` 可替换默认策略。Controller 的 `sse` 和 `ws` 路由使用独立的流式接纳 layer；`with_http_limits` 只改变短路由策略。原生 SSE/WS 分支不要套用 `RequestLimitLayer`：它的期限还会覆盖响应流。宏把 `kind` 作为限额策略分类，`ws` 只允许 `GET`，但不会验证 handler 是否真正实现了对应协议。

若要让多个原生 Axum 短请求分支共享并发额度，创建一个 `LimitState` 并将其克隆传给各个 layer。每次调用 `RequestLimitLayer::new` 都会创建独立额度域，即使传入相同的 `HttpLimits`：

```rust,ignore
use axum::{Router, routing::get};
use qubit_web::{HttpLimits, RequestLimitLayer};
use qubit_web::limit::LimitState;

let shared = LimitState::new(HttpLimits::default());
let app: Router = Router::new()
    .route("/a", get(|| async { "a" })
        .layer(RequestLimitLayer::from_state(shared.clone())))
    .route("/b", get(|| async { "b" })
        .layer(RequestLimitLayer::from_state(shared)));
```

共享额度只约束使用该状态克隆的路由，不会自动成为整个进程的上限。若要让 Controller 短路由加入同一容量域，应在添加 Controller 前把 state 的克隆传给 `with_limit_state`。添加时会捕获 builder 当前 state；之后替换只影响后续添加的 Controller。每次添加前最后调用的短请求 state 或 limits setter 决定该 Controller 使用的容量域。独立构造的 state 仍彼此隔离。

下面的完整装配让 Controller 与原生 Axum 路由共享短请求容量：

```rust
use std::sync::Arc;
use axum::{Router, routing::get};
use qubit_web::{ControllerRoutes, HttpLimits, RequestLimitLayer, rest_controller};
use qubit_web::limit::LimitState;

fn main() -> Result<(), qubit_web::mvc::ControllerRouteError> {
struct Health;
#[rest_controller("/health")]
impl Health {
    #[get_mapping("")]
    async fn check(&self) -> &'static str { "ok" }
}

let state = LimitState::new(HttpLimits::default());
let controllers = ControllerRoutes::<()>::new()
    .with_limit_state(state.clone())
    .add(Arc::new(Health))?
    .finish();
let native: Router<()> = Router::new()
    .route("/native", get(|| async { "ok" }))
    .layer(RequestLimitLayer::from_state(state));
let app = controllers.merge(native);
let _ = app;
Ok(())
}
```

流式接纳使用另一份 state 和 setter。将同一个 `StreamAdmissionState` 传给 Controller builder 和原生长连接分支；短请求的 `LimitState` 不参与此预算：

```rust
use std::sync::Arc;
use axum::{Router, routing::get};
use qubit_web::{ControllerRoutes, StreamAdmissionLayer, StreamAdmissionLimits, StreamAdmissionState, rest_controller};

fn main() -> Result<(), qubit_web::mvc::ControllerRouteError> {
struct Events;
#[rest_controller("/events")]
impl Events {
    #[route("", method = "GET", kind = "sse")]
    async fn stream(&self) -> &'static str { "event" }
}

let state = StreamAdmissionState::new(StreamAdmissionLimits::default());
let controllers = ControllerRoutes::<()>::new()
    .with_stream_admission_state(state.clone())
    .add(Arc::new(Events))?
    .finish();
let native: Router<()> = Router::new()
    .route("/native-events", get(|| async { "event" }))
    .layer(StreamAdmissionLayer::from_state(state));
let app = controllers.merge(native);
let _ = app;
Ok(())
}
```

即使同一 builder 同时配置两者，短请求和流式接纳 state 仍属于不同容量域。

`ControllerRoutes::add` 会在注册前检查当前 Controller 的全部路由声明。重复的 method/path、无效路径、超过 25 个普通参数或匹配模板冲突（例如参数别名和重叠通配符）会返回 `ControllerRouteError`；末尾 catch-all 不计入数量。不同 method 可以共用同一模板，`finish()` 直接返回 `Router`。路径捕获请使用 Axum 语法，例如 `/{id}` 和 `/{*rest}`；旧式 `/:id`、`/*rest` 会被拒绝。检查范围是 builder 收集的声明；之后与原生 Axum Router 合并仍遵循 Axum 自身行为。`rest_controller` 也支持在同一模块中装配末段名称相同、但实际类型不同的 Controller。

### 路由标记必须放在 Controller impl 中

`get_mapping`、`get` 等 HTTP 动词别名以及 `route` 都由 inherent impl 上的 `#[rest_controller("/...")]` 外围属性消费。将这些标记单独用于 impl 外的方法或自由函数会产生编译错误，也不会注册路由。需要公开路由时，把方法放入 `rest_controller` impl，并通过 `ControllerRoutes` 显式挂载 Controller。仅作为 helper 的方法或函数应移除路由标记。

### Controller 使用单一根状态

Controller handler 直接提取 `State<AppState>`。同一 Controller 中所有启用且使用 `State` 的方法，状态类型必须一致；宏按源码中写出的类型判断，不会解析类型别名或重命名导入，也不会通过 `FromRef` 把多个子状态拼成推断出的根状态。把 Controller 所需数据放在一个可克隆的根状态里，再从字段或方法读取：

```rust,ignore
use std::sync::Arc;
use axum::extract::State;
use qubit_web::{ControllerRoutes, get_mapping, rest_controller};

#[derive(Clone)]
struct AppState { service_name: Arc<str> }
struct Health;

#[rest_controller("/health")]
impl Health {
    #[get_mapping("")]
    async fn check(&self, State(state): State<AppState>) -> String {
        format!("{}: ok", state.service_name)
    }
}

let state = AppState { service_name: Arc::from("catalog") };
let router = ControllerRoutes::<AppState>::new()
    .add(Arc::new(Health))?
    .finish()
    .with_state(state);
```

这样得到可交给 `WebServer::serve` 的 `Router<()>`。handler 若需要某个子组件，应从 `AppState` 的字段或方法取得；不能依赖 `FromRef<Child>` 来推断 Controller 状态类型。已有 conditional-state UI 测试覆盖了混用状态类型时的编译失败合同。

映射方法的参数不能带条件 `cfg` 或 `cfg_attr(..., cfg(...))` 属性。请在两个互斥的方法级条件上重复同一路由映射，使两种配置下的路由保持一致：

```rust,ignore
#[cfg(feature = "authenticated")]
#[get_mapping("/search")]
async fn search(&self, _: axum::extract::Extension<User>) -> &'static str {
    "authenticated"
}

#[cfg(not(feature = "authenticated"))]
#[get_mapping("/search")]
async fn search(&self) -> &'static str {
    "public"
}
```

条件 extractor 和 `State` 类型只需在对应方法中定义。方法级条件可让每个参数列表与生成的 handler 保持一致。

Controller 方法也可以用 `impl IntoResponse` 返回不透明响应类型，并在 extractor 类型中使用 `Self`，包括 `Extension<[u8; Self::N]>` 这样的常量表达式，以及 `Extension<[u8; <Self as BufferLimit>::N]>` 这样的限定关联常量。参数也可写为 `Extension<Arc<Self>>`，返回值可为 `impl IntoResponse` 或 `Result<impl IntoResponse, StatusCode>`。生成的路由会在 Controller 实例仍存活时把结果转换为 Axum 的具体 `Response`，无需改写方法的返回签名。

### 原生提取器与请求体预算要分别配置

原生 Axum `Bytes`、`String` 和 `Json` 提取器可能同时受 Axum `DefaultBodyLimit` 与 rs-web 的 `RequestLimitLayer` 或 `StreamAdmissionLayer` 限制。这些预算彼此独立，rs-web setter 不会替你安装或关闭 Axum 的限制。只有所有适用限制都允许，请求体才会到达 handler。比如要让原生提取器接收 3 MiB 请求体，Axum 路由限制和 rs-web layer 预算都要设到至少该大小：

```rust,ignore
use axum::{Router, body::Bytes, extract::DefaultBodyLimit, routing::post};
use qubit_web::{HttpLimits, RequestLimitLayer};

const BODY_LIMIT: usize = 4 * 1024 * 1024;
let limits = HttpLimits::default().with_max_body_bytes(BODY_LIMIT)?;
let app = Router::new()
    .route("/upload", post(|body: Bytes| async move { body.len().to_string() }))
    .layer(DefaultBodyLimit::max(BODY_LIMIT))
    .layer(RequestLimitLayer::new(limits));
```

若保留 Axum 默认值，原生提取器可能在 handler 执行前拒绝超过其默认上限的请求，即使 rs-web 预算更大。提高 Axum 限制后，rs-web 预算仍会检查请求；关闭 Axum 限制也不会关闭 rs-web 的 body 预算。SSE/WS 分支上的 `StreamAdmissionLayer` 遵循同样的独立预算规则。`BoundedJson` 则使用自己的 `JsonLimits` 读取请求体，不受 Axum 原生 JSON 提取器默认值约束。layer Rustdoc 和测试覆盖了 Router 装配方式及 3/4/5 MiB 边界。

### 配置 JSON 输入与输出预算

使用 `BoundedJson` 时，可在路由或 Router 上安装 `Extension<JsonLimits>` 作为输入策略。`BoundedJson` 会读取这个 extension；未安装时使用 `JsonLimits::default()`，其默认输入字节上限为 1 MiB。可运行的 [`json_budgets` 示例](../examples/json_budgets.rs)将 `RequestLimitLayer` 的请求体上限设为 4 MiB，并将 JSON 输入字节上限和单个字符串上限分别设为 2 MiB。HTTP 上限是外层传输限制，JSON 字节与字符串仍是独立检查；深度、节点数、集合、键和数字等其余结构预算仍采用各自的 `JsonLimits` 默认值。

输出编码有单独的显式预算。示例另行创建 `JsonLimits`，通过 `with_max_output_bytes(4096)` 设置上限，并将它传给 `json_response`；输入 extension 不会配置输出编码。编码成功时，handler 返回 JSON 响应。失败时，handler 检查 `JsonResponseError::code()` 并返回固定 HTTP 500 正文：输出字节或结构预算超限时为 `json_output_budget_exceeded`，其他编码失败时为 `json_encode_failed`；前一个错误码不区分具体超限的预算，也不会返回部分 JSON。500 状态映射是示例采用的应用策略，库本身不强制这样处理。不要对同一个无法编码的值重试；记录安全错误码后，可缩小响应数据或检查序列化器；排查预算错误时，应检查相应的输出字节预算或结构预算。如果预期响应确实更大，再有意识地调整适用的输出预算。同时不要把 prompt 内容或错误详情放进响应。

启动示例并提交一个小 prompt：

```sh
cargo run -p qubit-web --features json --example json_budgets
curl -i http://127.0.0.1:3001/prompts \
  -H 'content-type: application/json' \
  -d '{"prompt":"hello"}'
```

请求返回 HTTP 200，JSON 中包含 `accepted: true` 和 prompt。请求体在 4 MiB HTTP 上限内、但超过 2 MiB JSON 输入预算时，`BoundedJson` 返回 HTTP 413。若将 `max_string_bytes` 配置得低于 `max_input_bytes`，字符串超过单项预算时也返回 HTTP 413，即使整个 JSON 请求体仍在字节预算内。输出超过 4096 字节时返回上文固定 HTTP 500 错误码，且没有部分 JSON 正文。其他 `BoundedJson` 输入拒绝仍按其 400/413/415 行为处理（应用 handler 也可选择自己的映射）。4 MiB 请求 middleware 也可能在 handler 执行前独立拒绝超大请求体；handler 不会改写 middleware 响应。API 细节见 [`JsonLimits`](../src/json/json_limits.rs)、[`BoundedJson`](../src/json/bounded_json.rs)、[`json_response`](../src/json/json_response.rs) 和 [`JsonResponseError`](../src/json/json_response_error.rs)。

读取 JSON 时，`BoundedJson` 会把每个数据帧复制到连续缓冲区，并在轮询下一帧前丢弃当前帧的 `Bytes` 句柄。`max_input_bytes` 限制的是 JSON 数据载荷，不是进程总内存：`Vec` 会保留未用容量，扩容时新旧分配可能短暂并存，当前帧、传输缓冲、解码过程和最终值也会占用内存。因此，这项预算不能视为进程 RSS 上限。解码仍是同步执行；字节和结构预算都不能限制自定义 `Deserialize` 实现消耗的 CPU 时间。本实现不改变公共 API，现有调用方无需迁移。

### 按 JSON 拒绝类别决定响应

启用 `json` feature 后，handler 可接收 `Result<BoundedJson<T>, JsonRejection>`，针对每类失败返回应用自己的响应。公共类型路径为 `qubit_web::json::JsonRejection`。默认响应仍是：JSON 无效或请求体读取失败返回 `400`，JSON 预算超限返回 `413`，媒体类型不支持返回 `415`。这段 handler 只处理 `BoundedJson` 的拒绝；请求限额等中间件生成的响应不会自动改写成应用格式。

`BoundedJson` 接受 `application/json` 和合法的 `application/*+json` 媒体类型，且参数必须为空或仅有一个 `charset=utf-8`。参数名和值都不区分大小写，UTF-8 值也可以用双引号括起。例如，`Content-Type: application/json; charset="UTF-8"` 会被接受。其他参数（包括 `profile`）、重复的 `charset`、非 UTF-8 字符集或格式错误的参数都会以 `JsonRejection::UnsupportedMediaType` 返回 HTTP 415；例如，`application/json; profile=example` 会被拒绝。这是该 extractor 的输入策略。

```rust,ignore
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use qubit_web::json::{BoundedJson, JsonRejection};

#[derive(serde::Deserialize)]
struct NewPrompt { prompt: String }

async fn submit(
    input: Result<BoundedJson<NewPrompt>, JsonRejection>,
) -> Response {
    match input {
        Ok(BoundedJson(prompt)) => (StatusCode::OK, prompt.prompt).into_response(),
        Err(error) => {
            let (status, message) = match error {
                JsonRejection::InvalidJson => (StatusCode::BAD_REQUEST, "Invalid JSON"),
                JsonRejection::BodyReadFailed => (StatusCode::BAD_REQUEST, "Could not read request body"),
                JsonRejection::BudgetExceeded => (StatusCode::PAYLOAD_TOO_LARGE, "JSON budget exceeded"),
                JsonRejection::UnsupportedMediaType => (StatusCode::UNSUPPORTED_MEDIA_TYPE, "Use a JSON content type"),
            };
            (status, message).into_response()
        }
    }
}
```

响应正文和日志策略由应用决定。若 handler 直接返回拒绝值，`JsonRejection` 现有 `IntoResponse` 实现会保留稳定的问题码和状态码。

### 为原生 SSE 和 WebSocket 请求安装接纳层

`WebServer` 不会修改调用方提供的 Router。原生 SSE/WS 分支需显式安装 `StreamAdmissionLayer`。需要多个分支共用接纳容量时，先创建一个 `StreamAdmissionState`，再克隆使用：

```rust,ignore
use axum::{Router, routing::get};
use qubit_web::{StreamAdmissionLayer, StreamAdmissionLimits, StreamAdmissionState};

let limits = StreamAdmissionLimits::default();
let shared = StreamAdmissionState::new(limits);
let app = Router::new()
    .route("/events", get(progress).layer(StreamAdmissionLayer::from_state(shared.clone())))
    .route("/ws", get(websocket).layer(StreamAdmissionLayer::from_state(shared)));
```

可运行的 [`prompt_stream` 示例](../examples/prompt_stream.rs)现已采用同样的装配方式：原生 SSE 和 WebSocket 路由拿到的是同一个 `StreamAdmissionState` 的克隆。使用默认限额时，这个共享状态每个请求最多缓冲 1 MiB 请求体，同时最多接纳 256 个请求；从开始接纳到 handler 生成响应头的期限为 10 秒。256 MiB 是并发请求体载荷的估算，不是缓冲分配或进程峰值上限。增量缓冲在复制后释放已处理的数据帧，但 Vec 增长余量、扩容期间的临时共存、当前帧、trailers、分配器行为和传输缓冲仍会占用额外资源。响应头就绪后期限即结束，不覆盖后续 SSE 流，也不覆盖 WebSocket 升级后的会话。会话容量仍分别由 `SseConnectionPolicy` 和 `WsUpgradePolicy` 管理。

Layer 构造器不再接收 Router 状态类型参数。旧调用只需去掉 turbofish：

```rust
// 旧写法
RequestLimitLayer::new::<()>(http_limits);
StreamAdmissionLayer::from_state::<()>(shared.clone());

// 当前写法
RequestLimitLayer::new(http_limits);
StreamAdmissionLayer::from_state(shared.clone());
```

每次调用 `StreamAdmissionLayer::new(limits)` 都会创建独立容量域。`ControllerRoutes` 默认让同一 builder 中的 `sse`/`ws` 路由共用自己的状态域；添加 Controller 前可用 `with_stream_admission_limits(limits)` 替换，或用 `with_stream_admission_state(state.clone())` 与原生分支或另一个 builder 共享。添加 Controller 时会捕获当前 state。`with_http_limits` 和 `with_limit_state` 只配置 `short` 路由，因此 builder 中短请求和流式接纳额度彼此独立。

每个流式接纳状态域默认允许单个请求体缓冲 1 MiB、同时接纳 256 个请求，并在 handler 生成响应头前限时 10 秒。256 MiB 是并发请求体载荷的估算，不是缓冲分配或进程峰值上限。增量缓冲在复制后释放已处理的数据帧，但 Vec 增长余量、扩容期间的临时共存、当前帧、trailers、分配器行为和传输缓冲仍会占用额外资源；请按内存预算调低请求体或并发上限。layer 会在 handler 运行前收齐请求体，因此超限或读取失败的 body 不会进入 handler。SSE 响应体和 WebSocket 会话不受该接纳期限限制。

该 layer 只会保留传输层实际交付的请求 trailers。2026-11-08 调查在 Hyper 1.12.0 和 h2 0.4.20 下观察到，超限的 HTTP/2 trailer 字段可能被省略，同时请求继续处理；因此 HTTP 200 不能证明客户端发送的 trailers 都已到达 handler。业务依赖摘要或签名等 trailer 字段时，应在判定请求成功前检查字段是否存在且有效。配置的请求体预算只计算 DATA 字节，trailers 不计入此字节限额，layer 也没有单独设置 trailers 内存上限。这是传输层行为，不是 HTTP 状态码保证；详见有界的 [trailers 预算调查](trailers-budget-investigation-20261108.md)和[网络回归测试](../tests/stream_admission_trailers_tests.rs)。

| 结果 | 含义与处理建议 |
| --- | --- |
| `413` `body_too_large` | 声明长度或实际缓冲数据超过上限；缩小请求，或按内存预算调高请求体限额。 |
| `400` `body_read_failed` | 读取请求体失败；检查客户端或代理的请求传输，确认后再决定是否重试。 |
| `503` `capacity_exceeded` | 此状态域的接纳许可已用尽；检查状态共享方式、容量配置和请求负载。 |
| `504` `request_timeout` | 请求体缓冲或 handler 生成响应头超时；排查慢上传和 handler 处理耗时。 |
| `500` `invalid_configuration` | 运行时无法表示绝对接纳期限；检查期限配置，并将其作为配置或运行时异常排查。 |

### 在应用状态中共享 SSE 和 WebSocket policy

先运行 [`examples/prompt_stream.rs`](../examples/prompt_stream.rs) 看完整装配，再按应用职责移植。该示例启动时各创建一次长连接 policy，放进 `AppState`，最后由 `Router::with_state(state)` 提供给 handler。handler 从 `State<AppState>` 取出 policy 的克隆；克隆共享同一连接额度，重新调用 `default()` 或 `new()` 则会创建独立额度。

```rust,ignore
use axum::extract::State;
use axum::extract::WebSocketUpgrade;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::extract::ws::Message;
use qubit_web::{ServerContext, SseConnectionPolicy, WebServer, WsUpgradePolicy};

#[derive(Clone)]
struct AppState {
    context: ServerContext,
    sse: SseConnectionPolicy,
    ws: WsUpgradePolicy,
}

// 在组装应用、调用 Router::with_state 之前调用一次。
fn app_state(server: &WebServer) -> AppState {
    AppState {
        context: server.context(),
        sse: SseConnectionPolicy::default(),
        ws: WsUpgradePolicy::new().allowed_origins(["http://localhost:3000"]),
    }
}

async fn progress(State(state): State<AppState>) -> Response {
    let connection = match state.sse.begin(&state.context) {
        Ok(connection) => connection,
        Err(error) => return error.into_response(),
    };
    let cancellation = connection.cancellation_token();
    let (sender, receiver) = tokio::sync::mpsc::channel(4);
    tokio::spawn(async move {
        for data in ["queued", "working", "complete"] {
            tokio::select! {
                _ = cancellation.cancelled() => break,
                result = sender.send(axum::response::sse::Event::default()
                    .event("progress").data(data)) => {
                    if result.is_err() { break; }
                }
            }
        }
    });
    // 需同时复制示例中的 EventReceiver 类型及其 Stream 实现。
    connection.into_sse(EventReceiver(receiver)).into_response()
}

async fn websocket(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    // 示例占位认证：应用应替换为自己的身份认证，并在 upgrade 之前完成。
    if headers.get(header::AUTHORIZATION).and_then(|value| value.to_str().ok())
        != Some("Bearer demo-only")
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    state.ws.clone().on_upgrade(ws, &headers, state.context.clone(), |mut session| async move {
        while let Some(Ok(message)) = session.recv().await {
            match message {
                Message::Text(text) => {
                    if session.try_send(Message::text(format!("demo echo: {text}"))).is_err() {
                        break;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    })
}
```

SSE handler 先通过 `begin` 登记会话，再把取消令牌交给事件生产任务；`EventReceiver` 将 mpsc 接收端适配为 `Stream`，`into_sse` 负责生成响应。客户端断开或服务关闭时，生产者收到取消信号并停止。上面的片段省略了 `EventReceiver` 的 `Stream` 实现，完整代码见示例链接。WebSocket handler 必须先检查 `Authorization`，验证失败返回 401，只有通过后才调用 `on_upgrade`。升级后的任务持续 `recv()` 入站消息，用 `try_send()` 回显文本；对端关闭或出站队列无法接纳消息时结束循环。示例中的 `Bearer demo-only` 只是演示占位符，不能提供生产认证。

示例把 `http://localhost:3000` 配置为 `WsUpgradePolicy::allowed_origins` 的 Origin allowlist。Origin 检查只约束浏览器来源，不能代替身份认证；应用应在 `on_upgrade` 前认证，并按自身部署设置允许的来源。两个及以上 `Origin` 字段一律返回 HTTP 403，包括重复的相同值；缺少 Origin 与单个值的语义保持不变。SSE 有独立会话上限，同时仍占用 HTTP transport 额度；WebSocket 完成 HTTP upgrade 后改由其 policy 的会话上限管理。

使用配置适配器时，把 `configured.http_limits()` 在添加 Controller 前传给 `ControllerRoutes::with_http_limits`，即可替换 Controller 短路由默认策略；原生 Axum 短路由则在选定分支创建 `RequestLimitLayer`。Controller 的 `sse` 和 `ws` 路由使用单独的流式接纳额度。原生 Axum SSE/WS 分支需安装 `StreamAdmissionLayer`；`WebServer` 接收完整的 Axum `Router`，不会为路由添加限额。

启用 HTTPS 时，在绑定前加载可信证书材料，再传给 `WebServer::bind_https`：

```rust,ignore
let tls = TlsConfig::from_pem_files(certificate_chain, private_key).await?;
let server = WebServer::bind_https(options, tls).await?;
```

部署时应使用客户端信任的证书，或在可信边缘终止 TLS 并由应用明确处理相关配置。仓库测试证书是自签名 fixture，不能直接作为部署凭据。同一个 Router 可用于 HTTPS；其 WebSocket 升级自然使用 WSS。

`TlsConfig::from_pem_files` 和 `TlsConfig::from_rustls` 保留原有绑定时快照行为。绑定前已完成的重载可以被新 server 观察到；绑定后重载不会改变该 server 后续握手。若要在线轮换，应保留 `axum_server::tls_rustls::RustlsConfig` 的 clone，并显式使用 `TlsConfig::from_reloadable_rustls`：

```rust,ignore
let rustls = axum_server::tls_rustls::RustlsConfig::from_pem_file(certificate_chain, private_key).await?;
let server = WebServer::bind_https(
    options,
    TlsConfig::from_reloadable_rustls(rustls.clone()),
).await?;
rustls.reload_from_pem_file(next_certificate_chain, next_private_key).await?;
```

使用 `RustlsConfig` 的应用需把 `axum-server` 声明为直接依赖。成功重载后，之后取得配置快照的新握手会使用新配置；重载与快照读取并发时，该次握手仍可能使用旧配置。每次握手只读取一次快照；已有 HTTP、SSE 和 WSS 连接保留已协商的 TLS 状态。PEM 重载失败会保留最近一次成功配置。继续使用快照模式的应用仍须协调停服和重新绑定；不能保证同一地址无缝重绑。

## 运行、观察和关闭

服务端通过现有 `tracing` subscriber 发出采样后的连接失败事件。将 `qubit_web::transport` target 的级别设为 `DEBUG`（例如过滤器 `qubit_web::transport=debug`），即可观测 `tls_handshake_timeout`、`tls_handshake_failed` 和 `http_connection_failed`。每次 `serve` 调用、每种失败类别分别累计 `failure_count`；计数为 1、2、4、8 及后续 2 的幂时输出事件，字段 `sampling="powers_of_two"`。这种采样用于限制日志量，不是逐次失败审计日志，也不保证严格的每秒速率。事件只含固定失败类别和计数，不含底层错误、请求数据、对端地址或 TLS 秘密信息。本 crate 不安装全局 subscriber。

在需要观测的 Router 分支上使用 `DiagnosticLayer::new()` 安装请求诊断层，保留现有响应头日志行为。若还要记录响应体终止事件，请在选定分支显式使用 `DiagnosticLayer::with_body_diagnostics()`，并将它放在 `RequestLimitLayer` 外侧，以共享请求的终止观察状态。`response_body_end` 事件的结果为 `complete`、`timeout`、`body_error` 或 `dropped` 之一；`status` 是响应头状态，耗时在响应体进入终止状态时结束。`dropped` 不能证明客户端断连，`complete` 也不代表网络已确认送达。事件只包含允许列表中的请求元数据，不记录响应体字节或错误文本。若 Controller Router 已输出相同的响应头诊断，不要再包一层，除非有意接受重复的响应头事件。构造器不再接受类型参数；已有调用请删除 `::<...>` turbofish。两个入口都不会改变 Router 的 `AppState`，也无需修改状态类型。

在把 server 移入服务任务前复制一份 `ServerContext`。通过 context-aware 入口创建的 SSE 和 WebSocket 会登记到活跃会话数。应用可以自行添加诊断路由：

```rust,ignore
let diagnostics_context = server.context();
let app = app.route("/admin/active-sessions", get(move || {
    let context = diagnostics_context.clone();
    async move { context.active_sessions().to_string() }
}));
```

这段是应用代码，不是库自带的管理端点。生产环境要用应用已有的认证和网络策略保护它。`active_sessions()` 统计受管 SSE 和通过 `WsUpgradePolicy::on_upgrade` 接纳的 WebSocket，包括升级响应尚未完成的握手；普通 HTTP 请求、原生 Axum 升级和任意应用后台任务不计入。

关闭由宿主触发：服务正常运行时让 shutdown future 保持等待，进程信号或 supervisor 请求停止时再让它完成：

```rust,ignore
let report = server.serve(app, shutdown_signal).await?;
assert!(report.graceful);
```

运行中的 `serve` future 被丢弃或其任务被 abort 时，服务会同步关闭受管会话登记并通知现有会话。此 Drop 路径无法等待异步排空，也不会返回 `ShutdownReport`；后续清理仍需要 Tokio runtime 继续调度。要优雅停服并取得报告，请像上面的示例一样完成 shutdown future 并等待 `serve` 返回。此保证仅适用于 `serve` 已被轮询之后；丢弃从未启动的 future 不会触发停服。

关闭开始后，服务会原子地禁止新的受管 SSE/WS 会话登记、停止接收新连接，并通知现有会话。HTTP 连接和已登记会话共用同一个关闭截止时间，该期限由 `ServerOptions` 设置并经 `ServerContext` 提供给 WebSocket 会话；`WsUpgradePolicy` 不单独设置停服期限。无法表示的停服期限会以 `WebServerError::InvalidConfig` 拒绝；若运行时期限异常，服务先取消会话并回收连接任务，再返回错误。只有两类工作都在截止时刻或之前实际结束，`graceful` 才为 `true`。会话统计使用截止时刻的快照，传输任务则在释放连接资源时记录完成时间。因此，即使报告延迟生成、`elapsed` 超过配置的停服时长，只要工作按时完成，仍可能是优雅停服；反过来，调度迟滞使等待返回 `Ok` 也不能把逾期完成判为优雅。非优雅时，`unfinished_managed_sessions` 记录截止时仍未结束的受管会话数。报告不表示任意应用后台任务都已停止。`WebServer` 拥有并跟踪连接任务，Hyper/hyper-util 驱动各连接。本实现尚不提供具有明确定义且可证明的强制关闭连接计数，因此 `forced_connections` 为 `None`。

受管连接任务的 panic 有两个不同的诊断时点。`task_kind="hyper"` 时，`TrackedFuture` 一旦在执行或受控清理期间观察到 panic，就会立即发出级别为 `WARN`、事件名为 `connection_task_panic` 的 tracing 事件，随后继续传播 panic；无需等到再次提交任务或停服回收。`task_kind="transport"` 时，服务在 join 或回收 transport 任务并观察到 panic `JoinError` 时发出该事件。普通任务取消不会产生 panic 事件；但若应用析构器在取消期间实际发生 panic，则会被记录。事件不包含 panic payload、JoinError 文本、请求信息、对端地址或 task ID。任一事件都不能证明任务已回收、资源已释放或停服已完成。诊断不会改变停服期限或 `ShutdownReport::graceful`；宿主的 panic hook 与此 tracing 事件相互独立。

服务按前文命令启动后，下面发送超过 1 MiB 的请求体，`Content-Length` 会让 middleware 在 JSON 解码前返回 413：

```sh
head -c 1048577 /dev/zero | curl -i -H 'content-type: application/json' --data-binary @- http://127.0.0.1:3001/prompt
```

预期状态为 HTTP 413，错误码为 `body_too_large`。示例程序没有内置前面展示的活跃数诊断路由；将该路由加到应用后即可查询：

```sh
curl -i http://127.0.0.1:3001/admin/active-sessions
```

SSE 地址为 `/prompt/demo-1/events`，连接后依次收到 `progress` 事件及 `queued`、`working`、`complete` 数据。WebSocket 地址为 `/prompt/demo-1/ws`：带 `Authorization: Bearer demo-only` 才会进入升级流程，文本消息会收到 `demo echo: ...` 回显；缺少或错误 token 时返回 401。该 token 是占位示范，Origin allowlist 也只限制浏览器来源，两者都不能代替应用的生产身份认证。若已添加前述 context-aware 活跃数诊断路由，SSE 或 WebSocket 未关闭时响应正文是当前计数；会话结束后应回到 0。

向演示服务发起关闭：

```sh
curl -i -X POST http://127.0.0.1:3001/admin/shutdown
```

首次调用触发关闭并返回 202，重复调用返回 410。示例不会额外打印 shutdown report；实际宿主应检查 `ShutdownReport`。

## 容量估算与故障定位

WebSocket writer 对 sink 写入或控制帧刷新失败，每个 writer 至多发出一次结构化 `websocket_io_failure` warning，包括对端 Close 后有界收尾 flush 的真实错误。事件带有 `direction=write` 和 `operation=send` 或 `flush`，不会记录 payload 或底层错误文本。对端关闭后的 flush 成功不会报警；取消和等待关闭确认超时也不作为写失败记录。`WsSession::try_send` 成功仍只表示消息已入队，不代表网络送达。

传输连接与长连接要分别预算。例如 transport 上限设为 256，SSE 策略再允许 80 个会话、WebSocket 策略允许 80 个会话；这些策略上限彼此独立，部署时还要结合文件描述符、内存、TLS CPU 和业务处理能力评估。transport 上限按 `WebServer` 实例计算，不是进程级总额度。SSE 仍是 HTTP transport future，会持续占用 transport 额度；WebSocket 完成 HTTP upgrade 后释放这项额度。

transport 许可用满后，accept loop 会在 accept 新 socket 前等待。客户端可能留在操作系统 listen backlog 中，也可能连接失败；尚未 accept 的连接没有 HTTP handler，因此不能保证返回 503。backlog 行为取决于部署平台，不应当作应用响应。

accept 遇到 socket I/O 错误时，`InvalidInput`、`PermissionDenied`、`Unsupported` 和 `NotConnected` 会立即终止服务。其他错误最多连续重试 8 次，等待间隔依次为 10、20、40、80、160、320、640 和 1,000 毫秒，累计最多等待 2.27 秒；第 9 次连续错误会终止服务。成功 accept 会清零连续错误计数。停服信号或连接任务结束可以取消当前等待；如果任务结束后重建 accept future，重试仍使用原来的绝对截止时间，不会重新开始完整等待。最终错误会关闭 listener、取消受管会话，并在关闭期限内等待连接任务；超时后会 abort 并回收剩余任务。返回的 `WebServerError::ServeFailed` 保留最后一次 socket 错误，可通过 `std::error::Error::source()` 检查。

`request_header_timeout` 默认 10 秒，用于限制 HTTP/1 请求头；零值或 Tokio 无法通过 `Instant::checked_add` 表示的期限（包括 `Duration::MAX`）会以 `WebServerError::InvalidConfig` 拒绝。SSE keep-alive interval 也必须是正数且可表示。未匹配请求的诊断日志只使用固定标记 `<unmatched>`，不会记录 URI、查询参数或秘密信息。HTTPS TLS 握手也沿用该期限。`transport_idle_timeout` 默认 30 秒，在 handler 和响应体都不活跃时回收空闲 HTTP/1/2 连接。活跃请求停滞不会由空闲期限中断；此类情况应使用路由限额或部署层策略处理。`HttpLimits::with_request_timeout` 与传输空闲期限不同：Controller `short` 路由默认使用该请求期限，原生 Axum 路由则只有显式安装 `RequestLimitLayer` 后才使用。

### 入站容量与关闭码 1013

`inbound_queue_limits(messages, bytes)` 配置独立的入站队列及每连接累计 payload 字节预算，默认每连接最多排队 64 条消息和 1 MiB。reader 等待通道空位时最多另持有一条消息，该 payload 也计入相同字节预算。通道满时最多等待至 `idle_timeout`，然后以关闭码 `1013`（原因 `inbound backpressure`）关闭；若剩余字节预算不足以容纳消息，则立即以 `1013` 关闭。128 个活跃默认连接的排队/待交付 payload 约为 128 MiB，每个活跃连接还最多有一条 1 MiB 协议重组消息。该估算不含分配开销和应用自有内存，也不限制 I/O 结束后仍被 handler 或 session 保留的内存。`WsSession::recv()` 将消息所有权交给应用后，该消息不再计入队列预算。应定期读取消息，再将较长处理交给应用任务。

### 出站预算与有界重试

`queue_limits` 配置独立的出站队列，默认最多排队 64 条消息和 1 MiB。出站字节预算按排队及 in-flight 消息的可见 payload 字节计费，直到每次发送完成；`Close(Some(_))` 还会计入两字节关闭码。短小的共享 `Bytes` 切片可能仍持有较大的底层分配；队列、分配器、sink 和传输缓冲也会增加额外内存。因此该预算不限制底层存储大小或进程 RSS。若需要更紧的存储边界，可在入队前创建紧凑的 `Bytes`；队列移动消息，不会复制。`WsSession::try_send` 成功只表示消息进入出站队列，不保证网络送达。

如果队列拒绝消息后应用仍需拿回该消息，可使用 `try_send_recoverable`，再从 `WsSendFailure` 取出原消息。只对 `Backpressure` 考虑重试，并同时设置最大次数和截止时间；还要限制留待重试的消息条数或总字节数。遇到 `Closed` 就停止发送；遇到 `InvalidCloseCode` 则先改正 code。不要在队列满时忙轮询，也不要把拒绝消息无限堆在应用缓冲区。该 API 不会等待容量空出，也不提供容量通知；入队成功仍不等于网络送达。

```rust
use axum::extract::ws::Message;
use qubit_web::ws::{WsSendError, WsSendQueue};

let queue = WsSendQueue::new(0, 1024);
let failure = queue.try_send_recoverable(Message::text("retryable"))
    .expect_err("zero item capacity rejects admission");
let (kind, message) = failure.into_parts();
assert_eq!(kind, WsSendError::Backpressure);
assert_eq!(message.into_text().unwrap(), "retryable");
```

这段代码只演示取回消息，不包含重试调度。有限重试次数、截止时间以及待重试消息预算都由应用决定。

### 控制帧与不可重试的拒绝

准入错误按 `Closed`、`InvalidCloseCode`、`MessageTooLarge`、`Backpressure` 的顺序检查。`InvalidCloseCode` 表示服务端不能发送该 Close code（包括保留码和仅客户端可用的 1010）；应修正 code，不要按背压重试原消息。`MessageTooLarge` 表示消息超过总字节预算或固定控制帧限制；`Backpressure` 表示当前条数或剩余字节容量不足。Ping/Pong payload 超过 125 字节、Close reason 超过 123 个 UTF-8 字节都会返回 `MessageTooLarge`；长度按字节计算，增大队列预算不能放宽这些协议限制。应用可按策略对 `Backpressure` 退避。普通数据消息超限时可缩小、拆成应用层消息或拒绝；控制帧内容超限时应缩短 payload 或 reason，不要分片控制帧。同一消息的 `MessageTooLarge` 不会因重试恢复；对端或会话关闭后会返回 `WsSendError::Closed`，此后停止发送。新增 `InvalidCloseCode` 会影响穷尽匹配 `WsSendError` 的代码：增加该分支并修正 Close code，不要重试原输入。旧 `try_send` 方法签名不变，但拒绝时仍会丢弃消息；若应用需要保留拒绝消息，可改用 `WsSession::try_send_recoverable` 或 `WsSendQueue::try_send_recoverable`。原先将单条超限消息断言为 `Backpressure` 的测试也需更新。

### 关闭处理与读取错误交付

传输读取错误通过一次 `Some(Err(_))` 交付，后续读取返回 `None`；显式 `close()` 会清除待交付错误，此后 `recv()` 返回 `None`。宿主停服可能直接取消 handler，不保证交付该错误。`WsSession::close()` 可重复调用；如果等待期间取消 close future，可以再次调用重试。通过 `try_send` 排队的 Close 会保留其关闭码和原因；writer 开始处理该帧时会关闭出站队列，后续发送返回 `Closed`，其后的排队消息可能丢弃，等待对端确认的时间受共享关闭 deadline 限制。writer 取出该 Close 前成功的 `try_send` 仍只表示入队。

如果希望在 WebSocket I/O 任务释放资源后停止应用工作，可使用 `WsSession::closed()`。它返回 owned future，因此可与应用提供的、支持取消安全等待的操作一起放入 `tokio::select!`：

```rust,ignore
let ended = session.closed();
tokio::select! {
    _ = ended => session.close().await,
    result = process_next_item() => apply_result(result),
}
```

`process_next_item` 和 `apply_result` 是由应用提供的占位函数。`closed()` 完成表示两个 WebSocket I/O 任务都已释放资源；它不表示 Close 帧已送达对端，也不表示 handler、业务工作或应用启动的任务已结束。如果 `ended` 分支获胜，调用 `close()` 会丢弃尚未读取的排队消息。必须继续的工作应先取得所需输入，再由应用单独管理。

### 分别设置入站与写入期限

`idle_timeout` 为兼容旧调用，仍会同时设置读帧等待、入站通道交付、`WsSession::recv()` 等待和普通写操作期限。需要分开配置时，先调用 `idle_timeout`，再调用 `write_timeout`；如果顺序相反，后调用的 `idle_timeout` 会把写期限也改回相同值。入站 `idle_timeout` 和出站 `write_timeout` 各自默认 60 秒，必须为正且能构造 Tokio deadline。每次普通出站发送及通知触发的 flush 都使用一个从操作开始计算的 `write_timeout` 完成期限；入站消息和无关队列通知不会重置期限。它限制操作等待，不检测字节级进度。超时后 writer 关闭队列、设置共享关闭 deadline、取消会话并丢弃 sink，不会重试该 sink，也不保证 Close 帧能送达。Close 握手仍受共享停服期限约束。期限依赖 Tokio 协作式调度，不能中止不让出执行权的同步代码、`spawn_blocking` 工作或应用自行启动的任务。

```rust
use std::time::Duration;
use qubit_web::WsUpgradePolicy;

let policy = WsUpgradePolicy::new()
    .idle_timeout(Duration::from_secs(600))
    .write_timeout(Duration::from_secs(10));
policy.validate().expect("valid WebSocket policy");
```

这个顺序表示入站等待最长十分钟，普通写操作最长十秒。`Duration::ZERO` 返回 `WsPolicyError::ZeroLimit`；不可表示的入站期限返回 `WsPolicyError::IdleTimeoutTooLarge`，不可表示的写期限返回 `WsPolicyError::WriteTimeoutTooLarge`。新增错误变体会影响穷尽匹配 `WsPolicyError` 的代码；请增加对应分支。旧 `idle_timeout` 调用及其组合行为保持源码兼容。

### 读取最终终止原因

若要在资源回收后读取终止分类，可先创建并等待 `closed()` future，再调用 `termination()`：

```rust
let ended = session.closed();
ended.await;
let cause = session.termination();
```

发布前查询结果为 `None`；`closed()` 就绪后必为 `Some(...)`，重复读取保持不变。多个原因竞争时，以最先成功记录的原因为准；并发场景由状态锁决定先后。`PeerClose` 只表示 reader 读到了对端 Close 帧，不代表关闭握手已经完成或帧已送达；`IoEnded` 是兜底分类，不代表操作成功。旧 `recv()` 行为不变，读取错误至多交付一次。关闭码 1001 的固定文本分别为：空闲超时 `idle timeout`、服务停服 `server shutdown`、本地关闭或 handler 清理 `session closed`。

如果要在 WebSocket I/O 结束后停止可取消的业务操作，可等待 `WsSession::closed()`。它返回 owned future，因此不借用 session，可以和应用操作一起 select：

```rust,ignore
let ended = session.closed();
tokio::select! {
    _ = ended => session.close().await,
    result = process_next_item() => apply_result(result),
}
```

`process_next_item` 和 `apply_result` 由应用实现。`ended` 就绪后调用 `close()` 会清理尚未读取的入站消息。该通知只表示两个 I/O 任务已释放资源，不表示 Close 帧已送达、handler 或业务工作已完成，也不会停止应用另行启动的任务。必须继续的工作应先接管所需输入，再由应用独立管理。

`WsUpgradePolicy::validate()` 按最终配置字段值校验；同一 setter 后续设置的值会覆盖此前的值。`max_connections` 和 `inbound_queue_limits` 的消息条数范围都是 `1..=tokio::sync::Semaphore::MAX_PERMITS`：零值返回 `WsPolicyError::ZeroLimit`；连接数超过上限返回 `WsPolicyError::ConnectionLimitTooLarge`，入站条数超过上限返回 `WsPolicyError::InboundQueueLimitTooLarge`。入站字节预算也必须为正。穷尽匹配 `WsPolicyError` 的调用方应增加 `InboundQueueLimitTooLarge`、`IdleTimeoutTooLarge` 和 `WriteTimeoutTooLarge` 分支，或使用兜底分支。无效策略会使 `on_upgrade` 返回 HTTP 500，不能完成升级。例如，先设为零、再修正为 1 后，校验通过：

```rust,ignore
assert!(WsUpgradePolicy::new()
    .max_connections(0)
    .max_connections(1)
    .validate()
    .is_ok());
```

### 按症状排查

| 现象 | 检查方式 |
| --- | --- |
| 过载时客户端等待或连接失败 | 检查该实例的 transport 额度和系统 backlog。accept 之前不会有保证的 503。 |
| 请求体超过上限但仍成功 | 对 Controller `short` 路由，确认 handler/extractor 实际读取请求体，并检查是否用 `with_http_limits` 替换成了更大的预算。对原生 Axum 路由，在该分支安装 `RequestLimitLayer`，并确认请求体被读取。 |
| SSE 在普通请求期限到达时关闭 | 从该流式分支移除 `RequestLimitLayer`，改用 `SseConnectionPolicy` 的连接策略。 |
| 慢客户端没有立即观察到短响应超时 | 响应头发出后，期限会释放应用响应体和短请求许可；只有传输再次轮询时才能返回 body error。启用的响应体诊断事件会在期限到达时发出，无需等待再次轮询。它不会更改响应状态或关闭连接；传输连接由独立策略管理。 |
| WS 建立后 `active_sessions()` 仍为 0 | 调用 `WsUpgradePolicy::on_upgrade` 并传入服务的 `ServerContext`；原生 Axum upgrade 不属于受管会话统计。 |
| `WsUpgradePolicy::validate()` 报告连接数或入站队列配置无效 | 检查最终的 `max_connections` 和 `inbound_queue_limits`：零值对应 `WsPolicyError::ZeroLimit`；连接数超上限对应 `ConnectionLimitTooLarge`；入站条数超 `tokio::sync::Semaphore::MAX_PERMITS` 对应 `InboundQueueLimitTooLarge`；入站字节预算必须为正。修正设置后重新校验；无效策略不能升级。 |
| 入站负载下 WebSocket 以 `1013` 关闭 | [入站容量与关闭码 1013](#入站容量与关闭码-1013)：应用可能没有及时调用 `WsSession::recv()`，也可能已用尽累计入站 payload 预算。默认每连接最多排队 64 条消息和 1 MiB；通道满时等待至 `idle_timeout`，字节预算不足时立即关闭。使用 `inbound_queue_limits` 调整字节预算，持续读取消息，并在接收后将较长处理交给应用任务。 |
| WebSocket 写入停滞 | [分别设置入站与写入期限](#分别设置入站与写入期限)：普通写操作由 `write_timeout` 限时；不保证 Close 送达。 |
| WebSocket 发送被拒绝 | [控制帧与不可重试的拒绝](#控制帧与不可重试的拒绝)及[出站预算与有界重试](#出站预算与有界重试)：区分永久输入/大小错误与临时 `Backpressure`。 |
| 配置解析失败 | 查看 `ConfigOptionsError::field()`，检查地址、正数限额/期限、处于 `1..=tokio::sync::Semaphore::MAX_PERMITS` 的并发容量和整数类型。容量错误会指向 `http.max_concurrent_requests` 或 `transport.max_connections`，错误文本不会包含配置值。 |
| HTTPS/WSS 无法连接 | 检查证书链、私钥匹配和客户端信任；TLS 阶段失败时请求还没进入 HTTP 路由。 |
| 关闭或等待对端确认超过预期 | [关闭处理与读取错误交付](#关闭处理与读取错误交付)： 检查 shutdown timeout，并确认 handler/流生产者会响应取消。 |

`WebServerError` 通过 `std::error::Error::source()` 暴露保留的 socket 错误。默认 `Display` 和 `Debug` 只显示错误类别；需要排查绑定或 accept 故障时，再由调用方显式检查 `source()`。

继续阅读[英文指南](user_guide.md)、[中文版 README](../README.zh_CN.md)、[API 文档](https://docs.rs/qubit-web)和[文档索引](README.md)，查看相关指南与调查记录。

## 期限与对端地址

本 crate 的超时使用 Tokio 协作式取消。不让出执行权的同步操作会延迟超时检查和清理，handler 也可能在期限之后仍成功完成。取消等待不会停止已经运行的 `spawn_blocking` 任务或应用自行启动的工作。JSON 字节和结构限额不限制用户 `Serialize` 或 `Deserialize` 实现的 CPU 时间。CPU 密集或阻塞工作应由应用设置独立并发预算，并放到合适的执行资源；需要强制终止时使用进程隔离。取消配合、业务副作用和脱离请求的任务由应用负责。

每个 HTTP/HTTPS 请求都带有 Axum `ConnectInfo<SocketAddr>`，值为 accept 得到的 TCP 对端；同一 HTTP/2 连接上的流共享该地址。使用反向代理时，对端会是代理。服务不会信任或转换 Forwarded 等请求头，该地址也不是经过认证的用户身份。只有应用配置了可信代理策略后，才应解析转发地址。通过 `oneshot` 直接调用 Router 时没有传输层对端，因此测试要显式插入扩展：

```rust
let mut request = axum::http::Request::new(axum::body::Body::empty());
let peer: std::net::SocketAddr = "127.0.0.1:12345".parse().unwrap();
request.extensions_mut().insert(axum::extract::ConnectInfo(peer));
```

handler 可通过 `async fn handler(axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>) -> String { peer.to_string() }` 提取地址。
