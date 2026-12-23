# zap-logstash

[![ci](https://github.com/cg831344/zap-logstash/actions/workflows/ci.yml/badge.svg)](https://github.com/cg831344/zap-logstash/actions/workflows/ci.yml)

把 [Uber Zap](https://github.com/uber-go/zap) 的结构化日志以**异步、批量、可重连**的方式，通过 TCP JSON Lines 发送到 Logstash TCP Input，默认兼容 Elasticsearch 6.8。

- 保留 Zap 原有 API 和字段类型，`zap.New(client.Core(level))` 即可使用。
- 业务日志调用只做内存入队，不执行网络写入。
- 有界内存队列、批量发送、断线自动重连（指数退避）。
- **根节点字段稳定**：默认把动态字段以 logfmt 形式写进 `message`，ES Mapping 不会随业务字段增长。

> **投递语义（请务必阅读）**：本库是**尽力而为**的异步传输。`Write` 或 `Sync` 成功只表示数据已交给本机 TCP 套接字，**不代表 Logstash 已解析，更不代表 Elasticsearch 已持久化**。日志在发送前只存在于内存中，进程崩溃或被强杀时，尚未发送的日志会丢失。详见[可靠性边界](#可靠性边界)。

## 目录

1. [架构](#架构)
2. [环境要求与安装](#环境要求与安装)
3. [快速开始](#快速开始)
4. [Logstash 配置](#logstash-配置)
5. [字段模式：inline / object / flat](#字段模式inline--object--flat)
6. [PromoteFields、ExcludeFields 与 StaticFields](#promotefieldsexcludefields-与-staticfields)
7. [Config 字段与默认值](#config-字段与默认值)
8. [队列满时的三种策略](#队列满时的三种策略)
9. [批量、重连、超时与 TLS](#批量重连超时与-tls)
10. [Sync 与 Close](#sync-与-close)
11. [Stats 运行指标](#stats-运行指标)
12. [可靠性边界](#可靠性边界)
13. [Elasticsearch Mapping](#elasticsearch-mapping)
14. [测试与 Benchmark](#测试与-benchmark)
15. [已知限制](#已知限制)

## 架构

```text
Application
   |
   v
Zap Logger
   |
   v
zapcore.Core 装饰器（core.go）
   |  - 记录 logger.With() 的上下文字段
   |  - 合并每次 Info()/Error() 传入的字段
   |  - 按 FieldMode 路由字段
   v
JSON 编码器（encoder.go, field_encoder.go）
   |  - 根节点只输出固定字段和允许提升的字段
   |  - 默认把普通字段编码为 logfmt 并拼进 message
   v
异步 Writer（async_writer.go）
   |  - 复制字节、有界队列、批量
   v
TCP 客户端（tcp_client.go）
   |  - 惰性连接、write-all、重连退避
   v
Logstash TCP Input (codec => json_lines)  -->  Elasticsearch
```

为什么不只是实现一个 `WriteSyncer`？`WriteSyncer` 拿到的是编码后的字节，已经无法区分 `message`、`zap.String("order_id", "123")` 和 `logger.With()` 的上下文字段。所以本库实现了一个轻量的 `zapcore.Core`，在字段还是结构化数据时完成路由。没有 fork Zap，也没有修改 Zap。

## 环境要求与安装

- Go 1.22 及以上。
- 依赖 [`go.uber.org/zap`](https://github.com/uber-go/zap) v1.28.0 及以上，没有其他直接依赖。
- Logstash 任意支持 `tcp` input 和 `json_lines` codec 的版本；默认 Mapping 面向 Elasticsearch 6.8。

```bash
go get github.com/cg831344/zap-logstash
```

## 快速开始

```go
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	logstash "github.com/cg831344/zap-logstash"
)

func main() {
	// New 只校验配置并启动后台 goroutine，不连接 Logstash。
	// Logstash 暂时不可用不会导致初始化失败。
	client, err := logstash.New(logstash.Config{
		Address: "127.0.0.1:5000",
		AppName: "order-service",
		HostIP:  "172.16.1.10", // 可选；由调用方明确指定，不会自动猜测

		FieldMode:     logstash.FieldModeInline,
		PromoteFields: []string{"trace_id"},
	})
	if err != nil {
		panic(err) // 只有配置错误才会到这里
	}

	logger := zap.New(client.Core(zapcore.InfoLevel))

	logger.Info("order created",
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
	)

	// ... 服务主循环 ...

	// 优雅关闭：先停止接收业务请求，再 Sync，最后 Close。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	if err := logger.Sync(); err != nil {
		fmt.Fprintln(os.Stderr, "sync:", err)
	}
	if err := client.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "close:", err)
	}
}
```

可编译的完整示例见 [`examples/basic/main.go`](examples/basic/main.go)。

上面那条日志到达 Logstash 时是：

```json
{"@timestamp":"2026-12-23T15:00:00+08:00","level":"INFO","appname":"order-service","hostip":"172.16.1.10","trace_id":"abc123","message":"order created amount=100 order_id=123"}
```

每条记录是一行 JSON，以 `\n` 结束。

### 常用 API

```go
func New(cfg Config) (*Client, error)

func (c *Client) Core(level zapcore.LevelEnabler) zapcore.Core // level 为 nil 时使用 Config.Level
func (c *Client) NewLogger(level zapcore.LevelEnabler, opts ...zap.Option) *zap.Logger
func (c *Client) WriteSyncer() zapcore.WriteSyncer // 仅传输层，配合自定义 Encoder 使用
func (c *Client) Sync() error
func (c *Client) SyncContext(ctx context.Context) error
func (c *Client) Close() error
func (c *Client) CloseContext(ctx context.Context) error
func (c *Client) Stats() Stats
func (c *Client) Config() Config // 生效的配置（已填充默认值）的副本
```

`NewLogger` 只是 `zap.New(c.Core(level), opts...)` 的简写。需要把日志同时写到别处时，用 `Core` 配合 `zapcore.NewTee`。

## Logstash 配置

[`integration/logstash.conf`](integration/logstash.conf)：

```ruby
input {
  tcp {
    id    => "go-zap-tcp"
    host  => "0.0.0.0"
    port  => 5000
    codec => json_lines
  }
}

output {
  elasticsearch {
    hosts => [ "http://elasticsearch:9200" ]
    index => "app-logs-%{+YYYY.MM.dd}"
  }
}
```

Logstash TCP Input 按行读取，`json_lines` 把每一行解析成一个事件，所以客户端必须一条 JSON 一行。

## 字段模式：inline / object / flat

`Config.FieldMode` 决定**未被提升**的动态字段写到哪里。三种模式下固定字段（`@timestamp`、`level`、`appname`、`hostip`、`message`）和被提升的字段都在根节点。

同一条日志：

```go
logger.Info("order created",
	zap.String("trace_id", "abc123"),
	zap.String("order_id", "123"),
	zap.Int("amount", 100),
	zap.String("customer_name", "Zhang San"),
)
```

| FieldMode | 输出 | 适用场景 |
|---|---|---|
| `FieldModeInline`（默认） | `"message":"order created amount=100 customer_name=\"Zhang San\" order_id=123"` | ES 6.8，Mapping 最稳定 |
| `FieldModeObject` | `"message":"order created","fields":{"amount":100,"customer_name":"Zhang San","order_id":"123"}` | 想在 `_source` 里保留结构化字段，但不需要按字段查询 |
| `FieldModeFlat` | `"amount":100,"customer_name":"Zhang San","order_id":"123"` 在根节点 | 仅用于兼容已有 Schema |

### inline（默认）

动态字段按 **key 字典序** 排序后，以 logfmt 的 `key=value` 形式追加到 `message`：

```json
{
  "@timestamp": "2026-12-23T15:00:00+08:00",
  "level": "INFO",
  "appname": "order-service",
  "hostip": "172.16.1.10",
  "trace_id": "abc123",
  "message": "order created amount=100 customer_name=\"Zhang San\" order_id=123 success=true"
}
```

- 简单值不加引号；包含空格、`=`、引号、反斜杠、换行、控制字符或非法 UTF-8 的值会加引号并转义（与 [go-logfmt](https://github.com/go-logfmt/logfmt) 的规则一致），外层 JSON 不会被破坏。
- 没有动态字段时 `message` 保持原样，不会多出空格。
- 各类型的写法：字符串原样；数字和布尔为可读文本；时间为 RFC3339Nano；`time.Duration` 为 Go 的时长字符串（如 `1.5s`、`1h30m0s`）；`[]byte`（`zap.Binary`）为 base64；对象、数组和 `zap.Any` 的复合值为紧凑 JSON。
- `zap.Namespace("http")` 之后的字段写成 `http.key=value`。
- **限制**：inline 中的 `order_id=123` 只是 `message` 字符串的一部分，不能像独立字段那样做精确 term 查询、数值范围查询或聚合。需要这些能力时把该字段加入 `PromoteFields`。

本库没有直接依赖 go-logfmt：它按 Go 类型分派，无法一一对应 Zap 的字段类型，并且会拒绝含空格等字符的 key。这里实现了一个小型内部编码器，转义规则与之一致。

### object

动态字段放在 `Config.FieldsKey`（默认 `fields`）指定的对象里，字段类型保持不变。没有动态字段时不输出该对象。

```json
{
  "message": "order created",
  "fields": {
    "amount": 100,
    "customer_name": "Zhang San",
    "order_id": "123"
  }
}
```

推荐的 ES 6.8 Mapping 是普通 `object` 加 `enabled: false`：内容会保留在 `_source` 中，但**不会被索引，不能查询或聚合**。它不是 ES 的 `nested` 类型。ES 7.3 及以上也可以使用 `flattened` 类型，两者的区别见[Elasticsearch Mapping](#elasticsearch-mapping)。

### flat

动态字段直接出现在根节点。**警告：** 每一个新的字段名都会让 ES 的动态 Mapping 增长，可能触发 `index.mapping.total_fields.limit`（默认 1000）并导致写入失败。只为兼容已有 Schema 使用。

无论哪种模式，动态字段都不能覆盖固定字段、`StaticFields`、已启用的 Encoder 字段或 `FieldsKey`。在 flat 模式下，key 冲突的字段会被改为追加到 `message`，而不是写到根节点。

## PromoteFields、ExcludeFields 与 StaticFields

### PromoteFields：把少量字段提升到根节点

```go
PromoteFields: []string{"trace_id"},
```

- 命中的字段作为独立的根字段输出，保留原始类型，三种 FieldMode 下都生效。
- 只匹配顶层的 Zap 字段；`zap.Namespace` 里的同名字段不会被提升。
- **白名单必须小而稳定**，并且这些字段要预先定义在 ES Mapping 中。不要把用户 ID、订单 ID 之类的临时字段加进去。
- 固定字段名、`FieldsKey`、已启用的 Encoder 字段名和 `StaticFields` 的 key 不能出现在白名单中，否则 `New` 返回错误。

### ExcludeFields：排除敏感字段

```go
ExcludeFields: []string{"password", "token", "access_token"},
```

- 按字段 key 匹配，**大小写不敏感**；对上下文字段和单条日志的字段都生效。
- 如果命中的是一个 `zap.Namespace`，整个命名空间下的字段都会被丢弃。
- **只过滤顶层的 Zap 字段。** `zap.Object`、`zap.Any` 等传入的对象内部深层 key 不会被过滤。
- 默认不排除任何字段，也不会自动猜测哪些是敏感字段。敏感字段过滤不能代替"不要记录密码、密钥和令牌"。

### StaticFields：每条日志都带的固定字段

```go
StaticFields: map[string]any{"env": "prod", "region": "cn-north"},
```

按 key 排序后输出在固定字段之后、`message` 之前。值应当是不可变的标量，因为所有记录共享同一个值。key 不能与固定字段、`FieldsKey`、已启用的 Encoder 字段或 `PromoteFields` 重名。

### logger.With()

```go
logger = logger.With(zap.String("tenant", "acme"))
logger.Info("request handled", zap.Int("status", 200))
// message: request handled status=200 tenant=acme
```

上下文字段出现在每一条日志中。同名时**单条日志的字段覆盖上下文字段，以最后一次出现为准**：

```go
logger.Info("m", zap.String("k", "first"), zap.String("k", "second")) // message: m k=second
```

## Config 字段与默认值

`Config` 中每个可选字段的零值都表示"使用默认值"，所以最小配置只需要 `Address` 和 `AppName`。`DefaultConfig()` 返回一份所有默认值都已填好的配置，方便在其基础上修改。

### 连接与标识

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `Address` | `string` | **必填** | Logstash TCP Input 的 `host:port` |
| `AppName` | `string` | **必填** | 写入每条记录的 `appname` |
| `HostIP` | `string` | 空 | 写入 `hostip`，必须是合法 IP 字面量；为空时不输出该字段 |
| `TLSConfig` | `*tls.Config` | `nil` | 非 `nil` 时启用 TLS |

`HostIP` 由调用方明确配置，本库不会自动探测"外网 IP"，因为多网卡环境下很容易选错。

### 字段与编码

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `FieldMode` | `FieldMode` | `FieldModeInline` | `inline` / `object` / `flat` |
| `FieldsKey` | `string` | `"fields"` | object 模式下承载动态字段的对象名 |
| `StaticFields` | `map[string]any` | 空 | 每条记录都输出的额外根字段 |
| `PromoteFields` | `[]string` | 空 | 提升到根节点的动态字段白名单 |
| `ExcludeFields` | `[]string` | 空 | 永不输出的动态字段，大小写不敏感 |
| `EncoderConfig` | `*zapcore.EncoderConfig` | `nil` | 自定义记录的可选部分，见下文 |
| `Level` | `zapcore.LevelEnabler` | `zapcore.InfoLevel` | `Core(nil)` 使用的最低级别 |

`New` 会复制 `PromoteFields`、`ExcludeFields`、`StaticFields` 和 `TLSConfig`，之后修改调用方手里的值不会影响 Client。

#### EncoderConfig

从 `DefaultEncoderConfig()` 出发，修改需要的那几项：

```go
enc := logstash.DefaultEncoderConfig()
enc.CallerKey = "caller"
cfg.EncoderConfig = &enc

logger := client.NewLogger(zapcore.InfoLevel, zap.AddCaller())
```

生效的字段：

- `NameKey`、`CallerKey`、`FunctionKey`、`StacktraceKey`：设置后输出对应的可选字段（`caller` 和 `function` 需要给 logger 加 `zap.AddCaller()`，堆栈需要 `zap.AddStacktrace`）。**这些 key 也要加到 ES Mapping 里。**
- `EncodeTime`、`EncodeDuration`、`EncodeCaller`、`EncodeName`、`NewReflectedEncoder`：替换默认的值编码方式。

固定不变的部分：

- `TimeKey`、`LevelKey`、`MessageKey` 固定为 `@timestamp`、`level`、`message`，只能留空或设为这些值。
- 级别始终大写（`INFO`、`WARN`、`ERROR`……），`EncodeLevel` 不生效。
- 每条记录始终是以 `\n` 结束的单行 JSON，`SkipLineEnding` 和 `LineEnding` 不生效。

默认值：时间为 RFC3339Nano（带本地时区偏移，如 `2026-12-23T15:00:00.123+08:00`）；object 和 flat 模式下 `time.Duration` 为纳秒整数（与 Zap 默认一致），可用 `EncodeDuration` 改成 `zapcore.StringDurationEncoder`。

### 队列与批量

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `QueueSize` | `int` | `10000` | 队列中最多等待的记录条数 |
| `QueueFullPolicy` | `QueueFullPolicy` | `QueueFullDropNewest` | 队列满时的策略 |
| `EnqueueTimeout` | `time.Duration` | `1s` | `block` 策略等待空位的最长时间 |
| `BatchSize` | `int` | `100` | 每批最多的记录条数 |
| `MaxBatchBytes` | `int` | `262144`（256 KiB） | 每批的最大字节数 |
| `FlushInterval` | `time.Duration` | `1s` | 未凑满的批最多等待多久 |
| `MaxRecordBytes` | `int` | `1048576`（1 MiB） | 单条记录的上限 |

### TCP 与关闭

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `DialTimeout` | `time.Duration` | `3s` | 建连超时，含 TLS 握手 |
| `WriteTimeout` | `time.Duration` | `5s` | 写完一批的超时 |
| `KeepAlive` | `time.Duration` | `30s` | TCP keep-alive 周期 |
| `ReconnectInterval` | `time.Duration` | `1s` | 首次重连前的等待 |
| `ReconnectMaxInterval` | `time.Duration` | `30s` | 重连等待的上限 |
| `ShutdownTimeout` | `time.Duration` | `5s` | `Close` 排空队列的最长时间 |
| `SyncTimeout` | `time.Duration` | `5s` | `Sync` 的最长时间 |
| `OnError` | `func(error)` | `nil` | 连接或写入失败时的回调 |

校验规则：`Address`、`AppName` 必填；所有容量和超时必须大于 0（0 表示取默认值），负数返回错误；`ReconnectMaxInterval` 显式设置时不能小于 `ReconnectInterval`。所有错误都形如 `logstash: Config.<字段名> ...`，方便定位。

## 队列满时的三种策略

`Write` 永远不会因为队列满而向 Zap 报错：按 `WriteSyncer` 的约定，被丢弃的记录仍然返回 `len(p), nil`，丢弃情况通过 `Stats` 暴露。

| `QueueFullPolicy` | 队列满时 | 计数 |
|---|---|---|
| `QueueFullDropNewest`（默认） | 丢弃正在写入的新记录，立即返回 | `DroppedQueueFull` |
| `QueueFullBlock` | 最多等待 `EnqueueTimeout`；超时后丢弃正在写入的记录 | `DroppedQueueFull` |
| `QueueFullDropOldest` | 淘汰队列中最旧的记录，把新记录入队 | `DroppedOldest` |

- `block` 提供的是背压，不是不丢日志：Logstash 长时间不可用时，日志调用会每次阻塞到 `EnqueueTimeout`。没有提供无限等待的选项。
- 队列由一个互斥锁保护，三种策略的判定与后台取记录是原子的，不会出现多个 goroutine 同时读写造成的丢失竞态。

队列能接受的记录数是 `QueueSize` 加上后台正在组装的那一批（最多 `BatchSize` 条）。内存上限约为 `QueueSize × MaxRecordBytes`，按默认值约 10 GiB——这是最坏情况，实际取决于日志的平均大小。

## 批量、重连、超时与 TLS

### 批量

后台只有一个 goroutine 写入一条连接，批内保持入队顺序。以下任一条件满足时发送一批：

- 记录条数达到 `BatchSize`；
- 再加一条就会超过 `MaxBatchBytes`；
- 第一条记录入队后已经过去 `FlushInterval`；
- 调用了 `Sync`。

单条记录本身超过 `MaxBatchBytes` 时（但不超过 `MaxRecordBytes`），它会被单独作为一批发送，不会无限等待。每条记录严格是一行完整的 JSON，不会与相邻记录粘连或被截断。

### 连接与重连

- **惰性连接**：`New` 不连接。第一批记录就绪时才拨号，所以 Logstash 暂时不可用不影响服务启动。
- 连接断开或拨号失败后，保留当前批次，按指数退避重试：从 `ReconnectInterval` 开始，每次失败后翻倍，最大 `ReconnectMaxInterval`，并附加最多 20% 的随机抖动。一次成功写入后回到初始值。
- 拨号有超时；写操作设置 deadline，并处理部分写入（分多次写完同一批）。
- **对端关闭的检测**：Logstash 关闭连接（例如重启）后，本机内核仍会接受写入，但数据不会被送达，而且要到下一次写入才会报错。为避免这样静默丢失一批，每条连接上都有一个 goroutine 在读取：对端一关闭，连接立即被丢弃，下一批会通过新连接发送。
- 失败的批次会重试到成功为止，重试可能造成**重复记录**。

### TLS

```go
cfg.TLSConfig = &tls.Config{
	RootCAs: pool, // 信任的 CA；为 nil 时使用系统根证书
}
```

默认进行正常的证书校验，本库不会自行设置 `InsecureSkipVerify`。只有调用方显式设置时才会跳过校验，不建议这样做。`ServerName` 为空时自动使用 `Address` 中的主机名。

### OnError

```go
OnError: func(err error) {
	metrics.Incr("logstash.errors")
},
```

拨号和写入失败时调用。回调在独立的 goroutine 上执行，**不会拖慢发送**：回调来不及处理时，多余的错误会被丢弃并计入 `Stats.ErrorsDropped`。回调不要通过使用本 Client 的 logger 记录日志，否则会造成递归。

## Sync 与 Close

这三个概念互不相同：

| 方法 | 作用 |
|---|---|
| `Sync()` / `SyncContext(ctx)` | 等待调用之前已入队的记录全部写完（或被丢弃），受 `SyncTimeout` 或 `ctx` 限制。会立即触发未凑满的批发送。 |
| `Close()` | 停止接收新记录，在 `ShutdownTimeout` 内尽力排空队列，然后关闭连接和后台 goroutine。 |
| `CloseContext(ctx)` | 同 `Close`，由调用方的 context 决定等待多久。 |

正确的关闭顺序：

```go
// 1. 停止接收业务请求，不再产生新日志
// 2. 通过 logger 同步
_ = logger.Sync()
// 3. 关闭客户端
_ = client.Close()
```

- 不要先 `Close` 再调用 `logger.Sync()`。
- `Close` 之后写入返回 `ErrClosed`。
- `Close` 可以重复调用，也可以并发调用，结果一致。
- `Close` 超时返回 `ErrCloseTimeout`（可用 `errors.Is` 判断）。此时后台 goroutine 已被强制停止，尚未发送的记录被丢弃并计入 `Stats.DroppedShutdown`，不会留下后台 goroutine。

`Sync` 的返回值：

| 结果 | 含义 |
|---|---|
| `nil` | 调用之前入队的记录都已交给本机 TCP 套接字 |
| `ErrSyncTimeout` | 等待超时，记录仍在队列中，之后可能还会发送 |
| `ErrSyncDropped` | 调用之前入队的记录中有一部分被丢弃（例如被 `drop_oldest` 淘汰） |
| `ErrClosed` | Client 已关闭，并且有待发送的记录被丢弃 |

所有错误都可以用 `errors.Is` 判断；带超时的错误同时包装了对应的 `context` 错误。

## Stats 运行指标

`client.Stats()` 返回一份计数器快照，任意 goroutine 都可以安全读取。各字段是独立采样的，不保证整体一致。

| 字段 | 含义 |
|---|---|
| `Enqueued` | 进入队列的记录数（不含入队前就被拒绝的记录） |
| `SentRecords` / `SentBytes` / `SentBatches` | 已交给 TCP 套接字的记录数、字节数、批次数 |
| `DroppedQueueFull` | 因队列满而丢弃的记录数（`drop_newest`，或 `block` 等待超时） |
| `DroppedOldest` | 被 `drop_oldest` 淘汰的记录数 |
| `DroppedOversize` | 超过 `MaxRecordBytes` 的记录数 |
| `DroppedClosed` | `Close` 开始后尝试写入的记录数 |
| `DroppedShutdown` | `Close` 超时后被丢弃的记录数 |
| `Reconnects` | 首次连接尝试之后的拨号次数 |
| `WriteErrors` | 写入失败的次数（同一批多次失败会多次计数） |
| `RetriedBatches` | 写入失败后需要重发的批次数（每批只计一次）；这些批次可能产生重复记录 |
| `ErrorsDropped` | 因 `OnError` 回调忙而未交付的错误数 |
| `QueueLength` / `QueueCapacity` | 队列中等待的记录数 / `QueueSize`。不含正在组装或写入的那一批 |
| `Connected` | 当前是否已建立连接 |
| `LastError` | 最近一次拨号或写入失败的错误文本 |

## 可靠性边界

本库使用内存队列和 TCP，**无法做到端到端的可靠投递，也不承诺 exactly-once**。

- TCP 写入成功只代表本机内核接受了数据，**不代表 Logstash 已解析，更不代表 Elasticsearch 已持久化**。Logstash 与本库之间没有应用层 ACK。
- 进程崩溃或被强制终止（`kill -9`、OOM）时，内存队列中尚未发送的日志会丢失。
- 网络断开时，发送端无法判断某条记录是否已被 Logstash 接收。
- 失败的批次会保留并在重连后重试，重试**可能产生重复记录**；如果不重试，则会丢失记录。本库选择重试。
- Logstash 主动关闭连接的瞬间，如果正好有一批数据在写入，这一批仍然可能丢失；连接空闲后再关闭的情况可以被检测到。
- Logstash 自身在把事件写入 Elasticsearch 之前，也会因为重启而丢失尚未持久化的事件，这部分不在本库的控制范围内。

如果要求断线或进程崩溃期间尽量不丢日志，需要另外设计磁盘持久化队列，这不属于当前版本的范围。

## Elasticsearch Mapping

inline 和 object 模式下，ES Mapping 只需要维护固定的几个字段：`@timestamp`、`level`、`appname`、`hostip`、`message`，以及实际使用时才需要的 `trace_id` 等提升字段和 object 模式下的 `fields`。业务代码新增动态字段不会改变 Mapping。

### inline 模式（ES 6.8）

```json
{
  "mappings": {
    "properties": {
      "@timestamp": { "type": "date" },
      "level":      { "type": "keyword" },
      "appname":    { "type": "keyword" },
      "hostip":     { "type": "ip" },
      "trace_id":   { "type": "keyword" },
      "message":    { "type": "text" }
    }
  }
}
```

没有配置 `PromoteFields: ["trace_id"]` 时不需要 `trace_id`。inline 中的 `order_id=123` 只存在于 `message` 中，不能当独立字段查询。

可直接使用的索引模板见 [`integration/elasticsearch/inline-template.json`](integration/elasticsearch/inline-template.json)（ES 6.x 的模板把属性放在 `_doc` 类型下；6.7 起也接受上面这种不带类型的写法）：

```bash
curl -X PUT 'http://localhost:9200/_template/app-logs' \
  -H 'Content-Type: application/json' \
  --data-binary @integration/elasticsearch/inline-template.json
```

模板设置了 `"dynamic": false`：未知字段会保存在 `_source` 中但不会被索引，避免动态 Mapping 意外增长。

### object 模式（ES 6.8）

```json
{
  "mappings": {
    "properties": {
      "@timestamp": { "type": "date" },
      "level":      { "type": "keyword" },
      "appname":    { "type": "keyword" },
      "hostip":     { "type": "ip" },
      "trace_id":   { "type": "keyword" },
      "message":    { "type": "text" },
      "fields": {
        "type": "object",
        "enabled": false
      }
    }
  }
}
```

模板见 [`integration/elasticsearch/object-template.json`](integration/elasticsearch/object-template.json)。

ES 6.8 没有 `flattened` 类型，推荐用普通 `object` 加 `enabled: false` 代替。`enabled: false` 让 ES 跳过对象内容的解析，这样：

- `fields` 内部可以存放任意 JSON 字段。
- Elasticsearch 不会为内部字段创建 Mapping。
- 不会因为业务动态字段导致 Mapping 膨胀。
- 原始 JSON 仍然保存在 `_source` 中，在 Kibana 的 Discover 里可以看到。

**缺点：** `fields` 内部的数据不能通过 ES 查询、聚合或排序，只能从 `_source` 获取。需要按某个字段查询时，把它加入 `PromoteFields`，并预先在 Mapping 中定义。

### ES 7.3+ 的 flattened（可选）

`flattened` 是 Elasticsearch 专门提供的类型，用来避免对象内部大量动态字段造成 Mapping 膨胀。但它**从 Elasticsearch 7.3 才引入，ES 6.8 不支持**：在 6.8 上使用会导致 Mapping 创建失败，所以不能作为默认方案。

在 7.3 及以上的集群上，可以把 `fields` 设置为 `flattened`。Index Template 中的 Mapping 部分：

```json
{
  "mappings": {
    "properties": {
      "@timestamp": { "type": "date" },
      "level":      { "type": "keyword" },
      "appname":    { "type": "keyword" },
      "hostip":     { "type": "ip" },
      "trace_id":   { "type": "keyword" },
      "message":    { "type": "text" },
      "fields":     { "type": "flattened" }
    }
  }
}
```

它把未知 key 的对象作为单个字段处理，但内部值主要按 keyword 方式索引，不能当数值或日期类型使用，不适合数值范围查询和聚合场景。

### 两种方案的区别

| | `object` + `enabled: false`（ES 6.8） | `flattened`（ES 7.3+） |
|---|---|---|
| 内部字段进入 Mapping | 不会 | 不会，整个对象只占一个字段 |
| 随动态字段膨胀 | 不会 | 不会 |
| 原始 JSON 保留在 `_source` | 是 | 是 |
| 内部值是否被索引 | 否 | 是，主要按 keyword 方式 |
| 查询、聚合、排序内部字段 | 均不支持，只能从 `_source` 获取 | 可以按 keyword 方式查询；数值范围查询和聚合不适合 |

## 测试与 Benchmark

```bash
gofmt -l .            # 应当没有输出
go vet ./...
go test ./...
go test -race ./...
go test -bench=. -benchmem ./...
```

测试使用本地 TCP mock server，不依赖真实的 Logstash 或 Elasticsearch，包括 TLS 证书校验、重连、退避、三种队列策略、并发写入、关闭超时和 goroutine 泄漏检查。

在一台 Apple M5 Pro 上的一次 Benchmark 结果（仅供参考，不同机器差异很大）：

| Benchmark | 耗时 | 内存分配 |
|---|---:|---:|
| `EncodeInline`（4 个字段，1 个提升） | ~750 ns/op | 15 allocs |
| `EncodeInlineNoFields` | ~225 ns/op | 1 alloc |
| `Write`（仅入队） | ~17 ns/op | 1 alloc |
| `LoggerInfo`（完整调用路径） | ~760 ns/op | 16 allocs |

### 连接真实的 Logstash

[`integration/docker-compose.yml`](integration/docker-compose.yml) 启动 Logstash 6.8 和 Elasticsearch 6.8：

```bash
docker compose -f integration/docker-compose.yml up -d
go run ./examples/basic          # Ctrl-C 退出并打印 Stats
curl 'http://localhost:9200/app-logs-*/_search?pretty'
```

针对真实 Logstash 运行集成测试：

```bash
ZAP_LOGSTASH_ADDR=127.0.0.1:5000 go test -run TestIntegrationLogstash .
```

## 已知限制

- 没有磁盘持久化队列，没有 exactly-once，没有应用层 ACK。
- 只支持 TCP（可选 TLS）；不支持 UDP、HTTP、Kafka。
- `ExcludeFields` 不递归过滤对象内部的 key。
- `zap.Namespace` 原样传递：同名 key 加上命名空间前缀后比较、合并，但两个同名命名空间本身不会合并，输出中可能出现重复的嵌套对象 key（与 Zap 自身的行为一致）。
- flat 模式下，`zap.Inline` 对象内部的 key 之间不会去重。
- 一条连接、一个后台写入 goroutine：吞吐量受单连接限制。
- 未实现 Logstash 应用层 ACK、自动修改 Elasticsearch Mapping、自动探测本机 IP。

## 许可证

待添加。发布前请选择一种开源许可证并添加 `LICENSE` 文件。
