# zap-logstash

把 [Uber Zap](https://github.com/uber-go/zap) 的结构化日志以**异步、批量、可重连**的方式，通过 TCP JSON Lines 发送到 Logstash TCP Input。索引模板面向 Elasticsearch 6.8。

- 保留 Zap 原有 API 和字段类型，`zap.New(client.Core(level))` 即可使用。
- 业务日志调用只做内存入队，不执行网络写入。
- 有界内存队列（条数和字节数都有上限）、批量发送、断线自动重连（指数退避）。
- **根节点字段稳定**：默认把动态字段以 logfmt-like 的 `key=value` 形式写进 `message`，ES Mapping 不会随业务字段增长。

> **投递语义（请务必阅读）**：本库是**尽力而为**的异步传输。日志调用不会因为传输问题而失败：`Write` 返回成功只表示记录已交给本库，记录仍可能因为队列满或超过大小上限而被丢弃，丢弃情况只在 `Stats` 中可见。`Sync` 成功只表示数据已交给本机 TCP 套接字，**不代表 Logstash 已解析，更不代表 Elasticsearch 已持久化**。日志在发送前只存在于内存中，进程崩溃或被强杀时，尚未发送的日志会丢失。详见[可靠性边界](#可靠性边界)。

> **验证状态**：单元测试使用本地 TCP mock server，在 macOS 和 Linux（Docker 容器，Go 1.22 与 Go 1.27）上运行通过。随仓库提供的 Logstash / Elasticsearch 集成环境**尚未在真实环境中端到端验证**，相关说明都按"待验证"标注，见[连接真实的 Logstash](#连接真实的-logstash尚未验证)。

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
15. [连接真实的 Logstash（尚未验证）](#连接真实的-logstash尚未验证)
16. [已知限制](#已知限制)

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
   |  - 默认把普通字段编码为 logfmt-like 的 key=value 并拼进 message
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
- 运行时只依赖 [`go.uber.org/zap`](https://github.com/uber-go/zap) v1.28.0 及以上；[`go-logfmt`](https://github.com/go-logfmt/logfmt) 只在测试中使用，用来检查 inline 格式的兼容性。
- Logstash 任意支持 `tcp` input 和 `json_lines` codec 的版本。索引模板面向 Elasticsearch 6.8，但**还没有在真实的 Logstash / Elasticsearch 上验证过**。
- 操作系统：Linux 和 macOS（本地测试）。Windows 没有测试过，不在支持范围内。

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

	// 优雅关闭：先停止接收业务请求（不再产生新日志），再 Sync，最后 Close。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	if err := logger.Sync(); err != nil {
		fmt.Fprintln(os.Stderr, "sync:", err)
	}
	// ctx 此时已经结束，所以排空队列的时限要来自一个新的 context。
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.CloseContext(shutdown); err != nil {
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

Logstash TCP Input 按行读取，`json_lines` 把每一行解析成一个事件，所以客户端必须一条 JSON 一行。这是 `json_lines` codec 的定义；实际使用的 Logstash 版本和插件版本的行为还需要在真实环境中确认。

随仓库提供的 [`integration/logstash.conf`](integration/logstash.conf) 包含一段 `mutate` 过滤器，会删除名为 `host` 和 `port` 的事件字段。如果你在 flat 模式下输出了同名的业务字段，它们也会被删除，请先确认这些字段确实是 TCP input 添加的连接信息，或者去掉这段过滤器。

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

动态字段按 **key 字典序** 排序后，以 **logfmt-like** 的 `key=value` 形式追加到 `message`：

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

这里的格式是本库自定义的一个子集，**不是严格的 logfmt**，也不保证与 [go-logfmt](https://github.com/go-logfmt/logfmt) 的输出逐字节相同。它的规则是：

- **key**：只含 ASCII 字母、数字、`_`、`.`、`-` 时原样输出（这也是推荐使用的 key 形式，例如 `order_id`、`http.method`）。其他 key 中的每个这样的字节都写成 `%XX`（大写十六进制），例如 `key with space` → `key%20with%20space`，`错误` → `%E9%94%99%E8%AF%AF`；`%` 本身写成 `%25`，所以这种写法可以还原，不同的 key 也不会变成同一个。空的 key 写成 `%%`。本库不会像 go-logfmt 那样删掉 key 里的特殊字符。
- **值**：非空、不含空格、`=`、`"`、`\`、控制字符和不可打印字符的值原样输出；其他值用双引号包起来，转义只使用 `\"` `\\` `\b` `\f` `\n` `\r` `\t` 和 `\uXXXX`。
- **非法 UTF-8**：值中的非法 UTF-8 字节会被替换成 `\ufffd`（与 Zap 的 JSON 编码器一致），这是唯一不能原样还原的情况。
- 外层 JSON 不会被破坏，记录始终是一行合法的 JSON。

兼容性承诺：对以上格式，go-logfmt v0.6.1 的**解码器**能把 `message` 中的 `key=value` 部分正确读回（测试中有逐项的 round-trip 检查）。读回的 key 是编码后的形式（例如 `key%20with%20space`），需要按上面的规则自行还原。其他 logfmt 解析器（例如 Logstash 的 `kv` filter）没有测试过。

其他行为：

- 没有动态字段时 `message` 保持原样，不会多出空格。
- 各类型的写法：字符串如上；数字和布尔为可读文本；时间为 RFC3339Nano（由 `EncodeTime` 决定）；`time.Duration` 由 `EncodeDuration` 决定，默认是 Go 的时长字符串（如 `1.5s`、`1h30m0s`），与 object / flat 模式一致；`[]byte`（`zap.Binary`）为 base64；对象、数组和 `zap.Any` 的复合值为紧凑 JSON。
- `zap.Namespace("http")` 之后的字段写成 `http.key=value`。
- **限制**：inline 中的 `order_id=123` 只是 `message` 字符串的一部分，不能像独立字段那样做精确 term 查询、数值范围查询或聚合。需要这些能力时把该字段加入 `PromoteFields`。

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

无论哪种模式，动态字段都不能覆盖固定字段、`StaticFields`、已启用的 Encoder 字段或 `FieldsKey`：**这些字段永远优先**。在 flat 模式下，key 与它们冲突的动态字段不会写到根节点，也不会被丢弃，而是改为以 `key=value` 的形式追加到 `message`（与 inline 模式相同的写法）。例如 `zap.String("level", "debug")` 不会覆盖系统日志级别，而是出现在 `message` 中。flat 模式因此仍然有动态 Mapping 增长的风险，不适合把 Mapping 稳定性放在首位的场景。

## PromoteFields、ExcludeFields 与 StaticFields

### PromoteFields：把少量字段提升到根节点

```go
PromoteFields: []string{"trace_id"},
```

- 命中的字段作为独立的根字段输出，保留原始类型，三种 FieldMode 下都生效。
- **只匹配顶层的 Zap 字段。** `zap.Namespace` 里的同名字段属于那个命名空间，不会被提升：

  ```go
  logger.Info("request", zap.String("trace_id", id))                          // 提升为根字段 trace_id
  logger.Info("request", zap.Namespace("http"), zap.String("trace_id", id)) // 不提升，写成 http.trace_id=...
  ```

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

`NameKey`、`CallerKey`、`StacktraceKey` 默认已开启，分别为 `logger`、`caller`、`stacktrace`，与 Zap 的 `NewProductionEncoderConfig()` 相同。字段只在 entry 带有对应值时才输出：logger 使用了 `zap.Named()`、`zap.AddCaller()` 或 `zap.AddStacktrace()`，记录里才会出现相应的字段。三者都没有用到时，记录内容不变，也不会额外采集任何信息。

```go
// caller 字段直接出现在记录中
logger := client.NewLogger(zapcore.InfoLevel, zap.AddCaller())
```

要关闭字段、改字段名或改值的格式，从 `DefaultEncoderConfig()` 出发修改，再传入 `Config.EncoderConfig`。不要从空的 `zapcore.EncoderConfig` 出发，空的 key 会关闭对应的字段：

```go
enc := logstash.DefaultEncoderConfig()
enc.EncodeCaller = zapcore.FullCallerEncoder // 完整路径；默认只保留最后两级目录
cfg.EncoderConfig = &enc
```

把某个 key 设为空字符串（例如 `enc.CallerKey = ""`）即可关闭对应的字段。

生效的字段：

- `NameKey`、`CallerKey`、`StacktraceKey`：默认为 `logger`、`caller`、`stacktrace`，置空即关闭。值分别来自 `zap.Named()`、`zap.AddCaller()`、`zap.AddStacktrace()`。
- `FunctionKey`：默认为空，不输出函数名；设置后输出，同样需要 `zap.AddCaller()`。
- `EncodeTime`、`EncodeDuration`、`EncodeCaller`、`EncodeName`、`NewReflectedEncoder`：替换默认的值编码方式。

启用的 key 是记录根节点的保留字段：不能出现在 `PromoteFields` 或 `StaticFields` 中，否则 `New` 返回配置错误；flat 模式下同名的动态字段会留在 `message` 里，不会写到根节点。要在 ES 中按这些字段查询，需要把它们加入 Mapping，见 [Elasticsearch Mapping](#elasticsearch-mapping)。

从 v0.1.x 升级时注意：这三个 key 以前默认为空。升级后，使用了 `zap.Named()`、`zap.AddCaller()` 或 `zap.AddStacktrace()` 的 logger 会在记录里多出相应的字段；ES Mapping 若是 `dynamic: strict`，需要先加上这些字段，否则写入会被拒绝。

固定不变的部分：

- `TimeKey`、`LevelKey`、`MessageKey` 固定为 `@timestamp`、`level`、`message`，只能留空或设为这些值。
- 级别始终大写（`INFO`、`WARN`、`ERROR`……），`EncodeLevel` 不生效。
- 每条记录始终是以 `\n` 结束的单行 JSON，`SkipLineEnding` 和 `LineEnding` 不生效。

默认值：时间为 RFC3339Nano（带本地时区偏移，如 `2026-12-23T15:00:00.123+08:00`）；`time.Duration` 为 Go 的时长字符串（如 `1.5s`）。**这与 Zap 自身的默认值（纳秒整数）不同**，是为了让 `message` 里的时长可读；`EncodeDuration` 在三种模式下都生效，被提升的字段也遵循它。如果 ES Mapping 中把某个时长字段定义成了数值类型，请设置 `EncodeDuration: zapcore.NanosDurationEncoder`（或 `SecondsDurationEncoder`），否则字符串会导致写入被拒绝。

### 队列与批量

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `QueueSize` | `int` | `10000` | 队列中最多等待的记录条数 |
| `MaxQueueBytes` | `int64` | `67108864`（64 MiB） | 队列中等待记录的总字节数上限（含行尾换行），是内存预算 |
| `QueueFullPolicy` | `QueueFullPolicy` | `QueueFullDropNewest` | 队列满（条数或字节数任一达到上限）时的策略 |
| `EnqueueTimeout` | `time.Duration` | `1s` | `block` 策略等待空位的最长时间 |
| `BatchSize` | `int` | `100` | 每批最多的记录条数 |
| `MaxBatchBytes` | `int` | `262144`（256 KiB） | 每批的最大字节数 |
| `FlushInterval` | `time.Duration` | `1s` | 未凑满的批最多等待多久 |
| `MaxRecordBytes` | `int` | `1048576`（1 MiB） | 单条记录的上限 |

队列的"满"由条数和字节数两个上限共同决定，任何一个先达到都算满。单条记录大于 `MaxQueueBytes` 时永远放不进队列，会立即被丢弃并计入 `Stats.DroppedOversize`，即使使用 `block` 策略也不会等待。`MaxQueueBytes` 约束的是内存，不是吞吐量：只有当平均每条记录大于 `MaxQueueBytes / QueueSize`（默认约 6.5 KiB）时，它才会先于 `QueueSize` 生效。

### TCP 与关闭

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `DialTimeout` | `time.Duration` | `3s` | 建连超时，含 TLS 握手 |
| `WriteTimeout` | `time.Duration` | `5s` | 写完一批的超时 |
| `KeepAlive` | `time.Duration` | `30s` | TCP keep-alive 周期 |
| `ReconnectInterval` | `time.Duration` | `1s` | 首次重连前的等待 |
| `ReconnectMaxInterval` | `time.Duration` | `30s` | 重连等待的上限 |
| `MaxBatchRetries` | `int` | `0` | 一批最多重试多少次后丢弃，`0` 表示一直重试 |
| `ShutdownTimeout` | `time.Duration` | `5s` | `Close` 排空队列的最长时间 |
| `SyncTimeout` | `time.Duration` | `5s` | `Sync` 的最长时间 |
| `OnError` | `func(error)` | `nil` | 连接或写入失败时的回调 |
| `DisableExitSync` | `bool` | `false` | 为 `true` 时 Panic/Fatal 级别的日志不再自动触发 `Sync` |

校验规则：`Address`、`AppName` 必填；所有容量和超时必须大于 0（0 表示取默认值），负数返回错误；`MaxBatchRetries` 不能为负数；`ReconnectMaxInterval` 显式设置时不能小于 `ReconnectInterval`。`MaxQueueBytes` 允许小于 `MaxRecordBytes`。所有错误都形如 `logstash: Config.<字段名> ...`，方便定位。

## 队列满时的三种策略

`Write` 永远不会因为队列满而向 Zap 报错：按 `WriteSyncer` 的约定，被丢弃的记录仍然返回 `len(p), nil`，丢弃情况通过 `Stats` 暴露。**`Write` 返回 `nil` 不代表记录一定入了队。**

"队列满"是指排队记录的条数达到 `QueueSize`，**或者**总字节数达到 `MaxQueueBytes`。

| `QueueFullPolicy` | 队列满时 | 计数 |
|---|---|---|
| `QueueFullDropNewest`（默认） | 丢弃正在写入的新记录，立即返回 | `DroppedQueueFull` |
| `QueueFullBlock` | 最多等待 `EnqueueTimeout`；超时后丢弃正在写入的记录 | `DroppedQueueFull` |
| `QueueFullDropOldest` | 淘汰队列中最旧的记录，直到新记录放得下为止（可能淘汰多条），然后把新记录入队 | `DroppedOldest` |

- `block` 提供的是背压，不是不丢日志：Logstash 长时间不可用时，日志调用会每次阻塞到 `EnqueueTimeout`。没有提供无限等待的选项。
- 队列由一个互斥锁保护，三种策略的判定与后台取记录是原子的，不会出现多个 goroutine 同时读写造成的丢失竞态。

**内存上限**：排队中的记录最多 `QueueSize` 条、总共 `MaxQueueBytes` 字节。除此之外，后台 goroutine 还持有一批正在发送的记录和它们的拼接副本（合计约 `2 × MaxBatchBytes`；超过 `MaxBatchBytes` 的单条大记录会单独成批），所以内存占用大致以 `MaxQueueBytes + 2 × MaxBatchBytes` 再加至多三条大记录为上界，与日志的平均大小无关。按默认值约为 64 MiB + 0.5 MiB + 3 MiB。如果需要更小的内存占用，调低 `MaxQueueBytes`；它不影响正常情况下的吞吐量。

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
- **尽早检测对端关闭**：Logstash 关闭连接（例如重启）后，本机内核仍会接受写入，但数据不会被送达，而且要到下一次写入才会报错。为了让失效的连接尽早被发现，每条连接上都有一个 goroutine 在读取：对端一关闭，连接就被丢弃，下一批会通过新连接发送。**这是在缩小丢失窗口，不是投递保证**：对端关闭的那一瞬间如果正好有一批在写入，这一批仍然可能丢失；写入成功也永远不代表对端收到了数据。它还依赖两个前提：Logstash 的 TCP input 不会主动向客户端发送数据（发来的数据会被丢弃）；对端只关闭自己的发送方向时，连接同样会被当作失效而丢弃。
- 默认情况下，失败的批次会一直重试到成功或 Client 关闭为止，重试可能造成**重复记录**。设置 `MaxBatchRetries` 可以限制重试次数，见[重试上限](#重试上限)。

### 重试上限

```go
MaxBatchRetries: 3, // 一批最多重试 3 次（首次发送不计），默认 0 表示一直重试
```

失败的批次（拨号失败或写入失败都算）默认会一直重试。好处是 Logstash 短暂或长时间不可用之后，排队的日志仍有机会补发；代价是如果某一批始终发不出去，它会挡住后面的所有记录（队头阻塞），直到 Logstash 恢复或 Client 关闭。

`MaxBatchRetries` 是可选的上限。达到上限后**整批记录都会被丢弃**（重试可能已经写出了一部分，无法区分哪些记录已经发出），并：

- 计入 `Stats.DroppedAfterRetries`；
- 传给 `OnError`，错误同时包装了 `ErrRetriesExhausted` 和最后一次的拨号/写入错误，可以用 `errors.Is` 判断；
- 记为 `Stats.LastError`，并让之后的 `Sync` 返回 `ErrSyncDropped`。

**这个选项是用日志完整性换取不阻塞**：Logstash 不可用期间，每一批都会耗尽重试被丢弃，所以一次停机超过重试窗口，这段时间内的日志就丢了。对于日志采集场景，通常保留默认的无限重试更合适，因为 Logstash 停机比"某一批数据有毒"更常见。无论是否设置上限，都不要把"有界队列 + 重试"理解为"不会丢日志"：队列满时记录仍会按 `QueueFullPolicy` 被丢弃。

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

拨号和写入失败时调用，批次因超过 `MaxBatchRetries` 而被丢弃时也会调用。回调在独立的 goroutine 上执行，**不会拖慢发送**：回调来不及处理时，多余的错误会被丢弃并计入 `Stats.ErrorsDropped`（没有配置回调时该计数始终为 0）。

回调是**串行**执行的，同一时刻只有一个调用。回调如果永久阻塞，它后面的错误都无法送达，它的 goroutine 在 `Close` 之后也不会结束。回调应当尽快返回，例如只把错误投递到自己的监控 channel 或计数器。回调不要通过使用本 Client 的 logger 记录日志，否则会造成递归。

## Sync 与 Close

这三个概念互不相同：

| 方法 | 作用 |
|---|---|
| `Sync()` / `SyncContext(ctx)` | 等待调用之前已入队的记录全部写完（或被丢弃），受 `SyncTimeout` 或 `ctx` 限制。会立即触发未凑满的批发送。 |
| `Close()` | 停止接收新记录，在 `ShutdownTimeout` 内尽力排空队列，然后关闭连接和后台 goroutine。 |
| `CloseContext(ctx)` | 同 `Close`，由调用方的 context 决定等待多久。**推荐服务框架使用这个方法**，让同一个 deadline 约束整个关闭流程。 |

正确的关闭顺序：

```go
// 1. 停止接收业务请求，不再产生新日志
// 2. 通过 logger 同步
if err := logger.Sync(); err != nil {
	fmt.Fprintln(os.Stderr, "sync:", err)
}
// 3. 关闭客户端。此时用来接收退出信号的 context 通常已经结束，
//    所以要用一个新的 context 作为排空队列的时限。
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
if err := client.CloseContext(ctx); err != nil {
	fmt.Fprintln(os.Stderr, "close:", err)
}
```

- **先停止产生日志，再关闭。** `Close` 之后继续写日志会返回 `ErrClosed`，Zap 会把每一次写入失败作为 internal error 打印到 stderr，仍在运行的 goroutine 会因此不断产生错误输出。本库没有提供"关闭后静默丢弃"的模式。
- 不要先 `Close` 再调用 `logger.Sync()`。
- `Close` 可以重复调用，也可以并发调用，结果一致。
- `Close` 会尽力排空队列。**Logstash 不可用时，后台会一直重试，`Close` 会等待完整的 `ShutdownTimeout`（默认 5 秒）**，然后返回 `ErrCloseTimeout`（可用 `errors.Is` 判断）。这是有意的设计：先尽力发送，超过时限才强制退出。需要更快退出时，缩短 `ShutdownTimeout` 或使用带更短时限的 `CloseContext`。
- `Close` 超时后，后台 goroutine 已被强制停止，**队列中剩余的记录和正在发送的那一批**都被丢弃并计入 `Stats.DroppedShutdown`，不会留下后台 goroutine。

### Panic / Fatal 级别的自动 Sync

进程可能即将退出，所以 Core 在写入 **Panic、Fatal（以及 DPanic）级别**的日志后会自动调用一次 `Sync`，尽量把已入队的日志发出去。这与 `zapcore.NewCore` 对自身输出的做法一致。

这次 `Sync` 最多等待 `SyncTimeout`（默认 5 秒）。Logstash 不可达时，一条 Fatal 日志可能让进程多停留这么久。如果希望立即退出，可以关闭这个行为：

```go
cfg.DisableExitSync = true // 默认 false，即保持自动 Sync
```

关闭后，进程如果在 `Sync` 之前退出，这条日志以及之前尚未发送的日志都可能丢失。`Sync` 失败不会让日志调用返回错误，失败情况通过 `Stats` 反映。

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
| `SentRecords` / `SentBytes` / `SentBatches` | 已交给本机 TCP 套接字的记录数、字节数、批次数。**不是 Logstash 的 ACK，也不是 Elasticsearch 的写入确认** |
| `DroppedQueueFull` | 因队列满（条数或字节数达到上限）而丢弃的记录数（`drop_newest`，或 `block` 等待超时） |
| `DroppedOldest` | 被 `drop_oldest` 淘汰的记录数 |
| `DroppedOversize` | 超过 `MaxRecordBytes` 或 `MaxQueueBytes` 的记录数 |
| `DroppedClosed` | `Close` 开始后尝试写入的记录数 |
| `DroppedShutdown` | `Close` 超时后被丢弃的记录数 |
| `DroppedAfterRetries` | 因批次超过 `MaxBatchRetries` 而丢弃的记录数（未设置上限时始终为 0） |
| `DroppedBytes` | 上述各项丢弃记录的总字节数（不含 `DroppedClosed`，这些记录在测量大小之前就被拒绝了） |
| `Reconnects` | 首次连接尝试之后的拨号次数 |
| `WriteErrors` | 写入失败的次数（同一批多次失败会多次计数） |
| `RetriedBatches` | 写入失败后需要重发的批次数（每批只计一次）；这些批次可能产生重复记录 |
| `ErrorsDropped` | 因 `OnError` 回调忙而未交付的错误数（未配置回调时为 0） |
| `QueueLength` / `QueueCapacity` | 队列中等待的记录数 / `QueueSize`。不含正在组装或写入的那一批 |
| `QueueBytes` / `QueueCapacityBytes` | 队列中等待记录的总字节数 / `MaxQueueBytes`。不含正在组装或写入的那一批 |
| `InFlightBytes` | 后台 goroutine 已从队列取出、尚未写完或丢弃的记录的字节数（正在组装、写入或重试的那一批，以及至多一条等待下一批的记录） |
| `Connected` | 当前是否已建立连接 |
| `LastError` | 最近一次拨号或写入失败的错误文本 |

## 可靠性边界

本库使用内存队列和 TCP，**无法做到端到端的可靠投递，也不承诺 exactly-once**。

- TCP 写入成功只代表本机内核接受了数据，**不代表 Logstash 已解析，更不代表 Elasticsearch 已持久化**。Logstash 与本库之间没有应用层 ACK。
- 进程崩溃或被强制终止（`kill -9`、OOM）时，内存队列中尚未发送的日志会丢失。
- 队列满时，记录按 `QueueFullPolicy` 被丢弃；超过 `MaxRecordBytes` 或 `MaxQueueBytes` 的记录也会被丢弃。这些丢弃只体现在 `Stats` 中。
- 网络断开时，发送端无法判断某条记录是否已被 Logstash 接收。
- 失败的批次会保留并在重连后重试，重试**可能产生重复记录**；如果不重试，则会丢失记录。本库默认选择重试，`MaxBatchRetries` 可以改变这一点。
- 连接中断时，正在写入的那一批可能只写出了一部分：其中的记录可能丢失，也可能在重试后重复。Logstash 的 `json_lines` codec 如何处理连接中断时残留的半行数据，取决于 codec 和插件的版本，**本库没有验证过这一点**。
- Logstash 关闭连接时，如果正好有一批数据在写入，这一批仍然可能丢失。连接空闲时对端关闭的情况通常能被尽早发现（见[连接与重连](#连接与重连)），从而缩短丢失窗口，但这不是投递保证。
- Logstash 自身在把事件写入 Elasticsearch 之前，也会因为重启而丢失尚未持久化的事件，这部分不在本库的控制范围内。

如果要求断线或进程崩溃期间尽量不丢日志，需要另外设计磁盘持久化队列，这不属于当前版本的范围。

## Elasticsearch Mapping

inline 和 object 模式下，ES Mapping 只需要维护固定的几个字段：`@timestamp`、`level`、`appname`、`hostip`、`message`，默认开启的可选字段 `caller`、`logger`、`stacktrace`，以及实际使用时才需要的 `trace_id` 等提升字段和 object 模式下的 `fields`。业务代码新增动态字段不会改变 Mapping。

`caller`、`logger`、`stacktrace` 只在 logger 使用了 `zap.AddCaller()`、`zap.Named()`、`zap.AddStacktrace()` 时才会出现在记录里。模板是 `dynamic: false`，不定义的字段不能查询，所以下面的示例和模板文件都定义了这三个字段；用不到时留在 Mapping 里也没有副作用。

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
      "message":    { "type": "text" },
      "caller":     { "type": "keyword" },
      "logger":     { "type": "keyword" },
      "stacktrace": { "type": "text" }
    }
  }
}
```

没有配置 `PromoteFields: ["trace_id"]` 时不需要 `trace_id`。inline 中的 `order_id=123` 只存在于 `message` 中，不能当独立字段查询。

可直接使用的索引模板见 [`integration/elasticsearch/inline-template.json`](integration/elasticsearch/inline-template.json)。模板把属性放在 `_doc` 类型名下，这是 Elasticsearch 6.x 推荐的写法，也便于向 7.x 迁移。6.7 起部分 API 也接受不带类型的 Mapping，但是否可用取决于请求的 API、`include_type_name` 参数和模板的写法，本库没有验证过上文那种不带类型的简化示例，请以模板文件为准：

```bash
curl -X PUT 'http://localhost:9200/_template/app-logs' \
  -H 'Content-Type: application/json' \
  --data-binary @integration/elasticsearch/inline-template.json
```

模板设置了 `"dynamic": false`：未知字段会保存在 `_source` 中但不会被索引，避免动态 Mapping 意外增长。上面的索引模板和 `curl` 命令同样还没有在真实的 Elasticsearch 6.8 上执行过。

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
      "caller":     { "type": "keyword" },
      "logger":     { "type": "keyword" },
      "stacktrace": { "type": "text" },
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
      "caller":     { "type": "keyword" },
      "logger":     { "type": "keyword" },
      "stacktrace": { "type": "text" },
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

本项目没有配置 CI，发布前请在本地手动执行这些检查。上面的结果来自 macOS；在 macOS 或 Windows 上，可以用 Docker 容器在 Linux 上执行同样的命令：

```bash
# -e GOPROXY 会把宿主机的 GOPROXY 设置（如果有）带进容器
docker run --rm -v "$PWD":/src -w /src -e GOPROXY golang:1.22-bookworm \
  bash -c 'go vet ./... && go test -race ./...'
```

测试使用本地 TCP mock server，不依赖真实的 Logstash 或 Elasticsearch，包括 TLS 证书校验、重连、退避、三种队列策略（按条数和按字节数）、对端关闭 / 重置 / 半关闭连接、并发写入、关闭超时、重试上限和 goroutine 泄漏检查。

### Benchmark 结果

下面是**一次运行**的结果，环境为：Apple M5 Pro（18 核）、macOS arm64、Go 1.27.2、Zap v1.28.0。**这些数字只说明这台机器上的相对关系，不代表其他环境下的性能**，同一台机器上不同次运行也会有明显波动（例如下面两个默认配置的端到端测试，同一轮中一个测得 269 万条/秒，另一个测得 344 万条/秒）。

| Benchmark | 结果 | 测量内容 |
|---|---:|---|
| `EncodeInline`（4 个字段，1 个提升） | ~595 ns/op，15 allocs | 只做编码 |
| `EncodeInlineNoFields` | ~194 ns/op，1 alloc | 只做编码 |
| `Write`（仅入队） | ~15 ns/op，1 alloc | 后台不发送，只测入队 |
| `LoggerInfo`（完整调用路径） | ~598 ns/op，15 allocs | 编码 + 入队 |
| `TCPWriteLoopback`（约 200 字节的记录，`BatchSize` 100） | ~269 万条/秒，约 590 MB/s | 端到端：入队、批量、写入本地 TCP server |
| `BatchSizes`，`BatchSize=1` | ~33 万条/秒；`Write` 的 p50 250 ns、p99 17.8 µs | 端到端，每条记录单独发送 |
| `BatchSizes`，`BatchSize=10` | ~186 万条/秒 | 同上 |
| `BatchSizes`，`BatchSize=100` | ~344 万条/秒 | 同上 |
| `BatchSizes`，`BatchSize=1000` | ~421 万条/秒，约 930 MB/s | 同上 |
| `ConcurrentProducers`，1 / 4 / 16 / 64 个写者 | ~285 万 / 139 万 / 66 万 / 25 万条/秒 | 端到端，队列满时有多个 goroutine 同时写入 |

如何理解这些数字：

- 前四项只测调用方这一侧的路径，后台 goroutine 不发送任何数据。
- 端到端的几项（`TCPWriteLoopback`、`BatchSizes`、`ConcurrentProducers`）让数据真正经过本机回环接口写到一个只负责读取的本地 TCP server。写者在队列满时会等待，所以测得的是整条路径的吞吐量。**这是上限**：真实的 Logstash 读取得更慢，网络也有自己的延迟，所以实际吞吐量取决于对端。
- `BatchSize` 对吞吐量影响很大：每批 1 条时每次写入都要经过一次系统调用，吞吐量只有默认配置的十分之一左右。
- **队列满时，并发写入的 goroutine 越多，总吞吐量越低**。后台每从队列取出一条记录，都会唤醒所有正在等待空位的写者，其中只有一个能入队，其余的重新等待。这是当前队列实现的一个已知限制（见[已知限制](#已知限制)）。默认的 `drop_newest` 策略不会让写者等待，因此不受这个问题影响；只有在 Logstash 处理不过来、并且使用了 `block` 策略时才会出现。

## 连接真实的 Logstash（尚未验证）

**下面的集成环境还没有在真实的 Logstash 6.8 / Elasticsearch 6.8 上端到端验证过。** 本库的自动化测试全部使用 mock TCP server。请把它当作起点，并在自己的环境中完成文末清单里的检查之后，再依赖它。

[`integration/docker-compose.yml`](integration/docker-compose.yml) 启动 Logstash 6.8 和 Elasticsearch 6.8：

```bash
docker compose -f integration/docker-compose.yml up -d   # 旧版 Docker 写作 docker-compose（带连字符）
go run ./examples/basic          # Ctrl-C 退出并打印 Stats
curl 'http://localhost:9200/app-logs-*/_search?pretty'
```

注意事项：

- Logstash 和 Elasticsearch 的 `6.8.23` 镜像只发布了 `linux/amd64` 版本。Compose 文件中写明了 `platform: linux/amd64`，因此在 Apple Silicon 上也能启动，但两个服务都运行在模拟之下：速度慢，稳定性也不能代表生产环境。**需要测量任何指标时，请使用 x86_64 Linux 主机。**
- Compose 文件把 `logstash.conf` 挂载到官方镜像的 pipeline 目录。容器启动成功不代表 pipeline 已加载，请通过 Logstash 日志或 `http://localhost:9600/_node/pipelines` 确认，并确认 TCP input 确实在 5000 端口监听。
- 建议先在 `logstash.conf` 中启用 `stdout { codec => rubydebug }` 输出，查看实际到达的事件，再切换到 Elasticsearch。

针对真实 Logstash 运行集成测试（这个测试只检查一条记录能否顺利交给 TCP 连接，不检查 Logstash 或 Elasticsearch 是否收到了它）：

```bash
ZAP_LOGSTASH_ADDR=127.0.0.1:5000 go test -run TestIntegrationLogstash .
```

### 上线前建议完成的验证清单

- [ ] pipeline 已加载，TCP input 在预期端口监听。
- [ ] 发送 1 条、一批多条，以及包含中文和转义字符的 JSON Lines，检查 Logstash 端收到的事件。
- [ ] 用 `rubydebug` 查看事件实际包含的字段：`@timestamp`、`@version`，以及 TCP input 添加的连接信息字段（名称可能随插件版本和是否启用 ECS 而变化，不要假定为 `host`、`port`）。据此决定 `mutate { remove_field => ... }` 是否合适。
- [ ] 在 Elasticsearch 6.8 中确认索引模板创建成功，索引的实际 Mapping 与预期一致。
- [ ] 模拟客户端发送到一半时断开、Logstash 重启、Logstash 长时间不可用后恢复，记录哪些场景会丢失、重复或延迟投递。
- [ ] 把验证结果补充到本文档，并删除"尚未验证"的标注。

## 已知限制

- 没有磁盘持久化队列，没有 exactly-once，没有应用层 ACK。队列满或记录过大时会丢弃记录。
- 随仓库提供的 Logstash / Elasticsearch 集成环境和索引模板尚未在真实环境中验证。
- 只在 Linux 和 macOS 上测试过；Windows 未测试，不在支持范围内。
- 只支持 TCP（可选 TLS）；不支持 UDP、HTTP、Kafka。
- 一条连接、一个后台写入 goroutine：吞吐量受单连接限制。
- 队列满时，如果有多个 goroutine 同时写入并等待空位（`block` 策略），总吞吐量会随着写者数量增加而下降，原因见 [Benchmark 结果](#benchmark-结果)。
- 对端关闭连接的检测依赖"TCP input 不向客户端发送数据"这一前提，并且会把对端的半关闭也当作连接失效。
- `ExcludeFields` 不递归过滤对象内部的 key。
- `zap.Namespace` 原样传递：同名 key 加上命名空间前缀后比较、合并，但两个同名命名空间本身不会合并，输出中可能出现重复的嵌套对象 key（与 Zap 自身的行为一致）。
- flat 模式下，`zap.Inline` 对象内部的 key 之间不会去重。
- inline 模式的 `key=value` 格式是自定义的子集，只保证 go-logfmt 的解码器能读回；其他 logfmt 解析器没有测试过。
- 未实现 Logstash 应用层 ACK、自动修改 Elasticsearch Mapping、自动探测本机 IP。

## 许可证

待添加。发布前请选择一种开源许可证并添加 `LICENSE` 文件。
