package logstash

import (
	"crypto/tls"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Fixed keys of the root JSON schema. Dynamic Zap fields never override them.
const (
	// KeyTimestamp is the key of the event time, e.g. "2026-12-23T15:00:00+08:00".
	KeyTimestamp = "@timestamp"
	// KeyLevel is the key of the upper-case level, e.g. "INFO".
	KeyLevel = "level"
	// KeyAppName is the key of Config.AppName.
	KeyAppName = "appname"
	// KeyHostIP is the key of Config.HostIP. It is omitted when HostIP is empty.
	KeyHostIP = "hostip"
	// KeyMessage is the key of the entry message.
	KeyMessage = "message"
)

var fixedKeys = map[string]struct{}{
	KeyTimestamp: {},
	KeyLevel:     {},
	KeyAppName:   {},
	KeyHostIP:    {},
	KeyMessage:   {},
}

// FieldMode selects where non-promoted dynamic Zap fields are written.
type FieldMode string

const (
	// FieldModeInline appends non-promoted fields to message as sorted
	// logfmt key=value pairs. It is the default and keeps the mapping stable.
	FieldModeInline FieldMode = "inline"
	// FieldModeObject nests non-promoted fields under an object named
	// Config.FieldsKey.
	FieldModeObject FieldMode = "object"
	// FieldModeFlat writes non-promoted fields to the JSON root. It is meant
	// for existing schemas only; see the README for the mapping risk.
	FieldModeFlat FieldMode = "flat"
)

var fieldModes = map[FieldMode]struct{}{
	FieldModeInline: {},
	FieldModeObject: {},
	FieldModeFlat:   {},
}

// QueueFullPolicy selects what Write does when the queue is full.
type QueueFullPolicy string

const (
	// QueueFullDropNewest drops the record being written. It is the default.
	QueueFullDropNewest QueueFullPolicy = "drop_newest"
	// QueueFullBlock waits up to Config.EnqueueTimeout for room, then drops
	// the record being written.
	QueueFullBlock QueueFullPolicy = "block"
	// QueueFullDropOldest evicts the oldest queued record to make room for the
	// record being written.
	QueueFullDropOldest QueueFullPolicy = "drop_oldest"
)

var queueFullPolicies = map[QueueFullPolicy]struct{}{
	QueueFullDropNewest: {},
	QueueFullBlock:      {},
	QueueFullDropOldest: {},
}

// Default values of the numeric and duration fields of Config.
const (
	DefaultQueueSize            = 10000
	DefaultMaxQueueBytes        = 64 << 20 // 64 MiB
	DefaultBatchSize            = 100
	DefaultMaxBatchBytes        = 256 * 1024
	DefaultFlushInterval        = time.Second
	DefaultMaxRecordBytes       = 1024 * 1024
	DefaultEnqueueTimeout       = time.Second
	DefaultDialTimeout          = 3 * time.Second
	DefaultWriteTimeout         = 5 * time.Second
	DefaultKeepAlive            = 30 * time.Second
	DefaultReconnectInterval    = time.Second
	DefaultReconnectMaxInterval = 30 * time.Second
	DefaultShutdownTimeout      = 5 * time.Second
	DefaultSyncTimeout          = 5 * time.Second
	DefaultFieldsKey            = "fields"
)

// Config configures a Client. The zero value of every optional field means
// "use the default", so a minimal config only needs Address and AppName.
// DefaultConfig returns a copy with every default filled in explicitly.
type Config struct {
	// Address is the "host:port" of the Logstash TCP input. Required.
	Address string

	// AppName is written to the appname field of every record. Required.
	AppName string

	// HostIP is written to the hostip field of every record. It must be a
	// literal IP address. Leave it empty to omit the field; the address is
	// never guessed, because picking one of several interfaces is error prone.
	HostIP string

	// FieldMode selects where non-promoted dynamic fields go.
	// Default: FieldModeInline.
	FieldMode FieldMode

	// FieldsKey is the name of the object that holds non-promoted fields in
	// FieldModeObject. Default: "fields".
	FieldsKey string

	// StaticFields are extra root fields written to every record. Keys must not
	// collide with fixed keys, FieldsKey, enabled encoder keys or PromoteFields.
	// Values should be scalars or otherwise immutable, since they are shared by
	// every record.
	StaticFields map[string]any

	// PromoteFields lists dynamic field keys that are written to the JSON root
	// instead of being handled according to FieldMode. Keep the list small and
	// stable, and define the keys in the Elasticsearch mapping up front.
	//
	// Only a top-level field is matched. A field of the same name that follows
	// a zap.Namespace belongs to that namespace and is left where it is:
	//
	//	logger.Info("r", zap.String("trace_id", id))                          // promoted
	//	logger.Info("r", zap.Namespace("http"), zap.String("trace_id", id)) // not promoted
	PromoteFields []string

	// ExcludeFields lists dynamic field keys that are never written. Matching
	// is case-insensitive. A matching zap.Namespace drops the whole namespace.
	ExcludeFields []string

	// EncoderConfig customizes the optional parts of the record. Start from
	// DefaultEncoderConfig and change what you need; see its documentation for
	// which fields are honored and which of them are on by default.
	EncoderConfig *zapcore.EncoderConfig

	// Level is the minimum level of the core returned by Client.Core when it is
	// called with a nil level. Default: zapcore.InfoLevel.
	Level zapcore.LevelEnabler

	// QueueSize is the maximum number of records waiting in the queue.
	// Default: 10000.
	QueueSize int

	// MaxQueueBytes is the memory budget of the queue: the largest total size
	// of the records waiting in it, line endings included. A record that does
	// not fit is handled exactly like one that finds QueueSize records queued,
	// according to QueueFullPolicy. A single record that is larger than
	// MaxQueueBytes can never fit; it is dropped at once and counted in
	// Stats.DroppedOversize, whatever the policy.
	//
	// The budget bounds memory, not throughput: it only comes before QueueSize
	// when the average record is larger than MaxQueueBytes divided by QueueSize.
	// Default: 64 MiB.
	MaxQueueBytes int64

	// QueueFullPolicy selects the behaviour when the queue is full, by record
	// count or by bytes.
	// Default: QueueFullDropNewest.
	QueueFullPolicy QueueFullPolicy

	// EnqueueTimeout bounds how long QueueFullBlock waits for room.
	// Default: 1s.
	EnqueueTimeout time.Duration

	// BatchSize is the maximum number of records per batch. Default: 100.
	BatchSize int

	// MaxBatchBytes is the maximum size of a batch. A single record larger than
	// this is still sent, alone. Default: 256 KiB.
	MaxBatchBytes int

	// FlushInterval is how long an incomplete batch waits for more records
	// before it is sent. Default: 1s.
	FlushInterval time.Duration

	// MaxRecordBytes is the largest record that is accepted; bigger ones are
	// dropped and counted in Stats.DroppedOversize. Default: 1 MiB.
	MaxRecordBytes int

	// DialTimeout bounds each connection attempt, TLS handshake included.
	// Default: 3s.
	DialTimeout time.Duration

	// WriteTimeout bounds the write of one batch. Default: 5s.
	WriteTimeout time.Duration

	// KeepAlive is the TCP keep-alive period of the connection. Default: 30s.
	KeepAlive time.Duration

	// ReconnectInterval is the delay before the first reconnect attempt. It
	// doubles after each further failure, up to ReconnectMaxInterval.
	// Default: 1s.
	ReconnectInterval time.Duration

	// ReconnectMaxInterval caps the reconnect delay. Default: 30s.
	ReconnectMaxInterval time.Duration

	// TLSConfig enables TLS when non-nil. The client never disables
	// certificate verification on its own; InsecureSkipVerify is honored only
	// if the caller sets it explicitly.
	TLSConfig *tls.Config

	// OnError, when set, receives every dial and write failure on its own
	// goroutine. It never holds up sending: while it is busy, further failures
	// are dropped and counted in Stats.ErrorsDropped. It must not log through a
	// logger that uses this client.
	//
	// Calls are made one at a time, in order. A callback that blocks forever
	// holds back every later failure and keeps its goroutine alive for as long
	// as the process runs, even after Close; keep it quick, for example by
	// handing the error to a channel or a metrics counter.
	OnError func(error)

	// MaxBatchRetries caps how often a batch that could not be written is sent
	// again before it is discarded; the first attempt does not count. A value
	// of 1 lets every batch fail twice. Once the cap is reached the whole batch
	// is dropped, counted in Stats.DroppedAfterRetries and passed to OnError
	// with an error that wraps ErrRetriesExhausted.
	//
	// A cap trades completeness for the absence of head-of-line blocking: while
	// Logstash is unreachable, every batch uses up its retries, so an outage
	// longer than the retry window costs the records logged during it. Default:
	// 0, which retries until Close stops the worker.
	MaxBatchRetries int

	// ShutdownTimeout bounds the drain performed by Close. Default: 5s.
	ShutdownTimeout time.Duration

	// SyncTimeout bounds Sync. Default: 5s.
	SyncTimeout time.Duration

	// DisableExitSync turns off the Sync that the core performs after an entry
	// above error level (dpanic, panic or fatal), which sends what has been
	// queued so far because the process may be about to stop. The sync waits
	// up to SyncTimeout, so a fatal log call can take that long while Logstash
	// is unreachable; with this set, the call returns at once and the records
	// may be lost if the process then exits. Default: false, the sync stays on.
	DisableExitSync bool
}

// DefaultConfig returns a Config with every default set explicitly.
func DefaultConfig() Config {
	return Config{
		FieldMode:            FieldModeInline,
		FieldsKey:            DefaultFieldsKey,
		Level:                zapcore.InfoLevel,
		QueueSize:            DefaultQueueSize,
		MaxQueueBytes:        DefaultMaxQueueBytes,
		QueueFullPolicy:      QueueFullDropNewest,
		EnqueueTimeout:       DefaultEnqueueTimeout,
		BatchSize:            DefaultBatchSize,
		MaxBatchBytes:        DefaultMaxBatchBytes,
		FlushInterval:        DefaultFlushInterval,
		MaxRecordBytes:       DefaultMaxRecordBytes,
		DialTimeout:          DefaultDialTimeout,
		WriteTimeout:         DefaultWriteTimeout,
		KeepAlive:            DefaultKeepAlive,
		ReconnectInterval:    DefaultReconnectInterval,
		ReconnectMaxInterval: DefaultReconnectMaxInterval,
		ShutdownTimeout:      DefaultShutdownTimeout,
		SyncTimeout:          DefaultSyncTimeout,
	}
}

// DefaultEncoderConfig returns the encoder settings used when
// Config.EncoderConfig is nil. Change a copy and pass it in Config to leave an
// optional record field out, to rename it or to change how values are encoded.
// Start from this function rather than from an empty zapcore.EncoderConfig,
// which turns every optional field off, because an empty key disables its
// field.
//
// The following fields are honored:
//
//   - NameKey, CallerKey and StacktraceKey are "logger", "caller" and
//     "stacktrace". A field is written only when the entry carries its value,
//     which takes a logger named with zap.Logger.Named, zap.AddCaller() or
//     zap.AddStacktrace; a logger without them writes none of these fields and
//     collects nothing extra. Set a key to "" to leave the field out. Add the
//     keys you keep to the Elasticsearch mapping.
//   - FunctionKey names the function of the call site. It is empty, so the
//     field is left out; set it to write it, which also takes zap.AddCaller().
//   - EncodeTime, EncodeDuration, EncodeCaller, EncodeName and
//     NewReflectedEncoder replace the defaults of the same name.
//
// TimeKey, LevelKey and MessageKey are fixed at "@timestamp", "level" and
// "message" and may only be left empty or set to those values. EncodeLevel is
// always upper-case, SkipLineEnding and LineEnding are ignored, because the
// records are always single JSON lines.
//
// EncodeDuration applies in every field mode, so that a time.Duration reads
// the same whether it is promoted, inlined into the message or nested. Unlike
// Zap's own default, durations are written as Go strings ("1.5s") rather than
// as nanoseconds, which keeps the message readable; set it to
// zapcore.NanosDurationEncoder for numbers.
func DefaultEncoderConfig() zapcore.EncoderConfig {
	return zapcore.EncoderConfig{
		TimeKey:        KeyTimestamp,
		LevelKey:       KeyLevel,
		MessageKey:     KeyMessage,
		NameKey:        "logger",
		CallerKey:      "caller",
		StacktraceKey:  "stacktrace",
		EncodeLevel:    zapcore.CapitalLevelEncoder,
		EncodeTime:     zapcore.RFC3339NanoTimeEncoder,
		EncodeDuration: zapcore.StringDurationEncoder,
		EncodeCaller:   zapcore.ShortCallerEncoder,
		EncodeName:     zapcore.FullNameEncoder,
		LineEnding:     "\n",
	}
}

func configError(field, msg string) error {
	return fmt.Errorf("logstash: Config.%s %s", field, msg)
}

func positiveInt(v, def int, field string) (int, error) {
	switch {
	case v < 0:
		return 0, configError(field, "must not be negative")
	case v == 0:
		return def, nil
	default:
		return v, nil
	}
}

func positiveInt64(v, def int64, field string) (int64, error) {
	switch {
	case v < 0:
		return 0, configError(field, "must not be negative")
	case v == 0:
		return def, nil
	default:
		return v, nil
	}
}

func positiveDuration(v, def time.Duration, field string) (time.Duration, error) {
	switch {
	case v < 0:
		return 0, configError(field, "must not be negative")
	case v == 0:
		return def, nil
	default:
		return v, nil
	}
}

// mergeEncoderConfig overlays the user's settings on the defaults.
func mergeEncoderConfig(user *zapcore.EncoderConfig) (zapcore.EncoderConfig, error) {
	merged := DefaultEncoderConfig()
	if user == nil {
		return merged, nil
	}
	for _, k := range []struct {
		name string
		got  string
		want string
	}{
		{"TimeKey", user.TimeKey, merged.TimeKey},
		{"LevelKey", user.LevelKey, merged.LevelKey},
		{"MessageKey", user.MessageKey, merged.MessageKey},
	} {
		if k.got != "" && k.got != k.want {
			return merged, configError("EncoderConfig."+k.name, fmt.Sprintf("is fixed at %q, got %q", k.want, k.got))
		}
	}

	// Optional keys: an empty value keeps the key disabled.
	merged.NameKey = user.NameKey
	merged.CallerKey = user.CallerKey
	merged.FunctionKey = user.FunctionKey
	merged.StacktraceKey = user.StacktraceKey

	if user.EncodeTime != nil {
		merged.EncodeTime = user.EncodeTime
	}
	if user.EncodeDuration != nil {
		merged.EncodeDuration = user.EncodeDuration
	}
	if user.EncodeCaller != nil {
		merged.EncodeCaller = user.EncodeCaller
	}
	if user.EncodeName != nil {
		merged.EncodeName = user.EncodeName
	}
	if user.NewReflectedEncoder != nil {
		merged.NewReflectedEncoder = user.NewReflectedEncoder
	}
	return merged, nil
}

// resolvedConfig is a validated Config with defaults applied, derived lookup
// tables and copies of every caller-owned reference.
type resolvedConfig struct {
	Config

	encConfig  zapcore.EncoderConfig
	excluded   map[string]struct{} // lower-cased
	promoted   map[string]struct{}
	reserved   map[string]struct{} // root keys a non-promoted dynamic field must not take
	static     []zapcore.Field     // StaticFields, sorted by key
	staticKeys map[string]struct{}
}

func (rc *resolvedConfig) isExcluded(key string) bool {
	_, ok := rc.excluded[strings.ToLower(key)]
	return ok
}

func (rc *resolvedConfig) isPromoted(key string) bool {
	_, ok := rc.promoted[key]
	return ok
}

func (rc *resolvedConfig) isReserved(key string) bool {
	_, ok := rc.reserved[key]
	return ok
}

func (c Config) resolve() (*resolvedConfig, error) {
	rc := &resolvedConfig{Config: c}

	if c.Address == "" {
		return nil, configError("Address", "must not be empty")
	}
	if _, _, err := net.SplitHostPort(c.Address); err != nil {
		return nil, configError("Address", fmt.Sprintf("must be a \"host:port\" pair: %v", err))
	}
	if c.AppName == "" {
		return nil, configError("AppName", "must not be empty")
	}
	if c.HostIP != "" && net.ParseIP(c.HostIP) == nil {
		return nil, configError("HostIP", fmt.Sprintf("must be a literal IP address, got %q", c.HostIP))
	}

	if c.FieldMode == "" {
		rc.FieldMode = FieldModeInline
	}
	if _, ok := fieldModes[rc.FieldMode]; !ok {
		return nil, configError("FieldMode", fmt.Sprintf("must be one of %q, %q, %q, got %q", FieldModeInline, FieldModeObject, FieldModeFlat, c.FieldMode))
	}
	if c.FieldsKey == "" {
		rc.FieldsKey = DefaultFieldsKey
	}
	if _, ok := fixedKeys[rc.FieldsKey]; ok {
		return nil, configError("FieldsKey", fmt.Sprintf("must not be a fixed key, got %q", rc.FieldsKey))
	}

	enc, err := mergeEncoderConfig(c.EncoderConfig)
	if err != nil {
		return nil, err
	}
	rc.encConfig = enc

	// Keys at the root that dynamic fields must never take over.
	rootKeys := map[string]struct{}{}
	for k := range fixedKeys {
		rootKeys[k] = struct{}{}
	}
	rootKeys[rc.FieldsKey] = struct{}{}
	for _, k := range []string{enc.NameKey, enc.CallerKey, enc.FunctionKey, enc.StacktraceKey} {
		if k != "" {
			rootKeys[k] = struct{}{}
		}
	}

	rc.promoted = make(map[string]struct{}, len(c.PromoteFields))
	for _, k := range c.PromoteFields {
		if k == "" {
			return nil, configError("PromoteFields", "must not contain empty names")
		}
		if _, ok := rootKeys[k]; ok {
			return nil, configError("PromoteFields", fmt.Sprintf("must not contain the reserved key %q", k))
		}
		rc.promoted[k] = struct{}{}
	}
	rc.PromoteFields = sortedKeys(rc.promoted)

	rc.staticKeys = make(map[string]struct{}, len(c.StaticFields))
	for k := range c.StaticFields {
		if k == "" {
			return nil, configError("StaticFields", "must not contain an empty key")
		}
		if _, ok := rootKeys[k]; ok {
			return nil, configError("StaticFields", fmt.Sprintf("must not contain the reserved key %q", k))
		}
		if _, ok := rc.promoted[k]; ok {
			return nil, configError("StaticFields", fmt.Sprintf("key %q is also listed in PromoteFields", k))
		}
		rc.staticKeys[k] = struct{}{}
	}
	for k := range rc.staticKeys {
		rootKeys[k] = struct{}{}
	}
	rc.reserved = rootKeys

	rc.static = make([]zapcore.Field, 0, len(c.StaticFields))
	for _, k := range sortedKeys(rc.staticKeys) {
		rc.static = append(rc.static, staticField(k, c.StaticFields[k]))
	}
	rc.StaticFields = copyStringMap(c.StaticFields)

	rc.excluded = make(map[string]struct{}, len(c.ExcludeFields))
	for _, k := range c.ExcludeFields {
		if k == "" {
			return nil, configError("ExcludeFields", "must not contain empty names")
		}
		rc.excluded[strings.ToLower(k)] = struct{}{}
	}
	rc.ExcludeFields = append([]string(nil), c.ExcludeFields...)

	if c.Level == nil {
		rc.Level = zapcore.InfoLevel
	}
	if c.QueueFullPolicy == "" {
		rc.QueueFullPolicy = QueueFullDropNewest
	}
	if _, ok := queueFullPolicies[rc.QueueFullPolicy]; !ok {
		return nil, configError("QueueFullPolicy", fmt.Sprintf("must be one of %q, %q, %q, got %q", QueueFullDropNewest, QueueFullBlock, QueueFullDropOldest, c.QueueFullPolicy))
	}

	for _, v := range []struct {
		name string
		got  int
		def  int
		dst  *int
	}{
		{"QueueSize", c.QueueSize, DefaultQueueSize, &rc.QueueSize},
		{"BatchSize", c.BatchSize, DefaultBatchSize, &rc.BatchSize},
		{"MaxBatchBytes", c.MaxBatchBytes, DefaultMaxBatchBytes, &rc.MaxBatchBytes},
		{"MaxRecordBytes", c.MaxRecordBytes, DefaultMaxRecordBytes, &rc.MaxRecordBytes},
	} {
		n, err := positiveInt(v.got, v.def, v.name)
		if err != nil {
			return nil, err
		}
		*v.dst = n
	}
	maxQueueBytes, err := positiveInt64(c.MaxQueueBytes, DefaultMaxQueueBytes, "MaxQueueBytes")
	if err != nil {
		return nil, err
	}
	rc.MaxQueueBytes = maxQueueBytes
	// Zero is the unlimited default, not a missing value.
	if c.MaxBatchRetries < 0 {
		return nil, configError("MaxBatchRetries", "must not be negative")
	}
	for _, v := range []struct {
		name string
		got  time.Duration
		def  time.Duration
		dst  *time.Duration
	}{
		{"FlushInterval", c.FlushInterval, DefaultFlushInterval, &rc.FlushInterval},
		{"EnqueueTimeout", c.EnqueueTimeout, DefaultEnqueueTimeout, &rc.EnqueueTimeout},
		{"DialTimeout", c.DialTimeout, DefaultDialTimeout, &rc.DialTimeout},
		{"WriteTimeout", c.WriteTimeout, DefaultWriteTimeout, &rc.WriteTimeout},
		{"KeepAlive", c.KeepAlive, DefaultKeepAlive, &rc.KeepAlive},
		{"ReconnectInterval", c.ReconnectInterval, DefaultReconnectInterval, &rc.ReconnectInterval},
		{"ReconnectMaxInterval", c.ReconnectMaxInterval, DefaultReconnectMaxInterval, &rc.ReconnectMaxInterval},
		{"ShutdownTimeout", c.ShutdownTimeout, DefaultShutdownTimeout, &rc.ShutdownTimeout},
		{"SyncTimeout", c.SyncTimeout, DefaultSyncTimeout, &rc.SyncTimeout},
	} {
		d, err := positiveDuration(v.got, v.def, v.name)
		if err != nil {
			return nil, err
		}
		*v.dst = d
	}
	// An unset maximum still has to leave room for a long interval.
	if c.ReconnectMaxInterval == 0 && rc.ReconnectMaxInterval < rc.ReconnectInterval {
		rc.ReconnectMaxInterval = rc.ReconnectInterval
	}
	if rc.ReconnectMaxInterval < rc.ReconnectInterval {
		return nil, configError("ReconnectMaxInterval", "must not be smaller than ReconnectInterval")
	}

	if c.TLSConfig != nil {
		rc.TLSConfig = c.TLSConfig.Clone()
	}
	return rc, nil
}

func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func copyStringMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// staticField maps common Go values to typed fields and leaves the rest to
// zap's reflection-based encoder.
func staticField(key string, value any) zapcore.Field {
	switch v := value.(type) {
	case string:
		return zap.String(key, v)
	case bool:
		return zap.Bool(key, v)
	case int:
		return zap.Int(key, v)
	case int64:
		return zap.Int64(key, v)
	case uint64:
		return zap.Uint64(key, v)
	case float64:
		return zap.Float64(key, v)
	case time.Duration:
		return zap.Duration(key, v)
	case time.Time:
		return zap.Time(key, v)
	case []byte:
		return zap.Binary(key, v)
	default:
		return zap.Reflect(key, value)
	}
}
