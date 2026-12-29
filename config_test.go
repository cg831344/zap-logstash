package logstash

import (
	"crypto/tls"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
)

func validConfig() Config {
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:5000"
	cfg.AppName = "app"
	return cfg
}

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	want := Config{
		Address: "", AppName: "", HostIP: "",
		FieldMode: FieldModeInline, FieldsKey: "fields",
		Level:                zapcore.InfoLevel,
		QueueSize:            10000,
		MaxQueueBytes:        64 << 20,
		QueueFullPolicy:      QueueFullDropNewest,
		EnqueueTimeout:       time.Second,
		BatchSize:            100,
		MaxBatchBytes:        256 * 1024,
		FlushInterval:        time.Second,
		MaxRecordBytes:       1024 * 1024,
		DialTimeout:          3 * time.Second,
		WriteTimeout:         5 * time.Second,
		KeepAlive:            30 * time.Second,
		ReconnectInterval:    time.Second,
		ReconnectMaxInterval: 30 * time.Second,
		ShutdownTimeout:      5 * time.Second,
		SyncTimeout:          5 * time.Second,
		MaxBatchRetries:      0,
		DisableExitSync:      false,
	}
	if cfg.FieldMode != want.FieldMode || cfg.FieldsKey != want.FieldsKey || cfg.QueueSize != want.QueueSize ||
		cfg.MaxQueueBytes != want.MaxQueueBytes ||
		cfg.QueueFullPolicy != want.QueueFullPolicy || cfg.EnqueueTimeout != want.EnqueueTimeout ||
		cfg.BatchSize != want.BatchSize || cfg.MaxBatchBytes != want.MaxBatchBytes ||
		cfg.FlushInterval != want.FlushInterval || cfg.MaxRecordBytes != want.MaxRecordBytes ||
		cfg.DialTimeout != want.DialTimeout || cfg.WriteTimeout != want.WriteTimeout ||
		cfg.KeepAlive != want.KeepAlive || cfg.ReconnectInterval != want.ReconnectInterval ||
		cfg.ReconnectMaxInterval != want.ReconnectMaxInterval || cfg.ShutdownTimeout != want.ShutdownTimeout ||
		cfg.SyncTimeout != want.SyncTimeout || cfg.Level == nil || !cfg.Level.Enabled(zapcore.InfoLevel) {
		t.Fatalf("DefaultConfig does not match the documented defaults:\n%+v", cfg)
	}
}

func TestConfigDefaultsAppliedToZeroValues(t *testing.T) {
	rc, err := Config{Address: "localhost:5000", AppName: "app"}.resolve()
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	def := DefaultConfig()
	if rc.FieldMode != def.FieldMode || rc.FieldsKey != def.FieldsKey || rc.QueueSize != def.QueueSize ||
		rc.MaxQueueBytes != def.MaxQueueBytes || rc.MaxBatchRetries != def.MaxBatchRetries ||
		rc.DisableExitSync != def.DisableExitSync ||
		rc.QueueFullPolicy != def.QueueFullPolicy || rc.EnqueueTimeout != def.EnqueueTimeout ||
		rc.BatchSize != def.BatchSize || rc.MaxBatchBytes != def.MaxBatchBytes || rc.FlushInterval != def.FlushInterval ||
		rc.MaxRecordBytes != def.MaxRecordBytes || rc.DialTimeout != def.DialTimeout || rc.WriteTimeout != def.WriteTimeout ||
		rc.KeepAlive != def.KeepAlive || rc.ReconnectInterval != def.ReconnectInterval ||
		rc.ReconnectMaxInterval != def.ReconnectMaxInterval || rc.ShutdownTimeout != def.ShutdownTimeout ||
		rc.SyncTimeout != def.SyncTimeout || rc.TLSConfig != nil || rc.Level == nil {
		t.Fatalf("defaults not applied:\n%+v", rc.Config)
	}
	if !rc.Level.Enabled(zapcore.InfoLevel) || rc.Level.Enabled(zapcore.DebugLevel) {
		t.Fatalf("default level must be Info, got %v", rc.Level)
	}
}

func TestConfigValidation(t *testing.T) {
	cases := []struct {
		name   string
		change func(*Config)
		field  string
	}{
		{"empty address", func(c *Config) { c.Address = "" }, "Config.Address"},
		{"address without port", func(c *Config) { c.Address = "localhost" }, "Config.Address"},
		{"empty app name", func(c *Config) { c.AppName = "" }, "Config.AppName"},
		{"host ip is not an ip", func(c *Config) { c.HostIP = "host-1" }, "Config.HostIP"},
		{"unknown field mode", func(c *Config) { c.FieldMode = "root" }, "Config.FieldMode"},
		{"fields key is fixed", func(c *Config) { c.FieldsKey = "message" }, "Config.FieldsKey"},
		{"unknown queue policy", func(c *Config) { c.QueueFullPolicy = "block_forever" }, "Config.QueueFullPolicy"},
		{"negative queue size", func(c *Config) { c.QueueSize = -1 }, "Config.QueueSize"},
		{"negative max queue bytes", func(c *Config) { c.MaxQueueBytes = -1 }, "Config.MaxQueueBytes"},
		{"negative max batch retries", func(c *Config) { c.MaxBatchRetries = -1 }, "Config.MaxBatchRetries"},
		{"negative batch size", func(c *Config) { c.BatchSize = -1 }, "Config.BatchSize"},
		{"negative max batch bytes", func(c *Config) { c.MaxBatchBytes = -1 }, "Config.MaxBatchBytes"},
		{"negative flush interval", func(c *Config) { c.FlushInterval = -time.Second }, "Config.FlushInterval"},
		{"negative max record bytes", func(c *Config) { c.MaxRecordBytes = -1 }, "Config.MaxRecordBytes"},
		{"negative enqueue timeout", func(c *Config) { c.EnqueueTimeout = -1 }, "Config.EnqueueTimeout"},
		{"negative dial timeout", func(c *Config) { c.DialTimeout = -1 }, "Config.DialTimeout"},
		{"negative write timeout", func(c *Config) { c.WriteTimeout = -1 }, "Config.WriteTimeout"},
		{"negative keep alive", func(c *Config) { c.KeepAlive = -1 }, "Config.KeepAlive"},
		{"negative reconnect interval", func(c *Config) { c.ReconnectInterval = -1 }, "Config.ReconnectInterval"},
		{"reconnect max below interval", func(c *Config) {
			c.ReconnectInterval = time.Minute
			c.ReconnectMaxInterval = time.Second
		}, "Config.ReconnectMaxInterval"},
		{"negative shutdown timeout", func(c *Config) { c.ShutdownTimeout = -1 }, "Config.ShutdownTimeout"},
		{"negative sync timeout", func(c *Config) { c.SyncTimeout = -1 }, "Config.SyncTimeout"},
		{"promote empty name", func(c *Config) { c.PromoteFields = []string{""} }, "Config.PromoteFields"},
		{"promote fixed key", func(c *Config) { c.PromoteFields = []string{"level"} }, "Config.PromoteFields"},
		{"promote fields key", func(c *Config) { c.PromoteFields = []string{"fields"} }, "Config.PromoteFields"},
		{"promote encoder key", func(c *Config) {
			c.PromoteFields = []string{"caller"}
			c.EncoderConfig = &zapcore.EncoderConfig{CallerKey: "caller"}
		}, "Config.PromoteFields"},
		{"promote default encoder key", func(c *Config) { c.PromoteFields = []string{"caller"} }, "Config.PromoteFields"},
		{"static default encoder key", func(c *Config) { c.StaticFields = map[string]any{"logger": "x"} }, "Config.StaticFields"},
		{"static empty key", func(c *Config) { c.StaticFields = map[string]any{"": 1} }, "Config.StaticFields"},
		{"static fixed key", func(c *Config) { c.StaticFields = map[string]any{"appname": "x"} }, "Config.StaticFields"},
		{"static key also promoted", func(c *Config) {
			c.PromoteFields = []string{"trace_id"}
			c.StaticFields = map[string]any{"trace_id": "x"}
		}, "Config.StaticFields"},
		{"exclude empty name", func(c *Config) { c.ExcludeFields = []string{""} }, "Config.ExcludeFields"},
		{"time key renamed", func(c *Config) { c.EncoderConfig = &zapcore.EncoderConfig{TimeKey: "ts"} }, "Config.EncoderConfig.TimeKey"},
		{"level key renamed", func(c *Config) { c.EncoderConfig = &zapcore.EncoderConfig{LevelKey: "lvl"} }, "Config.EncoderConfig.LevelKey"},
		{"message key renamed", func(c *Config) { c.EncoderConfig = &zapcore.EncoderConfig{MessageKey: "msg"} }, "Config.EncoderConfig.MessageKey"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig()
			tc.change(&cfg)
			_, err := cfg.resolve()
			if err == nil {
				t.Fatalf("expected a config error")
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("error %q does not name the field %q", err, tc.field)
			}
		})
	}
}

func TestConfigReconnectMaxUnsetFollowsInterval(t *testing.T) {
	// With the maximum left unset, a long interval must not be rejected.
	cfg := validConfig()
	cfg.ReconnectInterval = 2 * time.Minute
	cfg.ReconnectMaxInterval = 0
	rc, err := cfg.resolve()
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if rc.ReconnectMaxInterval != 2*time.Minute {
		t.Fatalf("ReconnectMaxInterval = %v, want it raised to ReconnectInterval", rc.ReconnectMaxInterval)
	}
}

func TestConfigAcceptsIPv6AndFixedEncoderKeys(t *testing.T) {
	cfg := validConfig()
	cfg.Address = "[::1]:5000"
	cfg.HostIP = "::1"
	cfg.EncoderConfig = &zapcore.EncoderConfig{TimeKey: "@timestamp", LevelKey: "", MessageKey: "message"}
	if _, err := cfg.resolve(); err != nil {
		t.Fatalf("resolve: %v", err)
	}
}

func TestConfigIsCopied(t *testing.T) {
	cfg := validConfig()
	cfg.PromoteFields = []string{"trace_id"}
	cfg.ExcludeFields = []string{"password"}
	cfg.StaticFields = map[string]any{"env": "prod"}
	cfg.TLSConfig = &tls.Config{ServerName: "logs.example.com"}
	rc, err := cfg.resolve()
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}

	// Mutating the caller's values afterwards must not change the client.
	cfg.PromoteFields[0] = "level"
	cfg.ExcludeFields[0] = "trace_id"
	cfg.StaticFields["env"] = "staging"
	cfg.StaticFields["appname"] = "hijack"
	cfg.TLSConfig.ServerName = "attacker.example.com"
	cfg.TLSConfig.InsecureSkipVerify = true

	if !rc.isPromoted("trace_id") || rc.isPromoted("level") {
		t.Fatalf("PromoteFields was not copied: %v", rc.PromoteFields)
	}
	if rc.isExcluded("password") != true || rc.isExcluded("trace_id") {
		t.Fatalf("ExcludeFields was not copied: %v", rc.ExcludeFields)
	}
	if len(rc.static) != 1 || rc.static[0].Key != "env" || rc.static[0].String != "prod" || rc.StaticFields["env"] != "prod" {
		t.Fatalf("StaticFields was not copied: %+v %v", rc.static, rc.StaticFields)
	}
	if rc.TLSConfig.ServerName != "logs.example.com" || rc.TLSConfig.InsecureSkipVerify {
		t.Fatalf("TLSConfig was not copied: %+v", rc.TLSConfig)
	}
}

func TestConfigIsCopiedByClient(t *testing.T) {
	cfg := validConfig()
	client, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer client.Close()

	cfg.PromoteFields = []string{"level"}
	cfg.StaticFields = map[string]any{"appname": "hijack"}
	got := client.Config()
	if len(got.PromoteFields) != 0 || len(got.StaticFields) != 0 {
		t.Fatalf("Config() must return the resolved copy, got %+v", got)
	}
	// The returned copy can be changed freely as well.
	got.PromoteFields = append(got.PromoteFields, "level")
	if client.Config().PromoteFields == nil || len(client.Config().PromoteFields) != 0 {
		t.Fatalf("Config() must return a fresh copy")
	}
}
