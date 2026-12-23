package logstash

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// testTime has a fixed zone so that @timestamp is deterministic.
var testTime = time.Date(2026, 12, 23, 15, 0, 0, 0, time.FixedZone("CST", 8*3600))

// encodeLine runs the encoder on one entry and returns the JSON line.
func encodeLine(t *testing.T, cfg Config, ent zapcore.Entry, ctx, fields []zapcore.Field) string {
	t.Helper()
	rc, err := cfg.resolve()
	if err != nil {
		t.Fatalf("resolve config: %v", err)
	}
	buf, err := newEncoder(rc).encodeEntry(ent, ctx, fields)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	line := buf.String()
	buf.Free()
	return line
}

// decodeLine checks that a line is a single terminated JSON record and parses it.
func decodeLine(t *testing.T, line string) map[string]any {
	t.Helper()
	if !strings.HasSuffix(line, "\n") || strings.Count(line, "\n") != 1 {
		t.Fatalf("line must end with exactly one newline, got %q", line)
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(line), &m); err != nil {
		t.Fatalf("line is not valid JSON: %v\n%s", err, line)
	}
	return m
}

// keys returns the keys of a JSON object in the order they were written.
func keys(t *testing.T, line string) []string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(line))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		t.Fatalf("expected a JSON object, got %v (%v)", tok, err)
	}
	var out []string
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("token: %v", err)
		}
		out = append(out, tok.(string))
		var v any
		if err := dec.Decode(&v); err != nil {
			t.Fatalf("value: %v", err)
		}
	}
	return out
}

type kv struct {
	key string
	val string
}

// parseLogfmt splits a logfmt fragment back into pairs, proving that quoting
// and escaping kept the key=value structure intact.
func parseLogfmt(t *testing.T, s string) []kv {
	t.Helper()
	var pairs []kv
	for s != "" {
		var p kv
		p.key, s = readLogfmtToken(t, s)
		if !strings.HasPrefix(s, "=") {
			t.Fatalf("expected '=' after key %q in %q", p.key, s)
		}
		p.val, s = readLogfmtToken(t, s[1:])
		pairs = append(pairs, p)
		if s != "" {
			if !strings.HasPrefix(s, " ") {
				t.Fatalf("expected a space between pairs in %q", s)
			}
			s = s[1:]
		}
	}
	return pairs
}

func readLogfmtToken(t *testing.T, s string) (string, string) {
	t.Helper()
	if strings.HasPrefix(s, `"`) {
		for i := 1; i < len(s); i++ {
			if s[i] == '\\' {
				i++
				continue
			}
			if s[i] == '"' {
				v, err := strconv.Unquote(s[:i+1])
				if err != nil {
					t.Fatalf("unquote %q: %v", s[:i+1], err)
				}
				return v, s[i+1:]
			}
		}
		t.Fatalf("unterminated quoted token in %q", s)
	}
	if i := strings.IndexAny(s, "= "); i >= 0 {
		return s[:i], s[i:]
	}
	return s, ""
}

func entry(level zapcore.Level, msg string) zapcore.Entry {
	return zapcore.Entry{Level: level, Time: testTime, Message: msg}
}

func baseConfig() Config {
	cfg := DefaultConfig()
	cfg.Address = "127.0.0.1:5000"
	cfg.AppName = "order-service"
	cfg.HostIP = "172.16.1.10"
	return cfg
}

func TestInlineMode_SpecExample(t *testing.T) {
	line := encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "order created"), nil, []zapcore.Field{
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
		zap.String("customer_name", "Zhang San"),
		zap.Bool("success", true),
	})
	got := decodeLine(t, line)

	want := `"@timestamp":"2026-12-23T15:00:00+08:00","level":"INFO","appname":"order-service","hostip":"172.16.1.10","message":"order created amount=100 customer_name=\"Zhang San\" order_id=123 success=true"}`
	if strings.TrimSuffix(line, "\n") != "{"+want {
		t.Fatalf("unexpected line:\n%s", line)
	}
	if len(got) != 5 {
		t.Fatalf("dynamic fields must not create root fields, got %v", got)
	}
}

func TestInlineMode_NoFieldsKeepsMessage(t *testing.T) {
	line := encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "hello"), nil, nil)
	if got := decodeLine(t, line)["message"]; got != "hello" {
		t.Fatalf("message = %q, want %q", got, "hello")
	}

	// Fields that only produce pairs which are dropped must not add a space.
	line = encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "hello"), nil, []zapcore.Field{zap.Skip()})
	if got := decodeLine(t, line)["message"]; got != "hello" {
		t.Fatalf("message = %q, want %q", got, "hello")
	}
}

func TestLevelsAreUppercase(t *testing.T) {
	for _, tc := range []struct {
		level zapcore.Level
		want  string
	}{
		{zapcore.DebugLevel, "DEBUG"},
		{zapcore.InfoLevel, "INFO"},
		{zapcore.WarnLevel, "WARN"},
		{zapcore.ErrorLevel, "ERROR"},
		{zapcore.DPanicLevel, "DPANIC"},
		{zapcore.PanicLevel, "PANIC"},
		{zapcore.FatalLevel, "FATAL"},
	} {
		line := encodeLine(t, baseConfig(), entry(tc.level, "m"), nil, nil)
		if got := decodeLine(t, line)["level"]; got != tc.want {
			t.Errorf("level %v encoded as %q, want %q", tc.level, got, tc.want)
		}
	}
}

func TestHostIPOmittedWhenEmpty(t *testing.T) {
	cfg := baseConfig()
	cfg.HostIP = ""
	m := decodeLine(t, encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, nil))
	if _, ok := m["hostip"]; ok {
		t.Fatalf("hostip must be omitted when HostIP is empty, got %v", m)
	}
	if len(m) != 4 {
		t.Fatalf("unexpected record %v", m)
	}
}

func TestInlineMode_AllFieldTypes(t *testing.T) {
	type plain struct {
		Name string `json:"name"`
	}
	loc := time.FixedZone("CST", 8*3600)
	fields := []zapcore.Field{
		zap.String("s", "text"),
		zap.ByteString("bs", []byte("bytes")),
		zap.Bool("b", true),
		zap.Int("i", -7),
		zap.Int64("i64", -1<<40),
		zap.Int32("i32", 32),
		zap.Int16("i16", 16),
		zap.Int8("i8", -8),
		zap.Uint("u", 7),
		zap.Uint64("u64", 1<<40),
		zap.Uint32("u32", 32),
		zap.Uint16("u16", 16),
		zap.Uint8("u8", 8),
		zap.Uintptr("up", 42),
		zap.Float32("f32", 1.5),
		zap.Float64("f64", -0.25),
		zap.Duration("d", 1500*time.Millisecond),
		zap.Duration("d_long", 90*time.Minute),
		zap.Time("t", testTime.In(loc)),
		zap.Error(errors.New("boom")),
		zap.Any("any_map", map[string]any{"k": "v", "n": 1}),
		zap.Any("any_slice", []int{1, 2, 3}),
		zap.Any("any_struct", plain{"x"}),
		zap.Any("any_bool", false),
		zap.Stringer("str", stringer{"stringer"}),
		zap.Binary("bin", []byte{0xff, 0x00}),
		zap.Complex128("c128", complex(1, 2)),
	}
	want := map[string]string{
		"s": "text", "bs": "bytes", "b": "true",
		"i": "-7", "i64": "-1099511627776", "i32": "32", "i16": "16", "i8": "-8",
		"u": "7", "u64": "1099511627776", "u32": "32", "u16": "16", "u8": "8", "up": "42",
		"f32": "1.5", "f64": "-0.25",
		"d": "1.5s", "d_long": "1h30m0s",
		"t":       "2026-12-23T15:00:00+08:00",
		"error":   "boom",
		"any_map": `{"k":"v","n":1}`, "any_slice": `[1,2,3]`, "any_struct": `{"name":"x"}`, "any_bool": "false",
		"str":  "stringer",
		"bin":  "/wA=",
		"c128": "1+2i",
	}

	m := decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), nil, fields))
	if len(m) != 5 {
		t.Fatalf("no dynamic field may reach the root in inline mode, got %v", m)
	}
	pairs := parseLogfmt(t, strings.TrimPrefix(m["message"].(string), "m "))
	got := map[string]string{}
	for _, p := range pairs {
		got[p.key] = p.val
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s = %q, want %q", k, got[k], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("got %d pairs, want %d: %v", len(got), len(want), got)
	}
}

func TestInlineMode_SpecialCharacters(t *testing.T) {
	values := []string{
		"two words",
		`quote"inside`,
		`back\slash`,
		"equals=inside",
		"line\nbreak",
		"tab\there",
		"中文值",
		"",
		"\x00\x7f",
		"invalid\xffutf8",
		"{json:\"like\"}",
	}
	var fields []zapcore.Field
	for i, v := range values {
		fields = append(fields, zap.String(fmt.Sprintf("k%02d", i), v))
	}
	m := decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), nil, fields))

	pairs := parseLogfmt(t, strings.TrimPrefix(m["message"].(string), "m "))
	if len(pairs) != len(values) {
		t.Fatalf("got %d pairs, want %d: %v", len(pairs), len(values), pairs)
	}
	for i, p := range pairs {
		if p.key != fmt.Sprintf("k%02d", i) {
			t.Errorf("pair %d has key %q", i, p.key)
		}
		if p.val != values[i] {
			t.Errorf("value %d = %q, want %q", i, p.val, values[i])
		}
	}
}

func TestInlineMode_SpecialCharacterKeys(t *testing.T) {
	line := encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{
		zap.String("key with space", "v1"),
		zap.String(`key"quote`, "v2"),
		zap.String("", "v3"),
	})
	m := decodeLine(t, line)
	pairs := parseLogfmt(t, strings.TrimPrefix(m["message"].(string), "m "))
	want := []kv{{"", "v3"}, {"key with space", "v1"}, {`key"quote`, "v2"}}
	if len(pairs) != len(want) {
		t.Fatalf("got %v, want %v", pairs, want)
	}
	for i := range want {
		if pairs[i] != want[i] {
			t.Errorf("pair %d = %v, want %v", i, pairs[i], want[i])
		}
	}
}

func TestInlineMode_FieldOrderIsStable(t *testing.T) {
	fields := []zapcore.Field{
		zap.String("zeta", "1"), zap.String("alpha", "2"), zap.String("mid", "3"),
		zap.Int("beta", 4), zap.Bool("Alpha", true),
	}
	m := decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), nil, fields))
	want := `m Alpha=true alpha=2 beta=4 mid=3 zeta=1`
	if got := m["message"]; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}

func TestInlineMode_LastValueWins(t *testing.T) {
	line := encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{
		zap.String("k", "first"), zap.Int("n", 1), zap.String("k", "second"), zap.Int("n", 2), zap.Bool("k", true),
	})
	m := decodeLine(t, line)
	if got := m["message"]; got != "m k=true n=2" {
		t.Fatalf("message = %q", got)
	}
}

func TestContextFields(t *testing.T) {
	ctx := []zapcore.Field{zap.String("tenant", "acme"), zap.Int("status", 0)}

	// Context fields are in every record.
	m := decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), ctx, nil))
	if got := m["message"]; got != `m status=0 tenant=acme` {
		t.Fatalf("message = %q", got)
	}

	// A field of the call overrides a context field with the same key.
	m = decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "request handled"), ctx, []zapcore.Field{
		zap.Int("status", 200), zap.String("tenant", "other"), zap.String("path", "/orders"),
	}))
	if got := m["message"]; got != `request handled path=/orders status=200 tenant=other` {
		t.Fatalf("message = %q", got)
	}

	// A namespaced key and a top-level key are different keys.
	ns := []zapcore.Field{zap.String("id", "top"), zap.Namespace("req"), zap.String("id", "r-1")}
	m = decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), ns, nil))
	if got := m["message"]; got != `m id=top req.id=r-1` {
		t.Fatalf("message = %q", got)
	}

	// As in zap, a namespace left open by the context also applies to the
	// fields of the call, so the call's field overrides the namespaced one.
	m = decodeLine(t, encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), ns, []zapcore.Field{zap.String("id", "override")}))
	if got := m["message"]; got != `m id=top req.id=override` {
		t.Fatalf("message = %q", got)
	}
}

func TestPromoteFields(t *testing.T) {
	cfg := baseConfig()
	cfg.PromoteFields = []string{"trace_id"}
	line := encodeLine(t, cfg, entry(zapcore.InfoLevel, "order created"), nil, []zapcore.Field{
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
	})
	want := `{"@timestamp":"2026-12-23T15:00:00+08:00","level":"INFO","appname":"order-service","hostip":"172.16.1.10","trace_id":"abc123","message":"order created amount=100 order_id=123"}`
	if strings.TrimSuffix(line, "\n") != want {
		t.Fatalf("unexpected line:\n%s", line)
	}

	// Promotion applies to promoted context fields as well.
	line = encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), []zapcore.Field{zap.String("trace_id", "ctx")}, nil)
	if got := decodeLine(t, line)["trace_id"]; got != "ctx" {
		t.Fatalf("trace_id = %v", got)
	}

	// A promoted field keeps its type.
	line = encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{zap.Int("trace_id", 7)})
	if got := decodeLine(t, line)["trace_id"]; got != float64(7) {
		t.Fatalf("trace_id = %v (%T)", got, got)
	}

	// A field inside a namespace is not pulled out of it.
	line = encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{zap.Namespace("req"), zap.String("trace_id", "nested")})
	m := decodeLine(t, line)
	if _, ok := m["trace_id"]; ok {
		t.Fatalf("nested field must not be promoted: %v", m)
	}
	if m["message"] != `m req.trace_id=nested` {
		t.Fatalf("message = %q", m["message"])
	}
}

func TestPromoteFields_InObjectAndFlatMode(t *testing.T) {
	fields := []zapcore.Field{zap.String("trace_id", "abc"), zap.String("order_id", "123")}
	for _, mode := range []FieldMode{FieldModeObject, FieldModeFlat} {
		cfg := baseConfig()
		cfg.FieldMode = mode
		cfg.PromoteFields = []string{"trace_id"}
		m := decodeLine(t, encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, fields))
		if m["trace_id"] != "abc" {
			t.Errorf("%s: trace_id = %v, want it promoted to the root", mode, m["trace_id"])
		}
		if mode == FieldModeObject {
			if m["message"] != "m" {
				t.Errorf("object: message = %q", m["message"])
			}
			if fmt.Sprint(m["fields"]) != "map[order_id:123]" {
				t.Errorf("object: fields = %v", m["fields"])
			}
		} else {
			if m["order_id"] != "123" {
				t.Errorf("flat: order_id = %v", m["order_id"])
			}
		}
	}
}

func TestExcludeFields(t *testing.T) {
	cfg := baseConfig()
	cfg.ExcludeFields = []string{"password", "TOKEN", "secret"}
	cfg.PromoteFields = []string{"trace_id"}
	m := decodeLine(t, encodeLine(t, cfg, entry(zapcore.InfoLevel, "login"), []zapcore.Field{zap.String("password", "ctx")}, []zapcore.Field{
		zap.String("name", "bob"),
		zap.String("Password", "call"),    // excluded, and must not override
		zap.String("token", "t"),          // case-insensitive
		zap.String("trace_id", "trace-1"), // promoted
		zap.String("id", "x"),             // kept
		zap.String("trace_id", "trace-2"), // promoted, last wins
	}))
	if got := m["message"]; got != `login id=x name=bob` {
		t.Fatalf("message = %q", got)
	}
	if m["trace_id"] != "trace-2" {
		t.Fatalf("trace_id = %v", m["trace_id"])
	}

	// Excluding a namespace drops everything inside it, nested namespaces too.
	line := encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{
		zap.String("keep", "1"),
		zap.Namespace("secret"),
		zap.String("method", "GET"),
		zap.Namespace("inner"),
		zap.String("deep", "v"),
	})
	if got := decodeLine(t, line)["message"]; got != `m keep=1` {
		t.Fatalf("message = %q", got)
	}
}

func TestObjectMode(t *testing.T) {
	cfg := baseConfig()
	cfg.FieldMode = FieldModeObject
	line := encodeLine(t, cfg, entry(zapcore.InfoLevel, "order created"), []zapcore.Field{zap.String("tenant", "acme")}, []zapcore.Field{
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
		zap.Duration("took", time.Second),
		zap.Any("tags", []string{"a", "b"}),
		zap.Namespace("req"),
		zap.String("id", "r-1"),
	})
	if got := keys(t, line); strings.Join(got, ",") != "@timestamp,level,appname,hostip,message,fields" {
		t.Fatalf("root keys = %v", got)
	}
	m := decodeLine(t, line)
	if m["message"] != "order created" {
		t.Fatalf("message = %q", m["message"])
	}
	raw, _ := json.Marshal(m["fields"])
	want := `{"amount":100,"order_id":"123","req":{"id":"r-1"},"tags":["a","b"],"tenant":"acme","took":1000000000}`
	if string(raw) != want {
		t.Fatalf("fields = %s, want %s", raw, want)
	}

	// Without dynamic fields the object is omitted.
	line = encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, nil)
	if _, ok := decodeLine(t, line)["fields"]; ok {
		t.Fatalf("fields must be omitted when there is nothing to nest")
	}
}

func TestObjectMode_FieldsKey(t *testing.T) {
	cfg := baseConfig()
	cfg.FieldMode = FieldModeObject
	cfg.FieldsKey = `we"ird`
	line := encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{zap.Int("n", 1)})
	if !strings.Contains(line, `"we\"ird":{"n":1}`) {
		t.Fatalf("FieldsKey must be JSON-escaped: %s", line)
	}
}

func TestFlatMode(t *testing.T) {
	cfg := baseConfig()
	cfg.FieldMode = FieldModeFlat
	cfg.StaticFields = map[string]any{"env": "prod"}
	cfg.PromoteFields = []string{"trace_id"}
	line := encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{
		zap.Int("n", 1),
		zap.Inline(zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error {
			enc.AddString("inlined", "yes")
			enc.AddString("level", "hijack") // reserved: must not override the level
			return nil
		})),
		zap.String("trace_id", "abc"),
		// Reserved or static keys are kept out of the root.
		zap.String("message", "hijack"),
		zap.Int("appname", 1),
		zap.String("env", "dynamic"),
		zap.Namespace("req"),
		zap.String("id", "r-1"),
	})
	if got := keys(t, line); strings.Join(got, ",") != "@timestamp,level,appname,hostip,env,trace_id,message,n,inlined,req" {
		t.Fatalf("root keys = %v\n%s", got, line)
	}
	m := decodeLine(t, line)
	if m["level"] != "INFO" || m["appname"] != "order-service" || m["env"] != "prod" {
		t.Fatalf("fixed or static keys were overridden: %v", m)
	}
	if m["inlined"] != "yes" || m["n"] != float64(1) {
		t.Fatalf("flat fields missing: %v", m)
	}
	if got := m["message"]; got != `m appname=1 env=dynamic level=hijack message=hijack` {
		t.Fatalf("message = %q", got)
	}
	if fmt.Sprint(m["req"]) != "map[id:r-1]" {
		t.Fatalf("req = %v", m["req"])
	}
}

func TestStaticFields(t *testing.T) {
	cfg := baseConfig()
	cfg.StaticFields = map[string]any{
		"env": "prod", "region": 1, "ratio": 0.5, "ok": true, "when": testTime, "took": time.Second, "raw": []byte{1, 2},
		"obj": map[string]int{"a": 1},
	}
	line := encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, nil)
	if got := keys(t, line); strings.Join(got, ",") != "@timestamp,level,appname,hostip,env,obj,ok,ratio,raw,region,took,when,message" {
		t.Fatalf("static fields must be sorted and precede the message, got %v", keys(t, line))
	}
	m := decodeLine(t, line)
	for k, want := range map[string]any{
		"env": "prod", "region": float64(1), "ratio": 0.5, "ok": true,
		"when": "2026-12-23T15:00:00+08:00", "took": float64(1000000000), "raw": "AQI=",
		"obj": map[string]any{"a": float64(1)},
	} {
		if fmt.Sprint(m[k]) != fmt.Sprint(want) {
			t.Errorf("%s = %v (%T), want %v", k, m[k], m[k], want)
		}
	}
}

func TestEncoderConfig(t *testing.T) {
	enc := DefaultEncoderConfig()
	enc.CallerKey = "caller"
	enc.FunctionKey = "func"
	enc.StacktraceKey = "stack"
	enc.NameKey = "logger"
	cfg := baseConfig()
	cfg.EncoderConfig = &enc

	ent := entry(zapcore.ErrorLevel, "boom")
	ent.LoggerName = "srv"
	ent.Caller = zapcore.EntryCaller{Defined: true, PC: 1, File: "/a/b/c.go", Line: 42, Function: "pkg.F"}
	ent.Stack = "goroutine 1:\n..."
	line := encodeLine(t, cfg, ent, nil, []zapcore.Field{zap.String("caller", "hijack")})
	want := `"@timestamp":"2026-12-23T15:00:00+08:00","level":"ERROR","appname":"order-service","hostip":"172.16.1.10","message":"boom caller=hijack","logger":"srv","caller":"b/c.go:42","func":"pkg.F","stack":"goroutine 1:\n..."`
	if strings.TrimSuffix(line, "\n") != "{"+want+"}" {
		t.Fatalf("unexpected line:\n%s", line)
	}

	// Time and duration encoders apply to the fixed timestamp and to dynamic fields.
	enc = DefaultEncoderConfig()
	enc.EncodeTime = zapcore.EpochMillisTimeEncoder
	enc.EncodeDuration = zapcore.StringDurationEncoder
	cfg.EncoderConfig = &enc
	cfg.FieldMode = FieldModeFlat
	line = encodeLine(t, cfg, entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{zap.Duration("took", time.Second), zap.Time("at", testTime)})
	m := decodeLine(t, line)
	if m["@timestamp"] != float64(testTime.UnixMilli()) || m["at"] != float64(testTime.UnixMilli()) || m["took"] != "1s" {
		t.Fatalf("custom encoders not applied: %v", m)
	}
}

func TestMarshalerFailureIsNotSilent(t *testing.T) {
	boom := errors.New("boom")
	fail := zapcore.ObjectMarshalerFunc(func(zapcore.ObjectEncoder) error { return boom })
	line := encodeLine(t, baseConfig(), entry(zapcore.InfoLevel, "m"), nil, []zapcore.Field{
		zap.Object("obj", fail),
		zap.Array("arr", zapcore.ArrayMarshalerFunc(func(zapcore.ArrayEncoder) error { return boom })),
		zap.Reflect("chan", make(chan int)),
		zap.Stringer("panicky", panickyStringer{}),
	})
	// Mirrors zap's own JSON output, which adds an "<key>Error" field and
	// keeps whatever the marshaler wrote before it failed.
	want := `m arr=[] arrError=boom chanError="json: unsupported type: chan int" obj={} objError=boom panickyError="PANIC=oops"`
	if got := decodeLine(t, line)["message"]; got != want {
		t.Fatalf("message = %q, want %q", got, want)
	}
}

type stringer struct{ name string }

func (s stringer) String() string { return s.name }

type panickyStringer struct{}

func (panickyStringer) String() string { panic("oops") }
