package logstash

import (
	"sync"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/buffer"
	"go.uber.org/zap/zapcore"
)

var bufPool = buffer.NewPool()

// encoder renders entries as one JSON line with a stable root schema:
//
//	{"@timestamp":..,"level":..,"appname":..,"hostip":..,<static>,<promoted>,"message":..,<meta>,<rest>}
//
// Zap's JSON encoder does the value encoding, but never decides the root keys:
// it does not deduplicate them, so the root is composed here key by key and a
// dynamic field can never override a fixed one.
type encoder struct {
	rc     *resolvedConfig
	values zapcore.Encoder // zap fields to JSON; has no entry keys of its own
	meta   zapcore.Encoder // optional name, caller, function and stack fields

	hasMeta bool

	logfmtPool sync.Pool // *logfmtEncoder
}

func newEncoder(rc *resolvedConfig) *encoder {
	e := &encoder{
		rc: rc,
		values: zapcore.NewJSONEncoder(zapcore.EncoderConfig{
			EncodeTime:          rc.encConfig.EncodeTime,
			EncodeDuration:      rc.encConfig.EncodeDuration,
			NewReflectedEncoder: rc.encConfig.NewReflectedEncoder,
		}),
		meta: zapcore.NewJSONEncoder(zapcore.EncoderConfig{
			NameKey:       rc.encConfig.NameKey,
			CallerKey:     rc.encConfig.CallerKey,
			FunctionKey:   rc.encConfig.FunctionKey,
			StacktraceKey: rc.encConfig.StacktraceKey,
			EncodeCaller:  rc.encConfig.EncodeCaller,
			EncodeName:    rc.encConfig.EncodeName,
		}),
	}
	e.hasMeta = rc.encConfig.NameKey != "" || rc.encConfig.CallerKey != "" ||
		rc.encConfig.FunctionKey != "" || rc.encConfig.StacktraceKey != ""
	e.logfmtPool.New = func() any { return &logfmtEncoder{} }
	return e
}

// encodeEntry renders an entry together with the context fields collected by
// Core.With and the fields passed to the log call. The caller owns the result
// and must call Free on it.
func (e *encoder) encodeEntry(ent zapcore.Entry, ctx, fields []zapcore.Field) (*buffer.Buffer, error) {
	promoted, rest := e.rc.route(ctx, fields)
	msg := ent.Message

	// In flat mode the root fields are encoded first: fields whose key turns
	// out to be reserved are then known and can be appended to the message.
	var flat *buffer.Buffer
	if len(rest) > 0 {
		switch e.rc.FieldMode {
		case FieldModeInline:
			msg += " " + e.encodeLogfmt(rest)
			rest = nil
		case FieldModeFlat:
			var demoted []zapcore.Field
			flat, demoted = e.encodeFlatBody(rest)
			if len(demoted) > 0 {
				msg += " " + e.encodeLogfmt(demoted)
			}
			rest = nil
		}
	}

	body := make([]zapcore.Field, 0, 6+len(e.rc.static)+len(promoted))
	body = append(body,
		zap.Time(KeyTimestamp, ent.Time),
		zap.String(KeyLevel, ent.Level.CapitalString()),
		zap.String(KeyAppName, e.rc.AppName),
	)
	if e.rc.HostIP != "" {
		body = append(body, zap.String(KeyHostIP, e.rc.HostIP))
	}
	body = append(body, e.rc.static...)
	body = append(body, promoted...)
	body = append(body, zap.String(KeyMessage, msg))

	if e.rc.FieldMode == FieldModeObject && len(rest) > 0 {
		nested := rest
		body = append(body, zap.Object(e.rc.FieldsKey, zapcore.ObjectMarshalerFunc(func(enc zapcore.ObjectEncoder) error {
			addFields(enc, nested)
			return nil
		})))
	}

	buf := bufPool.Get()
	buf.AppendByte('{')
	if err := e.appendObjectBody(buf, body); err != nil {
		buf.Free()
		return nil, err
	}
	// The meta encoder writes only a value the entry carries: a name, a caller
	// or a stack. Without any of them it would return an empty object, so the
	// buffer round trip is skipped.
	if e.hasMeta && (ent.LoggerName != "" || ent.Caller.Defined || ent.Stack != "") {
		if err := e.appendEntryBody(buf, e.meta, ent, nil); err != nil {
			buf.Free()
			return nil, err
		}
	}
	if flat != nil {
		appendComma(buf)
		buf.AppendBytes(flat.Bytes())
		flat.Free()
	}
	buf.AppendByte('}')
	buf.AppendByte('\n')
	return buf, nil
}

// encodeFlatBody writes fields at the JSON root. A field whose key is reserved
// is left out and returned instead, so that it cannot override a fixed, static
// or promoted key. This also covers the keys of inlined objects.
func (e *encoder) encodeFlatBody(fields []zapcore.Field) (*buffer.Buffer, []zapcore.Field) {
	sub := e.values.Clone()
	var demoted []zapcore.Field
	g := &rootGuard{ObjectEncoder: sub, reserved: e.rc.isReserved, demoted: &demoted}
	for i := range fields {
		fields[i].AddTo(g)
	}
	obj, err := sub.EncodeEntry(zapcore.Entry{}, nil)
	if err != nil {
		obj.Free()
		return nil, demoted
	}
	body := objectBody(obj.Bytes())
	if len(body) == 0 {
		obj.Free()
		return nil, demoted
	}
	out := bufPool.Get()
	out.AppendBytes(body)
	obj.Free()
	return out, demoted
}

// appendObjectBody encodes fields as the body of a JSON object, without the
// braces, and appends it to dst.
func (e *encoder) appendObjectBody(dst *buffer.Buffer, fields []zapcore.Field) error {
	if len(fields) == 0 {
		return nil
	}
	obj, err := e.values.EncodeEntry(zapcore.Entry{}, fields)
	if err != nil {
		return err
	}
	defer obj.Free()
	return appendBody(dst, objectBody(obj.Bytes()))
}

// appendEntryBody encodes an entry with enc, which must only produce optional
// metadata keys, and appends the result to dst.
func (e *encoder) appendEntryBody(dst *buffer.Buffer, enc zapcore.Encoder, ent zapcore.Entry, fields []zapcore.Field) error {
	obj, err := enc.EncodeEntry(ent, fields)
	if err != nil {
		return err
	}
	defer obj.Free()
	return appendBody(dst, objectBody(obj.Bytes()))
}

func appendBody(dst *buffer.Buffer, body []byte) error {
	if len(body) == 0 {
		return nil
	}
	appendComma(dst)
	_, err := dst.Write(body)
	return err
}

// objectBody strips the braces and the line ending from an encoded object.
func objectBody(obj []byte) []byte {
	// "{" + body + "}" + "\n"
	if len(obj) < 3 {
		return nil
	}
	return obj[1 : len(obj)-2]
}

// appendComma adds a separator when the JSON object being written already has
// a member.
func appendComma(dst *buffer.Buffer) {
	if b := dst.Bytes(); len(b) > 0 && b[len(b)-1] != '{' {
		dst.AppendByte(',')
	}
}

func addFields(enc zapcore.ObjectEncoder, fields []zapcore.Field) {
	for i := range fields {
		fields[i].AddTo(enc)
	}
}

// jsonFieldValue encodes one field with Zap's JSON encoder and returns the JSON
// text of its value. Errors reported by a marshaler are returned unchanged, so
// that Field.AddTo adds its usual "<key>Error" companion field.
func (e *encoder) jsonFieldValue(f zapcore.Field) (string, error) {
	sub := e.values.Clone()
	var err error
	switch f.Type {
	case zapcore.ArrayMarshalerType:
		err = sub.AddArray(f.Key, f.Interface.(zapcore.ArrayMarshaler))
	case zapcore.ObjectMarshalerType:
		err = sub.AddObject(f.Key, f.Interface.(zapcore.ObjectMarshaler))
	case zapcore.ReflectType:
		err = sub.AddReflected(f.Key, f.Interface)
	default:
		f.AddTo(sub)
	}

	// The result is {"<key>":<value>} plus the line ending. The key is escaped,
	// so its length is not known: skip up to the quote that closes it.
	obj, _ := sub.EncodeEntry(zapcore.Entry{}, nil)
	defer obj.Free()
	b := obj.Bytes()
	if len(b) <= 3 { // "{}\n": nothing was written
		return "", err
	}
	b = b[1 : len(b)-2] // strip the braces; the line ending went with them
	i := 1              // b[0] is the quote that opens the key
	for i < len(b) && b[i] != '"' {
		if b[i] == '\\' {
			i++
		}
		i++
	}
	// b[i] closes the key; the value follows the colon after it.
	if i+2 > len(b) {
		return "", err
	}
	return string(b[i+2:]), err
}

// routeScratch holds the per-call scratch space of resolvedConfig.route.
type routeScratch struct {
	keys []string // effective key of each field; "" when it is never merged
	drop []bool
}

// route merges context fields and call fields, applies ExcludeFields and splits
// the result into promoted fields and the rest.
//
// Context fields come first. When a key occurs more than once the last
// occurrence wins, so a field passed to a log call overrides a context field of
// the same name. Keys are compared with their namespace prefix, and namespace
// markers and inlined objects are never merged.
func (rc *resolvedConfig) route(ctx, fields []zapcore.Field) (promoted, rest []zapcore.Field) {
	combined := ctx
	if len(fields) > 0 {
		combined = make([]zapcore.Field, 0, len(ctx)+len(fields))
		combined = append(combined, ctx...)
		combined = append(combined, fields...)
	}
	n := len(combined)
	if n == 0 {
		return nil, nil
	}

	s := routePool.Get().(*routeScratch)
	if cap(s.keys) < n {
		s.keys = make([]string, n)
		s.drop = make([]bool, n)
	}
	keys, drop := s.keys[:n], s.drop[:n]
	for i := range keys {
		keys[i] = ""
		drop[i] = false
	}

	prefix := ""
	excluded := false // inside a namespace listed in ExcludeFields
	for i := range combined {
		f := &combined[i]
		switch {
		case f.Type == zapcore.SkipType:
			drop[i] = true
		case excluded:
			drop[i] = true
		case f.Type == zapcore.NamespaceType:
			// A namespace stays open until the end of the field list, so
			// excluding one drops everything that follows inside it.
			if rc.isExcluded(f.Key) {
				excluded = true
				drop[i] = true
			} else {
				prefix += f.Key + "."
			}
		case f.Type == zapcore.InlineMarshalerType:
			// Its keys are only known when it is marshaled; never merged.
		case rc.isExcluded(f.Key):
			drop[i] = true
		default:
			keys[i] = prefix + f.Key
		}
	}

	// n is small, so a scan is cheaper than a map.
	for i := 0; i < n; i++ {
		if keys[i] == "" {
			continue
		}
		for j := i + 1; j < n; j++ {
			if keys[j] == keys[i] {
				drop[i] = true
				break
			}
		}
	}

	for i := range combined {
		if drop[i] {
			continue
		}
		// Only a top-level field can be promoted. Its effective key has no
		// namespace prefix, so it equals the field's own key.
		if keys[i] == combined[i].Key && rc.isPromoted(keys[i]) {
			promoted = append(promoted, combined[i])
		} else {
			rest = append(rest, combined[i])
		}
	}

	routePool.Put(s)
	return promoted, rest
}

var routePool = sync.Pool{New: func() any { return &routeScratch{} }}

// rootGuard is a zapcore.ObjectEncoder that writes to another encoder, except
// for fields whose key is reserved: those are collected instead of written.
type rootGuard struct {
	zapcore.ObjectEncoder
	reserved func(string) bool
	demoted  *[]zapcore.Field
	nested   bool // a namespace is open: the following keys are not at the root
}

func (g *rootGuard) take(key string) bool {
	if g.nested || !g.reserved(key) {
		return false
	}
	return true
}

func (g *rootGuard) keep(f zapcore.Field) {
	*g.demoted = append(*g.demoted, f)
}

func (g *rootGuard) AddArray(key string, v zapcore.ArrayMarshaler) error {
	if g.take(key) {
		g.keep(zap.Array(key, v))
		return nil
	}
	return g.ObjectEncoder.AddArray(key, v)
}

func (g *rootGuard) AddObject(key string, v zapcore.ObjectMarshaler) error {
	if g.take(key) {
		g.keep(zap.Object(key, v))
		return nil
	}
	return g.ObjectEncoder.AddObject(key, v)
}

func (g *rootGuard) AddReflected(key string, v interface{}) error {
	if g.take(key) {
		g.keep(zap.Reflect(key, v))
		return nil
	}
	return g.ObjectEncoder.AddReflected(key, v)
}

func (g *rootGuard) AddBinary(key string, v []byte) {
	if g.take(key) {
		g.keep(zap.Binary(key, v))
		return
	}
	g.ObjectEncoder.AddBinary(key, v)
}

func (g *rootGuard) AddByteString(key string, v []byte) {
	if g.take(key) {
		g.keep(zap.ByteString(key, v))
		return
	}
	g.ObjectEncoder.AddByteString(key, v)
}

func (g *rootGuard) AddBool(key string, v bool) {
	if g.take(key) {
		g.keep(zap.Bool(key, v))
		return
	}
	g.ObjectEncoder.AddBool(key, v)
}

func (g *rootGuard) AddComplex128(key string, v complex128) {
	if g.take(key) {
		g.keep(zap.Complex128(key, v))
		return
	}
	g.ObjectEncoder.AddComplex128(key, v)
}

func (g *rootGuard) AddComplex64(key string, v complex64) {
	if g.take(key) {
		g.keep(zap.Complex64(key, v))
		return
	}
	g.ObjectEncoder.AddComplex64(key, v)
}

func (g *rootGuard) AddDuration(key string, v time.Duration) {
	if g.take(key) {
		g.keep(zap.Duration(key, v))
		return
	}
	g.ObjectEncoder.AddDuration(key, v)
}

func (g *rootGuard) AddFloat64(key string, v float64) {
	if g.take(key) {
		g.keep(zap.Float64(key, v))
		return
	}
	g.ObjectEncoder.AddFloat64(key, v)
}

func (g *rootGuard) AddFloat32(key string, v float32) {
	if g.take(key) {
		g.keep(zap.Float32(key, v))
		return
	}
	g.ObjectEncoder.AddFloat32(key, v)
}

func (g *rootGuard) AddInt(key string, v int) {
	if g.take(key) {
		g.keep(zap.Int(key, v))
		return
	}
	g.ObjectEncoder.AddInt(key, v)
}

func (g *rootGuard) AddInt64(key string, v int64) {
	if g.take(key) {
		g.keep(zap.Int64(key, v))
		return
	}
	g.ObjectEncoder.AddInt64(key, v)
}

func (g *rootGuard) AddInt32(key string, v int32) {
	if g.take(key) {
		g.keep(zap.Int32(key, v))
		return
	}
	g.ObjectEncoder.AddInt32(key, v)
}

func (g *rootGuard) AddInt16(key string, v int16) {
	if g.take(key) {
		g.keep(zap.Int16(key, v))
		return
	}
	g.ObjectEncoder.AddInt16(key, v)
}

func (g *rootGuard) AddInt8(key string, v int8) {
	if g.take(key) {
		g.keep(zap.Int8(key, v))
		return
	}
	g.ObjectEncoder.AddInt8(key, v)
}

func (g *rootGuard) AddString(key, v string) {
	if g.take(key) {
		g.keep(zap.String(key, v))
		return
	}
	g.ObjectEncoder.AddString(key, v)
}

func (g *rootGuard) AddTime(key string, v time.Time) {
	if g.take(key) {
		g.keep(zap.Time(key, v))
		return
	}
	g.ObjectEncoder.AddTime(key, v)
}

func (g *rootGuard) AddUint(key string, v uint) {
	if g.take(key) {
		g.keep(zap.Uint(key, v))
		return
	}
	g.ObjectEncoder.AddUint(key, v)
}

func (g *rootGuard) AddUint64(key string, v uint64) {
	if g.take(key) {
		g.keep(zap.Uint64(key, v))
		return
	}
	g.ObjectEncoder.AddUint64(key, v)
}

func (g *rootGuard) AddUint32(key string, v uint32) {
	if g.take(key) {
		g.keep(zap.Uint32(key, v))
		return
	}
	g.ObjectEncoder.AddUint32(key, v)
}

func (g *rootGuard) AddUint16(key string, v uint16) {
	if g.take(key) {
		g.keep(zap.Uint16(key, v))
		return
	}
	g.ObjectEncoder.AddUint16(key, v)
}

func (g *rootGuard) AddUint8(key string, v uint8) {
	if g.take(key) {
		g.keep(zap.Uint8(key, v))
		return
	}
	g.ObjectEncoder.AddUint8(key, v)
}

func (g *rootGuard) AddUintptr(key string, v uintptr) {
	if g.take(key) {
		g.keep(zap.Uintptr(key, v))
		return
	}
	g.ObjectEncoder.AddUintptr(key, v)
}

func (g *rootGuard) OpenNamespace(key string) {
	g.nested = true
	g.ObjectEncoder.OpenNamespace(key)
}
