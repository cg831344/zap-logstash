package logstash

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// logfmtPair is one rendered key=value pair. sortKey is the raw, namespaced
// key that decides the order; text is the escaped "key=value".
type logfmtPair struct {
	sortKey string
	text    string
}

// logfmtEncoder is a zapcore.ObjectEncoder that renders fields as logfmt-like
// key=value pairs; see encodeKey and quoteIfNeeded for the exact format. A
// single instance is not safe for concurrent use; take one from
// encoder.logfmtPool.
type logfmtEncoder struct {
	enc    *encoder
	pairs  []logfmtPair
	prefix string // namespace prefix, e.g. "http."
}

// add appends a pair whose value is already escaped.
func (l *logfmtEncoder) add(key, val string) {
	full := l.prefix + key
	l.pairs = append(l.pairs, logfmtPair{sortKey: full, text: encodeKey(full) + "=" + val})
}

func (l *logfmtEncoder) addString(key, val string) {
	l.add(key, quoteIfNeeded(val))
}

// addJSON appends the compact JSON text of a composite value. A value that is
// itself a JSON string is written without its quotes, like any other string.
// Marshal errors are returned so that Field.AddTo adds its usual "<key>Error"
// companion field.
func (l *logfmtEncoder) addJSON(f zapcore.Field) error {
	val, err := l.enc.jsonFieldValue(f)
	if val == "" {
		return err // nothing was written
	}
	l.addString(f.Key, unquoteJSON(val))
	return err
}

func (l *logfmtEncoder) AddArray(key string, v zapcore.ArrayMarshaler) error {
	return l.addJSON(zap.Array(key, v))
}

func (l *logfmtEncoder) AddObject(key string, v zapcore.ObjectMarshaler) error {
	return l.addJSON(zap.Object(key, v))
}

func (l *logfmtEncoder) AddReflected(key string, v interface{}) error {
	return l.addJSON(zap.Reflect(key, v))
}

func (l *logfmtEncoder) AddBinary(key string, v []byte) {
	l.addString(key, base64.StdEncoding.EncodeToString(v))
}

func (l *logfmtEncoder) AddByteString(key string, v []byte) {
	l.addString(key, string(v))
}

func (l *logfmtEncoder) AddBool(key string, v bool) {
	l.add(key, strconv.FormatBool(v))
}

func (l *logfmtEncoder) AddComplex128(key string, v complex128) {
	l.addJSON(zap.Complex128(key, v))
}

func (l *logfmtEncoder) AddComplex64(key string, v complex64) {
	l.addJSON(zap.Complex64(key, v))
}

// AddDuration applies EncoderConfig.EncodeDuration, as the other field modes
// and promoted fields do, so that a duration reads the same everywhere.
func (l *logfmtEncoder) AddDuration(key string, v time.Duration) {
	val, _ := l.enc.jsonFieldValue(zap.Duration(key, v))
	l.add(key, unquoteJSON(val))
}

func (l *logfmtEncoder) AddFloat64(key string, v float64) {
	l.add(key, strconv.FormatFloat(v, 'f', -1, 64))
}

func (l *logfmtEncoder) AddFloat32(key string, v float32) {
	l.add(key, strconv.FormatFloat(float64(v), 'f', -1, 32))
}

func (l *logfmtEncoder) AddInt(key string, v int) {
	l.add(key, strconv.FormatInt(int64(v), 10))
}

func (l *logfmtEncoder) AddInt64(key string, v int64) {
	l.add(key, strconv.FormatInt(v, 10))
}

func (l *logfmtEncoder) AddInt32(key string, v int32) {
	l.add(key, strconv.FormatInt(int64(v), 10))
}

func (l *logfmtEncoder) AddInt16(key string, v int16) {
	l.add(key, strconv.FormatInt(int64(v), 10))
}

func (l *logfmtEncoder) AddInt8(key string, v int8) {
	l.add(key, strconv.FormatInt(int64(v), 10))
}

func (l *logfmtEncoder) AddString(key, v string) {
	l.addString(key, v)
}

// AddTime honors EncoderConfig.EncodeTime so that a time reads the same whether
// it is promoted or inlined.
func (l *logfmtEncoder) AddTime(key string, v time.Time) {
	val, _ := l.enc.jsonFieldValue(zap.Time(key, v))
	l.add(key, unquoteJSON(val))
}

func (l *logfmtEncoder) AddUint(key string, v uint) {
	l.add(key, strconv.FormatUint(uint64(v), 10))
}

func (l *logfmtEncoder) AddUint64(key string, v uint64) {
	l.add(key, strconv.FormatUint(v, 10))
}

func (l *logfmtEncoder) AddUint32(key string, v uint32) {
	l.add(key, strconv.FormatUint(uint64(v), 10))
}

func (l *logfmtEncoder) AddUint16(key string, v uint16) {
	l.add(key, strconv.FormatUint(uint64(v), 10))
}

func (l *logfmtEncoder) AddUint8(key string, v uint8) {
	l.add(key, strconv.FormatUint(uint64(v), 10))
}

func (l *logfmtEncoder) AddUintptr(key string, v uintptr) {
	l.add(key, strconv.FormatUint(uint64(v), 10))
}

// OpenNamespace nests the following fields under "<key>.".
func (l *logfmtEncoder) OpenNamespace(key string) {
	l.prefix += key + "."
}

// encodeLogfmt renders fields as logfmt-like pairs sorted by key, so that the
// same fields always produce the same text. Sorting is stable, so pairs that
// share a key keep their order.
//
// The format is a subset that go-logfmt's decoder reads, not go-logfmt itself:
// a key is a bare token (see encodeKey) and a value is bare or quoted with the
// escapes of quoteIfNeeded.
func (e *encoder) encodeLogfmt(fields []zapcore.Field) string {
	l := e.logfmtPool.Get().(*logfmtEncoder)
	l.enc, l.pairs, l.prefix = e, l.pairs[:0], ""
	for i := range fields {
		fields[i].AddTo(l)
	}
	pairs := l.pairs

	size := 0
	for i := range pairs {
		size += len(pairs[i].text) + 1
	}
	// Sort by the raw key, so that the order does not depend on quoting.
	sort.SliceStable(pairs, func(i, j int) bool { return pairs[i].sortKey < pairs[j].sortKey })

	var b strings.Builder
	b.Grow(size)
	for i := range pairs {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(pairs[i].text)
	}
	e.logfmtPool.Put(l)
	return b.String()
}

// encodeKey writes key as it is while it consists only of ASCII letters,
// digits, '_', '.' and '-', which is the form keys should have. Any other
// byte, in any other key, is written as %XX with upper-case hex digits. The
// result is always a bare token that logfmt parsers read as one key, and the
// form is reversible because '%' itself is among the bytes that are encoded.
// An empty key, which has no bare form, is written as "%%".
//
// Nothing is dropped or replaced silently, unlike by go-logfmt's encoder,
// which strips such characters and merges keys that differ only in them.
func encodeKey(key string) string {
	if key == "" {
		return "%%"
	}
	i := 0
	for ; i < len(key) && isBareKeyByte(key[i]); i++ {
	}
	if i == len(key) {
		return key
	}
	var b strings.Builder
	b.Grow(len(key) + 2)
	b.WriteString(key[:i])
	for ; i < len(key); i++ {
		c := key[i]
		if isBareKeyByte(c) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&0x0f])
	}
	return b.String()
}

const hexDigits = "0123456789ABCDEF"

func isBareKeyByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		c == '_' || c == '.' || c == '-'
}

// quoteIfNeeded returns s unchanged while it is a bare logfmt token, and
// quoted with escapes otherwise. A bare value is non-empty, valid UTF-8, made
// of printable runes, and contains no space, '=', '"' or '\'.
//
// Inside the quotes the escapes are limited to the ones go-logfmt's decoder
// accepts: \" \\ \b \f \n \r \t and \uXXXX for every other non-printable rune.
// An invalid UTF-8 byte has no such form; it is replaced by \ufffd, as Zap's
// JSON encoder replaces it, rather than making the whole pair unreadable.
func quoteIfNeeded(s string) string {
	if !needsQuoting(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			i++
			switch c {
			case '"', '\\':
				b.WriteByte('\\')
				b.WriteByte(c)
			case '\b':
				b.WriteString(`\b`)
			case '\f':
				b.WriteString(`\f`)
			case '\n':
				b.WriteString(`\n`)
			case '\r':
				b.WriteString(`\r`)
			case '\t':
				b.WriteString(`\t`)
			default:
				if c < 0x20 || c == 0x7f {
					// \u00XX: the control characters without a short escape.
					b.WriteString(`\u00`)
					b.WriteByte(hexDigits[c>>4])
					b.WriteByte(hexDigits[c&0x0f])
				} else {
					b.WriteByte(c)
				}
			}
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			b.WriteString(`\ufffd`)
			i++
			continue
		}
		if unicode.IsPrint(r) {
			b.WriteString(s[i : i+size])
		} else if r <= 0xffff {
			fmt.Fprintf(&b, `\u%04x`, r)
		} else {
			// Outside the BMP: a UTF-16 surrogate pair, as in JSON.
			r -= 0x10000
			fmt.Fprintf(&b, `\u%04x\u%04x`, 0xd800+(r>>10), 0xdc00+(r&0x3ff))
		}
		i += size
	}
	b.WriteByte('"')
	return b.String()
}

func needsQuoting(s string) bool {
	if len(s) == 0 {
		return true
	}
	for i := 0; i < len(s); {
		c := s[i]
		if c <= ' ' || c == '=' || c == '"' || c == '\\' || c == 0x7f {
			return true
		}
		if c < utf8.RuneSelf {
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			return true
		}
		if !unicode.IsPrint(r) {
			return true
		}
		i += size
	}
	return false
}

// unquoteJSON turns the JSON text of a string back into the string itself.
// Anything else is returned unchanged.
func unquoteJSON(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	if !strings.Contains(s, `\`) {
		return s[1 : len(s)-1]
	}
	var out string
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return s
	}
	return out
}
