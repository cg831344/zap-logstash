package logstash

import "go.uber.org/zap/zapcore"

// core is the zapcore.Core that routes fields and hands the encoded line to the
// async writer. A Core only sees encoded bytes, so the field routing needs this
// decorator: it keeps the fields added through With and passes them to the
// encoder next to the fields of each log call.
type core struct {
	level zapcore.LevelEnabler
	enc   *encoder
	out   zapcore.WriteSyncer

	// noExitSync is Config.DisableExitSync: no Sync after dpanic, panic and
	// fatal entries.
	noExitSync bool

	// fields are the context fields added through With, in the order they were
	// added. They are stored as fields rather than pre-encoded, because the
	// encoder needs their keys to route them.
	fields []zapcore.Field
}

func newCore(rc *resolvedConfig, enc *encoder, out zapcore.WriteSyncer, level zapcore.LevelEnabler) *core {
	if level == nil {
		level = rc.Level
	}
	return &core{level: level, enc: enc, out: out, noExitSync: rc.DisableExitSync}
}

// Enabled implements zapcore.LevelEnabler.
func (c *core) Enabled(lvl zapcore.Level) bool {
	return c.level.Enabled(lvl)
}

// With implements zapcore.Core.
func (c *core) With(fields []zapcore.Field) zapcore.Core {
	clone := *c
	clone.fields = make([]zapcore.Field, 0, len(c.fields)+len(fields))
	clone.fields = append(clone.fields, c.fields...)
	clone.fields = append(clone.fields, fields...)
	return &clone
}

// Check implements zapcore.Core.
func (c *core) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

// Write implements zapcore.Core.
func (c *core) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	buf, err := c.enc.encodeEntry(ent, c.fields, fields)
	if err != nil {
		return err
	}
	// Write copies the bytes before returning, so the buffer can be recycled.
	_, werr := c.out.Write(buf.Bytes())
	buf.Free()
	if werr != nil {
		return werr
	}
	if ent.Level > zapcore.ErrorLevel && !c.noExitSync {
		// The process may be about to stop; wait, for up to SyncTimeout, for
		// the local send of what has been queued so far, like zapcore.NewCore
		// does for its output. See Config.DisableExitSync.
		_ = c.Sync()
	}
	return nil
}

// Sync implements zapcore.Core. It waits until the records queued before the
// call have been handed to the TCP socket or discarded; see Client.Sync.
func (c *core) Sync() error {
	return c.out.Sync()
}
