package temporalx

import (
	"fmt"
	"log"
	"strconv"
	"strings"

	tlog "go.temporal.io/sdk/log"
)

type StdLogger struct{}

var _ tlog.Logger = (*StdLogger)(nil)

func (l *StdLogger) Debug(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][DEBUG] %s %s", msg, kvString(keyvals...))
}

func (l *StdLogger) Info(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][INFO] %s %s", msg, kvString(keyvals...))
}

func (l *StdLogger) Warn(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][WARN] %s %s", msg, kvString(keyvals...))
}

func (l *StdLogger) Error(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][ERROR] %s %s", msg, kvString(keyvals...))
}

func kvString(keyvals ...interface{}) string {
	if len(keyvals) == 0 {
		return ""
	}

	var b strings.Builder

	for i := 0; i < len(keyvals); i += 2 {
		if i > 0 {
			b.WriteByte(' ')
		}

		key := fmt.Sprintf("%v", keyvals[i])

		var val interface{} = "<missing>"
		if i+1 < len(keyvals) {
			val = keyvals[i+1]
		}

		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(formatLogValue(val))
	}

	return b.String()
}

func formatLogValue(v interface{}) string {
	if v == nil {
		return "<nil>"
	}

	switch x := v.(type) {
	case error:
		// 真正的 error，优先打 Error()
		return strconv.Quote(x.Error())
	case fmt.Stringer:
		return strconv.Quote(x.String())
	case string:
		return strconv.Quote(x)
	default:
		// 结构体、map、slice、指针等，尽量打全一点
		return fmt.Sprintf("%+v", x)
	}
}
