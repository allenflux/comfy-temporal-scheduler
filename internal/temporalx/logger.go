package temporalx

import (
	"fmt"
	"log"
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
		if b.Len() > 0 {
			b.WriteString(" ")
		}

		key := fmt.Sprint(keyvals[i])
		b.WriteString(key)
		b.WriteString("=")

		if i+1 < len(keyvals) {
			b.WriteString(fmt.Sprint(keyvals[i+1]))
		} else {
			b.WriteString("<missing>")
		}
	}

	return b.String()
}
