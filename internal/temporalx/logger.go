package temporalx

import (
	"fmt"
	"log"

	tlog "go.temporal.io/sdk/log"
)

type StdLogger struct{}

var _ tlog.Logger = (*StdLogger)(nil)

func (l *StdLogger) Debug(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][DEBUG] %s %s", msg, fmt.Sprint(keyvals...))
}

func (l *StdLogger) Info(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][INFO] %s %s", msg, fmt.Sprint(keyvals...))
}

func (l *StdLogger) Warn(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][WARN] %s %s", msg, fmt.Sprint(keyvals...))
}

func (l *StdLogger) Error(msg string, keyvals ...interface{}) {
	log.Printf("[temporal][ERROR] %s %s", msg, fmt.Sprint(keyvals...))
}
