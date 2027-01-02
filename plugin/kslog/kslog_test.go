package kslog_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kslog"
)

func ExampleNew() {
	l := kslog.New(slog.Default())

	l.Log(kgo.LogLevelInfo, "test message", "test-key", "test-val")
	// Output:
}

func TestLogger_Log(t *testing.T) {
	for _, test := range []struct {
		level  kgo.LogLevel
		expect string
	}{
		{level: kgo.LogLevelError, expect: "level=ERROR msg=\"test message\" test-key=test-val\n"},
		{level: kgo.LogLevelWarn, expect: "level=WARN msg=\"test message\" test-key=test-val\n"},
		{level: kgo.LogLevelInfo, expect: ""},
		{level: kgo.LogLevelDebug, expect: ""},
	} {
		t.Run(fmt.Sprintf("logging level %s", test.level), func(t *testing.T) {
			var buf bytes.Buffer
			l := kslog.New(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
				Level: slog.LevelWarn,
				ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
					if a.Key == slog.TimeKey {
						return slog.Attr{}
					}
					return a
				},
			})))
			l.Log(test.level, "test message", "test-key", "test-val")

			if got := buf.String(); got != test.expect {
				t.Errorf("got output %q, expected %q", got, test.expect)
			}
		})
	}
}

// The source of a log is the line in kgo that logged, not this package or
// kgo's internal logger wrapper.
func TestLogger_LogSource(t *testing.T) {
	var buf bytes.Buffer
	sl := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{AddSource: true}))

	cl, err := kgo.NewClient(kgo.WithLogger(kslog.New(sl)))
	if err != nil {
		t.Fatalf("unable to create client: %v", err)
	}
	defer cl.Close()
	if err := cl.Flush(context.Background()); err != nil { // logs "flushing"
		t.Fatalf("unable to flush: %v", err)
	}

	var got struct {
		Source slog.Source `json:"source"`
	}
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatalf("unable to decode log %q: %v", buf.String(), err)
	}
	if !strings.HasSuffix(got.Source.Function, "kgo.(*Client).Flush") {
		t.Errorf("got source function %q, expected kgo.(*Client).Flush", got.Source.Function)
	}
}
