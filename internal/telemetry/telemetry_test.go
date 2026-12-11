package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
)

func TestLoggerWritesJSON(t *testing.T) {
	var buf bytes.Buffer
	log, err := NewLogger(&buf, "info", "svc")
	if err != nil {
		t.Fatal(err)
	}
	log.Debug().Msg("hidden")
	log.Info().Str("k", "v").Msg("hello")

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("not one JSON line: %q", buf.String())
	}
	if line["message"] != "hello" || line["service"] != "svc" || line["k"] != "v" || line["level"] != "info" || line["time"] == nil {
		t.Fatalf("unexpected log line: %v", line)
	}
}

func TestLoggerRejectsBadLevel(t *testing.T) {
	if _, err := NewLogger(&bytes.Buffer{}, "loud", "svc"); err == nil {
		t.Fatal("want error for unknown level")
	}
}

func TestSetupTracing(t *testing.T) {
	for _, exp := range []string{"none", "stdout"} {
		shutdown, err := SetupTracing(context.Background(), exp, "svc")
		if err != nil {
			t.Fatalf("%s: %v", exp, err)
		}
		if err := shutdown(context.Background()); err != nil {
			t.Fatalf("%s shutdown: %v", exp, err)
		}
	}
	if _, err := SetupTracing(context.Background(), "carrier-pigeon", "svc"); err == nil {
		t.Fatal("want error for unknown exporter")
	}
}
