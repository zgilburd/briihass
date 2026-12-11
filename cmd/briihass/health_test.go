package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"briihass/internal/metrics"
)

// TestMetricsHealth_FailsWhenPumpStalls pins the liveness check for a
// wedged engine: metrics-port /health is 200 while the telemetry pump ticks and
// 503 once it has not completed a RepublishAll for pumpStaleAfter.
func TestMetricsHealth_FailsWhenPumpStalls(t *testing.T) {
	var last atomic.Int64
	h := metricsHandler(metrics.New(), nil, &last)

	last.Store(int64(time.Since(processStart)))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("fresh pump: status %d, want 200", rr.Code)
	}

	last.Store(int64(time.Since(processStart) - pumpStaleAfter - time.Second))
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("stalled pump: status %d, want 503", rr.Code)
	}
}

func TestEnvDuration(t *testing.T) {
	t.Setenv("BRIIHASS_TEST_DUR", "")
	if d, err := envDuration("BRIIHASS_TEST_DUR", 7*time.Second); err != nil || d != 7*time.Second {
		t.Errorf("unset: %v %v", d, err)
	}
	t.Setenv("BRIIHASS_TEST_DUR", "45s")
	if d, err := envDuration("BRIIHASS_TEST_DUR", 0); err != nil || d != 45*time.Second {
		t.Errorf("45s: %v %v", d, err)
	}
	t.Setenv("BRIIHASS_TEST_DUR", "soon")
	if _, err := envDuration("BRIIHASS_TEST_DUR", 0); err == nil {
		t.Error("want parse error")
	}
}

func TestEnvDuration_ZeroDisables(t *testing.T) {
	for _, key := range []string{"BRIIHASS_INGEST_FREEZE_AFTER", "BRIIHASS_INGEST_STALE_AFTER"} {
		t.Setenv(key, "0")
		if d, err := envDuration(key, 30*time.Second); err != nil || d != 0 {
			t.Errorf("%s=0: got %v, %v; want 0 (disabled)", key, d, err)
		}
	}
}
