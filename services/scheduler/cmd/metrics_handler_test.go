package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMetricsHandlerLivezAndMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	discoveryLive := true
	h := newMetricsHandler(ctx, func() bool { return discoveryLive })

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "/livez", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s /livez while live = %d; want %d", method, rec.Code, http.StatusOK)
		}
	}

	discoveryLive = false
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "/livez", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s /livez with stale discovery = %d; want %d", method, rec.Code, http.StatusServiceUnavailable)
		}
	}
	discoveryLive = true

	metricsRec := httptest.NewRecorder()
	h.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metricsRec.Code != http.StatusOK || metricsRec.Body.Len() == 0 {
		t.Fatalf("GET /metrics = %d (len=%d); want 200 with body", metricsRec.Code, metricsRec.Body.Len())
	}

	cancel()

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "/livez", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s /livez after cancel = %d; want %d", method, rec.Code, http.StatusServiceUnavailable)
		}
	}
}
