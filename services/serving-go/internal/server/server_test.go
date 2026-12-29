package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/privacy"
	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/resilience"
	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/store"
)

func newTestServer(ratePerSec float64, burst int) (*Server, *store.MemoryStore, *privacy.Guard) {
	st := store.NewMemoryStore()
	pg := privacy.NewGuard("test-secret")
	policies := []FeatureGroupPolicy{
		{
			Name:         "commerce_live_intent",
			Domain:       "commerce",
			FeatureNames: []string{"commerce_events_5m", "cart_value_sum_1h"},
			AllowedReaders: map[string]struct{}{
				"ads-targeting-service": {},
			},
		},
	}
	srv := NewServer(st, pg, policies, 2, 30*time.Second, ratePerSec, burst)
	return srv, st, pg
}

func TestOnlineServingAndRBAC(t *testing.T) {
	srv, st, pg := newTestServer(1000, 100)
	pseudo := pg.Pseudonymize("user_777", "global")
	st.Put("commerce_live_intent", pseudo, map[string]any{
		"commerce_events_5m": 4,
		"cart_value_sum_1h":  95000.0,
	}, time.Hour)

	body, _ := json.Marshal(OnlineRequest{
		EntityID:      "user_777",
		FeatureGroups: []string{"commerce_live_intent"},
		CallerService: "ads-targeting-service",
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/features/online", bytes.NewReader(body))
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp OnlineResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if resp.ServedFrom != "online_store" {
		t.Fatalf("expected online_store, got %s", resp.ServedFrom)
	}

	// Unauthorized caller must receive 403
	denyBody, _ := json.Marshal(OnlineRequest{
		EntityID:      "user_777",
		FeatureGroups: []string{"commerce_live_intent"},
		CallerService: "unauthorized-bot",
	})
	recDeny := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recDeny, httptest.NewRequest(http.MethodPost, "/v1/features/online", bytes.NewReader(denyBody)))
	if recDeny.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d", recDeny.Code)
	}
}

func TestCircuitBreakerOpensAndServesFallback(t *testing.T) {
	srv, st, _ := newTestServer(1000, 100)
	st.InjectFailure.Store(true)

	for i := 0; i < 3; i++ {
		resp, status, _ := srv.fetchOnline(OnlineRequest{
			EntityID:         "user_outage",
			FeatureGroups:    []string{"commerce_live_intent"},
			CallerService:    "ads-targeting-service",
			FallbackDefaults: map[string]any{"commerce_events_5m": -1},
		})
		if status != http.StatusOK {
			t.Fatalf("expected graceful 200 fallback, got %d", status)
		}
		if resp.ServedFrom != "fallback" {
			t.Fatalf("expected fallback, got %s", resp.ServedFrom)
		}
		if resp.Features["commerce_events_5m"] != -1 {
			t.Fatalf("expected fallback default -1, got %v", resp.Features["commerce_events_5m"])
		}
	}

	if got := srv.CircuitState("commerce_live_intent"); got != resilience.StateOpen {
		t.Fatalf("expected circuit breaker OPEN, got %s", got)
	}
}

func TestSingleflightCoalescesHotKeyStorm(t *testing.T) {
	srv, st, pg := newTestServer(10000, 1000)
	st.InjectLatencyMs.Store(20)
	pseudo := pg.Pseudonymize("viral_user", "global")
	st.Put("commerce_live_intent", pseudo, map[string]any{"commerce_events_5m": 42}, time.Hour)

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, status, _ := srv.fetchOnline(OnlineRequest{
				EntityID:      "viral_user",
				FeatureGroups: []string{"commerce_live_intent"},
				CallerService: "ads-targeting-service",
			})
			if status != http.StatusOK || resp.Features["commerce_events_5m"] != 42 {
				t.Errorf("unexpected response: status=%d resp=%+v", status, resp)
			}
		}()
	}
	wg.Wait()

	if srv.SingleflightCoalesced() == 0 {
		t.Fatalf("expected singleflight coalescing > 0 under concurrent hot-key storm")
	}
}

func TestRateLimiterReturns429(t *testing.T) {
	srv, _, _ := newTestServer(1, 1)
	_, st1, _ := srv.fetchOnline(OnlineRequest{
		EntityID:      "u1",
		FeatureGroups: []string{"commerce_live_intent"},
		CallerService: "ads-targeting-service",
	})
	_, st2, _ := srv.fetchOnline(OnlineRequest{
		EntityID:      "u1",
		FeatureGroups: []string{"commerce_live_intent"},
		CallerService: "ads-targeting-service",
	})
	if st1 != http.StatusOK || st2 != http.StatusTooManyRequests {
		t.Fatalf("expected (200, 429), got (%d, %d)", st1, st2)
	}
}

func BenchmarkOnlineServing(b *testing.B) {
	srv, st, pg := newTestServer(1_000_000, 1_000_000)
	pseudo := pg.Pseudonymize("bench_user", "global")
	st.Put("commerce_live_intent", pseudo, map[string]any{"commerce_events_5m": 12}, time.Hour)
	req := OnlineRequest{
		EntityID:      "bench_user",
		FeatureGroups: []string{"commerce_live_intent"},
		CallerService: "ads-targeting-service",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, status, _ := srv.fetchOnline(req)
		if status != http.StatusOK {
			b.Fatalf("unexpected status %d", status)
		}
	}
}
