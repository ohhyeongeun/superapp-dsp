package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/privacy"
	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/resilience"
	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/store"
)

type FeatureGroupPolicy struct {
	Name           string
	Domain         string
	FeatureNames   []string
	AllowedReaders map[string]struct{}
}

type OnlineRequest struct {
	EntityID         string         `json:"entity_id"`
	FeatureGroups    []string       `json:"feature_groups"`
	CallerService    string         `json:"caller_service"`
	FallbackDefaults map[string]any `json:"fallback_defaults,omitempty"`
}

type OnlineResponse struct {
	EntityKeyPseudonym string         `json:"entity_key_pseudonym"`
	Features           map[string]any `json:"features"`
	DegradedGroups     []string       `json:"degraded_groups"`
	ServedFrom         string         `json:"served_from"`
	LatencyMs          float64        `json:"latency_ms"`
}

type BatchRequest struct {
	EntityIDs     []string `json:"entity_ids"`
	FeatureGroups []string `json:"feature_groups"`
	CallerService string   `json:"caller_service"`
}

type BatchResponse struct {
	Count   int              `json:"count"`
	Results []OnlineResponse `json:"results"`
}

type Server struct {
	store           store.OnlineStore
	privacy         *privacy.Guard
	policies        map[string]FeatureGroupPolicy
	breakers        map[string]*resilience.CircuitBreaker
	singleflight    *resilience.Singleflight
	rateLimiter     *resilience.CallerRateLimiter
	requestsTotal   atomic.Int64
	degradedTotal   atomic.Int64
	rbacDeniedTotal atomic.Int64
	rateLimitTotal  atomic.Int64
}

func NewServer(
	st store.OnlineStore,
	pg *privacy.Guard,
	policies []FeatureGroupPolicy,
	cbThreshold int,
	cbRecovery time.Duration,
	ratePerSec float64,
	burst int,
) *Server {
	polMap := make(map[string]FeatureGroupPolicy, len(policies))
	cbMap := make(map[string]*resilience.CircuitBreaker, len(policies))
	for _, p := range policies {
		polMap[p.Name] = p
		cbMap[p.Name] = resilience.NewCircuitBreaker(cbThreshold, cbRecovery)
	}
	return &Server{
		store:        st,
		privacy:      pg,
		policies:     polMap,
		breakers:     cbMap,
		singleflight: resilience.NewSingleflight(),
		rateLimiter:  resilience.NewCallerRateLimiter(ratePerSec, burst),
	}
}

func (s *Server) SingleflightCoalesced() int64 {
	return s.singleflight.CoalescedCount()
}

func (s *Server) CircuitState(featureGroup string) resilience.State {
	if cb, ok := s.breakers[featureGroup]; ok {
		return cb.State()
	}
	return resilience.StateClosed
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("POST /v1/features/online", s.handleOnline)
	mux.HandleFunc("POST /v1/features/batch", s.handleBatch)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":                    "ok",
		"runtime":                   "go-serving-dataplane",
		"registered_feature_groups": len(s.policies),
	})
}

func (s *Server) fetchOnline(req OnlineRequest) (OnlineResponse, int, string) {
	start := time.Now()
	if !s.rateLimiter.Allow(req.CallerService) {
		s.rateLimitTotal.Add(1)
		return OnlineResponse{}, http.StatusTooManyRequests, "caller rate limit exceeded"
	}

	entityPseudo := s.privacy.Pseudonymize(req.EntityID, "global")
	merged := make(map[string]any)
	degraded := make([]string, 0)

	for _, fg := range req.FeatureGroups {
		pol, ok := s.policies[fg]
		if !ok {
			return OnlineResponse{}, http.StatusNotFound, "unknown feature group: " + fg
		}
		if _, allowed := pol.AllowedReaders[req.CallerService]; !allowed {
			s.rbacDeniedTotal.Add(1)
			return OnlineResponse{}, http.StatusForbidden, fmt.Sprintf("caller '%s' not allowed for '%s'", req.CallerService, fg)
		}

		cb := s.breakers[fg]
		sfKey := fg + ":" + entityPseudo
		val, err := s.singleflight.Do(sfKey, func() (any, error) {
			var out map[string]any
			execErr := cb.Execute(func() error {
				res, found, getErr := s.store.Get(fg, entityPseudo)
				if getErr != nil {
					return getErr
				}
				if found {
					out = res
				}
				return nil
			})
			return out, execErr
		})

		if err != nil {
			degraded = append(degraded, fg)
			s.degradedTotal.Add(1)
			for _, fname := range pol.FeatureNames {
				if def, exists := req.FallbackDefaults[fname]; exists {
					merged[fname] = def
				} else {
					merged[fname] = 0
				}
			}
			continue
		}

		if feats, ok := val.(map[string]any); ok && feats != nil {
			for k, v := range feats {
				merged[k] = v
			}
		}
	}

	s.requestsTotal.Add(1)
	servedFrom := "online_store"
	if len(degraded) == len(req.FeatureGroups) && len(degraded) > 0 {
		servedFrom = "fallback"
	} else if len(degraded) > 0 {
		servedFrom = "partial_fallback"
	}

	elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
	return OnlineResponse{
		EntityKeyPseudonym: entityPseudo,
		Features:           merged,
		DegradedGroups:     degraded,
		ServedFrom:         servedFrom,
		LatencyMs:          elapsedMs,
	}, http.StatusOK, ""
}

func (s *Server) handleOnline(w http.ResponseWriter, r *http.Request) {
	var req OnlineRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
		return
	}
	if req.EntityID == "" || req.CallerService == "" || len(req.FeatureGroups) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "entity_id, caller_service, and feature_groups are required"})
		return
	}

	resp, status, errMsg := s.fetchOnline(req)
	if status != http.StatusOK {
		writeJSON(w, status, map[string]string{"error": errMsg})
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	var req BatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
		return
	}
	if len(req.EntityIDs) == 0 || len(req.EntityIDs) > 500 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "entity_ids must contain 1..500 items"})
		return
	}

	results := make([]OnlineResponse, len(req.EntityIDs))
	sem := make(chan struct{}, 16)
	var wg sync.WaitGroup
	var firstErrStatus atomic.Int32
	var firstErrMsg sync.Map

	for i, eid := range req.EntityIDs {
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, entityID string) {
			defer wg.Done()
			defer func() { <-sem }()
			resp, status, errMsg := s.fetchOnline(OnlineRequest{
				EntityID:      entityID,
				FeatureGroups: req.FeatureGroups,
				CallerService: req.CallerService,
			})
			if status != http.StatusOK {
				if firstErrStatus.CompareAndSwap(0, int32(status)) {
					firstErrMsg.Store("msg", errMsg)
				}
				return
			}
			results[idx] = resp
		}(i, eid)
	}
	wg.Wait()

	if st := int(firstErrStatus.Load()); st != 0 {
		msg, _ := firstErrMsg.Load("msg")
		writeJSON(w, st, map[string]any{"error": msg})
		return
	}
	writeJSON(w, http.StatusOK, BatchResponse{Count: len(results), Results: results})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "dsp_go_serving_requests_total %d\n", s.requestsTotal.Load())
	fmt.Fprintf(w, "dsp_go_serving_degraded_total %d\n", s.degradedTotal.Load())
	fmt.Fprintf(w, "dsp_go_serving_rbac_denied_total %d\n", s.rbacDeniedTotal.Load())
	fmt.Fprintf(w, "dsp_go_serving_rate_limited_total %d\n", s.rateLimitTotal.Load())
	fmt.Fprintf(w, "dsp_go_serving_singleflight_coalesced_total %d\n", s.singleflight.CoalescedCount())
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
