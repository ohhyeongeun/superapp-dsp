package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/privacy"
	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/server"
	"github.com/ohhyeongeun/superapp-dsp/services/serving-go/internal/store"
)

func setOf(items ...string) map[string]struct{} {
	m := make(map[string]struct{}, len(items))
	for _, it := range items {
		m[it] = struct{}{}
	}
	return m
}

func defaultPolicies() []server.FeatureGroupPolicy {
	return []server.FeatureGroupPolicy{
		{
			Name:           "finance_transfer_velocity",
			Domain:         "finance",
			FeatureNames:   []string{"transfer_count_5m", "transfer_amount_sum_1h", "transfer_amount_max_24h"},
			AllowedReaders: setOf("fds-realtime-engine", "credit-scoring-service", "analytics-olap"),
		},
		{
			Name:           "payment_merchant_affinity",
			Domain:         "payment",
			FeatureNames:   []string{"pay_approved_count_1h", "pay_amount_sum_24h", "pay_avg_ticket_24h"},
			AllowedReaders: setOf("recommendation-service", "ads-targeting-service", "analytics-olap"),
		},
		{
			Name:           "commerce_live_intent",
			Domain:         "commerce",
			FeatureNames:   []string{"commerce_events_5m", "cart_value_sum_1h"},
			AllowedReaders: setOf("ads-targeting-service", "push-campaign-service", "recommendation-service"),
		},
	}
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	secret := os.Getenv("DSP_PII_HMAC_SECRET")
	if secret == "" {
		secret = "dev-only-rotate-in-kms-2026"
	}

	memStore := store.NewMemoryStore()
	guard := privacy.NewGuard(secret)
	srv := server.NewServer(memStore, guard, defaultPolicies(), 5, 15*time.Second, 2000, 200)

	httpSrv := &http.Server{
		Addr:         ":" + port,
		Handler:      srv.Handler(),
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("dsp-serving-go listening on :%s", port)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server failed: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	log.Println("dsp-serving-go shut down cleanly")
}
