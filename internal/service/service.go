// Package service hosts the tenant boundary and broker-independent HTTP endpoints.
package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"cloud-flow-segmentation/internal/graph"
	"cloud-flow-segmentation/internal/provider"
)

const MaxBody = 384 << 10

var TenantID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

type Tokens map[[32]byte]string

func ParseTokens(raw string) (Tokens, error) {
	var entries map[string]string
	if err := json.Unmarshal([]byte(raw), &entries); err != nil || len(entries) == 0 {
		return nil, errors.New("TENANT_TOKENS must map bearer tokens to tenants")
	}
	tokens := Tokens{}
	for token, tenant := range entries {
		if token == "" || strings.ContainsAny(token, " \r\n\t") || !TenantID.MatchString(tenant) {
			return nil, errors.New("invalid token or tenant identifier")
		}
		tokens[sha256.Sum256([]byte(token))] = tenant
	}
	return tokens, nil
}

func (tokens Tokens) authorize(w http.ResponseWriter, r *http.Request) (string, bool) {
	parts := strings.Fields(r.Header.Get("Authorization"))
	if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		if tenant, ok := tokens[sha256.Sum256([]byte(parts[1]))]; ok {
			return tenant, true
		}
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(w, "bearer token required", http.StatusUnauthorized)
	return "", false
}

type Publisher interface {
	Publish(context.Context, string, string, []byte) error
}

// Ingest limits simultaneous reads, normalization work and pending Kafka writes together.
func Ingest(tokens Tokens, pub Publisher, metrics *Metrics, capacity int) http.HandlerFunc {
	slots := make(chan struct{}, capacity)
	return func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := tokens.authorize(w, r)
		if !ok {
			return
		}
		name := r.PathValue("provider")
		if name != "aws" && name != "azure" && name != "gcp" {
			http.Error(w, "unknown provider", http.StatusNotFound)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "ingest busy", http.StatusTooManyRequests)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
		if err != nil {
			metrics.Dropped.Add(1)
			var limit *http.MaxBytesError
			if errors.As(err, &limit) {
				http.Error(w, "flow payload too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "incomplete flow payload", http.StatusBadRequest)
			}
			return
		}
		flows, err := provider.Normalize(name, body)
		if err != nil {
			metrics.Dropped.Add(1)
			http.Error(w, "invalid provider record", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		if err := pub.Publish(ctx, tenant, name, body); err != nil {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "broker unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]int{"connections": len(flows)})
	}
}

func Insights(tokens Tokens, store graph.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := tokens.authorize(w, r)
		if !ok {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		report, err := store.Snapshot(ctx, tenant)
		if err != nil {
			http.Error(w, "graph unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(report)
	}
}
