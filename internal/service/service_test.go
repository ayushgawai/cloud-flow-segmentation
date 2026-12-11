package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cloud-flow-segmentation/internal/graph"
	"cloud-flow-segmentation/internal/model"
)

const awsLine = "2 000000000000 eni-a 10.0.0.1 10.0.0.2 40000 443 6 1 100 1735689600 1735689600 ACCEPT OK"

// fakePub reports each publishing tenant and, when release is set, holds the
// request inside Publish until release is closed.
type fakePub struct {
	entered chan string
	release chan struct{}
}

func (f fakePub) Publish(_ context.Context, tenant, _ string, _ []byte) error {
	f.entered <- tenant
	if f.release != nil {
		<-f.release
	}
	return nil
}

func testTokens(t *testing.T) Tokens {
	t.Helper()
	tokens, err := ParseTokens(`{"tok-a":"a","tok-b":"b"}`)
	if err != nil {
		t.Fatal(err)
	}
	return tokens
}

func do(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func ingestMux(t *testing.T, pub Publisher, m *Metrics, capacity int) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/flows/{provider}", Ingest(testTokens(t), pub, m, capacity))
	return mux
}

func TestParseTokens(t *testing.T) {
	for _, raw := range []string{"", "{}", `{"":"a"}`, `{"t k":"a"}`, `{"tok":"bad tenant"}`, `{"tok":"-a"}`} {
		if _, err := ParseTokens(raw); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
}

func TestIngestStatusCodes(t *testing.T) {
	pub := fakePub{entered: make(chan string, 8)}
	m := &Metrics{}
	mux := ingestMux(t, pub, m, 4)
	for _, tc := range []struct {
		token, provider, body string
		want                  int
	}{
		{"", "aws", awsLine, http.StatusUnauthorized},
		{"wrong", "aws", awsLine, http.StatusUnauthorized},
		{"tok-a", "oracle", awsLine, http.StatusNotFound},
		{"tok-a", "aws", "not a flow log", http.StatusBadRequest},
		{"tok-a", "aws", strings.Repeat("x", MaxBody+1), http.StatusRequestEntityTooLarge},
		{"tok-a", "aws", awsLine, http.StatusAccepted},
	} {
		if rec := do(mux, http.MethodPost, "/v1/flows/"+tc.provider, tc.token, tc.body); rec.Code != tc.want {
			t.Errorf("token=%q provider=%s: got %d, want %d", tc.token, tc.provider, rec.Code, tc.want)
		}
	}
	if got := m.Dropped.Load(); got != 2 {
		t.Errorf("dropped = %d, want 2", got)
	}
	// The tenant comes from the bearer token, never from the request.
	if tenant := <-pub.entered; tenant != "a" {
		t.Errorf("published as %q", tenant)
	}
	select {
	case extra := <-pub.entered:
		t.Errorf("rejected request was published as %q", extra)
	default:
	}
}

func TestIngestBackpressure(t *testing.T) {
	pub := fakePub{entered: make(chan string, 1), release: make(chan struct{})}
	mux := ingestMux(t, pub, &Metrics{}, 1)
	done := make(chan int)
	go func() { done <- do(mux, http.MethodPost, "/v1/flows/aws", "tok-a", awsLine).Code }()
	<-pub.entered // the first request now holds the only slot inside Publish
	rec := do(mux, http.MethodPost, "/v1/flows/aws", "tok-a", awsLine)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") == "" {
		t.Errorf("second request: %d %v", rec.Code, rec.Header())
	}
	close(pub.release)
	if code := <-done; code != http.StatusAccepted {
		t.Errorf("first request: %d", code)
	}
}

func TestInsightsTenantIsolation(t *testing.T) {
	store := graph.NewMemory()
	ctx := context.Background()
	at := time.Unix(1735689600, 0)
	for tenant, src := range map[string]string{"a": "10.0.0.1", "b": "10.9.9.9"} {
		flows := []model.Connection{{Src: src, Dst: "10.0.0.2", SrcPort: 40000, DstPort: 443, Protocol: 6, Accepted: true, End: at, Bytes: 1}}
		if err := store.Apply(ctx, tenant, "flows", 0, 0, flows); err != nil {
			t.Fatal(err)
		}
	}
	h := Insights(testTokens(t), store)
	if rec := do(h, http.MethodGet, "/v1/insights", "", ""); rec.Code != http.StatusUnauthorized {
		t.Errorf("anonymous read: %d", rec.Code)
	}
	for token, want := range map[string]string{"tok-a": "10.0.0.1", "tok-b": "10.9.9.9"} {
		// A tenant query parameter must not widen or switch the scope.
		rec := do(h, http.MethodGet, "/v1/insights?tenant=b", token, "")
		var r graph.Report
		if err := json.NewDecoder(rec.Body).Decode(&r); err != nil || rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %v", token, rec.Code, err)
		}
		if len(r.Edges) != 1 || r.Edges[0].Src != want {
			t.Errorf("%s saw %+v", token, r.Edges)
		}
	}
}

func TestMetricsExposition(t *testing.T) {
	m := &Metrics{}
	m.Dropped.Add(3)
	m.SetLag(1, 7)
	m.SetLag(0, -5)
	m.SetLag(2, 9)
	m.Forget(2)
	body := do(m, http.MethodGet, "/metrics", "", "").Body.String()
	for _, want := range []string{
		"flow_dropped_records_total 3\n",
		`flow_ingestion_lag_records{partition="0"} 0`,
		`flow_ingestion_lag_records{partition="1"} 7`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in\n%s", want, body)
		}
	}
	if strings.Contains(body, `partition="2"`) {
		t.Errorf("revoked partition still exported:\n%s", body)
	}
}
