// Command loadtest pushes synthetic AWS, Azure and GCP records through the same
// normalize -> tenant-keyed partition -> graph store path the services use, in
// one process, and reports throughput and event-to-insight latency.
package main

import (
	"context"
	"flag"
	"fmt"
	"hash/fnv"
	"log"
	"math"
	"sort"
	"sync"
	"time"

	"cloud-flow-segmentation/internal/graph"
	"cloud-flow-segmentation/internal/provider"
)

type event struct {
	tenant, provider string
	raw              []byte
	offset           int64
	created          time.Time
}

// ponytail: FNV stands in for Kafka's murmur2 key hash; same property (stable
// tenant -> partition), different spread. Bounded channels stand in for the broker.
func partition(tenant string, n int) int {
	h := fnv.New32a()
	h.Write([]byte(tenant))
	return int(h.Sum32() % uint32(n))
}

func pct(sorted []time.Duration, q float64) time.Duration {
	i := int(math.Ceil(q*float64(len(sorted)))) - 1
	return sorted[max(i, 0)].Round(time.Microsecond)
}

func main() {
	records := flag.Int("records", 100000, "synthetic provider records to push")
	tenants := flag.Int("tenants", 8, "tenants (Kafka record keys)")
	partitions := flag.Int("partitions", 6, "partitions, one consumer each")
	buffer := flag.Int("buffer", 256, "per-partition queue depth before the producer blocks")
	flag.Parse()
	if *records < 1 || *tenants < 1 || *partitions < 1 || *buffer < 1 {
		log.Fatal("all flags must be positive")
	}

	ctx := context.Background()
	store := graph.NewMemory()
	queues := make([]chan event, *partitions)
	latencies := make([][]time.Duration, *partitions)
	var wg sync.WaitGroup
	for p := range queues {
		queues[p] = make(chan event, *buffer)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for e := range queues[p] {
				// The worker re-parses the native payload, exactly as it does from Kafka.
				flows, err := provider.Normalize(e.provider, e.raw)
				if err == nil {
					err = store.Apply(ctx, e.tenant, "flows", p, e.offset, flows)
				}
				if err != nil {
					log.Fatal(err)
				}
				latencies[p] = append(latencies[p], time.Since(e.created))
			}
		}()
	}

	providers := []string{"aws", "azure", "gcp"}
	offsets := make([]int64, *partitions)
	stalls := 0
	start := time.Now()
	for i := 0; i < *records; i++ {
		tenant := fmt.Sprintf("tenant-%d", i%*tenants)
		name := providers[i%len(providers)]
		created := time.Now()
		raw, err := provider.Generate(name, i, created)
		if err != nil {
			log.Fatal(err)
		}
		// Ingest validates before publishing.
		if _, err := provider.Normalize(name, raw); err != nil {
			log.Fatal(err)
		}
		p := partition(tenant, *partitions)
		e := event{tenant, name, raw, offsets[p], created}
		offsets[p]++
		select {
		case queues[p] <- e:
		default:
			stalls++ // queue full: the producer blocks, as ingest blocks on Kafka's buffer
			queues[p] <- e
		}
	}
	for _, q := range queues {
		close(q)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var all []time.Duration
	busy := 0
	for _, l := range latencies {
		all = append(all, l...)
		if len(l) > 0 {
			busy++
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	var observed uint64
	var edges, recs, exposed, lateral int
	var slowestReport time.Duration
	for t := 0; t < *tenants; t++ {
		began := time.Now()
		r, err := store.Snapshot(ctx, fmt.Sprintf("tenant-%d", t))
		if err != nil {
			log.Fatal(err)
		}
		slowestReport = max(slowestReport, time.Since(began))
		if r.Truncated {
			log.Fatalf("tenant-%d report truncated; observation count cannot be checked", t)
		}
		for _, e := range r.Edges {
			observed += e.Accepted + e.Rejected
		}
		edges += len(r.Edges)
		recs += len(r.Recommendations)
		exposed += len(r.ExposedPorts)
		lateral += len(r.LateralPaths)
	}

	fmt.Printf("records=%d tenants=%d partitions=%d (busy=%d) buffer=%d\n", *records, *tenants, *partitions, busy, *buffer)
	fmt.Printf("elapsed=%s throughput=%.0f records/s\n", elapsed.Round(time.Millisecond), float64(*records)/elapsed.Seconds())
	fmt.Printf("event_to_insight p50=%s p95=%s p99=%s max=%s\n", pct(all, 0.50), pct(all, 0.95), pct(all, 0.99), pct(all, 1))
	fmt.Printf("producer_backpressure_stalls=%d slowest_report_build=%s\n", stalls, slowestReport.Round(time.Microsecond))
	fmt.Printf("graph edges=%d recommendations=%d exposed_ports=%d lateral_paths=%d observed=%d\n", edges, recs, exposed, lateral, observed)
	if observed != uint64(*records) {
		log.Fatalf("FAIL: graph holds %d observations, pushed %d", observed, *records)
	}
	fmt.Println("OK: every pushed record reached its tenant's graph exactly once")
}
