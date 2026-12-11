# cloud-flow-segmentation

Multi-cloud network telemetry and segmentation policy service in Go. Three small
services ingest AWS, Azure and GCP VPC flow logs in each provider's native
format. They normalize every record into one TCP/IP connection schema and fold
the results into a per-tenant workload communication graph in PostgreSQL. A
REST API serves least-privilege allow recommendations, exposed ports and
lateral-movement paths, scoped to the caller's tenant on every query.

## Design

```
 provider logs (native format)          bearer token -> tenant
 AWS v2 rows | Azure NSG v2 JSON | GCP LogEntry
            |
            v
  +-------------------+  429 when 32 requests in flight
  |  ingest  :8080    |  413 > 384 KiB, 400 malformed (dropped counter)
  |  POST /v1/flows/  |  validates with provider.Normalize, publishes raw
  |     {provider}    |  bytes, key = tenant, acks=all, 64-record buffer
  +---------+---------+
            | Kafka topic "flows", 6 partitions, tenant-keyed
            v
  +-------------------+  consumer group, poll <= 64, commit per record
  |  worker           |  only after the PostgreSQL write commits
  |  lag + drop       |  re-normalizes, applies batch with a receipt
  |  metrics          |  (tenant, topic, partition, offset) -> idempotent
  +---------+---------+
            v
  +-------------------+     +--------------------------+
  | PostgreSQL        |<----|  api  :8080              |
  | cfs_edges         |     |  GET /v1/insights        |
  | cfs_receipts      |     |  WHERE tenant = <token's>|
  +-------------------+     +--------------------------+
                                 edges, recommendations,
  Prometheus scrapes /metrics    exposed_ports, lateral_paths
  alerts: lag, drops, target down
```

| Concern | Choice | Why / trade-off |
| --- | --- | --- |
| Provider parsing | `internal/provider`: AWS default v2 rows, Azure NSG v2 tuples, GCP `jsonPayload.connection` | Real field layouts. A malformed record rejects the whole payload, so a batch is never partly applied. |
| Live collection | `NewAPIClient` stubs return `ErrLiveUnavailable` | Runs offline with no credentials. Synthetic generators emit byte-exact native formats. |
| Schema | `model.Connection`: src/dst IP, ports, IP protocol, accepted, end time, bytes | One directed observation shape for all three clouds. |
| Partitioning | Kafka record key = tenant | Keeps each tenant's records in order on one partition. A single hot tenant can't spread across partitions (see limitations). |
| Backpressure | Ingest semaphore (429 + `Retry-After`), producer `MaxBufferedRecords(64)` with an 8 s deadline (503), consumer `BlockRebalanceOnPoll` with small polls | Load is pushed back to clients instead of piling up in memory. |
| Exactly-once effect | Receipt row keyed by tenant, topic, partition and offset, inserted in the same statement as the edge upsert | Replays after a crash or rebalance don't double-count. Receipts grow with consumed offsets. |
| Graph store | Edge per (tenant, src, dst, protocol, dst_port) with saturating counters | Bounded by distinct tuples, not by record volume. |
| DB access | `psql` subprocess, all values hex-encoded into SQL | No driver dependency and no injection surface, but one process per write (see limitations). |
| Tenant isolation | Tenant comes only from the SHA-256-matched bearer token. Every store call takes the tenant. | Query parameters can't change the scope (covered by a test). |
| Insights | Computed on read from the first 2,048 edges. Each finding list is capped at 256. | Bounded response size. `truncated: true` says when the caps cut something. |
| Ops | Helm chart (3 Deployments, topic Job, optional ServiceMonitor and PrometheusRule), Terraform `helm_release`, Compose for local use | Same alert rules in Compose and Kubernetes. |

### What the insights mean

- **recommendations**: each accepted (src, dst, protocol, port) tuple becomes an exact allow rule (`review_exact_allow`). Anything not listed is denied by default, which is the least-privilege policy the observed traffic supports. Rejected-only traffic never becomes an allow.
- **exposed_ports**: accepted TCP or UDP from a non-private global-unicast source into RFC 1918 or IPv6 ULA space.
- **lateral_paths**: two observed hops through three distinct private IPs (for example web -> app -> db).

More detail: [`internal/provider/README.md`](internal/provider/README.md), [`internal/graph/README.md`](internal/graph/README.md), and the on-call runbook in [`docs/runbook.md`](docs/runbook.md).

## Run

```bash
docker compose build ingest
docker compose up -d --wait --wait-timeout 180
bash deploy/smoke.sh       # 3 providers -> graph, checks tenant isolation (needs curl, jq)

docker compose exec -T ingest generate -provider gcp -n 1 |
  curl -fsS -H 'Authorization: Bearer demo-token' --data-binary @- \
    http://127.0.0.1:8080/v1/flows/gcp
curl -fsS -H 'Authorization: Bearer demo-token' http://127.0.0.1:8081/v1/insights | jq .
```

Kubernetes (Helm or Terraform), secrets and alert triage: [`docs/runbook.md`](docs/runbook.md).

## Test

```bash
go vet ./...
go test -race -count=1 ./...                      # unit tests; PostgreSQL test skips
DATABASE_URL=postgres://flow:flow@127.0.0.1:15432/flow?sslmode=disable \
  go test -race -count=1 ./internal/graph -run TestPostgres -v   # needs psql + compose postgres
```

GitHub Actions (`.github/workflows/ci.yml`) runs three jobs:

- unit: vet, race tests, build, and a scaled-down load test.
- manifests: `helm lint`/`template`, `terraform fmt`/`validate`, and `docker compose config`.
- integration: the full Compose stack, the PostgreSQL test, `promtool check config` and the smoke script.

## Bench

```bash
go run ./cmd/loadtest -records 100000 -tenants 8 -partitions 6 -buffer 256
```

The load test runs in one process. It uses the real generators, the real
normalizers (once as ingest does and once as the worker does) and the real
graph aggregation and report code. Bounded per-partition channels stand in for
Kafka, and the in-memory store stands in for PostgreSQL. Event-to-insight
latency runs from record creation until the observation is visible to a
`Snapshot`. The run fails unless every pushed record shows up exactly once in
its tenant's graph.

### Sanity runs

Captured from the GitHub Actions run (ubuntu-latest, scaled down to 20,000 records):

```
$ go run ./cmd/loadtest -records 20000
records=20000 tenants=8 partitions=6 (busy=6) buffer=256
elapsed=222ms throughput=90222 records/s
event_to_insight p50=272µs p95=5.006ms p99=11.312ms max=13.925ms
```

These are in-memory figures. The Compose stack with PostgreSQL is far slower, because the
PostgreSQL path starts one `psql` process per Kafka record (see Limitations).

## Limitations

- **Unverified build.** The code was written and reviewed without compiling it here. Run `go mod download && go vet ./... && go test ./...` before trusting it, and run `gofmt -w .`, since some files are not gofmt-formatted.
- **No live cloud collectors.** API clients are stubs. Input arrives over HTTP in native format. Custom AWS log formats, Azure VNet flow logs and GCP sampling metadata are not parsed.
- **PostgreSQL via `psql` subprocess.** Correct and injection-safe, but each Kafka record costs a process spawn and a connection. A pooled driver (`pgx`) plus batched multi-offset transactions is the obvious next step for throughput.
- **Per-record offset commits.** Commits are safe but slow. Committing once per poll after the batch transaction would cut broker round trips.
- **Tenant-keyed partitioning.** One very large tenant is limited to one partition and one worker. Changing the partition count moves tenants between partitions.
- **Load test is in-process.** It measures the parsing and aggregation code, not Kafka or PostgreSQL. It uses FNV in place of Kafka's murmur2 to map tenants to partitions. With 8 tenants on 6 partitions, some partitions sit idle, and the `busy=` field shows how many.
- **Recommendations are observational.** They cover only what was seen during the retention window, with no service identity, port ranges or time decay. Sampling and NAT can hide or merge flows.
- **Auth is static bearer tokens** from an env/Secret JSON map. There is no OIDC, rotation or rate limiting per tenant.
- **Receipts are never pruned.** Storage grows with every consumed offset.
- **The lag metric** comes from the worker's own view (high watermark minus next offset). It is not read from the group's committed offsets.

## License

MIT, see [LICENSE](LICENSE).
