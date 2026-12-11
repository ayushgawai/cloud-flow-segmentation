# Communication graph

A vertex is an IP address within one tenant. Each directed edge groups by source IP, destination IP, IP protocol number and destination port. Source ports can vary between observations. Each edge stores accepted and rejected flow-record counts, total observed bytes and the latest event end time in UTC at microsecond precision. Counters saturate at the largest unsigned 64-bit integer. Telemetry sampling, duplicate exports at different offsets, and NAT can all affect interpretation.

A PostgreSQL statement inserts a receipt keyed by tenant, Kafka topic, partition and offset and merges the batch only when the receipt is new. Overlapping deliveries and out-of-order offsets are supported. A failed statement rolls back both changes. Reprocessing the same receipt is idempotent even after a restart. Receipt storage grows with consumed messages. Keep receipts for the entire supported replay horizon. The in-memory store implements the same aggregation and replay behavior for a single process.

Every service data operation scopes its lookup or insertion by tenant. The calling service must authenticate the tenant and authorize access. Both persistent tables reside in the public schema. The database role needs schema creation rights for initialization and read/write access to both tables. The production adapter invokes psql with the connection settings in its environment. Each process opens one connection. At most eight commands run concurrently per store, each with a 30-second timeout including queue time.

## Reading a report

- `recommendations` contains each accepted source, destination, protocol and port tuple with the action `review_exact_allow`. A policy owner can use it to review whether an application needs that specific access. Rejected-only flows produce no allow candidate.
- `exposed_ports` identifies accepted TCP and UDP flows from a non-private global-unicast address to an RFC 1918 or IPv6 unique-local address. Each row includes the observed source. Cloud topology, NAT, special-purpose IP ranges and customer routing affect whether a source was actually on the Internet. These observations cannot prove current port reachability from arbitrary sources.
- `lateral_paths` lists two observed directed hops through three distinct private IPs. Multiple ports between the same two IPs count as one hop. The observations can occur at different times. A path supports a segmentation review and supplies no evidence of traversal or compromise.
- Each report reads the first 2,048 sorted edges by source IP text, destination IP text, protocol number and destination port. Each finding list contains at most 256 entries derived from that edge subset. `truncated: true` means at least one edge or finding was omitted. Results cover all retained observations. Traffic age, business necessity, service identity and existing firewall configuration require independent evidence.

## Tests

Run `go test -race ./internal/graph` for in-memory tests. To exercise PostgreSQL, set `DATABASE_URL` to a disposable PostgreSQL database URL, put `psql` on PATH and run `go test -race ./internal/graph -run TestPostgres -v`. This test verifies concurrent replay, out-of-order input, tenant boundaries and persistence across a reopened store. It creates the two tables if needed and cleans up its own tenant rows.
