# Flow record formats

`Normalize(provider, raw)` returns zero or more directed observations. Each carries canonical IP addresses, transport ports, an IP protocol number, a disposition, a UTC observation time, and a directional byte count. Keep the caller's provider and tenant context with the results. Overlapping private addresses can identify different workloads. A malformed supported record fails the whole input. Additional provider metadata is ignored.

| Provider | Input unit | Mapping |
| --- | --- | --- |
| `aws` | One or more newline-separated default VPC Flow Logs v2 rows, without a header | Read the 14 standard columns. Use `end` as Unix seconds, `bytes` for the observed direction, and `ACCEPT` or `REJECT` for the decision. Skip `NODATA` and `SKIPDATA` status rows. |
| `azure` | One NSG v2 storage JSON envelope | Expand every `records[].properties.flows[].flows[].flowTuples[]` entry in input order. Use tuple time, source, destination, transport, and the `A` or `D` decision. Direction is relative to the reporting interface. |
| `gcp` | One VPC Flow Logs JSON LogEntry | Read `jsonPayload.connection`, `end_time`, and `bytes_sent`. For `disposition=DROPPED`, use `bytes_dropped` and set `Accepted=false`. Counters may be JSON integers or quoted decimal integers. |

Azure `B` (begin) records carry zero measured bytes. For `C` (continuing) and `E` (end) records, forward bytes are the interval delta in tuple column 11, counting from one. The reverse byte counter belongs to the opposite direction. Every tuple represents an observation, so observation counts can exceed the number of distinct connections. [NSG flow log format](https://learn.microsoft.com/en-us/azure/network-watcher/nsg-flow-logs-overview)

A standard GCP record maps to `Accepted=true` as an observation. The reporting interface can see traffic before the destination firewall evaluates it. Delivery and end-to-end authorization require separate evidence. A drop can occur for several reasons, including routing and congestion. An absent byte counter contributes zero measured bytes. Sampling, reporter duplication, and drop accounting can affect totals. GCP reports estimated payload bytes, while Azure counts packet bytes including headers. [VPC Flow Logs record fields](https://docs.cloud.google.com/vpc/docs/about-flow-logs-records)

For protocols other than TCP and UDP, absent ports map to zero. Rows with unavailable required fields or custom AWS layouts need a separate mapping. [VPC Flow Logs v2 fields](https://docs.aws.amazon.com/vpc/latest/userguide/flow-log-records.html)

## Local generation and live collection

`Generate(provider, seq, at)` emits a deterministic native record with synthetic addresses. The workload includes web-to-app connections on 8443, app-to-database connections on 5432, and periodic rejected observations on 443 from the documentation-only 192.0.2.0/24 range. A given sequence number uses the same transport and endpoints across providers. Times retain whole seconds in AWS and Azure records and can include subsecond precision in GCP.

`NewAPIClient` exposes the live-source stub for each supported provider. Its `Next` method always returns an error matching `ErrLiveUnavailable`. Local generation and native input parsing work offline.
