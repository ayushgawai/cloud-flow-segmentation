# Operating the flow pipeline

## Run locally

From the repository root, start the services and wait for readiness.

```bash
docker compose build ingest
docker compose up -d --wait --wait-timeout 180
docker compose ps -a
bash deploy/smoke.sh
```

The smoke check requires Bash, curl and jq. It submits AWS, Azure and GCP records through the ingest service, waits for the query API to report their counts, and checks isolation using a second tenant and a distinct connection. Each run adds four observations. Run it while the two demo tenants have no other writers.

| Local address | Purpose |
| --- | --- |
| 127.0.0.1:8080 | Ingest HTTP |
| 127.0.0.1:8081 | Insights HTTP |
| 127.0.0.1:8082 | Worker health and metrics |
| 127.0.0.1:9090 | Prometheus UI, targets and alerts |
| 127.0.0.1:19092 | Kafka bootstrap from the host |
| 127.0.0.1:15432 | PostgreSQL from the host |

The `topic` container exits successfully after it creates `flows` with six partitions. Each service exposes `/healthz`, `/readyz` and `/metrics`. Compose uses a single broker, a single PostgreSQL server and loopback-bound ports. Data persists in named volumes across `docker compose down` and `up`.

To send another observation and read the tenant's cumulative graph, run these commands.

```bash
docker compose exec -T ingest generate -provider aws -n 1 |
  curl -fsS -H 'Authorization: Bearer demo-token' --data-binary @- \
    http://127.0.0.1:8080/v1/flows/aws
curl -fsS -H 'Authorization: Bearer demo-token' \
  http://127.0.0.1:8081/v1/insights | jq .
```

HTTP 202 acknowledges publication. Query visibility follows the worker's PostgreSQL transaction. A 400 response indicates a malformed provider payload, and 413 indicates a body over the ingest limit. A 429 indicates local backpressure. For 503, check readiness, Kafka connectivity and PostgreSQL health. Clients retrying an HTTP publish after an ambiguous network outcome can create a second Kafka record.

## Install in Kubernetes

The Helm chart installs three Deployments and ClusterIP Services. Bring a reachable Kafka cluster, PostgreSQL database, namespace and a registry image built from this repository. Kafka traffic uses plaintext on the private service network. Limit topic write access to the ingest service and trusted operators. Terminate TLS at the client-facing gateway and expose only the authenticated API paths.

In the target namespace, create a Secret with two keys. `TENANT_TOKENS` contains a JSON object mapping opaque bearer tokens to tenant IDs. `DATABASE_URL` contains a PostgreSQL connection URL. The database role needs to create the graph tables in the public schema during startup. For example, if the two values are stored in private files, run the following commands.

```bash
kubectl create namespace cloud-flow
kubectl -n cloud-flow create secret generic cloud-flow-credentials \
  --from-file=TENANT_TOKENS=/secure/tenant-tokens.json \
  --from-file=DATABASE_URL=/secure/database-url
```

Store the URL as a single line without a trailing newline. Refresh ingest and API pods after rotating tokens. Refresh API and worker pods after changing the database credentials.

Set the image and the Kafka bootstrap addresses from your environment. Set the topic replication factor to a value supported by the broker count. A pre-install job creates the topic if absent. Operators who manage topics separately can set `kafka.createTopic=false` after preparing the topic.

```bash
helm upgrade --install cloud-flow deploy/helm/cloud-flow -n cloud-flow \
  --set-string image.repository="$IMAGE_REPOSITORY" \
  --set-string image.tag="$IMAGE_TAG" \
  --set-string kafka.brokers="$KAFKA_BOOTSTRAP" \
  --set kafka.replicationFactor=3 \
  --atomic --timeout 7m
kubectl -n cloud-flow get deployments,pods,services
kubectl -n cloud-flow port-forward svc/cloud-flow-api 8081:8080
```

For multiple bootstrap addresses use a values file with a comma-separated `kafka.brokers` string. Helm parses commas in command-line overrides. For Prometheus Operator, set `monitoring.enabled=true` and supply `monitoring.labels` matching your instance's ServiceMonitor and PrometheusRule selectors. Its namespace selectors must include the release namespace.

Terraform can manage the same release on an existing cluster. Use one release manager per installation. Create the namespace and Secret first, then set the variables for the target environment.

```bash
export TF_VAR_kube_context="$(kubectl config current-context)"
export TF_VAR_image_repository="$IMAGE_REPOSITORY"
export TF_VAR_image_tag="$IMAGE_TAG"
export TF_VAR_kafka_brokers="$KAFKA_BOOTSTRAP"
export TF_VAR_kafka_replication_factor=3
terraform -chdir=deploy/terraform init
terraform -chdir=deploy/terraform validate
terraform -chdir=deploy/terraform plan -out=release.tfplan
terraform -chdir=deploy/terraform apply release.tfplan
```

The Terraform module uses the kubeconfig at `~/.kube/config` by default. Its state stores the Secret name. The Secret contents stay in Kubernetes.

## Diagnose lag and dropped records

Use the Prometheus targets and alerts pages to identify the affected component. The Compose configuration scrapes every 15 seconds. The chart uses the same rules when monitoring is enabled. Notification delivery requires an Alertmanager route in the monitoring installation.

| Alert | Trigger | First checks |
| --- | --- | --- |
| FlowWorkerBehind | A partition stays over 10,000 records behind for five minutes | Compare Kafka consumer group offsets with worker lag. Check PostgreSQL connectivity, write latency and worker restarts. |
| FlowRecordsDropped | A service's drop counter increases in five minutes | For ingest, check provider payload shape and request size. For the worker, inspect malformed Kafka records and confirm trusted publishers use the expected envelope. |
| FlowTargetDown | A discovered service target fails scrapes for two minutes | Check process health, target discovery, network reachability and pod events. |

```bash
docker compose logs --tail=100 ingest worker api
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group flow-workers
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic flows
curl -fsS http://127.0.0.1:8082/metrics
```

`flow_ingestion_lag_records` measures records, grouped by partition. Compare partitions to identify tenant skew. Kafka assigns a partition to at most one active member of the worker group. On Kubernetes, raise `replicas.worker` in Helm values when several partitions are busy and the database has headroom. A single hot tenant stays on one partition while partition count stays fixed. Plan partition-count changes with a drain, since changing the count can change a tenant's partition assignment.

`flow_dropped_records_total` counts discarded requests or Kafka messages. Each discarded provider envelope can contain multiple connections. The counter resets on process restart. Monitor rates or increases over a time window.

## Restore service

Restarting a worker preserves its group offsets and PostgreSQL receipts. Reprocessing a stored Kafka offset uses the matching receipt to avoid adding the same observations twice. Keep the Kafka topic and its offset identity consistent with the database. Recreating a topic under its old name while retaining old receipts can cause new records at reused offsets to be skipped.

Take PostgreSQL backups of both graph edges and receipts together. After restoring an older database snapshot, pause workers and choose consumer offsets at or before that snapshot's checkpoint. Confirm the necessary records remain within Kafka retention before resuming. Existing receipts handle overlap. Any interval lost from both the backup and Kafka requires replay from archived input.

Use `docker compose down` to stop the local stack and preserve its volumes. Use `docker compose down -v` only when deliberately discarding the local graph, Kafka log and monitoring history.
