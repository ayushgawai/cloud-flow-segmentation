#!/usr/bin/env bash
# Run against the local Compose stack, with the two demo tenants as sole writers.
set -euo pipefail

ingest=http://127.0.0.1:8080
api=http://127.0.0.1:8081
report() {
  curl -fsS --max-time 5 -H "Authorization: Bearer $1" "$api/v1/insights"
}
total() {
  jq -er '[.edges[] | .accepted + .rejected] | add // 0'
}
wait_for_total() {
  local token=$1 expected=$2 actual
  for _ in {1..60}; do
    actual=$(report "$token" | total)
    if [[ "$actual" == "$expected" ]]; then return; fi
    sleep 1
  done
  echo "Expected $expected observed flows, got $actual" >&2
  return 1
}

primary=$(report demo-token | total)
secondary=$(report other-token | total)
status=$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$api/v1/insights")
[[ "$status" == 401 ]]

for provider in aws azure gcp; do
  docker compose exec -T ingest generate -provider "$provider" -n 1 |
    curl -fsS --max-time 15 -H "Authorization: Bearer demo-token" \
      --data-binary @- "$ingest/v1/flows/$provider" >/dev/null
done
wait_for_total demo-token "$((primary + 3))"
[[ "$(report other-token | total)" == "$secondary" ]]

# A distinct tuple makes cross-tenant leakage visible even if totals coincide.
echo '2 000000000000 eni-00000000000000001 10.250.0.101 10.250.0.102 40001 443 6 1 100 1735689600 1735689600 ACCEPT OK' |
  curl -fsS --max-time 15 -H "Authorization: Bearer other-token" \
    --data-binary @- "$ingest/v1/flows/aws" >/dev/null
wait_for_total other-token "$((secondary + 1))"
report other-token | jq -e '.tenant == "other" and any(.edges[]; .src == "10.250.0.101" and .dst_port == 443)' >/dev/null
report demo-token | jq -e '.tenant == "demo" and all(.edges[]; .src != "10.250.0.101")' >/dev/null
[[ "$(report demo-token | total)" == "$((primary + 3))" ]]
echo "Three providers reached the graph. Bearer tokens isolated both tenants."
