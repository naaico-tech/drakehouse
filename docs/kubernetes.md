# Kubernetes (Helm)

The Helm chart in `deploy/helm/limnos` runs the same images as Compose, pulled from `ghcr.io/naaico-tech/limnos-<name>` at the chart's `appVersion` (set `<component>.image.repository` and `.tag` to use your own registry). The kind test targets build the images locally instead, with `deploy/k8s-tests/local-images.yaml`.

By default the chart expects your own PostgreSQL and S3-compatible bucket, as a production install should have. Set `postgresql.host` and `s3.endpoint`, plus the password and keys under `secrets`; `values.yaml` lists the rest. For a trial, install with `-f deploy/helm/limnos/values-trial.yaml` instead: it adds a bundled PostgreSQL and RustFS, each a single pod with no replication or backups of its own.

```bash
helm install limnos deploy/helm/limnos -n limnos --create-namespace -f my-values.yaml
```

To try it on a throwaway kind cluster, see [Testing](testing.md#kubernetes-on-kind).

## What runs

- **Quack servers**, a StatefulSet per pool (`quack.replicas`), with a PodDisruptionBudget so drains take them one at a time.
  - Each takes 75% of `resources.limits.memory` as its DuckDB memory limit and `resources.limits.cpu` (rounded down, at least 1) as its threads, unless `memoryLimit` or `threads` is set. Without a CPU limit, as by default, DuckDB runs a thread per node core, so a server can use idle cores beyond its request. A pool's own `memoryLimit` and `threads` win, then its own `resources`, then the global values.
  - It spills to an `emptyDir` of `quack.spill.sizeLimit` (10Gi), and DuckDB stops spilling at 90% of that, so a statement fails before the pod is evicted. With `quack.spill.medium: Memory` the chart refuses to render if the spill size plus the memory limit is more than `resources.limits.memory`.
  - `quack.caches` switches the caches (see [Quack server settings](gateway.md#quack-server-settings)).
- **Flight SQL gateways**, a StatefulSet per pool with two replicas and a PodDisruptionBudget (`gateway.replicas`). Every gateway attaches all of its pool's Quack servers and sends each statement to the least busy one. `gateway.maxConcurrentQueries` is per gateway and server, so a server can run up to that many times the pool's gateways at once: size its `memoryLimit` for that (see [Sizing](gateway.md#sizing-max_concurrent_queries)).
- **dbt workers**, a Deployment scaled by a HorizontalPodAutoscaler on CPU, from 1 to 4 (`worker.autoscaling`); `values-trial.yaml` caps it at 2, since four dbt runs at once plus the rest of the stack overrun an 8 GB Docker VM. The autoscaler needs the cluster's metrics-server; without one it keeps the minimum. A stopping worker finishes its current run first, for up to `worker.terminationGracePeriodSeconds` (15 minutes; see [Upgrading](upgrade.md)). One that loses PostgreSQL while it stops, as when its namespace is deleted along with the bundled PostgreSQL, exits within a minute and leaves its run for the dead-run sweep to fail. Set `worker.enabled: false` to run without workers.
- **The control plane and the edge**, Deployments.
- Optionally **PgBouncer** in front of PostgreSQL (`pgbouncer.enabled`), in transaction mode by default. The gateways, the workers, the control plane and Quack's DuckLake catalog then connect through it. Backups and restores still go straight to PostgreSQL. Transaction pooling suits them all: none keeps session state between transactions, their advisory locks are per transaction, and PgBouncer keeps track of the prepared statements the gateway (pgx) and the workers and control plane (psycopg) make. `make kind-pgbouncer-test` runs the full smoke suite through it on kind (see [Testing](testing.md#pgbouncer)).

## Pools

`quack.pools` adds named pools of Quack servers, each with its own gateways, for example to keep a heavy team's queries off everyone else's servers. Each pool reads the same lake. A client picks a pool by sending the `X-Limnos-Pool: <name>` header with its Flight SQL calls (with `dbt-limnos`, the `pool` profile setting); without the header it uses the default pool. The header picks servers, not permissions: what a user may read is still decided by their grants.

## Quack autoscaling

With `quack.autoscaling.enabled`, KEDA sizes each pool's Quack servers between its `replicas` and `maxReplicas` (4 by default; a pool can set its own) from what its gateways run and queue, read from Prometheus (`quack.autoscaling.prometheusAddress`): a pool runs as many servers as it takes to give every running and waiting statement a slot (`gateway.maxConcurrentQueries` per gateway on each server).

- KEDA reads the figure every 15 seconds; a pool grows as soon as it is over, and shrinks one server a minute once a pool has had nothing to run for `cooldownSeconds` (300).
- A removed server finishes its statements first (see [Quack restarts and draining](gateway.md#quack-restarts-and-draining)).
- It needs KEDA and a Prometheus that scrapes the gateways' `/metrics` with `namespace` and `pod` labels, as the Prometheus Operator and the usual `kubernetes-pods` scrape config give them.
- Every gateway attaches the pool's `maxReplicas` servers from the start; the ones not running show as out of rotation on the Workers page and in `limnos_gateway_quack_up` until they start.

## Generated secrets

These are generated on first install and kept on upgrade:

- the PostgreSQL password, the S3 keys, the Quack token, the gateway's break-glass admin token and the first admin's password for the admin panel, all in the `<release>-limnos-secrets` Secret
- the gateway's own PostgreSQL password, in the `<release>-limnos-gateway-db` Secret (`gateway.database`; PgBouncer's user list includes it when PgBouncer is on)
- a private CA and the Quack servers' certificate, which the gateway uses to reach them over TLS; set `quack.tls.existingSecret` to bring your own (for example from cert-manager)

## The edge

The edge is the chart's way in, using the same Caddyfile as Docker Compose (see [The edge and TLS](compose.md#the-edge-and-tls)). It is a Service on port 443 serving Flight SQL (`grpc+tls://<host>:443`) and the admin panel (`https://<host>/`). It spreads Flight SQL calls over every ready gateway of the pool and stops sending to one that is going away. The gateway and the control plane stay cluster-internal.

- The Service is `ClusterIP` by default, so reach it with `kubectl port-forward`. Set `edge.service.type=LoadBalancer` (or `NodePort`) to expose it.
- The edge terminates TLS itself, so it needs no Ingress controller. Put any load balancer in front of it in TCP (passthrough) mode.
- By default the edge's certificate comes from its own private CA, generated on install. It covers the Service's names, `localhost` and `127.0.0.1`, plus any names in `edge.tls.hosts`. Clients trust `ca.crt` from the `<release>-limnos-edge-tls` Secret.
- For a real hostname, set `edge.tls.existingSecret` to a `kubernetes.io/tls` Secret for it, for example a cert-manager Certificate.

### Reaching the edge

For a release named `limnos`:

```bash
kubectl get secret limnos-edge-tls -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.pem
```

```bash
kubectl get secret limnos-secrets -o jsonpath='{.data.gateway-admin-token}' | base64 -d
```

```bash
kubectl get secret limnos-secrets -o jsonpath='{.data.control-admin-password}' | base64 -d
```

```bash
kubectl port-forward svc/limnos-edge 8443:443
```

Then open <https://localhost:8443> and sign in as `admin` with that password; you choose your own password at first sign-in. Create a personal token on the SQL tokens page and connect as in the [Python example](security.md#connecting-a-client), using `ca.pem` from the Secret. The gateway reads personal tokens from the control plane's tables in the catalog database.

## Network policies

Network policies are on by default (`networkPolicy.enabled`). Every pod of the release refuses connections except these:

- Only gateways reach the Quack servers, on port 9494.
- Only the edge reaches the gateways and the control plane; the control plane also reaches the gateways, for its own queries.
- The Quack servers, gateways, workers, control plane and backup jobs reach PostgreSQL, or PgBouncer when it is on.
- The Quack servers, workers and backup jobs reach the bucket.
- Workers may also reach the internet on ports 22, 80, 443 and 9418, to fetch dbt projects and packages (`networkPolicy.workerEgress`).
- Workers reach the gateways, which run their dbt, unless `worker.directAttach` is on.
- Anyone may reach the edge, and anyone in the cluster may scrape the gateways' metrics (`networkPolicy.metricsFrom`).

With an external PostgreSQL or bucket, the chart doesn't know their addresses and allows egress to them anywhere on their port. Set `networkPolicy.postgresql.to` and `networkPolicy.s3.to` to narrow that. The policies need a CNI that enforces them, such as Calico, Cilium or kind's kindnet. On a managed cluster, check that enforcement is turned on.

## Metrics

Each gateway serves Prometheus metrics on port 9090 at `/metrics`, through the `<release>-gateway-pods` headless Service. See [Metrics](gateway.md#metrics) for what they hold.

## Backups, restores and upgrades

The chart runs a nightly catalog backup CronJob and a suspended restore CronJob; see [Operations](operations.md#on-kubernetes). [docs/upgrade.md](upgrade.md) is the upgrade runbook: back up the catalog, try the new version on a shadow copy, then roll it out. Every component rolls without stopping the service.
