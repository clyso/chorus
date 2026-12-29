# Chorus Helm Chart

Helm chart for deploying [Chorus](https://github.com/clyso/chorus) - a distributed, vendor-agnostic tool for backup, migration, and routing between S3 and OpenStack Swift storages.

## Installation

From OCI registry:
```shell
helm install <release-name> oci://harbor.clyso.com/chorus/chorus -f values.yaml
```

From source:
```shell
helm install <release-name> ./deploy/chorus -f values.yaml
```

## Examples

See the [examples/](./examples/) directory for ready-to-use configurations:

| Example | Description |
|---------|-------------|
| [values-s3.yaml](./examples/values-s3.yaml) | S3 replication with separate Proxy and Worker keys |
| [values-swift.yaml](./examples/values-swift.yaml) | OpenStack Swift storage |
| [values-webhook.yaml](./examples/values-webhook.yaml) | Webhook-based replication (without proxy) |
| [values-worker-only.yaml](./examples/values-worker-only.yaml) | Replication without proxy and main storage |
| [values-dynamic-credentials.yaml](./examples/values-dynamic-credentials.yaml) | Manage credentials via API |
| [values-operator.yaml](./examples/values-operator.yaml) | Backups and migrations as Kubernetes resources |
| [values-external-redis.yaml](./examples/values-external-redis.yaml) | External Redis configuration |
| [values-ingress-nginx.yaml](./examples/values-ingress-nginx.yaml) | Ingress overlay for ingress-nginx |
| [values-ingress-traefik.yaml](./examples/values-ingress-traefik.yaml) | Ingress overlay for Traefik |

## Configuration

Key sections in `values.yaml`:

### Storage

```yaml
storage:
  main: "main"  # Name of main storage (required with the proxy)
  storages:
    main:
      type: S3  # S3 or SWIFT
      address: s3.example.com
      provider: Ceph  # Ceph, Minio, or Other
      isSecure: true
```

### Credentials

By default Worker and Proxy mount the same Kubernetes Secret. Set `credentials.storages` to generate it, or `existingCredentialsSecret` to mount a Secret you manage.

```yaml
credentials:
  storages:
    main:
      user1:
        accessKeyID: "..."
        secretAccessKey: "..."
```

To give Proxy its own signing keys, set `proxyCredentials.storages` or `existingProxyCredentialsSecret`. Provide the complete set of Proxy keys. When a separate Secret is selected, Proxy mounts only that credentials Secret. An existing Secret takes precedence over the corresponding inline values.

The [S3 example](./examples/values-s3.yaml) shows how to group `admin` and `backup-service` under the alias `replication`. Set `storage.storages.<name>.credentialAliases` on both storages. The chart passes the groups only to Proxy. See [S3 credential aliases](../../docs/credential-aliases.md) for the routing and permission rules.

Before using aliases, set `worker.image.tag` and `proxy.image.tag` to versions that support them. Both tags default to the chart's `appVersion`.

In Helm values, keep keys in the credentials sections shown above. The chart rejects keys under `storage.storages.<name>.credentials` because it copies storage settings to ConfigMaps. When `proxy.config.auth.custom` contains keys, the chart stores the Proxy configuration in a Secret.

For an existing Secret, use the application's configuration layout inside its `config.yaml` entry. Put each storage's keys under `storage.storages.<name>.credentials` in that file.

Changing generated credentials rolls out the deployments that use them. Restart the affected pods after updating an existing Secret in place. Kubernetes does not propagate updates to [Secret files mounted with subPath](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod).

### Dynamic Credentials

Enable the credentials API to register users and [Proxy callers](./examples/values-dynamic-credentials.yaml) at runtime. Upgrade all readers before registering the first alias.

```yaml
dynamicCredentials:
  enabled: true
  masterPassword: "..."  # or use existingSecret
```

### Operator

The operator runs backups and migrations defined as `Replication` resources. It
requires `dynamicCredentials.enabled`. See [Kubernetes operator](../../docs/operator.md)
for how to create, check and restore backups.

```yaml
operator:
  enabled: true
  watchNamespaces: [backups]  # must exist; the release namespace is always included
dynamicCredentials:
  enabled: true
  existingSecret: "chorus-master-password"
```

Use images of the operator, worker and proxy from the same release. All tags
default to the chart's `appVersion`.

**Permissions.** The chart creates a Role in each watched namespace, which lets
the operator read all Secrets there. There is no ClusterRole. Worker and proxy
get no Kubernetes permissions. In the release namespace the operator can also
create Secrets, and so get tokens of other service accounts there: do not run
privileged workloads in that namespace.

**Credentials.** The operator collects the storage credentials in the Secret
`<fullname>-operator-credentials`, see [Ingress](#ingress) for `<fullname>`. Worker and proxy mount the
Secret and read it with the [credential provider](../../docs/credential-providers.md) `chorus-operator`. This
name is reserved: do not use it for your own provider.

**Access to the management API.** The chart creates a NetworkPolicy that lets
only the operator and the web UI connect to the gRPC and REST ports of the
worker. Your cluster needs a network plugin that enforces it.

The web UI forwards `/api` to the REST API. So with `ui.enabled`, whoever can
reach the UI, also from inside the cluster, can use the whole REST API.

| To allow | Set |
|----------|-----|
| More API clients | `operator.networkPolicy.apiFrom` |
| Only your ingress controller for `ingress.api` | `operator.networkPolicy.apiIngressFrom` |
| Only known webhook senders | `operator.networkPolicy.webhookFrom` |
| Everything | `operator.networkPolicy.enabled: false` |

The REST port is open to any source in two cases, unless you limit them as above:

- `ingress.api` is enabled.
- Webhooks are enabled without [separate ports](#ingress). Then every allowed
  webhook sender can use the whole REST API.

**More than one operator.** Install at most one operator per release namespace,
and let only one operator watch a namespace. Otherwise the second operator in
the same namespace never becomes active, or two operators manage the same
resources.

**CRD.** The chart installs and upgrades the CRD and keeps it on uninstall. It
belongs to one release:

- If you install the operator more than once in a cluster, set
  `operator.crd.create: false` in all releases but one, and upgrade that one first.
- To install the chart again with another release name or namespace, take over
  the CRD with `helm install --take-ownership` (Helm 3.17 or later).

**Uninstall.** Delete all `Replication` resources first. Without the operator
their deletion hangs. The same applies before you set `operator.enabled: false`
or remove a namespace from `watchNamespaces`.

The Secret with the collected credentials stays after the uninstall. Delete it:

```shell
kubectl delete secret -n <namespace> <fullname>-operator-credentials
```

### External Redis

```yaml
redis:
  enabled: false
externalRedis:
  addresses:
    - redis.example.com:6379
  existingSecret: "my-redis-secret"
```

### Metrics

`metrics.enabled` exposes a Prometheus `/metrics` endpoint on proxy, worker and operator
(port 9090) and creates a `ClusterIP` metrics Service for each.

To scrape via the Prometheus Operator, also enable `serviceMonitor` and set the
discovery label your Prometheus selects on (check your operator's
`serviceMonitorSelector`):

```yaml
metrics:
  enabled: true
  serviceMonitor:
    enabled: true
    labels:
      release: kube-prometheus-stack  # match your Prometheus release
    interval: 30s        # optional
    scrapeTimeout: 10s   # optional
```

Enable `metrics` without `serviceMonitor` when scraping via pod annotations or a
ServiceMonitor managed elsewhere (e.g. on a cluster without the operator CRDs).

#### Exposed metrics

All metrics are served at `/metrics` on port `9090`. The `flow` label marks what
triggered the storage call: `event` (proxy/webhook change event), `migration`
(bucket or object migration task), or `api` (management API call).

Proxy:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `proxy_requests_total` | counter | `method` | Number of S3 requests to the proxy, by S3 method |
| `proxy_response_status` | counter | `status` | Proxy responses by HTTP status code |
| `proxy_response_time_seconds` | histogram | `method` | Proxy request duration (default buckets) |

Worker:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `worker_processed_tasks_total` | counter | `queue`, `task_type` | Tasks processed (both successful and failed); tasks postponed by a rate limit or a busy object lock are not counted |
| `worker_failed_tasks_total` | counter | `queue`, `task_type` | Tasks whose processing returned an error, except tasks postponed by a rate limit or a busy object lock |
| `worker_in_progress_tasks` | gauge | `queue`, `task_type` | Tasks currently being processed |
| `worker_task_duration_seconds` | histogram | `queue`, `task_type` | Task processing time (exponential buckets, 0.1s–600s) |
| `copy_in_progress_obj_bytes` | gauge | `flow`, `user`, `bucket` | Total size of objects currently being copied |
| `grpc_server_started_total`, `grpc_server_handled_total`, `grpc_server_msg_received_total`, `grpc_server_msg_sent_total` | counter | `grpc_service`, `grpc_method`, `grpc_type`, `grpc_code` | Management gRPC API, from [go-grpc-prometheus](https://github.com/grpc-ecosystem/go-grpc-prometheus) |

Operator:

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `chorus_replication_last_successful_backup_timestamp_seconds` | gauge | `namespace`, `name` | When the last finished backup run without failures started, 0 if there is none. See [how to alert on it](../../docs/operator.md#alert-on-the-backup-age) |

Proxy and worker (S3/Swift client calls):

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `storage_requests_total` | counter | `flow`, `storage`, `method` | API calls made to a backing storage |
| `storage_bucket_bytes_upload` | counter | `flow`, `storage`, `bucket` | Bytes uploaded to a storage |
| `storage_bucket_bytes_download` | counter | `flow`, `storage`, `bucket` | Bytes downloaded from a storage |

Both components additionally expose the default collectors of the Prometheus Go
client: Go runtime metrics (`go_*`, see
[collectors.NewGoCollector](https://pkg.go.dev/github.com/prometheus/client_golang/prometheus/collectors#NewGoCollector))
and process metrics (`process_*`, see
[Prometheus process metrics](https://prometheus.io/docs/instrumenting/writing_clientlibs/#process-metrics)).

### Ingress

The chart can create four Ingresses, all disabled by default. Enable one with
`ingress.<name>.enabled: true` and at least one entry in `hosts`.

| Values key | Backend Service | Port (default) | Backend exists only when |
|------------|-----------------|----------------|--------------------------|
| `ingress.proxy` | `<fullname>-proxy` | 9669 | `proxy.enabled: true` |
| `ingress.api` | `<fullname>-rest` | 9671 | `worker.config.api.enabled: true` |
| `ingress.webhook` | `<fullname>-webhook` on separate webhook ports, else `<fullname>-rest` | `webhook.httpPort` / 9671 | `worker.config.api.webhook.enabled: true` |
| `ingress.ui` | `<fullname>-ui` | 9672 | `ui.enabled: true` |

`<fullname>` is `<release>-chorus`, or only `<release>` if the release name
contains `chorus`.

Before enabling an ingress, make sure its component is enabled — see the last
column above.

Any Kubernetes ingress controller is supported: the chart emits no
controller-specific annotations. Set `className` for your controller and put
controller-specific tuning under `annotations`. See
[values-ingress-nginx.yaml](./examples/values-ingress-nginx.yaml) and
[values-ingress-traefik.yaml](./examples/values-ingress-traefik.yaml).

> **The management API has no authentication.** Anyone who can reach
> `ingress.api` can change replication policies, read the proxy's S3
> credentials, and write storage credentials when `dynamicCredentials.enabled`
> is set. Enforce authentication at the ingress, or keep it on a private
> network.

Set `worker.config.api.webhook.grpcPort` / `httpPort` to run the webhook on its
own ports and Service. Do that when exposing the webhook publicly: on the shared
ports its ingress backend is `<fullname>-rest`, which also serves the management
API described above. Set `worker.config.api.webhook.baseUrl` to the externally
reachable URL when the storage pushes events from outside the cluster.

### Images

Each component's image is set via `<component>.image` (`repository`, `tag`,
`pullPolicy`). `tag` defaults to the chart's `appVersion`, and `pullPolicy`
defaults to `IfNotPresent`. If you override `tag` with a mutable tag (e.g.
`latest` or a dev tag), set `pullPolicy: Always` so nodes don't keep a stale
cached image.

## Components

| Component | Description | Default |
|-----------|-------------|---------|
| **proxy** | S3 proxy for request routing and change capture. Optional | enabled |
| **worker** | Processes replication tasks | enabled |
| **ui** | Web dashboard | disabled |
| **operator** | Manages backups and migrations defined as `Replication` resources | disabled |

## CLI access

[chorctl](https://github.com/clyso/chorus/tree/main/tools/chorctl) talks to the worker REST API. Either port-forward it:

```shell
kubectl port-forward svc/<fullname>-rest 9671
chorctl storage
```

Or, with UI ingress enabled, use the UI's `/api` path:

```shell
chorctl --address https://chorus.example.com/api
```

## Documentation

- [Chorus Documentation](https://chorus.clyso.com/)
- [CLI Reference (chorctl)](https://github.com/clyso/chorus/tree/main/tools/chorctl)
