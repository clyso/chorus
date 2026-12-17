# Chorus Proxy

Serves S3 proxy on port `:9669`. Routes S3 requests to storages from [config](./config.yaml) based on routing policy and creates replication tasks for [worker](../worker) based on replication policy.

## Usage

Set storage and Redis credentials in [config.yaml](./config.yaml) and run.

> [!IMPORTANT]
> Point Proxy and [Worker](../worker) at the same Redis and use the same storage names. They can use different S3 keys.

Manage replication policies with [CLI](../../tools/chorctl).

> [!NOTE]
> Enable the [Worker](../worker) management API. Use `chorctl --address` with its REST URL. The default is `http://localhost:9671`.

With [CLI](../../tools/chorctl):
- Check current replication state: `chorctl dash`
- List buckets for replication: `chorctl repl buckets -f <from> -t <to> -u <user>`
- Create replication: `chorctl repl add -f <from> -t <to> -u <user> -b <bucket>`

## Configuration

See [config.yaml](./config.yaml) for all options.

### Swift Note

For Swift storage, Proxy configuration differs from Worker:
- **Worker** needs `authURL` and full Keystone credentials
- **Proxy** only needs `storageURL` (direct Swift endpoint)

When using [Helm](../../deploy/chorus/examples/values-swift.yaml), set both endpoints under `storage.storages`. The chart selects the endpoint for each service.

### S3 authentication

Proxy accepts Signature V4 and presigned V4 URLs. Set `auth.allowV2Signature: true` to also accept Signature V2.

- `auth.useStorage` selects the S3 storage whose access IDs and signing keys Proxy uses to verify incoming requests. Routing still determines which storage receives a request.
- `auth.custom` accepts additional inbound key pairs. Each name must match a credential configured on the main S3 storage. Proxy uses the matching storage credential to forward the request. If both options are set, Proxy checks the selected storage first and tries the custom keys only for an unknown access ID.

Swift handles authentication itself. Proxy forwards Swift requests and checks the response status.

### S3 credential aliases

When several applications write to the same bucket, you can group their credentials under one replication user. Proxy uses the group's routing policy and signs each request with the application's credentials on the selected storage.

See [S3 credential aliases](../../docs/credential-aliases.md) for Worker and Proxy configuration, adding an application at runtime and signing requests after a switch.
