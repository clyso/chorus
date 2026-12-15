# Dynamic credentials

Chorus supports **dynamic** and **static** configurations.

**Static** config is provided on startup and does not change until the next restart.
You can pass the path to a YAML file with `-config` and override settings with environment variables.
The server port, logging level, Redis connection and list of storages are part of the static config.
For migration and backup, storage endpoints are usually known and prepared in advance, so static config is sufficient for them.

The migration or backup process itself is configured via the Chorus management API.
It can be started or stopped per bucket or per user (all user buckets) at runtime.
This makes routings and replications **dynamic**. Chorus stores them in Redis.

Unlike storage endpoints, credentials may change more often.
Credentials can be rotated and users can be added or removed while migration is in progress.
With **static** credentials, you have to update the YAML files and restart Chorus services to apply the changes.
To address this issue, Chorus supports **dynamic** credentials that can be updated at runtime via the management API without service restarts.

> **Existing installations** can keep using `storage.dynamicCredentials`. This setting is deprecated and will be retired in favor of [credential providers](#credential-providers).
> Inline YAML credentials remain supported. See [moving an existing installation](#moving-an-existing-installation) to switch one storage at a time.

Two things are important when storing credentials outside the static config.

1. **Security** — Chorus needs to use the credentials without storing secrets in Redis in plain text.
2. **Distribution** — all `worker` and `proxy` replicas need to pick up new and rotated credentials.

## Security

Chorus needs to be able to read credentials in plain text to access storages.
One-way hashing alone would prevent Chorus from signing a request with the original secret.

Chorus uses symmetric encryption to seal credentials before storing them in Redis.

1. You provide a `masterPassword` of at least 12 bytes to each Chorus service on startup. The password used to connect to Redis is a separate setting.
2. A writer generates a random 128-bit salt and stores it in Redis, or uses the salt already stored there.
3. Chorus derives a 256-bit key from the master password and salt using [Argon2id](https://pkg.go.dev/golang.org/x/crypto/argon2#IDKey).
4. Chorus seals each pair with AES-GCM before writing it to Redis and unseals it after reading it. It caches the derived key and can derive it again if the salt changes.

All replicas using the same credentials hash need the same encryption settings.
Setting `disableEncryption: true` stores credentials in plain text. Changing the password or this setting does not convert existing records.

## Distribution

Chorus is a distributed system with multiple `worker` and `proxy` replicas.

After a user rotates credentials, the Proxy needs the new credentials to authenticate requests.
A Worker retrying a replication task also needs to pick up the new credentials, even if the task was queued before the rotation.

There are two common ways to notify services about updates.

- A **push-based** approach notifies all services when credentials change, for example via Redis Pub/Sub. A replica that misses a notification during a restart or a network interruption could continue using old credentials until the next rotation.
- A **pull-based** approach makes each service check for changes periodically. A replica can catch up after missing an update, but requests may fail until it does.

Chorus uses the **pull-based** approach. With `storage.dynamicCredentials` enabled, it works as follows.

1. On startup, Chorus reads the credentials together with their integer `version` from Redis and caches them in memory.
2. When a user adds or rotates credentials through the management API, Chorus writes the pair and increments `version` in a Redis transaction.
3. The accepting Worker refreshes its copy. Other replicas check `version` every `pollInterval` (by default `3s`). When the version changes, they read and unseal the updated credentials.

Where the storage allows two active keys, add the new key before the old one expires.
Wait for the replicas to pick up the change and verify a request through the Proxy before retiring the old key.

## Configuring dynamic credentials in Redis

Suppose you are migrating buckets from `main` to `follower`. A user named `user1` has an account on each storage.
The access keys on the two storages can be different. Chorus uses the same user alias, `user1`, to look up the right credentials for each side of the replication.

In an existing deployment you can enable dynamic credentials in the shared storage config.

```yaml
storage:
  main: main
  dynamicCredentials:
    enabled: true
    masterPassword: ""
    pollInterval: 3s
  storages:
    main:
      type: S3
      provider: Other
      address: main.example.test
      isSecure: true
    follower:
      type: S3
      provider: Other
      address: follower.example.test
      isSecure: true
```

Set `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD` on both services. The empty value in YAML lets Chorus apply the environment override.
Use the same Redis deployment and `redis.metaDB` (default `0`) for both services.

Keep service-specific settings in the file you pass to `-config`. Enable the management API in the Worker file.

```yaml
api:
  enabled: true
```

In the Proxy file, use the credentials from `main` to authenticate incoming S3 requests.

```yaml
auth:
  useStorage: main
```

Pass the shared storage file to both services with `-config-override`. Keep the management API accessible only to trusted clients.

Create the accounts on the storages first. Use `chorctl set-user` to give Chorus the credentials for each existing account.

```sh
chorctl set-user --storage main --user user1 --type s3 \
  --access-key "$MAIN_ACCESS_KEY" --secret-key "$MAIN_SECRET_KEY"
chorctl set-user --storage follower --user user1 --type s3 \
  --access-key "$FOLLOWER_ACCESS_KEY" --secret-key "$FOLLOWER_SECRET_KEY"
```

Running the command again for the same storage and alias rotates the pair stored by Chorus.
If `user1` already appears in that storage's inline `credentials`, YAML takes precedence and the management API refuses to overwrite it.


## Credential providers

Suppose the team that owns `main` already rotates its keys in Vault. You want Chorus to read them there and continue managing the keys for `follower` via the management API.
You can configure a different **credential provider** for each storage.
If you prefer to keep the pairs in a directory, see [Store credentials in files](#store-credentials-in-files).

Replace the contents of the shared storage file from the previous example with the YAML below. Pass that file to both Worker and Proxy with `-config-override`.
Keep the same endpoints, user alias and service-specific settings. Substitute your own addresses and file paths.

```yaml
credentialProviders:
  archiveVault:
    type: vault
    mode: readOnly
    address: https://vault.example.test:8200
    mount: chorus-kv
    pathPrefix: credentials
    tokenFile: /run/chorus/vault/token
    # caFile: /run/chorus/vault/ca.pem
  managedRedis:
    type: redis
    mode: readWrite
    masterPassword: ""

storage:
  main: main
  storages:
    main:
      type: S3
      provider: Other
      address: main.example.test
      isSecure: true
      credentialProvider: archiveVault
    follower:
      type: S3
      provider: Other
      address: follower.example.test
      isSecure: true
      credentialProvider: managedRedis
```

Define the providers once under `credentialProviders` at the root of the file, alongside `storage`. On each storage, `credentialProvider` selects one of them by its exact name.
The S3 setting `provider: Other` still describes the storage vendor.
Provider names must be distinct even when compared without regard to case. If you use `CFG_` overrides, use names without underscores and include the fields in YAML.

### Prepare the credentials for main

Both Vault CE and OpenBao use `type: vault`. Choose a [KV v2](https://developer.hashicorp.com/vault/docs/secrets/kv/kv-v2) mount.
Check the mount options for `version:2` with [vault secrets list -detailed](https://developer.hashicorp.com/vault/docs/commands/secrets/list) or [bao secrets list -detailed](https://openbao.org/docs/commands/secrets/list/).

Each account has its own record. The key under the mount is `<pathPrefix>/<storageType>/<storageName>/<alias>`.
Omit the first segment if `pathPrefix` is empty. The storage types are `S3` and `SWIFT`, in uppercase.
For `main` and `user1`, save the following object with the source account's values in a protected file named `user1.json`.

```json
{
  "accessKeyID": "<current S3 access key>",
  "secretAccessKey": "<current S3 secret>"
}
```

As an operator, create the record if it is missing. Run the command for your backend.
With [vault kv put](https://developer.hashicorp.com/vault/docs/commands/kv/put) or [bao kv put](https://openbao.org/docs/commands/kv/put/), `-cas=0` prevents overwriting an existing key.

```sh
vault kv put -mount=chorus-kv -cas=0 credentials/S3/main/user1 @user1.json
# For OpenBao
bao kv put -mount=chorus-kv -cas=0 credentials/S3/main/user1 @user1.json
```

The CLI adds the KV v2 envelope. If you use the HTTP API, put the object in the request's `data` field.
Keep just one credential pair per record and use the exact field names. For a Swift storage named `swift1`, the record at `credentials/SWIFT/swift1/<projectID>` looks like this.

```json
{
  "username": "<Keystone user>",
  "password": "<Keystone password>",
  "domainName": "<domain name>",
  "tenantName": "<project name>"
}
```

Use one path segment per storage name and alias. Avoid empty segments, `.`, `..`, control characters, colons, slashes, backslashes, percent and plus signs, braces and glob characters.
Changing a storage's type, name or prefix changes where Chorus looks for its credentials.

Give Worker and Proxy separate tokens. Both need to list aliases and read individual pairs for `main`.
For the example above, a read-only policy grants the following access.

```hcl
path "chorus-kv/metadata/credentials/S3/main/" {
  capabilities = ["list"]
}
path "chorus-kv/data/credentials/S3/main/+" {
  capabilities = ["read"]
}
```

Place each token at `/run/chorus/vault/token` in its service. Use HTTPS with an address that serves requests on the active node or forwards them there.
Chorus verifies the hostname and rejects redirects. For a private CA, set `caFile` to a PEM file available at startup.

To supply the path through `CFG_CREDENTIALPROVIDERS_ARCHIVEVAULT_CAFILE`, replace the commented line in the example with `caFile: null`.
Worker and Proxy apply environment overrides after merging the YAML files. Both reject the override if the merged configuration has no `caFile` key.

To allow the Worker to write a pair through the management API, set `mode: readWrite` and grant its token `create` and `update` on the data path as well.

### Prepare the credentials for follower

Set `CFG_CREDENTIALPROVIDERS_MANAGEDREDIS_MASTERPASSWORD` on both services using the [Redis encryption settings](#security) above.
The legacy variable `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD` applies only to `storage.dynamicCredentials`.

Start Worker and Proxy with the shared file. If `follower` already has the correct encrypted record in the same Redis database, Chorus can use it directly.
Otherwise, populate it with the destination account's credentials.

```sh
chorctl set-user --storage follower --user user1 --type s3 \
  --access-key "$FOLLOWER_ACCESS_KEY" --secret-key "$FOLLOWER_SECRET_KEY"
```

Chorus writes the pair to the `chorus:dynamic_creds` hash and updates its version.
A `readOnly` Redis provider can start with an empty hash. It discovers the records after a writer initializes the salt and adds the pairs.

Check `GET /storage` on the Worker for `user1` and the expected access key ID on each storage.
Try a signed request through the Proxy using the key for `main`. A replication for `user1` reads from `main` with the Vault pair and writes to `follower` with the Redis pair.

### Store credentials in files

For a small deployment you can give Worker and Proxy access to the same directory.
You don't need a key management service or a password to read these files.
Chorus still uses Redis for tasks, policies and other application data.

Suppose you have one S3 storage called `main`. Use the following shared configuration for Worker and Proxy.
Replace the example address and directory with your own. The name `onDisk` is up to you.

```yaml
credentialProviders:
  onDisk:
    type: filesystem
    directory: /run/chorus/credentials
    pollInterval: 3s
    maxStale: 30s
storage:
  main: main
  storages:
    main:
      type: S3
      provider: Other
      address: main.example.test
      isSecure: true
      credentialProvider: onDisk
auth:
  useStorage: main
```

By default both services only read the files. To mount them at a different location on one replica, set
`CFG_CREDENTIALPROVIDERS_ONDISK_DIRECTORY` there. The `auth` section tells Proxy to authenticate incoming S3 requests with the keys on `main`.

Create the directory and restrict access to the service accounts that need it. **The files contain plaintext secrets.**
Protect the volume and its backups accordingly. Use persistent storage if Chorus will manage the files.

Each credential has its own file at `<directory>/<type>/<storage>/<alias>`. Use the alias as the exact filename, without adding an extension.
For example, put the keys of `user1` in `/run/chorus/credentials/S3/main/user1`.

```json
{
  "accessKeyID": "example-access-key",
  "secretAccessKey": "example-secret-key"
}
```

For a Swift storage called `archive`, use the Keystone project ID as the alias.
For example, the account `AUTH_1234abcd` reads `/run/chorus/credentials/SWIFT/archive/1234abcd`.

```json
{
  "username": "example-user",
  "password": "example-password",
  "domainName": "example-domain",
  "tenantName": "example-project"
}
```

Use the field names shown above and supply every value. Each file must be a regular file of at most 1 MiB.
Keep one directory per storage. Storage names and aliases must be single path segments.
Use simple names such as `user1` or `backup.eu` that are valid on every replica. Avoid device names reserved on Windows.
Use a filesystem that preserves filenames exactly. Chorus checks the spelling listed on disk, including letter case.
On a case-insensitive volume a request for `Backup` cannot replace an existing `backup`.
Dotfiles are reserved for temporary files and ignored during discovery.
Keep other files and subdirectories out of the alias directory.

To rotate a pair yourself, write the complete JSON to a private dotfile in the same directory and rename it over the alias.
To revoke access, remove the alias file. Each service reopens the directory on the next poll.
For a projected read-only volume, mount the whole tree so the service sees replacements.
Only the type directory (`S3` or `SWIFT`) may be a symlink, and only in `readOnly` mode with a target inside the configured directory.

#### File permissions

Set `mode: readWrite` on the Worker's `onDisk` provider to allow `chorctl set-user` and the management API to write pairs.
Enable the Worker's management API with `api.enabled: true` and restrict access to it.
Keep the Proxy mount read-only. Run each service as an unprivileged user. The operating system checks the service account's actual access on every operation.

| Operation | Access required | If access is denied |
| --- | --- | --- |
| Discover users | Traverse the path and list the provider, type and storage directories | The storage's credentials become unavailable on refresh. |
| Read a pair | Read the alias file | The alias becomes unavailable. Healthy aliases still work by name, but a complete listing and authentication by access key ID are unavailable. |
| Create a pair | Read and lock the provider directory, create missing directories and write in the storage directory | The API returns `PermissionDenied` for a refused write. |
| Replace a pair | The same access as creation, plus write access to the existing file | Chorus refuses to replace a read-only file even when the directory permits a rename. |

Provision the root directory before startup. To keep even the names of other storages private, use separate provider directories.
By default Worker requests `0700` for new directories and `0600` for files. Leave these defaults in place if Worker and Proxy run as the same user.
When you manage the files yourself, give the service accounts the required access through the operating system.

#### Share files with a Unix group

If Worker and Proxy run as different users, Worker can make the files it writes readable by a dedicated Unix group.
On Linux, give Worker ownership of the root directory, assign it to the readers' group and set mode `2750` so new entries inherit the group.
Add Proxy to that group and keep its mount read-only.

Apply this override to the shared configuration on Worker only.

```yaml
api:
  enabled: true
credentialProviders:
  onDisk:
    mode: readWrite
    unixGroupReadable: true
```

With `unixGroupReadable`, Worker requests `0750` for new directories and `0640` for files, including replacements.
Use a compatible umask such as `0027` and check any default ACLs. Existing directories keep their permissions.
The setting has no effect on how either service reads existing files.

Each rotation creates a new file. For example, a `0640` file replaced with the default `0600` permissions would become unreadable to Proxy.
Check the group and permissions after a rotation. The previous file's owner, group and individual ACLs do not carry over.
Use externally managed files with `readOnly` if you need to preserve a specific access policy for each user.

#### Coordinating writes

Writes require a stable local Unix filesystem with directory locking, atomic rename and directory sync.
Chorus takes an exclusive advisory lock on the configured directory while it checks, replaces and rereads a pair.
If another writer holds the lock, the API returns `Aborted`. Check the current pair before retrying.
Coordinate manual updates with the same lock or stop writers first. Replacement is atomic for one alias at a time.
Chorus does not replicate files between machines. Use `readOnly` on Windows and for independently managed projections.

### Which combinations can I use?

| Configuration | Result |
| --- | --- |
| Inline credentials only | Supported. Leave `dynamicCredentials.enabled` false and omit `credentialProvider`. |
| Inline credentials and legacy dynamic credentials | Supported. Redis supplies other aliases on all storages without a named provider. |
| Some storages use a named provider, others omit it | Supported. The legacy setting applies only to the latter. |
| Redis, Vault and filesystem providers on different storages | Supported. There is no automatic copy or failover between providers. |
| Several storages use the same provider | Supported. Each storage has its own set of aliases. Define separate providers to use different modes. |
| Multiple Redis providers, including legacy Redis | They share one hash. Encryption settings must agree. Avoid overlapping field prefixes such as `S3:source:` and `S3:source:old:`. |
| Multiple Vault providers | On the same server and mount, storage paths must be disjoint. One storage's directory cannot contain another's. |
| Multiple filesystem providers | They can share a directory. Each storage uses its own type and storage name. Use the same files on every replica. |
| A named provider and nonempty inline credentials on the same storage | Rejected. Remove the inline credentials before starting that service. |
| A list of providers for one storage | Unsupported. Select one name. |

### Which credentials take effect?

The mode controls whether Chorus may **change the stored credentials**. A Worker can still use a pair from a `readOnly` provider to upload an object if the account has permission.

| Storage configuration | Lookup by alias | `chorctl set-user`, `SetUserCredentials` or `POST /credentials` |
| --- | --- | --- |
| Inline only | YAML | Disabled |
| Legacy dynamic credentials | YAML first, Redis for other aliases | Writes to Redis for aliases absent from YAML |
| Named Redis, Vault or filesystem, `readOnly` (default) | Selected provider only | `PermissionDenied` (HTTP 403) |
| Named Redis, `readWrite` | Selected Redis records | Writes to Redis using the shared encryption settings |
| Named Vault, `readWrite` | Selected KV v2 path | Writes with version checks and the Worker's token permissions |
| Filesystem, `readWrite` | Selected storage directory | Creates or atomically replaces one alias file |

Worker uses S3 and Swift credentials. Proxy reads S3 credentials and forwards Swift requests to the configured Swift endpoint.
Proxy `auth.useStorage` looks up an **access key ID**. With legacy dynamic credentials, both YAML and Redis IDs can work for the same alias.
If they share an ID, Redis wins for incoming authentication. Legacy discovery skips Redis entries for storage names containing a colon.
Use distinct IDs for different aliases. With named providers the Proxy rejects ambiguous IDs.

Separately configured `auth.custom` credentials may still grant Proxy access if storage lookup fails. Check these entries when revoking access.
Restrict access to `GET /proxy`, which can return configured ingress secrets.

## Moving an existing installation

You can move one storage at a time. There is no need to change existing routes or replications if you keep the storage names and aliases.

1. List the aliases on both sides of each replication. Check which keys the Proxy accepts. An inline alias can hide an older Redis pair, or it may have no Redis entry at all.
2. Prepare each alias in the selected backend before sending traffic through the new configuration.
   - **Redis** — Reuse the encryption settings. The old Worker refuses `set-user` for inline aliases. If a pair is missing or stale, pause affected traffic and replications. Configure one Worker with the named Redis provider in `readWrite` mode and remove the inline entries for that storage. [Populate or replace the pairs](#prepare-the-credentials-for-follower) through that Worker. Keep `readWrite` if you want to retain API updates.
   - **Vault** — [Populate the KV records](#prepare-the-credentials-for-main) and verify that each service can list and read them.
   - **Filesystem** — [Create one file per alias](#store-credentials-in-files) and verify that the service accounts can read them on each replica.
3. Select the provider for that storage in the shared file. Remove its inline entries. When overriding an earlier YAML file, set `credentials: null` on the storage. An empty map (`{}`) merges with earlier entries and leaves them in place.
4. Roll out the shared configuration to Worker and Proxy. Drain older replicas before relying on changed permissions. Verify the identities, a signed Proxy request and a test replication before resuming the rest of the workload.
5. Disable `storage.dynamicCredentials` once all remaining storages should use either inline credentials alone or a named provider. Remove the old password override when it is no longer needed.

Take care with legacy names containing a colon. A Redis field such as `S3:source:old:backup` could mean alias `old:backup` on `source` or alias `backup` on `source:old`.
For two storages of the same type, Chorus rejects these overlapping names if either uses Redis and either selects a named provider.
This includes named Redis with inline credentials on the other storage, and named Vault with legacy Redis on the other storage.
Legacy-only configurations retain the old behavior. Resolve the names and records before switching.

## Rotation and revocation

Replace a pair under the same alias. The accepting Worker verifies a named write before replying.
A concurrent Vault change can cause `Aborted`. Read the current version before trying again.
If a write returns `Unavailable`, check whether it took effect before repeating it.

For `PermissionDenied` (HTTP 403), check the error message. `CredentialsReadOnly` means Chorus did not attempt the write.
With `CredentialsWriteDenied`, Redis may have stored the new pair without advancing the version if it refused the transaction.
Check the active pair as well as the version before retrying.

To remove an alias, delete the record in the backing store. This leaves the routing and replication policies in place.
Inspect replications with `chorctl repl --user ALIAS`. If you run the Proxy, use `chorctl route --user ALIAS` to inspect routing too.

If you created replications with `storage.disableProxy: true`, keep the Worker in that mode until you have removed those replications.
When a storage uses a named provider, Worker and Proxy check the saved replication state in Redis before starting in proxy mode.
They can still detect a conflicting replication if its owner's credentials are missing or the provider is offline.
Use the Worker-only deployment to find the replication by owner and remove it with `chorctl repl delete` before enabling the Proxy.

Each replica needs time to see the change. In-flight requests can still use the old client.
Named providers default to `pollInterval: 3s` and `maxStale: 30s`. Set `maxStale` longer than `pollInterval` and allow time for a complete refresh.
Age is measured from the start of the refresh. A longer limit tolerates a longer outage, but a revoked key may remain usable longer.

- **Redis** uses one poller per process at the shortest configured interval. Each named provider applies its own age limit. Chorus checks `version` and periodically rereads the full hash for named providers. If another writer changes or deletes a `<type>:<storage>:<alias>` field, it must increment `version` in the same transaction.
- **Vault** requires one list per storage and one read per alias on each replica. The default `requestTimeout` is `5s` per request. A whole scan must fit within `maxStale`. After a partial scan, individually verified aliases can still be used for lookup and same-ID secret updates. Proxy authentication with storage keys, complete listings and new access key IDs need a complete scan.
- **Filesystem** rereads the files on each poll. A missing configured directory makes the provider unavailable. An accessible root without a storage directory means that storage has no users. A malformed file makes that alias unavailable immediately on refresh. As with Vault, the remaining verified aliases still work by name, and discovery requires a complete scan.

Once a replica has refreshed, a missing alias returns `NotFound` on lookup or S3 `InvalidAccessKeyId` for the removed key.
A Worker that needs to build a storage client for a missing alias on a named provider keeps the task retryable.
Without a usable view of the credentials, requests can return `Unavailable` or S3 `ServiceUnavailable`.

### Vault operations

Chorus reopens `tokenFile` before each request. Mount its directory so a replacement by rename is visible to the service.
Use a regular file up to 16 KiB or a symlink to one. Verify each replica sees a replacement before revoking the old token.
The CA file and decoded HTTP response, including the KV envelope, are each limited to 1 MiB.
Worker limits an encoded KV write to 960 KiB to leave room for the version and other metadata on the next read.
If you attach large custom metadata, keep the full read response within the 1 MiB limit.

A Vault soft delete keeps the version history. Restore a deleted alias by writing a newer version.
Deleting metadata resets the counter and can block writes from a Worker that remembers a prior revision.
Before resetting metadata or reseeding, stop Chorus and external writers for that path and wait for outstanding writes.
Populate the intended pairs, restart all affected replicas and verify identities before resuming writes. Use a fresh prefix if earlier writes could still arrive.
