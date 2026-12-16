# Credential providers

Chorus can read individual credential values from files, Vault or OpenBao. You can use providers in a static YAML configuration without enabling dynamic credentials.

Suppose you already have the access key for a user in a file and their secret key in Vault. You can use both without moving either value.
Declare each provider once under `credentialProviders` at the root of the service configuration. The names `files` and `accounts` below are examples. Use the same names on every Worker and Proxy that will read these credentials.

```yaml
credentialProviders:
  files:
    type: filesystem
    directory: /run/chorus/credentials
    cacheTTL: 3s
  accounts:
    type: vault
    address: https://vault.example.org:8200
    mount: kv
    tokenFile: /run/chorus/vault-token
    caFile: /run/chorus/ca.pem
    requestTimeout: 5s
    cacheTTL: 3s

storage:
  main: main
  storages:
    main:
      type: S3
      provider: Other
      address: https://s3.example.org
      isSecure: true
      credentials:
        operator:
          accessKeyID: '${files:/team/access}'
          secretAccessKey: '${accounts:/backups/east:signing.current}'
        reports:
          accessKeyID: reports-user
          secretAccessKey: '${files:/reports:auth.secret}'
```

The aliases `operator` and `reports` belong to the storage. Creating a file or a Vault key does not create a Chorus user.
Chorus reads only the keys named by credential fields. Your deployment supplies and rotates the values. Chorus never writes to the providers.

## How to refer to a value

| Credential field in YAML or the API | Value used by Chorus |
| --- | --- |
| `reports-user` | The literal string `reports-user` |
| `${files:/team/access}` | All bytes of `/run/chorus/credentials/team/access` |
| `${files:/reports:auth.secret}` | The string in the `secret` field of the `auth` object in the JSON file `reports` |
| `${accounts:/backups/east:username}` | The `username` field in the current KV v2 version |
| `${accounts:/backups/east:signing.current}` | The nested `current` field of `signing` in that same secret |
| `\${accounts:/backups/east:username}` | The literal string `${accounts:/backups/east:username}` |
| `prefix-${files:/team/access}` or `${HOME}` | The entire original string |

Chorus evaluates a reference only when it occupies the entire field. Use `${name:key}` for a raw file and `${name:key:selector}` for a field in a JSON file or a Vault or OpenBao secret. An unknown provider is an error. Chorus uses the returned value exactly once, even if it looks like another reference.
A key is relative to the configured directory or mount. A single leading slash is optional. Empty path segments, `.` and `..` are invalid.
Selectors follow object fields by name. Each dot starts a nested field. The selected value must be a nonempty string.

### Escaping special characters

Use a backslash to quote a whole reference or a special character in a name.

| What you want | What to write |
| --- | --- |
| The literal password `${files:token}` | `\${files:token}` |
| A file named `creds:pw` under `team` | `${files:/team/creds\:pw}` |
| A field named `tls.key` in `keys` | `${files:/keys:tls\.key}` |
| The field `key` inside the object `tls` | `${files:/keys:tls.key}` |
| A field named `key.pem` in the Vault secret `backups/east:1` | `${accounts:/backups/east\:1:key\.pem}` |

Inside a key or selector, write `\\` for one backslash and `\{` or `\}` for a brace. Dots in file names such as `key.pem` need no escaping. Percent signs are ordinary characters. An unknown escape inside a reference is an error.

In YAML, single quotes preserve the backslash. For example, write `secretAccessKey: '${files:/keys:tls\.key}'`. In double-quoted YAML or JSON, write `"${files:/keys:tls\\.key}"` to pass the same value to Chorus.

For literal credentials, Chorus removes one leading backslash only when it quotes a complete reference. For example, `\\${files:token}` gives the password `\${files:token}`. Other text, including `$${files:token}`, stays unchanged.

Before upgrading, check YAML and dynamic records for literal credentials that match this syntax. Older replicas use the entire string literally. Coordinate any required escaping with the upgrade, and configure all replicas before adding references to shared Redis records.

## Preparing the providers

**Filesystem.** Mount the directory on each service that uses it. Grant search permission on the directories and read permission on the regular files. On systems without support for search-only directory handles, Chorus also needs directory read permission. A read-only mount works. The file name and extension are up to you. Without a selector Chorus preserves all bytes, including any final newline. With a selector the file must contain JSON. In the example above, `reports` could contain the following document.

```json
{
  "auth": {
    "secret": "example-signing-key"
  }
}
```

**Vault and OpenBao.** Use `type: vault` for either server. Supply the HTTPS origin, KV v2 mount and a readable token file. Supply `caFile` for a private CA. Chorus loads the CA at startup and reads the token again for each uncached request. The default request timeout is 5 seconds.
Grant `read` on the exact [KV v2 data path](https://developer.hashicorp.com/vault/api-docs/secret/kv/kv-v2#read-secret-version), such as `kv/data/backups/east`. Leave `data/` out of the reference. [OpenBao uses the same KV v2 layout](https://openbao.org/api-docs/secret/kv/kv-v2/). Each reference needs a selector. No metadata listing or write permission is needed.

## Combining dynamic credentials and providers

To add or change a user's references without redeploying, set `storage.dynamicCredentials.enabled: true` on Worker and Proxy. With encryption enabled, supply the same `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD` to each replica. See [dynamic credentials](dynamic-creds.md) for how Chorus stores these records in Redis.

If Redis restricts commands, grant Worker writers `WATCH` and `UNWATCH` in addition to the existing hash and transaction commands before upgrading. Loading credentials at startup is read-only. The first encrypted write creates the salt.

Replicas check Redis every `pollInterval` by default. On standalone Redis, you can also enable `storage.dynamicCredentials.notifications` for faster updates. Enable keyspace notifications (`Kghxe`) on Redis and allow `SUBSCRIBE` on `__keyspace@<metaDB>__:chorus:dynamic_creds`. Replicas reread the hash on reconnect and check for missed updates after a quiet interval. Ordinary polling needs no subscription.

After restoring the Redis credential hash from a backup, restart Worker and Proxy replicas to load the restored records. A poll can miss the restore if the version number and, when encrypted, the salt match the previous values.

Use `chorctl set-user` or `POST /credentials` on the Worker. In a shell, single quotes protect the dollar signs from expansion.

```sh
chorctl set-user --storage main --user migration --type s3 \
  --access-key '${accounts:/backups/west:username}' \
  --secret-key '${files:/team/west-key}'
```

The Worker validates the reference syntax and provider names when accepting the update. Each replica resolves the stored references when it needs the credentials.
A successful update does not establish that the referenced values are present or readable.
Restrict access to this API. A caller who can set a reference can ask Chorus to use any document its service account can read.
Choose storage names without a colon for dynamic credentials. Redis uses the first two colons in `type:storage:alias` as separators. An alias can include further colons.

| Configuration | Effective behavior |
| --- | --- |
| No providers | Ordinary literal credentials work as before. Complete references need a known provider or an escape. |
| One or more providers | Each field selects its own provider. Other fields can remain literal. There is no provider search order. |
| YAML and Redis both contain the same storage and alias | YAML takes precedence. The API rejects attempts to overwrite that alias. |
| Redis contains a new alias | Replicas pick up the alias through dynamic credential distribution. Each uses its own provider settings. |
| A referenced value is absent or unreadable | The operation fails. Chorus never substitutes the reference text or an expired value. Restore access or correct the reference. |

The same field syntax works for S3 `accessKeyID` and `secretAccessKey`, custom Proxy S3 credentials, and Worker Swift `username`, `password`, `domainName` and `tenantName`.
The storage listing includes aliases without fetching provider values. A referenced access ID is omitted. The Proxy credentials reply omits the signing key for a pair that uses a provider.

## Rotation and caching

Each Worker or Proxy instance caches up to 256 documents per provider. The two services keep separate caches even in standalone mode. The default `cacheTTL` is 3 seconds. Set it to `0s` to read again on the next operation. There is no background polling of files, Vault or OpenBao.
If Vault or OpenBao reports a scheduled deletion for the version being read, Chorus shortens the document and access ID cache lifetime to that deadline. Unscheduled changes are visible on the next uncached read.
Concurrent requests for the same document share an in-flight read even at `0s`. With that setting, a request that starts after the read finishes gets a fresh copy, even if Proxy is still looking up other IDs. For example, 50 tasks on the same Worker needing different fields from one document can share one read.
A regular file or a Vault response can be at most 1 MiB.

Proxy looks up literal access IDs first. For referenced IDs, it may need to read all configured ID documents for the selected storage to find the alias for an incoming signature. A scan reads up to eight documents at once. Proxy reuses that index only until the earliest document expiry. Prefer a literal ID with a referenced secret key when you have many users and want to avoid this initial scan. Keep access IDs unique. Duplicate matches within the same group are rejected.

To rotate related fields together, put them in the same document and publish a new version or atomically replace the file. Values in separate documents can change independently.
If S3 rejects the access ID or signature while Worker creates a client, migration tasks can retry within the existing queue retry limit. Configure the new key on the storage before switching the credential source where possible.
A request or task that already holds a client can finish with the earlier credentials. Later operations check the current credentials before reusing a client. After cache expiry, unavailable values result in a retryable error. Proxy returns HTTP 503 when credentials cannot be resolved.
Allow for the provider cache lifetime when replacing a value. If you change a reference through the management API, also allow for the Redis refresh interval.
