# S3 credential aliases

Suppose you are migrating the `reports` bucket from `main` to `follower`. You have configured replication for the Chorus user `team`. Two applications write to the bucket through Proxy. One runs on a laptop and the other runs in CI. Each has its own S3 credentials and permissions.

Worker can copy the whole bucket with one set of credentials on each storage. Proxy also needs to know which application sent a request and which replication the change belongs to.

With **credential aliases** you can group `laptop` and `ci` under `team`. Both applications use the same routing and replication policies. Each storage still checks the permissions of the application that sent the request.

## Configuring Worker and Proxy

Use the same storage names and Redis instance for Worker and Proxy. Create the accounts on the S3 storages and replace the example addresses and keys with your own. Adding an alias in Chorus does not create an S3 account or grant access to a bucket.

### Worker

Configure `team` on both storages. Give this user the permissions needed to read the source bucket and replicate it to the destination. Enable the [Worker management API](../service/worker/README.md#configuration) for `chorctl` and restrict access to trusted operators.

```yaml
api:
  enabled: true
storage:
  main: main
  storages:
    main:
      type: S3
      provider: Other
      address: https://source.example.org
      isSecure: true
      credentials:
        team:
          accessKeyID: source-owner
          secretAccessKey: example-source-owner-key
    follower:
      type: S3
      provider: Other
      address: https://target.example.org
      isSecure: true
      credentials:
        team:
          accessKeyID: target-owner
          secretAccessKey: example-target-owner-key
```

### Proxy

Add the applications' keys to `credentials` on each storage. Next to `credentials`, add `credentialAliases`. The key is the user you specify when creating the replication. The list contains the names of the credentials that share this user's policies.

```yaml
auth:
  useStorage: main
storage:
  main: main
  storages:
    main:
      type: S3
      provider: Other
      address: https://source.example.org
      isSecure: true
      credentials:
        laptop:
          accessKeyID: source-laptop
          secretAccessKey: example-source-laptop-key
        ci: &build
          accessKeyID: build-service
          secretAccessKey: example-build-key
      credentialAliases: &owners
        team: [laptop, ci]
    follower:
      type: S3
      provider: Other
      address: https://target.example.org
      isSecure: true
      credentials:
        laptop:
          accessKeyID: target-laptop
          secretAccessKey: example-target-laptop-key
        ci: *build
      credentialAliases: *owners
```

Here `laptop` has different keys on the two storages. Proxy finds the matching credentials by the name `laptop`. The CI application uses the same keys on both storages. The YAML anchors `&build` and `&owners` let us reuse the CI credentials and the group on `follower`.

Proxy needs the `team` name to find the policy. It only needs a `team` key pair if you also want to accept requests signed by `team`.

You can use [credential providers](credential-providers.md) for either field of a key pair. For example, with a filesystem provider named `files`, you can set `secretAccessKey: '${files:/reports/laptop}'`.

If you deploy Chorus with Helm, Worker and Proxy share a credentials Secret by default. The [S3 example](../deploy/chorus/examples/values-s3.yaml) gives them separate keys using `credentials.storages` for Worker and `proxyCredentials.storages` for Proxy. The groups go under `storage.storages.<name>.credentialAliases`.

## Replicating the bucket

Create one replication for `team`. If the bucket is already replicating for this user, you can keep the existing policy.

```sh
chorctl repl add --from main --to follower --user team --from-bucket reports
```

When the laptop uploads a report, Proxy looks up `source-laptop` on `main` and verifies the signature with the corresponding secret key. The [`auth.useStorage` setting](../service/proxy/README.md#s3-authentication) selects the credentials for this check.

Proxy then looks up the routing policy for `team`. During migration, Proxy sends the request to `main` as `laptop` and Worker copies the change to `follower` as `team`.

After you switch the bucket to `follower`, the applications can keep using their original keys and the same Proxy endpoint. Leave `auth.useStorage` set to `main` and keep the original credentials in Proxy for as long as clients use them.

| Application | Access key ID used by the client | Access key ID on `main` | Access key ID on `follower` |
| --- | --- | --- | --- |
| `laptop` | `source-laptop` | `source-laptop` | `target-laptop` |
| `ci` | `build-service` | `build-service` | `build-service` |

Before switching, make sure each application has the permissions it needs on `follower`. When Proxy routes a request there, it looks for `laptop` under `team`. If the name is absent or belongs to a different user, Proxy returns HTTP 403. It never substitutes the `team` credentials. If a required credential provider value is unavailable, Proxy returns HTTP 503.

## Adding an application at runtime

With [dynamic credentials](dynamic-creds.md) enabled, you can add another application without restarting Chorus. Upgrade all Worker and Proxy replicas and `chorctl` before registering the first alias. Older replicas cannot read the Redis records for aliases.

Set `storage.dynamicCredentials.enabled: true` on both services. With encryption enabled, supply the same `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD` to all replicas.

Suppose a scanner also needs to write to `reports`. Set `MAIN_SCANNER_SECRET` and `FOLLOWER_SCANNER_SECRET` to its respective secret keys and register the two pairs.

```sh
chorctl set-user --storage main --type s3 --user team --alias scanner \
  --access-key source-scanner --secret-key "$MAIN_SCANNER_SECRET"
chorctl set-user --storage follower --type s3 --user team --alias scanner \
  --access-key target-scanner --secret-key "$FOLLOWER_SCANNER_SECRET"
```

Each command associates `scanner` with `team`, so you can leave the YAML lists unchanged. To rotate a key, update the account on the affected storage and repeat its command with the new key. Allow time for replicas to refresh their credentials and for any provider cache to expire.

When Proxy starts, it checks each storage key pair supplied directly in YAML or Redis against that storage. Even after switching the bucket, a mismatch on `main` can prevent Proxy from starting. Proxy resolves [provider references](credential-providers.md) when it needs them.

Keep `--alias scanner` when rotating these keys. Without `--alias`, the command targets the ordinary credentials for `team`. In this example Worker rejects that update because `team` is already configured in YAML.

Worker and Proxy both read ordinary dynamic credentials from Redis, even when they mount separate Kubernetes Secrets. Use `--alias` for a key that only Proxy should use.

## Choosing credential names

- Use the same credential name and policy user on every storage the application can reach. Choose a policy user without colons. Credential names can contain colons.
- The dashboard shows `laptop` in the `team` group as `team:laptop`. Avoid naming a separate credential `team:laptop`, since both would have the same label.
- List each credential at most once per storage. Each group needs at least one member. Groups cannot be nested. When combining YAML files, supply the full list for each group you update.
- A credential outside a group keeps its own policies. You can omit `credentialAliases` when every credential has its own policy.
- With static credentials alone, Proxy rejects the configuration at startup if a group lists a name missing from that storage's `credentials`. With dynamic credentials enabled, you can register the missing credential later.
- Grouping an existing ordinary Redis user changes its policy at Proxy. Worker still treats it as a separate user.
- For the same storage, user and credential name, Proxy uses the static pair first, then an alias registered with `--alias`, then the ordinary dynamic pair. Keep the user assignment consistent across YAML and Redis. If they disagree, Proxy can reject requests for that credential.

## How aliases affect S3 Signature Version 4 (SigV4)

The host is part of a SigV4 signature. Even when the keys are identical, a request signed for Proxy needs a new signature for the destination. After the switch, the laptop still signs requests with the key for `source-laptop`. Proxy signs the forwarded requests with the key for `target-laptop`.

For [streaming uploads](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming.html), each chunk's signature depends on the previous signature, starting with the request signature. Proxy verifies and re-signs each chunk of `PutObject` and `UploadPart`, including the final chunk and any signed checksum trailers. Each chunk can carry up to 16 MiB. The declared trailing headers can occupy up to 16 KiB. Use ordinary request bodies for XML operations such as `CompleteMultipartUpload`.
