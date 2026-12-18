# S3 credential aliases

Suppose you are migrating the `reports` bucket from `main` to `follower`. Two users, `admin` and `backup-service`, write to the bucket through Proxy. Each has its own S3 credentials and permissions.

With **credential aliases** you can group `admin` and `backup-service` under `replication`. Proxy looks up the routing and replication policies for `replication`. Each storage still checks the permissions of the user that sent the request.

## Configuring Worker and Proxy

Use the same storage names and Redis instance for Worker and Proxy. Create the accounts on the S3 storages and replace the example addresses and keys with your own. Adding an alias in Chorus does not create an S3 account or grant access to a bucket.

### Worker

Before enabling the alias, check which user owns the replication for the bucket. Worker looks up credentials for that user on both storages. If Worker has credentials only for `admin` and `backup-service`, it cannot create a policy for `replication`. Adding the alias to Proxy does not move an existing policy to the group.

### Proxy

Keep the existing usernames and keys under `credentials`. Next to `credentials`, add `credentialAliases` on each storage. The key is the alias and the list contains the usernames that share it.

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
        admin:
          accessKeyID: "AKIAIOSFODNN7EXAMPLE"
          secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
        backup-service:
          accessKeyID: "AKIAI44QH8DHBEXAMPLE"
          secretAccessKey: "je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY"
      credentialAliases: &owners
        replication: [admin, backup-service]
    follower:
      type: S3
      provider: Other
      address: https://target.example.org
      isSecure: true
      credentials:
        admin:
          accessKeyID: "BKIAIOSFODNN7EXAMPLE"
          secretAccessKey: "xJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
        backup-service:
          accessKeyID: "BKIAI44QH8DHBEXAMPLE"
          secretAccessKey: "ke7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY"
      credentialAliases: *owners
```

Here `backup-service` has different keys on the two storages. Proxy finds the matching credentials by the name `backup-service`. The YAML anchor `&owners` lets us reuse the same group on `follower`.

You can use [credential providers](credential-providers.md) for either field of a key pair. For example, with a filesystem provider named `files`, you can set `secretAccessKey: '${files:/reports/backup-service}'`.

If you deploy Chorus with Helm, Worker and Proxy share a credentials Secret by default. The [S3 example](../deploy/chorus/examples/values-s3.yaml) shows where to add `credentialAliases` under `storage.storages.<name>`. The chart passes the groups only to Proxy. You can also [supply separate credentials for Proxy](../deploy/chorus/README.md#credentials).

## Replicating the bucket

When the backup service uploads a report, Proxy looks up `AKIAI44QH8DHBEXAMPLE` on `main` and verifies the signature with the corresponding secret key. The [`auth.useStorage` setting](../service/proxy/README.md#s3-authentication) selects the credentials for this check.

Proxy then looks up the routing policy for `replication`. During migration, Proxy sends the request to `main` as `backup-service` and Worker copies the change to `follower` using its own credentials.

After you switch the bucket to `follower`, both callers can keep using their original keys and the same Proxy endpoint. Leave `auth.useStorage` set to `main` and keep the original credentials in Proxy for as long as clients use them.

| Credential | Access key ID used by the client | Access key ID on `main` | Access key ID on `follower` |
| --- | --- | --- | --- |
| `admin` | `AKIAIOSFODNN7EXAMPLE` | `AKIAIOSFODNN7EXAMPLE` | `BKIAIOSFODNN7EXAMPLE` |
| `backup-service` | `AKIAI44QH8DHBEXAMPLE` | `AKIAI44QH8DHBEXAMPLE` | `BKIAI44QH8DHBEXAMPLE` |

Before switching, make sure each user has the permissions it needs on `follower`. When Proxy routes a request there, it looks for the same username under the same alias. If the name is absent or belongs to a different group, Proxy returns HTTP 403. If a required credential provider value is unavailable, Proxy returns HTTP 503.

## Adding an application at runtime

With [dynamic credentials](dynamic-creds.md) enabled, you can add another application without restarting Chorus. Upgrade all Worker and Proxy replicas and `chorctl` before registering the first alias. Older replicas cannot read the Redis records for aliases.

Set `storage.dynamicCredentials.enabled: true` on both services. With encryption enabled, supply the same `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD` to all replicas.

The [dynamic credentials example](../deploy/chorus/examples/values-dynamic-credentials.yaml) shows a separate setup. In `chorctl set-user`, `--user` selects the policy and `--alias` names an individual signing credential. The example registers a key for the policy of `new-user`. It does not create the YAML group shown above.

To rotate a key, update the account on the affected storage and repeat its command with the new key. Keep `--alias` when rotating a Proxy key. Without it, the command targets the ordinary credentials for `--user`. A key pair in YAML takes precedence over one registered with `chorctl`. Allow time for replicas to refresh their credentials and for any provider cache to expire.

When Proxy starts, it checks each storage key pair supplied directly in YAML or Redis against that storage. Even after switching the bucket, a mismatch on `main` can prevent Proxy from starting. Proxy resolves [provider references](credential-providers.md) when it needs them.

Worker and Proxy both read ordinary dynamic credentials from Redis, even when they mount separate Kubernetes Secrets. Use `--alias` for a key that only Proxy should use.

## Choosing credential names

- Use the same username and alias on every storage the application can reach. Choose an alias without colons. Usernames can contain colons.
- In the static example, the dashboard shows `admin` as `replication:admin`. Avoid naming a separate credential `replication:admin`, since both would have the same label.
- List each credential at most once per storage. Each group needs at least one member. Groups cannot be nested. When combining YAML files, supply the full list for each group you update.
- A credential outside a group keeps its own policies. You can omit `credentialAliases` when every credential has its own policy.
- With static credentials alone, Proxy rejects the configuration at startup if a group lists a name missing from that storage's `credentials`. With dynamic credentials enabled, you can register the missing credential later.
- Grouping an existing ordinary Redis user changes its policy at Proxy. Worker still treats it as a separate user.
- For the same storage, user and credential name, Proxy uses the static pair first, then an alias registered with `--alias`, then the ordinary dynamic pair. Keep the user assignment consistent across YAML and Redis. If they disagree, Proxy can reject requests for that credential.

## How aliases affect S3 Signature Version 4 (SigV4)

The host is part of a SigV4 signature. Even when the keys are identical, a request signed for Proxy needs a new signature for the destination. After the switch, the backup service still signs requests with its key for `main`. Proxy signs the forwarded requests with the `backup-service` key for `follower`.

For [streaming uploads](https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sigv4-streaming.html), each chunk's signature depends on the previous signature, starting with the request signature. Proxy verifies and re-signs each chunk of `PutObject` and `UploadPart`, including the final chunk and any signed checksum trailers. Each chunk can carry up to 16 MiB. The declared trailing headers can occupy up to 16 KiB. Use ordinary request bodies for XML operations such as `CompleteMultipartUpload`.
