# Encrypting objects during replication

Suppose you replicate the `photos` bucket from `main` to `follower`. You want to keep an encrypted copy on `follower` and be able to read it back if you lose `main`.

How you read the objects back depends on how you created the replication.

- For a migration, add a [replication in the other direction](#reading-the-objects-back). You can choose a new bucket for recovery.
- For a [backup](#backing-up-and-restoring-a-bucket), run `chorctl repl restore` on the same replication. Chorus decrypts the objects and restores the saved bucket settings on `main`.

Choose the encryption option when adding the replication. The last column applies only to a reverse migration.

| What you have | From `main` to `follower` | From `follower` to `main` |
| --- | --- | --- |
| A random 32-byte key | `--encrypt-with-key` | `--decrypt-with-key` |
| A password or passphrase | `--encrypt-with-seed` | `--decrypt-with-seed` |
| A Vault Transit key | `--encrypt-with-key` with `--transit` | `--decrypt-with-key` with `--transit` |

Use a [credential reference](./credential-providers.md) to read a key or passphrase from a file or Vault KV. You can also pass the value directly. Omit the encryption and decryption options to copy objects as usual.

Chorus encrypts the contents, content headers and user metadata. By default, [object names](#object-names-in-chorus-v1) remain visible. **A live replication from `main` to `follower` also copies deletions.** Use separate retention if you need to keep earlier copies.

This page is about client-side encryption: Chorus encrypts the objects, and `follower` never gets the key. With [server-side encryption (SSE)](./migration-scope.md#server-side-encryption-sse) `follower` encrypts the objects itself and returns them decrypted to every client that can read them. The two are independent, and you can add `--sse` to any `repl add` command here.

## Replicating a bucket

The following example uses two S3 storages, a new destination bucket and `storage.disableProxy: true`. Worker has credentials for `admin` on both storages. Enable the management API with `api.enabled: true` on the Worker that `chorctl` connects to.

Generate a random 32-byte key once. Keep a separate copy of the key where you can get to it if you lose Worker or either storage.

```sh
(umask 077 && set -C && openssl rand 32 > encrypted-backup.key)
```

Make the file available at `/run/chorus/credentials/encrypted-backup.key` on each Worker. If you already have a filesystem provider, use its name and directory. Otherwise, add the following to the root of the Worker configuration.

```yaml
credentialProviders:
  files:
    type: filesystem
    directory: /run/chorus/credentials
```

Upgrade `chorctl`, all Workers and management endpoints together before using encryption or passphrases. Older versions can ignore these options.

Start with a small bucket. Check that the two locations refer to different physical buckets, including when you use different names for the same endpoint. Replacing a plaintext object in a versioned bucket can leave earlier plaintext versions readable.

```sh
chorctl repl add --from main --to follower --user admin \
  --from-bucket photos --to-bucket photos-archive \
  --versioning=false --tagging=false --acl=false \
  --lifecycle=false --policy=false \
  --encrypt-with-key '${files:/encrypted-backup.key}'

chorctl repl status --from main --to follower --user admin \
  --from-bucket photos --to-bucket photos-archive
```

Check that `OPTIONS` shows `encryption=encrypt`, `cipher=aes-256-gcm-hkdf`, `key-kind=raw` and `names=visible`. With a passphrase you should see `key-kind=seed`. Status omits the secret and its reference. Wait for the initial replication to finish and check `FAILED` and the Worker log.

With Proxy disabled and no other event source, this example runs once. To pick up later changes, [repeat the scan](#repeating-a-scan) or configure an event source when adding the replication.

If `photos` contains `trips/lake.jpg`, you can download its encrypted copy from `photos-archive` under the same name after the scan. Keep the encrypted bucket name and the stored object names unchanged. Worker checks both when decrypting an object.

## Backing up and restoring a bucket

Suppose you also need the bucket policy and lifecycle rules back on `main`. Create a [backup](./backup-restore.md) in place of the migration above. Use the same key file and a dedicated backup bucket. The example hides object names and saves the policy and lifecycle rules without applying them to `photos-backup`.

```sh
chorctl repl add -u admin -f main -t follower -b photos \
  --to-bucket photos-backup --backup --versioning=false \
  --lifecycle --policy --encrypt-with-key '${files:/encrypted-backup.key}' \
  --obfuscate-names

chorctl repl status -u admin -f main -t follower -b photos \
  --to-bucket photos-backup
```

Check for `MODE` `backup` and `encryption=encrypt`. Wait for `INIT_DONE_AT` and check `FAILED`. A listing of `photos-backup` shows the encrypted objects and `.chorus/bucket-settings`. The settings object is also encrypted. It contains the saved settings and the wrapped naming key, even if `photos` is empty.

Chorus saves the original owner and grants with each object when `--acl` is enabled. It also saves tags inside the object if `--tagging` is enabled and the backup storage cannot keep them. Active tags, CORS and object ACLs are visible on the backup storage. A public object can still be public there. Anyone who can read it gets the encrypted bytes.

### Restoring the backup

Stop writes to `photos` and wait for pending copies to finish. **A restore can overwrite newer data in `photos`.** Using `--force` does not cancel requests that storage has already received. Keep the same user, storages and bucket arguments. Chorus reads the key from the existing replication.

```sh
chorctl repl restore -u admin -f main -t follower -b photos \
  --to-bucket photos-backup

chorctl repl status -u admin -f main -t follower -b photos \
  --to-bucket photos-backup
```

Check for `MODE` `restore`, `encryption=decrypt` and `names=auto`. Chorus checks the saved settings before entering restore mode. It reads the format, cipher and original name from each object. An object missing from the backup stays on the source.

Wait for the restore to finish. Check `FAILED`, search the Worker log for `not restored` and compare the restored names, contents, metadata and permissions with your inventory. A damaged object fails its own copy. Other objects may already have been restored. Correct the problem and use `chorctl repl restart` with the same arguments to repeat the restore.

With `--acl` and a Ceph RGW system user, Chorus can restore the original object owner. If the owner differs, Chorus writes the object again even if its contents match. Changing the grants alone cannot change the owner.

If the log says `object owner is not restored` because the user is missing, recreate the user with the original ID. Check that `MODE` is still `restore`, then run `chorctl repl restart` with the same bucket arguments. You can leave the object in place. Check its owner and grants before resuming the backup, even if `FAILED` is zero. A restart cannot change the owner of an existing bucket.

While the replication is in restore mode, scheduled runs stop and changes to `photos` are ignored. Once you have checked the result, resume the backup.

```sh
chorctl repl end-restore -u admin -f main -t follower -b photos \
  --to-bucket photos-backup
```

This starts a new scan with the original encryption and name options. Wait for it to finish and check the status before resuming writes. To back up all buckets for the user, omit both bucket arguments throughout.

### Recovering after losing Redis

Keep the original key or passphrase, provider settings, backup bucket names, `worker.backupPrefix` and replication options separately.

Configure the new Worker with the same storage names and `worker.backupPrefix`. Update addresses and credentials if they changed. Recreate any users that own the data or have access to it.

Stop writes and make sure the source buckets are empty or absent before adding the backup again. Adding a backup starts a forward scan immediately. A nonempty source bucket can replace objects and settings in the backup.

Repeat the [encrypted backup command](#backing-up-and-restoring-a-bucket) with `--versioning=false`, the original key or passphrase and the same name option. Immediately run the same `repl restore` command with `--force`. Chorus can recover the naming key from the saved bucket settings. An incorrect key or name option fails the check before registration.

## Checking the backup format

Worker saves the `chorus-v1` format with each new encrypted replication. Restarts and scheduled scans keep using it, even if a later release changes the default.

To check the format of an encrypted object, read its first five bytes. You can do this even if you have lost the original Worker and Redis. If you use the [AWS CLI](https://docs.aws.amazon.com/cli/latest/reference/s3api/get-object.html) configured for `follower`, request just those bytes.

```sh
(
  set -e
  header=$(mktemp)
  trap 'rm -f "$header"' EXIT
  aws s3api get-object --bucket photos-archive --key trips/lake.jpg \
    --range bytes=0-4 "$header" >/dev/null
  od -An -tx1 -N5 "$header"
)
```

For `chorus-v1` you get `43 48 52 42 01`. The first four bytes spell `CHRB` and the fifth is the format version. If you have already downloaded the encrypted file, run `od -An -tx1 -N5` on that file. This identifies the format. Only a successful decryption verifies the header and the contents.

## Object names in chorus-v1

To hide `trips/lake.jpg` and the rest of the names in `photos`, add `--obfuscate-names` when you create the replication. For example, use the following command in place of the first `repl add` above.

```sh
chorctl repl add --from main --to follower --user admin \
  --from-bucket photos --to-bucket photos-archive \
  --versioning=false --tagging=false --acl=false \
  --lifecycle=false --policy=false \
  --encrypt-with-key '${files:/encrypted-backup.key}' --obfuscate-names
```

Run the same `repl status` command and check for `names=obfuscated`. A listing of `photos-archive` now shows a 91-byte identifier for each file. For example, the name might look like this.

```text
ch1.h8yyAMu8pNOHlgf7aqUxJS4Z1NwMlCoMtZtu5C4AJd4/hpl41Capd2qT72AN5QbGwaeHbCbXfct9XaWO71ftKsI
```

### Why the original name is inside the object

[S3 limits object keys to 1,024 bytes in UTF-8](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html), including all prefixes and slashes. A single character can take several bytes. Encrypting a name adds bytes, and encoding the result as text can make it longer still. Even before encryption, [Base64url](https://www.rfc-editor.org/rfc/rfc4648.html#section-5) without padding takes 1,366 bytes to represent 1,024 bytes of input.

Worker saves the exact original name inside the encrypted object body, before the file contents. The fixed-length identifier fits even when the original key uses all 1,024 bytes. Both the source and recovery storage must accept the original name. Some providers also limit the length of each part between slashes.

| Operation | Default | With `--obfuscate-names` |
| --- | --- | --- |
| List `photos-archive` | You see `trips/lake.jpg`. | You see an identifier without the original prefix or filename. |
| Upload a new `trips/lake.jpg` to `photos` | Worker updates `trips/lake.jpg` in `photos-archive`. | Worker updates the object under the same identifier. |
| Recover into `photos-recovered` | Worker writes `trips/lake.jpg`. | Worker reads the original name from the object and writes `trips/lake.jpg`. |

Use the [same recovery command](#reading-the-objects-back) in both cases. Worker verifies the original name as it starts decrypting each object. You can recover with a fresh Redis instance.

### Keeping the same names across scans

Worker uses a separate random naming key to calculate an identifier from the encrypted bucket and the full source key. Two writes to the same path use the same identifier and different data keys. The identifier cannot be decoded into a filename.

For `--obfuscate-names`, Chorus keeps one wrapped naming key in the replication settings in Redis. Every Worker uses that key, even if a live delete empties the bucket. Each encrypted object also contains a wrapped copy. There is no Redis table mapping identifiers to original names. Replication tasks and version counters use the source names. As with encrypted copies that keep names visible, Worker tracks a version counter for every object it copies, even when you disable tags and ACLs.

Use a separate empty bucket when changing how you store names. When you recreate a migration with hidden names, Worker recovers the naming key from an existing object or generates a new one if the bucket is empty. A backup keeps the wrapped naming key in its encrypted bucket settings as well. Keep the same credential.

A user-level replication shares one naming key across buckets, with different identifiers in each bucket. If the buckets were created by separate replications with different naming keys, continue those replications separately.

### What changes when names are hidden

A listing gives you the stored identifiers. To learn the original names, Worker must read the start of each object. Use the stored identifier for `--key` when [checking the format](#checking-the-backup-format).

Keep the bucket dedicated to this replication. All hidden names in one bucket share the same `ch1.…/` prefix. Worker checks that prefix to avoid restoring two different objects to the same path. The configured backup prefix is reserved for Chorus in backup and restore mode. Another prefix or even a file such as `checksums.txt` at the root can prevent recovery of the whole group. Keep inventories and other files in a separate bucket.

A listing or [lifecycle rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/intro-lifecycle-rules.html) filtered by `trips/` will miss those objects. For a migration set `--lifecycle=false` and `--policy=false` in both directions. A backup can save these rules for restore. Review any existing rules on the encrypted bucket separately.

The bucket name, stored size, upload time and repeated writes to the same identifier remain visible. Tags and ACLs can also reveal information if copied. The original names can still appear in replication tasks and logs.

When encrypting, Worker knows the source name and can calculate which encrypted object to delete. During recovery a deletion event contains only the stored name. Once the encrypted body is gone, Worker cannot recover the original name from the identifier.

## Reading the objects back

For a migration, use the same key or passphrase. Leave out `--cipher` and `--obfuscate-names`. Worker reads the format, cipher and original name from each object.

**Deleting an object from `photos-archive` leaves the restored copy in `photos-recovered` intact.** Deleting the encrypted bucket also leaves the recovery bucket in place. These rules apply to both visible and hidden names. If you delete an object before Worker reads it, you need another copy to recover it.

Stop writes, wait for pending work to finish and pause the forward replication.

```sh
chorctl repl pause --from main --to follower --user admin \
  --from-bucket photos --to-bucket photos-archive
```

A paused replication still reserves its destination for that user. In this example a second user, `recovery`, can read `photos-archive` on `follower` and write `photos-recovered` on `main`. Give Worker credentials for `recovery` on both storages. If you use Proxy, route `recovery` to `follower` for `photos-archive` first.

```sh
chorctl repl add --from follower --to main --user recovery \
  --from-bucket photos-archive --to-bucket photos-recovered \
  --versioning=false --tagging=false --acl=false \
  --lifecycle=false --policy=false \
  --decrypt-with-key '${files:/encrypted-backup.key}'

chorctl repl status --from follower --to main --user recovery \
  --from-bucket photos-archive --to-bucket photos-recovered
```

Check that `OPTIONS` shows `encryption=decrypt` and `names=auto`. Once the copy finishes, check the failures and pause this replication too.

```sh
chorctl repl pause --from follower --to main --user recovery \
  --from-bucket photos-archive --to-bucket photos-recovered
```

Compare the complete list of names, sizes, checksums and metadata with an inventory kept outside the encrypted bucket. A diff between the original and the encrypted copy compares stored objects. To verify the original contents, compare the recovered files.

Use a new bucket for recovery until you have checked the result. Writing back to `photos` can replace newer objects and leave unrelated objects in place. To recover with a fresh Worker and Redis instance, keep the encrypted bucket and stored object names unchanged and retain access to the original key or passphrase.

### Recovering after an upgrade

Suppose you wrote `trips/lake.jpg` today and need it five years later. In the meantime a fix has required a new object format. The photo still starts with `CHRB` and version `01`. The format version identifies how Worker reads the original name, metadata and contents. An incompatible change to these rules requires a new format version. Chorus keeps a reader for each released format. Use the same reverse replication shown above for a migration or `repl restore` for a backup. A Worker that supports both versions can recover old and new photos in one pass if they use the same key or passphrase and the same naming layout.

1. Before writing a new format, upgrade every Worker that might need to read it, including any you keep for disaster recovery. Recover a sample from the existing encrypted bucket and check it against your inventory.
2. Start a new replication to use the new format. Use a separate bucket if the naming layout changes. [Check the format](#checking-the-backup-format) of a sample object in the new bucket and verify its contents. A Worker that encounters an unknown version fails that object before replacing its destination. Other objects in the same layout can still finish.
3. If you need to replace older copies, encrypt the originals or a verified recovery into a separate bucket. Recover from that bucket and compare the results before retiring the old copies or their keys. Reading an object leaves the encrypted copy unchanged.

Keep access to every wrapping key you used, including earlier Transit key versions. The format version alone cannot recover a lost key or repair damaged data.

## Choosing a key

Each encrypted object has a new random 32-byte data key. Worker encrypts the object locally and saves the wrapped data key with it. You can supply the wrapping key, derive it from a passphrase or have Vault or OpenBao manage it.

### A random key

Worker uses AES-256 Key Wrap with Padding for a local wrapping key. Supply exactly 32 bytes. A file can contain arbitrary bytes, including a final newline. A literal or a KV string must encode to 32 bytes in UTF-8. Chorus uses those bytes directly, without Base64 decoding. Choosing an AES-128 content cipher still requires a 32-byte wrapping key.

Before passing a literal key or passphrase, set [`storage.dynamicCredentials.masterPassword`](#how-worker-stores-keys-and-passphrases) on every Worker. A file or Vault reference works without it. A literal can appear in shell history and process arguments. Protect the management API and its connection. An operator who can add replications can ask Worker to decrypt data using any provider it can access.

Here are the same two replications with a public test value. Run them separately, pausing the first before starting the second. **Generate your own key for real data.**

```sh
chorctl repl add -f main -t follower -u admin -b photos \
  --to-bucket photos-archive --versioning=false \
  --tagging=false --acl=false --lifecycle=false --policy=false \
  --encrypt-with-key 'example-only-key-32-bytes-long!!'

chorctl repl add -f follower -t main -u recovery -b photos-archive \
  --to-bucket photos-recovered --versioning=false \
  --tagging=false --acl=false --lifecycle=false --policy=false \
  --decrypt-with-key 'example-only-key-32-bytes-long!!'
```

### A passphrase

Use a long, unique passphrase and keep a copy separate from the encrypted data. Any nonempty string works, even one that happens to be 32 bytes. In a reverse migration use `--decrypt-with-seed` and the same bytes to read it back. Spaces and final newlines count. Chorus does not trim the value or normalize Unicode.

If the entire passphrase looks like a credential reference, [escape it](credential-providers.md#escaping-special-characters). For example, `--encrypt-with-seed '\${files:token}'` uses the literal passphrase `${files:token}`.

For example, write this public test value to a file in the provider directory. `printf` leaves out the final newline.

```sh
(umask 077 && set -C && printf '%s' 'public example only' > /run/chorus/credentials/encrypted-backup.passphrase)
```

Follow the [bucket example](#replicating-a-bucket) with the following options in place of the key options. You can use different providers in the two directions as long as they return the same bytes.

| Where the passphrase is kept | Forward replication | Reverse replication |
| --- | --- | --- |
| File | `--encrypt-with-seed '${files:/encrypted-backup.passphrase}'` | `--decrypt-with-seed '${files:/encrypted-backup.passphrase}'` |
| Vault KV | `--encrypt-with-seed '${accounts:/backups/east:password}'` | `--decrypt-with-seed '${accounts:/backups/east:password}'` |
| Literal test value | `--encrypt-with-seed 'public example only'` | `--decrypt-with-seed 'public example only'` |

Worker generates a random 16-byte salt once per replication. It combines the passphrase and salt with [Argon2id](https://www.rfc-editor.org/rfc/rfc9106.html#section-4) using 64 MiB of memory, three passes and four lanes to derive a 32-byte wrapping key. Each object carries the public salt beside its wrapped data key. Objects written by the same replication share the salt and can be recognized as a group. A new replication gets a new salt. Restarts and scheduled scans keep the existing one.

For recovery, Worker reads the salt from each object. You do not need to save or supply it separately. Worker can reuse the derived key for other objects with the same salt. A wrong passphrase is detected when Worker reads an object, so check the failures even if `repl add` succeeded.

### How Worker stores keys and passphrases

For literals, set `storage.dynamicCredentials.masterPassword` to the same secret of at least 12 bytes on each Worker. You can also use `CFG_STORAGE_DYNAMICCREDENTIALS_MASTERPASSWORD`. Worker uses it to encrypt literal values before saving the replication in Redis. You can leave dynamic storage credentials disabled. Keep the master password to resume this policy. A separate recovery policy can use a different master password. Supply the original key or passphrase.

With a credential reference, no master password is needed for the replication. Worker reads the value when adding the replication and again as tasks run, subject to the provider's `cacheTTL`. If a file or KV field changes, tasks fail once Worker sees the changed value. Restore the original value or create a new replication to a separate destination.

### Vault and OpenBao

The same Vault server can provide a KV v2 secret and a Transit key. Configure one provider for each mount under `credentialProviders`. In this example `accounts` and `backupKeys` are provider names. The `mount` is the path prefix for requests to Vault. Use your actual paths even if the engines are mounted under other names. The flag `--transit` tells Worker to use the Transit API at that mount.

For Transit, each part of the mount path must start with an ASCII letter or digit. The remaining characters can also include `_`, `-` and `.`. For example, `team/backup-keys` works as a Transit mount.

```yaml
credentialProviders:
  accounts:
    type: vault
    address: https://vault.example.org:8200
    mount: kv
    tokenFile: /run/chorus/kv-token
  backupKeys:
    type: vault
    address: https://vault.example.org:8200
    mount: transit
    tokenFile: /run/chorus/transit-token
```

| Where the key is kept | Forward replication | Reverse replication |
| --- | --- | --- |
| The `key` field in the KV secret `backups/east` | `--encrypt-with-key '${accounts:/backups/east:key}'` | `--decrypt-with-key '${accounts:/backups/east:key}'` |
| The Transit key `encrypted-backup` | `--encrypt-with-key '${backupKeys:/keys/encrypted-backup:name}' --transit` | `--decrypt-with-key '${backupKeys:/keys/encrypted-backup:name}' --transit` |

With KV, Worker reads the value and wraps data keys locally. With `--transit`, Worker checks the [named key](https://developer.hashicorp.com/vault/api-docs/secret/transit#read-key) when you add the replication. You can omit `:name` to refer to the same key. The key must already exist and support the requested operation. Supported non-derived key types are `aes128-gcm96`, `aes256-gcm96` and `chacha20-poly1305`.

Allow the following operations on the configured mount.

| Operation | Permission | Path in this example |
| --- | --- | --- |
| Add either replication | `read` | `transit/keys/encrypted-backup` |
| Encrypt an object | `update` | `transit/datakey/plaintext/encrypted-backup` |
| Decrypt an object or reopen the naming key | `update` | `transit/decrypt/encrypted-backup` |

A migration that encrypts objects with visible names can use a token without decrypt permission. For a backup or a migration with `--obfuscate-names`, grant both `datakey/plaintext` and `decrypt` to every writing Worker. A backup reads its saved settings and checks existing objects even while writing. Keep both permissions after a restart.

Worker uses Transit to [generate](https://developer.hashicorp.com/vault/api-docs/secret/transit#generate-data-key) and unwrap data and naming keys. Object names and file contents stay out of Transit. The managed key stays in Vault or OpenBao. Workers sharing a policy must use the same address and mount. You can rotate the token or the managed key. Keep all key versions needed to decrypt existing objects. Deleting and recreating a managed key under the same name loses access to earlier copies.

## Choosing a content cipher

Use `--cipher` with `--encrypt-with-key` or `--encrypt-with-seed` to choose how Worker encrypts object contents. For example, append `--cipher xchacha20-poly1305` to the first `repl add` command. This choice is independent of how you wrap the data key. Omit `--cipher` on recovery. Worker reads the cipher from each object, so the same bucket can contain objects written with different ciphers.

| Content cipher | Streaming implementation |
| --- | --- |
| `aes-256-gcm-hkdf` (default), `aes-128-gcm-hkdf` | [Tink](https://developers.google.com/tink/streaming-aead) AES-GCM with HKDF |
| `aes-256-ctr-hmac-sha256`, `aes-128-ctr-hmac-sha256` | Tink AES-CTR with HMAC-SHA256 |
| `chacha20-poly1305`, `xchacha20-poly1305` | [SIO](https://pkg.go.dev/github.com/secure-io/sio-go) |

## Replication options

Use `--versioning=false` to copy current S3 objects. You can use versioned buckets. Worker does not replay the history or replicate changes to individual versions.

The [options for tags and ACLs](./migration-scope.md) are enabled by default. These properties remain visible when copied. Worker skips separate tag and ACL updates while the object copy is pending. If a task fails before copying starts, for example because the key file is unavailable, the old copy can still receive metadata updates. Fix the problem and restart the scan before resuming writes. Also restart the scan when enabling these options for existing files.

The cipher, name option and key or passphrase are fixed when you add a replication. A migration also has a fixed direction. You cannot switch Proxy traffic to an encrypted replica.

### Using the HTTP API

To create the [same bucket replication](#replicating-a-bucket) over HTTP, send the following JSON body to `POST /replication/add`. Put the encryption fields inside `opts`. Query parameters cannot set replication options.

```json
{
  "id": {
    "user": "admin",
    "fromStorage": "main",
    "toStorage": "follower",
    "fromBucket": "photos",
    "toBucket": "photos-archive"
  },
  "opts": {
    "versioning": false,
    "tagging": false,
    "acl": false,
    "lifecycle": false,
    "policy": false,
    "encryptionMode": "ENCRYPTION_MODE_ENCRYPT",
    "keyMaterial": "${files:/encrypted-backup.key}"
  }
}
```

For an encrypted backup set `"mode": "MODE_BACKUP"` alongside `id` and `opts`. Choose `ENCRYPTION_MODE_ENCRYPT` in `opts`. A decrypting backup request is rejected. For a replication without encryption omit `encryptionMode`, `keyMaterial`, `keyKind`, `cipher` and `obfuscateNames`. If a generated client supplies enum defaults, unset them before sending the request.

The HTTP API ignores unknown JSON fields. A misspelled field can leave a copy unencrypted. Try the request on a small test bucket first. Send the replication `id` to `POST /replication/get` and check that `encryptionMode` is `ENCRYPTION_MODE_ENCRYPT` and `names` is `visible` for this example.

To change tags or other editable settings, send the replication `id` and the edited `opts` to `PUT /replication/options`. Leave out the encryption settings and the key.

### Repeating a scan

Use `--schedule` or run `chorctl repl restart` after the queues drain. An encrypted migration copies all current objects again. A backup or restore reads an existing encrypted object in full before reusing it. It also opens the plaintext object to check its headers. If the ETags differ, for example after a multipart restore, Worker can read the entire plaintext object to compare the contents. If it then needs to copy the object, it can read the source again.

Changing an ACL or tags saved inside an object can require copying the whole object again. With `--tagging`, a restore replaces the object's tags with those from the backup even when the contents match.

If an object is missing from the source, a scan leaves any existing destination copy in place. A live delete event from `photos` removes the corresponding object from `photos-archive`, even if the source bucket has since been deleted. If Worker cannot confirm the deletion, for example because the storage denies access, it leaves the destination object in place. Check the event failure count.

Avoid deleting and recreating a key while a copy is in progress. The destination can keep the earlier contents and receive the new object's tags or ACL even when all events show as complete. If writes overlap a scan or a copy, stop writes, drain the queues, restart the scan and verify the contents, tags and permissions.

Once the queues drain, run `chorctl repl status` again to check the final failure counts. Check for archived tasks even at 100% progress. A final timeout can leave an archived task that a restart skips. Verify the destination after a lost response to a final write.

### Storage requirements and limits

Check that your storage lists all the keys you intend to recover. For example, if you store both `trips` and `trips/lake.jpg` with visible names, [MinIO can omit the second key from a listing](https://docs.min.io/aistor/administration/objects-and-versioning/) even when a direct read succeeds. A restore cannot copy a key it cannot list.

If your S3 provider requires a particular signing region, set `defaultRegion` for that storage in the [Worker configuration](../service/worker/config.yaml). Use the same region on every Worker.

Allow Worker to [list the encrypted bucket](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html) and read objects there. Worker checks for incompatible names before writing.

- When adding a user-level migration with hidden names, Worker can list the corresponding destination buckets until it finds a retained copy.
- When adding or restoring a user-level backup, Worker lists all buckets on the backup account and checks each one for saved settings. This includes buckets missing from the source and applies to both visible and hidden names.

With tagging or ACLs enabled, allow Worker to read and update these properties on the corresponding objects. Include [permissions for specific versions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-with-s3-policy-actions.html) when using versioned buckets. If the storage returns neither tags nor a tag count, Worker requests the tags separately, even for an untagged object. A denied tag read stops the copy before it changes the destination. On restore, Worker uses tags saved inside the encrypted object when available.

Give Worker permission to read the current version, including [`s3:GetObjectVersion`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) when a version ID is used. Unversioned reads use `If-Match` with the source ETag. Large objects require range reads, multipart uploads and permission to abort an upload. Configure the destination to expire abandoned multipart uploads. For objects requiring multipart upload, the key must be representable in XML 1.0, including the original name needed for recovery.

Worker processes multiple objects concurrently. Each active transfer buffers up to one 16 MiB upload part plus stream buffers. The maximum stored object size is 156.25 GiB including overhead. Each attempt has an eight-hour task timeout. A new attempt starts the object again.

If you have objects larger than 16 MiB with names ending in `/`, test restoring them to your storage. MinIO can accept a single upload to such a name and reject a multipart upload. Hiding the names allows the backup to succeed, but a restore still needs to write the original name.

Recovery preserves `Content-Type`, `Content-Encoding`, `Content-Disposition`, `Content-Language`, `Cache-Control`, `Expires` and user metadata. The encoded properties, including the original name, headers, user metadata and saved backup values, must fit in 64 KiB. Saved bucket settings have a separate 16 MiB limit. The receiving storage must accept the restored headers and metadata. Use printable ASCII values without surrounding whitespace or `=?`. Modification times, ETags and version IDs can differ after recovery.
