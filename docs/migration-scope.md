# What a migration copies, and what it does not

Chorus works through the S3 API with the credentials you give it. It can copy what an S3 client can read on the source and write on the destination. Anything a storage keeps outside the bucket is not copied, and a migration can report success while applications lose access. Read this before you switch clients to the destination.

For a backup, see [Backup and restore](backup-restore.md).

## Copied

For every bucket of the migrated user:

- the bucket and its objects, with object metadata and tags;
- bucket and object ACLs (`features.acl`);
- bucket tags (`features.tagging`), lifecycle (`features.lifecycle`), bucket policy (`features.policy`), versioning (`features.versioning`) and CORS;
- default encryption of the bucket, only if you enable [`features.sse`](#server-side-encryption-sse).

ACL grants to the source bucket owner are rewritten to the destination bucket owner. With `features.preserveACLGrants` grants keep their source grantee IDs.

## Not copied

- **Users and access keys.** Create every user on the destination yourself, with the keys your applications use.
- **Accounts, IAM users, groups, roles and identity policies** (for example Ceph RGW accounts). Chorus does not see them.
- **Quotas** and other per-user or per-bucket settings that only an admin API exposes.
- **Bucket ownership.** The S3 API cannot set an owner. The destination bucket is owned by the user whose credentials Chorus uses on the destination.
- **Other bucket configuration:** notifications, object lock, website and replication settings.

A bucket setting that the destination rejects, such as an ACL, a policy or CORS, is logged by the worker and skipped. The migration continues. The exception is [`sse: always`](#server-side-encryption-sse).

## Server-side encryption (SSE)

By default Chorus does not copy the default encryption of a bucket, and objects that are encrypted on the source can be stored unencrypted on the destination. With the `sse` option Chorus sets the default encryption of each destination bucket before it copies objects. The destination storage then encrypts all new objects itself, also those that clients write after a switch.

This is not the [client-side encryption](encrypted-backup.md) of Chorus. They are independent and can be used together.

| `sse` | What Chorus does | If the destination rejects it |
|---|---|---|
| `none` (default) | nothing | |
| `copy` | copies the default encryption of the source bucket: SSE-S3, or SSE-KMS with the same key ID | the objects are copied without it, and the worker logs a warning |
| `always` | sets SSE-S3 (`AES256`), whatever the source has | the bucket fails before existing objects are copied |

**Default encryption that a destination bucket already has is never changed**, whatever its algorithm or key. If you need a setting that Chorus cannot make, such as another KMS key, create the destination bucket with it before the replication.

`copy` looks only at the setting of the source bucket. It does not see objects that were encrypted one by one, or by a setting of the whole storage such as `MINIO_KMS_AUTO_ENCRYPTION`. Use `always` for them.

### Set the option

- For all replications: `features.sse` in the [worker config](../pkg/config/config.yaml). A replication without its own value uses it.
- chorctl: `--sse none|copy|always` in `repl add` and `repl update`.
- API: `sse` in `opts`, for example `"sse": "SSE_MODE_COPY"`. An update replaces all options, so send the others too.
- [Operator](operator.md): `spec.options.sse: None|Copy|Always`.

It works only between S3 storages. For Swift, the API rejects `copy` and `always`, and the worker default is ignored.

A changed option applies to a bucket after `chorctl repl restart` or the next scheduled run, and to new buckets at once. Changing it to `none` does not remove a setting from the destination.

**Objects that are already on the destination stay as they are.** A restart skips unchanged objects, so it does not encrypt them.

### What the storage needs

- **MinIO:** a configured KMS, also for SSE-S3.
- **Ceph RGW:** HashiCorp Vault for SSE-S3, and Vault, Barbican or KMIP for SSE-KMS. They are configured separately, see the [Ceph docs](https://docs.ceph.com/en/latest/radosgw/encryption/). Chorus was tested only with Vault. If Chorus or other clients connect with plain HTTP, RGW also needs `rgw_crypt_require_ssl = false`. Otherwise it rejects encrypted uploads. If a proxy in front of RGW ends TLS, RGW needs `rgw_trust_forwarded_https = true` instead. Chorus was tested only with plain HTTP.
- **Garage and SeaweedFS:** not supported in the tested versions, Garage v1.0.1 and SeaweedFS 3.80.
- **AWS S3:** not tested with this option. According to its documentation, every bucket has default encryption. So Chorus changes nothing if AWS is the destination, and `copy` does not bring SSE-KMS there. With `copy` from AWS every bucket has a setting to copy. If the destination has no KMS, you get one warning per bucket.

For **SSE-KMS**, a key with the same ID must exist on the destination. Chorus copies the ID, not the key. If the key is unknown there, or the source setting has no key ID and the destination needs one, the setting is rejected. Chorus never uses SSE-S3 instead.

Leave the option at `none` if the destination has no KMS, or if it already encrypts data in another way and you do not need SSE.

### Permissions

Chorus tests the encryption before it sets it: it starts a multipart upload of the object `.chorus-sse-probe` in the destination bucket and aborts it. If a policy limits the credentials of Chorus, the policy must also allow:

| Bucket | AWS and MinIO | Ceph RGW |
|---|---|---|
| Source, with `copy` or for a backup | `s3:GetEncryptionConfiguration` | `s3:GetBucketEncryption` |
| Destination | `s3:GetEncryptionConfiguration`, `s3:PutEncryptionConfiguration`, `s3:PutObject`, `s3:AbortMultipartUpload` | `s3:GetBucketEncryption`, `s3:PutBucketEncryption`, `s3:PutObject`, `s3:AbortMultipartUpload` |

A [restore](backup-restore.md#server-side-encryption-sse) needs the destination permissions on the source bucket. For SSE-KMS, AWS also requires `kms:GenerateDataKey` and `kms:Decrypt` for the key.

### If it fails

- `copy`: search the worker log for `bucket default encryption is not`. The message has the reason. Nothing else shows it.
- `always`: the bucket counts as a failed listing, `listings=1` under `FAILED` in `chorctl repl status`. The worker log has the reason after `server-side encryption is required, but is not set for bucket`. Configure the storage or change the option, then restart the replication.

Temporary errors, such as an unreachable Vault behind Ceph RGW, are retried in both modes. If they do not end, the bucket fails in both modes.

**With `always`, a failed bucket is not protected from unencrypted objects.** The destination bucket stays, and live changes from the source are still copied into it, unencrypted. A switch is not blocked either. Check `FAILED` before you rely on the encryption or switch.

After you fixed the storage and restarted, `FAILED` is `-` again, but the objects that were copied unencrypted are unchanged and stay unencrypted. In a migration you can replace them after the restart, as long as you have not switched and the objects are still on the source: delete them with all versions directly on the destination storage, then restart again. **Do not do this with a backup.** It can have the only copy of an object, or versions that the source no longer has.

### SSE-KMS and ETags

Chorus finds unchanged objects by their ETag. On MinIO, and on AWS according to its documentation, the ETag of an SSE-KMS object is not the MD5 of its content, so the ETags of source and destination differ:

- A restart of a migration copies these objects again, unless it copies all versions (`versioning`). Consider this before you set a schedule.
- A [diff check](../tools/chorctl/README.md#diff) reports them as different. Use `--ignore-etags`.
- A backup can copy everything again [after a restore](backup-restore.md#server-side-encryption-sse).

SSE-S3 on MinIO and both types on Ceph RGW with Vault keep MD5 ETags and are not affected.

## The case to look for

If access to a bucket comes from the identity system and not from the bucket, there is nothing for Chorus to copy. Example on Ceph RGW: a bucket is owned by an account, and an application uses an IAM user of that account. The bucket has no ACL grant or policy for that user. After the migration the bucket belongs to one plain user on the destination. The application's key is valid there, and every request returns `403 AccessDenied`.

## Before you switch

1. Create users, accounts, roles and identity policies on the destination first, then start the migration.
2. Compare the owner of each bucket on both storages (on Ceph: `radosgw-admin bucket stats --bucket=<name>`). Fix differences on the destination with the storage's admin tools.
3. With each application's own key, list and read its own bucket on the destination.
4. Check the worker log for skipped ACLs and policies. With `sse`, also check that [it did not fail](#if-it-fails).
5. Keep the source storage reachable for a while after the switch.

When both storages are Ceph RGW and identity must be preserved exactly, consider RGW multisite, which replicates users and bucket ownership together with the data.
