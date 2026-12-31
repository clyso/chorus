# What a migration copies, and what it does not

Chorus works through the S3 API with the credentials you give it. It can copy what an S3 client can read on the source and write on the destination. Anything a storage keeps outside the bucket is not copied, and a migration can report success while applications lose access. Read this before you switch clients to the destination.

For a backup, see [Backup and restore](backup-restore.md).

## Copied

For every bucket of the migrated user:

- the bucket and its objects, with object metadata and tags;
- bucket and object ACLs (`features.acl`);
- bucket tags (`features.tagging`), lifecycle (`features.lifecycle`), bucket policy (`features.policy`), versioning (`features.versioning`), default encryption ([`features.sse`](#server-side-encryption)) and CORS.

ACL grants to the source bucket owner are rewritten to the destination bucket owner. With `features.preserveACLGrants` grants keep their source grantee IDs.

## Not copied

- **Users and access keys.** Create every user on the destination yourself, with the keys your applications use.
- **Accounts, IAM users, groups, roles and identity policies** (for example Ceph RGW accounts). Chorus does not see them.
- **Quotas** and other per-user or per-bucket settings that only an admin API exposes.
- **Bucket ownership.** The S3 API cannot set an owner. The destination bucket is owned by the user whose credentials Chorus uses on the destination.
- **Other bucket configuration:** notifications, object lock, website and replication settings.

A bucket setting that the destination rejects, such as an ACL, a policy or CORS, is logged by the worker and skipped. The migration continues.

## Server-side encryption

`features.sse`, or `--sse` for one replication, sets the default encryption of the destination buckets, so that the storage encrypts new objects:

- `none` (default): not set.
- `copy`: same as the source bucket, SSE-S3 or SSE-KMS with the same key ID. If the destination rejects it, the worker logs a warning and copies the objects without it.
- `always`: SSE-S3 on every bucket. If the destination rejects it, the bucket fails and existing objects are not copied. New changes can still be copied unencrypted.

A destination bucket that already has default encryption keeps it. Objects that were already copied are not encrypted later.

The destination needs a KMS, for example [Vault](https://docs.ceph.com/en/latest/radosgw/encryption/) for Ceph RGW. Over plain HTTP, RGW also needs `rgw_crypt_require_ssl = false`. Garage v1.0.1 and SeaweedFS 3.80 do not support it.

With SSE-KMS on MinIO, a restart copies the objects again, because their ETags are not MD5.

## The case to look for

If access to a bucket comes from the identity system and not from the bucket, there is nothing for Chorus to copy. Example on Ceph RGW: a bucket is owned by an account, and an application uses an IAM user of that account. The bucket has no ACL grant or policy for that user. After the migration the bucket belongs to one plain user on the destination. The application's key is valid there, and every request returns `403 AccessDenied`.

## Before you switch

1. Create users, accounts, roles and identity policies on the destination first, then start the migration.
2. Compare the owner of each bucket on both storages (on Ceph: `radosgw-admin bucket stats --bucket=<name>`). Fix differences on the destination with the storage's admin tools.
3. With each application's own key, list and read its own bucket on the destination.
4. Check the worker log for skipped ACLs and policies.
5. Keep the source storage reachable for a while after the switch.

When both storages are Ceph RGW and identity must be preserved exactly, consider RGW multisite, which replicates users and bucket ownership together with the data.
