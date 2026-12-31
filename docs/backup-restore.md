# Backup and restore

A backup is a replication that you can copy back to its source with one command. It keeps what the backup storage cannot hold, such as the original owner of an object, and uses it on restore. Both storages must be S3.

A backup follows its source: an object or bucket that you delete through the Chorus proxy is [deleted in the backup too](#when-source-data-is-deleted).

The examples back up storage `one` to storage `two` for the user `user1`. You can try them with the [standalone](../service/standalone) version.

## Backup or migration

Both copy existing data and then follow changes. Use a migration to move to another storage, and a backup to be able to come back.

|  | Migration | Backup |
|---|---|---|
| Bucket lifecycle, policy, owner and ACL | applied to the destination | saved in the destination, not applied |
| Original owner, ACL, version ID and modification time of objects | not saved | saved with the object |
| [Switch](../tools/chorctl/README.md#switch-change-main-storage-after-replication) to the destination | yes | no |
| Restore | no | yes |

You choose the type when you create the replication. It cannot be changed later.

## Create a backup

One bucket:

```shell
chorctl repl add -u user1 -b photos -f one -t two --backup
```

All buckets of the user, also those created later:

```shell
chorctl repl add -u user1 -f one -t two --backup
```

Add `--to-bucket <name>` if the bucket has another name on the backup storage. All other `chorctl repl` commands for this backup need it too.

These options choose what is backed up besides the objects and their metadata. An option that you do not set uses the default from the `features` section of the [worker config](../pkg/config/config.yaml). The standalone version has all of them off if you start it without a config file.

| Option | What | Default |
|---|---|---|
| `--tagging` | object and bucket tags | on |
| `--acl` | object and bucket owner and ACL | on |
| `--versioning` | bucket versioning and all object versions | off |
| `--lifecycle` | bucket lifecycle | off |
| `--policy` | bucket policy | off |
| `--sse` | bucket default encryption, see [Server-side encryption](#server-side-encryption-sse) | `none` |

Bucket CORS rules are always backed up.

Chorus finds changes in the same ways as in a migration: through the Chorus proxy, S3 notifications (only for a single bucket) or a webhook (`--event-source`). You can also copy again what is new or changed on the source, now or on a schedule:

```shell
chorctl repl restart -u user1 -b photos -f one -t two
chorctl repl update -u user1 -b photos -f one -t two --schedule "0 2 * * *"
```

A restart finds changes that Chorus did not see, but not deleted objects: they stay in the backup.

## What is stored on the backup storage

The backup bucket is a normal bucket with the same object names. Chorus keeps its own objects in it under the prefix `.chorus/`:

- `.chorus/bucket-settings` has the bucket settings that are saved but not active: lifecycle, policy, owner and ACL. It also has tags, CORS and versioning if the backup storage rejected them, and the default encryption of the source bucket if `--sse` is used.
- `.chorus/objects/` has values of single objects. Normally Chorus stores them in the metadata of the backup object, as `x-amz-meta-chorus-*`. It uses this place only if they do not fit there.

Do not change or delete these objects, and do not add a lifecycle rule that does. A restore does not copy them, or the added metadata, to the source.

You can change the prefix with `worker.backupPrefix` in the [worker config](../service/worker/config.yaml). Do it before the first backup: a restore needs the same prefix.

Active on the backup bucket are tags, CORS, versioning and object ACLs. An object that is public on the source is also public in the backup. If a user from an object ACL does not exist on the backup storage, the ACL is only saved. Object tags are only saved if the backup storage does not support them, for example Garage.

## Ceph RGW with a system user

S3 has no way to set the owner or the version ID of an object. Ceph RGW allows it to a system user (`radosgw-admin user create --system`). Chorus uses this if the storage has `provider: Ceph` in the config and its credentials belong to a system user. The worker then logs `RGW user detected` with `system_user=true`.

| System user on | Result |
|---|---|
| the backup storage | backup objects have the original owner, ACL and version ID |
| the source | restored objects have the original owner and version ID, and missing buckets are created for their original owner |

Otherwise Chorus owns the objects it writes. The restored ACL gives the original owner access, and versions are restored in the same order with new IDs.

A system user can read and write all data of the storage. It lists only its own buckets, so a user-level backup with a system user on the source does not include the buckets of other users. Use bucket-level backups for them. The exception is an RGW account: a system user created inside it (`--account-id`) lists all buckets of the account.

## Check the progress

```shell
chorctl repl status -u user1 -b photos -f one -t two
```

- `MODE` is `backup` or `restore`.
- `PROGRESS` is 100% when all existing data is processed and no changes are waiting. `INIT_DONE_AT` is set up to a minute later.
- `FAILED` is `-` if nothing failed. Failed objects are also counted as done, so always check it.
- `INIT_HISTORY` lists earlier runs with their failures.

A restore can stay at 99% for about 30 seconds at the end, even if it is small. Chorus checks every 30 seconds whether all objects are copied, and sets the last bucket settings only then.

If the progress does not move, check the worker log for errors. Chorus retries a task several times before it counts as failed.

If something failed, find the reason in the worker log, fix it and use `chorctl repl restart`.

Settings, owners or ACLs that a storage rejects do not count as failures. The worker logs a warning and continues. The exception is [`--sse always`](#server-side-encryption-sse).

`chorctl repl pause` and `chorctl repl resume` work as in any replication, also during a restore. Nothing is lost: Chorus continues where it was paused. Resume a paused backup before you use `restart`, `restore` or `end-restore`.

## Restore

The target of a restore is always the source of the backup.

1. Prepare the source storage. If it has a new address or new keys, change them in the config of the worker and the proxy, keep the storage name, and restart both. Create the users that own the data or have access to it, with the same IDs. Buckets do not have to exist.
2. Keep applications away from the source. A restore can overwrite what they write.
3. Start the restore:

   ```shell
   chorctl repl restore -u user1 -b photos -f one -t two
   ```

   It fails if the backup still has unfinished tasks. If the source is lost they can never finish, so delete them with `--force`:

   ```shell
   chorctl repl restore -u user1 -b photos -f one -t two --force
   ```

4. Wait until [the status](#check-the-progress) shows 100% and no failures. Bucket ACL, policy and lifecycle are set after the last object. If there are failures, fix the reason and run the restore again:

   ```shell
   chorctl repl restart -u user1 -b photos -f one -t two
   ```

5. Search the worker log for `not restored`. The status does not show bucket settings, object ACLs and tags that the source rejected, only the log does, for example `bucket policy is not restored: the storage rejected it` or `object ACL is not restored: the storage rejected it`. Fix the reason, for example create a missing user, and run the restart from step 4 again. After the next step, the backup saves the current bucket settings of the source, and settings that were not restored are lost.

   A restart does not change the owner of an object or bucket that already exists. If the log has `object owner is not restored` or `bucket owner is not restored`, do this before you restart:

   1. Create the missing user on the source.
   2. Check that `MODE` is still `restore`. In `backup` mode, the next step can delete the data in the backup too.
   3. Delete the objects with all their versions, or the bucket, directly on the source storage. The restart restores them from the backup. Objects that are not in the backup are lost.

6. Check your data, then go back to backup:

   ```shell
   chorctl repl end-restore -u user1 -b photos -f one -t two
   ```

   If the source uses SSE-KMS, first read what [the next backup run](#server-side-encryption-sse) can do.

For a user-level backup, use the same commands without `-b`. They restore all buckets of the user that have a backup, also buckets that you deleted from the source on purpose. If you do not want them back, delete their backup buckets before the restore.

What happens to data that is already on the source:

- An object that did not change is not copied again, except [with SSE-KMS on some storages](#server-side-encryption-sse). Only its ACL is restored, and its tags if the backup storage does not support tags.
- An object that differs from the backup is overwritten. If versions are restored and the version history differs, all its versions are replaced.
- An object that is not in the backup stays.

The backup stays in restore mode until you use `end-restore`. Until then scheduled runs do not start, and changes on the source are ignored. `end-restore` starts a new backup run, which works like a restart.

`end-restore` fails if the restore is not finished or has failures. `--force` cancels the restore: it deletes the unfinished tasks and goes back to backup. The backup then follows the incomplete source, and versions that were not restored can be deleted from it for good.

If other replications have the same source, restart them after the restore. They do not see restored objects, unless they use S3 notifications.

## Restore with a new Chorus

If the Redis data of Chorus is lost too:

1. Do steps 1 and 2 of [Restore](#restore).
2. Make sure that the source buckets are empty or deleted. A new backup starts to copy right away: objects and current settings of a source bucket that is not empty can replace those in the backup.
3. Add the backup again with the same buckets, options and `worker.backupPrefix`, and restore at once:

   ```shell
   chorctl repl add -u user1 -b photos -f one -t two --backup --versioning
   chorctl repl restore -u user1 -b photos -f one -t two --force
   ```

4. Continue with step 4 of [Restore](#restore).

## Server-side encryption (SSE)

With `--sse copy` or `--sse always`, Chorus sets the default encryption of the backup buckets, see [Server-side encryption](migration-scope.md#server-side-encryption-sse) for the modes, requirements and failures.

In both modes it also saves the default encryption of the source bucket, with the KMS key ID, for a restore. With `copy` it is saved also if the backup storage rejects it, and in both modes if the backup bucket has another setting. The KMS key itself is not saved: keep it safe, a restore cannot bring it back.

A restore sets the saved encryption on the source bucket before it copies objects:

- The option must be `copy` or `always` during the restore. With `none`, the saved setting is ignored. If you add the replication again, for example [with a new Chorus](#restore-with-a-new-chorus), set `--sse` again.
- `always` does not encrypt a source bucket that had no default encryption.
- Default encryption that the source bucket already has is kept. According to the AWS documentation this includes new AWS buckets, which always have SSE-S3. So if an AWS source bucket used SSE-KMS, create it with SSE-KMS before the restore. Otherwise the objects are restored with SSE-S3, and the first backup run after the restore replaces the saved key ID. Chorus was not tested with AWS here.
- If the source rejects the saved setting, for example because the KMS key is missing, the objects are restored without it. The log has `bucket default encryption is not restored`, also if the bucket has another setting. Objects that are already restored do not become encrypted by a restart.

If the backup storage rejects `--sse always` in the first run, the bucket has no saved settings. It cannot be restored, even if live changes were copied into it: a restore of this bucket fails, and a restore of all buckets skips it.

**SSE-KMS on a source with other ETags:** if restored objects get [ETags that are not MD5](migration-scope.md#sse-kms-and-etags), for example on MinIO, Chorus cannot tell that they are unchanged:

- Running the restore again copies all objects again.
- The first backup run after `end-restore` copies all objects again. In a versioned backup bucket it deletes the versions of an object before it copies them again. **Keep the restored source until this run has finished without failures.**

Backups with [client-side encryption](encrypted-backup.md) are not affected, because Chorus compares their content.

## When source data is deleted

- **Object:** if Chorus sees the delete, it deletes the object in the backup. In a versioned backup bucket the older versions stay.
- **Bucket, through the proxy:** Chorus deletes the backup bucket too. If it still has objects or versions, it is kept, and Chorus tries the delete again later. The delete stays unfinished in `EVENTS` until then.
- **Bucket, without the proxy:** the backup bucket stays.
- **Replication** (`chorctl repl delete`): the backup data stays. You can add the backup again and restore it.

## Limits

A backup is a copy of the source, not a snapshot. You cannot restore the state of an earlier day.

Not backed up:

- What a migration [does not copy](migration-scope.md#not-copied) either, such as users, keys and quotas.
- Source objects whose names start with the backup prefix.
- Old versions, if versioning of the source bucket is suspended, and versions of objects that were deleted before the first backup.
- Changes of only tags or ACL that Chorus did not see. A restart does not find them.
- A changed ACL of an existing object version, if there is no system user on the backup storage. The same goes for changed tags, if the backup storage does not support tags.
- Objects with names ending in `/`, if the backup storage does not keep them, for example SeaweedFS.
- Original owner, ACL, time and saved tags of an object, if they do not fit in its metadata and its name is close to 1024 bytes.

Not restored as it was:

- Objects get a new modification time. The original one stays in the backup.
- Owners and ACLs that name a user missing on the source. The object is restored without them.
- The owner of an existing bucket. The next backup saves the current owner.
- Older versions, if the backup storage does not support versioning or versioning is suspended on the backup bucket. Only the latest version is restored.
- The ETag of a multipart object, if the backup storage calculated another one.

Also:

- Lifecycle, policy, default encryption, CORS and versioning changes are backed up with the next restart or scheduled run.
- A [diff check](../tools/chorctl/README.md#diff) of a backup shows differences that are expected, for example the objects of Chorus.
- Values of old copies under `.chorus/objects/` are deleted only together with the bucket.
