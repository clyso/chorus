# Kubernetes operator

With the operator you define backups and migrations between S3 storages as Kubernetes resources. One `Replication` resource copies one bucket, or all buckets of an S3 account.

See [Backup and restore](backup-restore.md) for what a backup contains.

## Install

1. Create the namespaces and a password that Chorus uses to encrypt stored credentials:

   ```shell
   kubectl create namespace chorus
   kubectl create namespace backups
   kubectl create secret generic chorus-master-password -n chorus \
     --from-literal=master-password="$(openssl rand -base64 32)"
   ```

2. Copy [values-operator.yaml](../deploy/chorus/examples/values-operator.yaml) and set your storages.

3. Install the [Helm chart](../deploy/chorus/README.md#operator):

   ```shell
   helm install chorus oci://harbor.clyso.com/chorus/chorus -n chorus -f values-operator.yaml
   ```

## Create a backup

Create Secrets with the S3 keys, in the namespace of the resource:

```shell
kubectl create secret generic account-a-source -n backups \
  --from-literal=access-key=<key> --from-literal=secret-key=<secret>
kubectl create secret generic account-a-backup -n backups \
  --from-literal=access-key=<key> --from-literal=secret-key=<secret>
```

Instead of Secrets, you can use a KMS such as Vault, see [credential providers](credential-providers.md).

Apply the resource:

```yaml
apiVersion: chorus.clyso.com/v1alpha1
kind: Replication
metadata:
  name: account-a
  namespace: backups
spec:
  mode: Backup             # or Migration
  from:
    storage: main-rgw      # name from the Helm values
    bucket: photos         # leave out to copy all buckets
    credentials:
      accessKeyID:
        fromSecret: {name: account-a-source, key: access-key}
      secretAccessKey:
        fromSecret: {name: account-a-source, key: secret-key}
  to:
    storage: backup-s3
    credentials:
      accessKeyID:
        fromSecret: {name: account-a-backup, key: access-key}
      secretAccessKey:
        fromSecret: {name: account-a-backup, key: secret-key}
  schedule: "0 1 * * *"    # in UTC. Leave out to run once
  options:
    versioning: true       # default: only the latest version
```

The first run starts at once. The [samples](../operator/config/samples) show all options, and `kubectl explain replication.spec` describes them.

- Do not let two resources write to the same backup bucket.
- Use separate backup credentials for each account. A restore of all buckets copies back every backup bucket that they can list.
- To let the backup storage encrypt the objects, set `options.sse` to `Copy` or `Always`, see [server-side encryption](migration-scope.md#server-side-encryption-sse). If it is not set, the worker default `features.sse` from the Helm values is used.
- To keep owners and version IDs on Ceph RGW, use a [system user](backup-restore.md#ceph-rgw-with-a-system-user).

## Check a backup

```console
$ kubectl get replications -n backups
NAME        BUCKET   MODE     RUN         READY   REASON   LAST BACKUP   AGE
account-a   photos   Backup   Succeeded   True    Synced   10h           3d
```

- `RUN` is the result of the last run: `Running`, `Succeeded` or `Failed`.
- `READY` is `True` if the replication is set up. It can take about 2 minutes for a new resource. If it stays `False`, `kubectl describe` shows the reason.
- `LAST BACKUP` is the time since the last successful run started.

If a run fails, the log of the Chorus worker has the reason. `status.currentRun` has the numbers of failed objects and listings. A bucket that cannot be encrypted with `sse: Always` counts as a failed listing.

## Run now or pause

To start a run now, set the annotation `chorus.clyso.com/restart` to any new value:

```yaml
metadata:
  annotations:
    chorus.clyso.com/restart: "2026-12-29"
```

To pause, set `spec.paused: true`.

## Restore

A restore copies the backup back to the source.

1. Set `paused: true`, so that a scheduled run does not copy a damaged source over the backup.

2. [Prepare the source](backup-restore.md#restore): the storage must be reachable, and its users must exist.

3. Start the restore:

   ```yaml
   spec:
     paused: false
     restore:
       active: true
       force: true  # drop unfinished backup tasks, needed if the source is lost
   ```

4. Wait until `MODE` is `Restore` and `RUN` is `Succeeded`, then [check your data](backup-restore.md#restore).

5. Remove `restore` or set `active: false`. This ends the restore and starts a new backup run.

**Do not delete the resource during a restore.** If you create it again, it starts a backup of the incomplete source.

If the Redis data of Chorus or the cluster is lost, the operator creates the replications again and their backups start at once. If the source is damaged too, first set `paused: true` in the resources and empty the source buckets, see [Restore with a new Chorus](backup-restore.md#restore-with-a-new-chorus).

## Alert on the backup age

With `metrics.enabled: true` in the Helm values, the operator exposes the start time of the last successful backup:

```yaml
- alert: ChorusBackupTooOld
  expr: time() - chorus_replication_last_successful_backup_timestamp_seconds > 36 * 3600
```

## Uninstall

Delete the resources first, because only the operator can finish their deletion. The backup data stays.

```shell
kubectl delete replications --all -n backups
helm uninstall chorus -n chorus
```

## Limits

- Only S3 storages, and no [client-side encrypted backups](encrypted-backup.md).
- Only `schedule`, `paused`, `options` and `restore` can be changed. For other changes, create the resource again.
- Without the [proxy](../service/proxy/README.md), changes are copied only by the next run, and objects deleted on the source stay in the backup.
- To turn on the proxy later, delete the resources first and create them again after the upgrade.
