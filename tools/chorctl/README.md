# Chorctl

CLI for Chorus management API.

![chorctl.png](../../docs/media/chorctl.png)

## Install

From source (requires [Go language](https://go.dev/doc/install)):
```shell
cd ./tools/chorctl && go build .
```

Or install globally:
```shell
cd ./tools/chorctl && go install .
```

Or download binary from [the latest release](https://github.com/clyso/chorus/releases).

Or with homebrew (macOS and Linux only):
```shell
brew install clyso/tap/chorctl
```

## Usage

`chorctl` sends requests to the REST API hosted by [Chorus worker](../../service/worker).
Deploy worker and provide REST API URL (including `http://` or `https://` scheme) to `chorctl`
with `--address` flag or `CHORUS_ADDRESS` envar (default: `http://localhost:9671`):
```shell
export CHORUS_ADDRESS=http://127.0.0.1:9671
```

For `https://` addresses, TLS certificate verification can be disabled with `--insecure` (`-k`) flag.

If the [Web UI](../../ui) is deployed, it proxies the same API under `/api`. E.g. for UI on
`http://example.com:9090` use:
```shell
chorctl --address http://example.com:9090/api
```

Run `chorctl --help` for available commands. Key commands:

### Dashboard
```shell
chorctl dash
```

### Replications
```shell
# List replications
chorctl repl

# User-level replication (all buckets for user)
chorctl repl add -u <user> -f <from storage> -t <to storage>

# Bucket-level replication
chorctl repl add -u <user> -b <bucket> -f <from storage> -t <to storage>

# Bucket-level replication that copies tags but not ACLs
chorctl repl add -u <user> -b <bucket> -f <from storage> -t <to storage> --tagging --acl=false

# Change options of an existing replication. --unset returns an option to the worker default.
# Changes to versioning, lifecycle, policy and sse apply to buckets that start replicating afterwards,
# and to other buckets after repl restart.
chorctl repl update -u <user> -b <bucket> -f <from storage> -t <to storage> --acl --unset tagging

# Restart a replication every day at 02:00 (cron, worker's local time zone). Also works with repl add.
# Remove the schedule with --unset schedule.
chorctl repl update -u <user> -b <bucket> -f <from storage> -t <to storage> --schedule "0 2 * * *"

# Server-side encryption (SSE) of the destination buckets, done by the storage: none, copy or always.
# copy uses the default encryption of the source bucket if the destination supports it.
# always enables SSE-S3 on every destination bucket, and fails the bucket if that is not possible.
# Not set: worker default. Independent of client-side encryption (--encrypt-with-key).
# Storage requirements and limits: docs/migration-scope.md
chorctl repl add -u <user> -b <bucket> -f <from storage> -t <to storage> --sse copy

# Show one replication with its past runs
chorctl repl status -u <user> -b <bucket> -f <from storage> -t <to storage>

# Create a backup, see docs/backup-restore.md
chorctl repl add -u <user> -b <bucket> -f <source storage> -t <backup storage> --backup

# Copy a backup back to its source. Follow the progress with repl status.
# With --force, unfinished tasks of the backup are deleted.
chorctl repl restore -u <user> -b <bucket> -f <source storage> -t <backup storage>

# After the restore is done, continue the backup.
# With --force, a restore that is not finished is canceled, and failures are accepted.
chorctl repl end-restore -u <user> -b <bucket> -f <source storage> -t <backup storage>

# See all repl subcommands
chorctl repl --help
```

### Switch (change main storage after replication)
```shell
chorctl repl switch --help
```

### Routing
```shell
chorctl route --help
```

### Diff
```shell
chorctl diff --help
```

### Dynamic Credentials
```shell
chorctl set-user --help
```

For full command reference, run `chorctl <command> --help`.
