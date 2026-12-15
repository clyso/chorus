# Chorus Worker

Processes replication tasks from [Asynq](https://github.com/hibiken/asynq) work queue.
Hosts management [gRPC](../../proto/chorus/chorus.proto) API on port `:9670` and [REST](../../proto/gen/openapi/chorus/chorus.swagger.json) API on port `:9671`.

## Usage

Set storage and Redis credentials in [config.yaml](./config.yaml) and run.

The config file contains commented examples for S3, Swift (requires `authURL` and Keystone credentials) and dynamic credentials.

## Configuration

See [config.yaml](./config.yaml) for all options with examples.

- `storage.storages` - S3 and Swift storage definitions with credentials or a `credentialProvider` name
- `credentialProviders` - [named Redis, Vault and filesystem providers](../../docs/dynamic-creds.md#credential-providers) for individual storages
- `storage.dynamicCredentials` - legacy Redis credentials for storages without a named provider
- `api.enabled` - enable management API (required for chorctl)
- `concurrency` - max parallel replication tasks

See [dynamic credentials](../../docs/dynamic-creds.md) for setup, migration and rotation.
