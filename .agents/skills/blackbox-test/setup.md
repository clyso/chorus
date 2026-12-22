# Setup

Run from the root of the repo or worktree under test. Shell variables may not survive between commands: write the folder path out.

## All personas

```bash
T=$(mktemp -d "$HOME/chorus-blackbox.XXXXXX")
mkdir "$T/bin"
(cd tools/chorctl && go build -o "$T/bin/chorctl" .)
touch "$T/findings.md"
```

The folder is in the home directory because Docker VMs such as colima do not share the system temp folder, and config files mounted from there turn into empty directories.

Never copy source code, `AGENTS.md`, `docs/data-model.md`, `docs/swift-agent/` or tests to the folder.

Check that the ports are free: 9669-9672, plus 9680 and 9681 for standalone, or 9001, 9002 and 8080 for compose. If one is busy, ask the user. Do not stop the process that uses it.

## User: standalone

```bash
go build -o "$T/bin/chorus" ./cmd/chorus
tar -cf - README.md docs/*.md service/*/README.md tools/chorctl/README.md proto/chorus \
  proto/gen/openapi/chorus/chorus.swagger.json | tar -xf - -C "$T"
rm "$T/docs/data-model.md"
cp .agents/skills/blackbox-test/user.md "$T/BRIEF.md"
```

## Ops: docker compose

Copy the docs as for the user, without the `chorus` binary and with `ops.md` as the brief. Then build the images and copy the example:

```bash
docker build -t chorus-blackbox/worker:test --build-arg SERVICE=worker .
docker build -t chorus-blackbox/proxy:test --build-arg SERVICE=proxy .
docker build -t chorus-blackbox/fake-s3:test -f docker-compose/FakeS3Dockerfile docker-compose
cp -R docker-compose "$T/"
rm "$T/docker-compose/FakeS3Dockerfile"
echo "COMPOSE_PROJECT_NAME=chorus-blackbox" > "$T/docker-compose/.env"
```

In the copied `docker-compose.yml`, replace every `build:` block with the matching `image:`. Remove `web-ui`, unless the UI is under test: then build it from `ui/` too. Check the file with `docker compose -f "$T/docker-compose/docker-compose.yml" --profile fake --profile proxy config`.

Clean up with `docker compose -f "$T/docker-compose/docker-compose.yml" --profile fake --profile proxy down -v --remove-orphans`, check that no container, volume or network of the project is left, then remove the three images.

## Ops: k8s

**Stop and ask the user first, every time**, even if a cluster is already configured. Check which of `kubectl`, `helm`, `k3d`, `kind`, `minikube` and `limactl` are installed and which clusters exist. Suggest a new local cluster made with an installed tool, and wait for the answer. If a tool is missing, ask the user to install it. Use an existing cluster only if the user names it.

After the user agrees:

1. Create the cluster, or use the one the user named. Creating one may switch the user's current kubectl context: switch it back.
2. Write a kubeconfig with only this cluster to the folder: `kubectl --context <context> config view --minify --flatten > "$T/kubeconfig"`. Use it for every command below.
3. Build the three images as for compose and load them into the cluster (`k3d image import`, `kind load docker-image`, `minikube image load`).
4. Create a namespace for the test. Run two fake S3 storages there, `fake-s3-main` and `fake-s3-follower`, from the fake S3 image. They listen on port 9000, keep data in memory and accept any keys.
5. Copy only the chart and the docs it links to:

```bash
tar -cf - deploy/chorus docs/credential-aliases.md tools/chorctl/README.md | tar -xf - -C "$T"
cp .agents/skills/blackbox-test/ops.md "$T/BRIEF.md"
```

6. Write `$T/ENVIRONMENT.md` with what an operator would know: the kubeconfig path, the namespace, the image repositories and tag, and the storage addresses and keys. No chart values or install commands.

Clean up by deleting the cluster you created. In a cluster of the user, delete only the test namespace.
