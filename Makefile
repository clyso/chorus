GIT_COMMIT=$(shell git log -1 --format=%H)
GIT_TAG=$(shell git symbolic-ref -q --short HEAD || git describe --tags --exact-match)
BUILD_DATE=$(shell date -Is -u)

TEST_WAIT_SHORT=5s
TEST_WAIT_LONG=20s

# version of the Kubernetes API server used by the operator tests
ENVTEST_K8S_VERSION=1.37.0

.PHONY: all
all: chorus proxy worker chorctl bench operator

.PHONY: tidy
tidy:
	go mod tidy
	cd tools/chorctl; go mod tidy
	cd tools/bench; go mod tidy
	cd operator; go mod tidy

.PHONY: gen
gen:
	go generate ./...
	cd operator && go generate ./...
	cp operator/config/crd/bases/chorus.clyso.com_replications.yaml deploy/chorus/files/

.PHONY: vet
vet:
	go vet ./...
	cd operator && go vet ./...

.PHONY: fmt
fmt:
	go fmt ./...
	cd operator && go fmt ./...

.PHONY: imports
imports:
	go tool goimports -local github.com/clyso/chorus -w ./cmd
	go tool goimports -local github.com/clyso/chorus -w ./pkg
	go tool goimports -local github.com/clyso/chorus -w ./service
	go tool goimports -local github.com/clyso/chorus -w ./tools
	cd operator && go tool -modfile=../go.mod goimports -local github.com/clyso/chorus -w .

.PHONY: fieldalignment
fieldalignment:
	until go tool betteralign -apply ./pkg/... ./test/... ./cmd/... ; do :; done
	cd ./tools/chorctl && until go tool betteralign -apply ./... ; do :; done
	cd ./tools/bench && until go tool betteralign -apply ./... ; do :; done

.PHONY: lint
lint:
	go tool golangci-lint run
	cd operator && go tool -modfile=../go.mod golangci-lint run

.PHONY: vuln
vuln:
	./scripts/vuln-check.sh
	cd operator && ../scripts/vuln-check.sh

.PHONY: license-check
license-check:
	find . -name "*.go" ! -name "*_test.go" | xargs go tool addlicense -check -c 'Clyso GmbH' || (echo "Missing license headers (run make license-fix):"; exit 1)

.PHONY: license-fix
license-fix:
	find . -name "*.go" ! -name "*_test.go" | xargs go tool addlicense -c 'Clyso GmbH' || (echo "Missing license headers"; exit 1)

.PHONY: pretty
pretty: tidy gen fmt vet imports fieldalignment lint vuln license-check

.PHONY: mkdir-build
mkdir-build: 
	mkdir -p build

# This target matches all targets ending with `-bin` and allows to execute 
# common goals only once per project, instead of once per every binary.
# Means, formatting and linting would be executed once for whole repository.
# `:` is a no-op operator in shell.
%-bin: pretty mkdir-build
	:

.PHONY: chorus
chorus: chorus-bin
	go build -ldflags="-X 'main.date=$(BUILD_DATE)' -X 'main.version=$(GIT_TAG)' -X 'main.commit=$(GIT_COMMIT)'" -o build/chorus cmd/chorus/main.go

.PHONY: proxy
proxy: proxy-bin
	go build -ldflags="-X 'main.date=$(BUILD_DATE)' -X 'main.version=$(GIT_TAG)' -X 'main.commit=$(GIT_COMMIT)'" -o build/proxy cmd/proxy/main.go

.PHONY: worker
worker: worker-bin
	go build -ldflags="-X 'main.date=$(BUILD_DATE)' -X 'main.version=$(GIT_TAG)' -X 'main.commit=$(GIT_COMMIT)'" -o build/worker cmd/worker/main.go

.PHONY: chorctl
chorctl: chorctl-bin
	cd tools/chorctl; go build -ldflags="-X 'main.date=$(BUILD_DATE)' -X 'main.version=$(GIT_TAG)' -X 'main.commit=$(GIT_COMMIT)'" -o ../../build/chorctl main.go

.PHONY: bench
bench: bench-bin
	cd tools/bench; go build -ldflags="-X 'main.date=$(BUILD_DATE)' -X 'main.version=$(GIT_TAG)' -X 'main.commit=$(GIT_COMMIT)'" -o ../../build/bench main.go

.PHONY: operator
operator: operator-bin
	cd operator && go build -ldflags="-X 'main.date=$(BUILD_DATE)' -X 'main.version=$(GIT_TAG)' -X 'main.commit=$(GIT_COMMIT)'" -o ../build/operator ./cmd

.PHONY: test
test: pretty test-chorctl test-operator
	TEST_WAIT_SHORT=$(TEST_WAIT_SHORT) TEST_WAIT_LONG=$(TEST_WAIT_LONG) go test ./...

.PHONY: test-chorctl
test-chorctl:
	cd tools/chorctl && go test ./...

.PHONY: test-operator
test-operator:
	cd operator && assets="$$(go tool setup-envtest use $(ENVTEST_K8S_VERSION) -p path)" && KUBEBUILDER_ASSETS="$$assets" go test ./...

.PHONY: proto-gen
proto-gen:
	cd proto; go tool buf generate --template "buf.gen.yaml" --config "buf.yaml"

.PHONY: clean
clean:
	rm -rf build/
