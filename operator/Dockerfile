# The build context is the root of the repository.
FROM --platform=$BUILDPLATFORM golang:1.27.5 AS builder

WORKDIR /build

COPY ./go.mod ./go.sum ./
COPY ./operator/go.mod ./operator/go.sum ./operator/
RUN cd operator && go mod download

COPY . .

ARG GIT_COMMIT='not set'
ARG GIT_TAG=development
ARG BUILD_DATE='not set'
ARG TARGETOS
ARG TARGETARCH
RUN cd operator && CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -ldflags="-X 'main.date=$BUILD_DATE' -X 'main.version=$GIT_TAG' -X 'main.commit=$GIT_COMMIT'" -o /build/chorus-operator ./cmd

FROM gcr.io/distroless/static:nonroot
USER nonroot:nonroot
WORKDIR /bin

COPY --chown=nonroot:nonroot --from=builder /build/chorus-operator chorus-operator

ENTRYPOINT ["chorus-operator"]
