# RiffDB OpenFGA datastore

A standalone Go implementation of OpenFGA's datastore interface backed by a
compiled RiffDB application.

Status: v0.4.1. The complete pinned OpenFGA datastore interface is implemented
and the official `storage/test.RunAllTests` suite passes against a real RiffDB
loopback service. Prebuilt `openfga-riffdb` standalone server binaries and a
multi-stage container image (`Dockerfile`) are included.

## Boundary

OpenFGA-specific contracts, generated bindings, protobuf mapping, error
mapping, and conformance tests live here. RiffDB remains application-neutral.
Every write dispatches a generated compiled command; every read dispatches a
generated named query. The adapter does not expose SQL, generic
CRUD, dynamic query text, or transaction callbacks.

The compatibility target is OpenFGA `v1.23.1`. OpenFGA's storage
interface is an internal server integration seam that can change between
releases, so upgrades are deliberate and tested rather than expressed as a
broad version range.

## Use

### 1. Prebuilt CLI & Docker Runner (`cmd/openfga-riffdb`)

Because upstream OpenFGA's `cmd/run` hardcodes its datastore switch (`memory`,
`postgres`, `mysql`, `sqlite`), this repository ships a drop-in OpenFGA server
binary (`cmd/openfga-riffdb`) and multi-stage `Dockerfile` that preserve the
full stock OpenFGA CLI and runtime surface while persisting to RiffDB:

- All ~70 stock `openfga run` flags, `OPENFGA_*` environment variables, and
  `config.yaml` configuration (`/etc/openfga`, `$HOME/.openfga`, `.`).
- Built-in authentication (`--authn-method=none|preshared|oidc`, including OIDC
  discovery, JWKS rotation, issuer aliases, audience/subject validation, and
  custom client ID claims).
- Prometheus `/metrics` (`--metrics-enabled`, `--metrics-addr`,
  `--metrics-enable-rpc-histograms`).
- Embedded OpenFGA Playground (`--playground-enabled`, `--playground-addr`).
- HTTP/REST `grpc-gateway` with CORS, `/healthz`, AuthZEN, and TLS certificate
  hot-reloading (`--grpc-tls-*`, `--http-tls-*`).
- OpenTelemetry OTLP trace exporting (`--trace-enabled`) and `pprof` profiler
  (`--profiler-enabled`).
- `openfga-riffdb validate-models` and `openfga-riffdb version` subcommands.
- Direct compatibility with `riffdb dev --run --go-runner-package cmd/openfga-riffdb`
  (`make run-dev`).

Build and run the standalone server binary or container:

```bash
# Build stripped binary (~32 MB, no SQL drivers or k8s client bloat)
make build
./openfga-riffdb run \
  --riffdb-socket /run/riffdb/driver.sock \
  --riffdb-remote-identity-hash <remote-sha256> \
  --authn-method preshared \
  --authn-preshared-keys secret-key-1

# Or build the distroless container image (/openfga-riffdb and /openfga symlink)
docker build -t openfga-riffdb .

# Or launch against a local RiffDB development instance in one command
make run-dev
```

### 2. Programmatic Go Embedding

When embedding in your own Go binary, use `riffdbopenfga.Connect` (or
`riffdbopenfga.DefaultIdentity`) so you do not need to manually copy the 6
compile-time SHA-256 hashes from `riffdb.application.lock.json`:

```go
session, err := riffdbopenfga.Connect(ctx, riffdbopenfga.ConnectConfig{
    SocketPath:         "/run/riffdb/driver.sock",
    Database:           "openfga-production",
    RemoteIdentityHash: remoteHash,
})
if err != nil {
    return err
}

datastore, err := riffdbopenfga.NewDatastore(riffdbopenfga.Config{
    Session:         session,
    CommandAttempts: 3,
    CloseSession:    true,
})
```

`Datastore` implements
`github.com/openfga/openfga/pkg/storage.OpenFGADatastore` and can be supplied
to an embedded OpenFGA server with `server.WithDatastore`.

The caller owns the session unless `CloseSession` is selected. Command retries
are bounded to 1 through 10 attempts. Public OpenFGA page sizes are accepted,
while each RiffDB query uses a finite internal page bound.

## Local development

RiffDB's Go runtime is pinned to the `v0.3.3` release. With the matching RiffDB
CLI available as `riffdb`:

```bash
make bootstrap
make check
make conformance
```

`make bootstrap` fetches `riffdb.dev/application@v0.3.3` from the signed RiffDB
GitHub release into `.cache/go-proxy` and resolves public dependencies through
the public Go proxy. `make conformance` launches the compiled application and runs the
official OpenFGA datastore suite through the real Go driver transport. No
global Go configuration is modified.

See [DESIGN.md](./DESIGN.md) for the semantic inventory and
[PLAN.md](./PLAN.md) for the implementation sequence and stop gates.


## RiffDB & OpenFGA compatibility CI

This adapter owns its RiffDB and upstream OpenFGA compatibility checks:

- **RiffDB compatibility (`.github/workflows/riffdb-compatibility.yml`)**: Pull
  requests compile the application sources and verify existing locks and
  generated artifacts against the full commit in `.github/riffdb-revision`.
  Scheduled checks use RiffDB `main`; manual dispatch accepts a full commit or
  `main`.
- **OpenFGA compatibility (`.github/workflows/openfga-compatibility.yml`)**:
  Weekly scheduled checks (Mondays 09:00 UTC) and manual dispatch resolve the
  latest upstream `openfga/openfga` release tag, report whether the repository
  pin in `config.go` is current or behind, and verify that the datastore
  surface, CLI runner (`openfga-riffdb`), unit suite, and authority checks
  compile and pass against that upstream tag.

### Upstream OpenFGA pin review & regular update process

- **Current pin status**: `v1.23.1` (`github.com/openfga/openfga v1.23.1` in
  `go.mod` and `OpenFGAVersion` in `config.go`), reviewed against upstream
  `openfga/openfga` releases (`v1.23.1` is the latest published release as of
  2027-01-01).
- **Cadence**: Review the weekly Monday `openfga-compatibility.yml` workflow
  summary (and trigger `workflow_dispatch` immediately for OpenFGA security
  advisories or minor releases).
- **Upgrade checklist** when a newer upstream OpenFGA release `<new-tag>` is
  published:
  1. Review upstream `openfga/openfga` release notes and diff changes to
     `pkg/storage.OpenFGADatastore`, `cmd/run` flags/env configuration, and
     `github.com/openfga/api/proto` or `github.com/openfga/language`.
  2. Trigger `.github/workflows/openfga-compatibility.yml` with
     `openfga_version=<new-tag>` (or run the same `go get` + `make build vet
     test authority` locally) to detect interface or flag drift early.
  3. Update the pin across `go.mod`, `go.sum`, `OpenFGAVersion` in `config.go`,
     `Version` in `internal/openfgarun/server.go`, and the compatibility target
     in `README.md`.
  4. Adapt any new `OpenFGADatastore` methods, error mappings, or `openfga run`
     flags—preserving the compiled-command / named-query boundary (never adding
     SQL or dynamic queries).
  5. Verify locally with `make check && make conformance` so the full upstream
     `storage/test.RunAllTests` suite and `openfga-riffdb` loopback integration
     pass against a live RiffDB instance.
  6. Cut a new `riffdb-openfga` release noting the updated OpenFGA pin.

To upgrade RiffDB, update the pin, migrate sources as needed, review the result
of `riffdb application lock --write`, and verify with `riffdb application check`.
Commit the pin and migration together in this repository.
