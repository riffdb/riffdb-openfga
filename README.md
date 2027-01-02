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

### 2. Deploying the Bundled RiffDB Application

This repository ships a complete, locked RiffDB application tree at the
repository root (`riffdb.application.json`, `riffdb.application.lock.json`,
`riffdb/contract.riff`, and `riffdb/queries/*.riffq`). Before starting
`openfga-riffdb` against a `riffdbd` instance, deploy the bundled application
and provision its application role using `riffdb application deploy`:

```bash
riffdb \
  --endpoint https://riffdbd:7443 \
  --tls-trust-root /run/secrets/ca.pem \
  --database openfga \
  --credential-file /var/lib/riffdb/bootstrap/operator-openfga.credential \
  application deploy \
  ./riffdb.application.json \
  --lock ./riffdb.application.lock.json \
  --provision-role OpenFGAServerProduction \
  --credential-output /run/secrets/openfga-role.credential \
  --driver-socket /run/riffdb/openfga-driver.sock \
  --driver-config-output /run/secrets/openfga-driverd.toml \
  --driver-env-output /run/secrets/openfga-driver.env
```

#### How `--driver-env-output` maps to `openfga-riffdb`

`--driver-env-output` writes the exact public identity variables for the
deployed database and role (without embedding any bearer secret):

- `RIFFDB_DATABASE` -> `--riffdb-database` (also read from `OPENFGA_RIFFDB_DATABASE` or `RIFFDB_DATABASE`)
- `RIFFDB_REMOTE_HASH` -> `--riffdb-remote-identity-hash` (also read automatically from `OPENFGA_RIFFDB_REMOTE_IDENTITY_HASH`, `RIFFDB_REMOTE_IDENTITY_HASH`, or `RIFFDB_REMOTE_HASH`)
- `RIFFDB_ROLE`, `RIFFDB_ROLE_HASH`, `RIFFDB_MANIFEST_HASH`, `RIFFDB_CATALOG_HASH`, `RIFFDB_BUNDLE_HASH` -> optional explicit identity assertion flags below

Because `openfga-riffdb` compiles in `riffdbopenfga.DefaultIdentity` (the
role, manifest, catalog, and contract bundle hashes from this repository's
exact lock), you only need to supply the runtime socket, database (when
multi-database), and remote identity hash from `--driver-env-output`:

| Flag | Environment variables | Required? | Purpose |
|---|---|---|---|
| `--riffdb-socket` | `OPENFGA_RIFFDB_SOCKET`, `RIFFDB_DRIVER_SOCKET`, `RIFFDB_SOCKET` | **Required** | Local `riffdb-driverd` Unix socket path |
| `--riffdb-remote-identity-hash` | `OPENFGA_RIFFDB_REMOTE_IDENTITY_HASH`, `RIFFDB_REMOTE_IDENTITY_HASH`, `RIFFDB_REMOTE_HASH` | **Required** | Expected remote `riffdbd` identity SHA-256 (`RIFFDB_REMOTE_HASH` from `--driver-env-output`) |
| `--riffdb-database` | `OPENFGA_RIFFDB_DATABASE`, `RIFFDB_DATABASE` | **Required on multi-DB servers** (default `openfga`) | Target `[databases.<alias>]` alias on `riffdbd` |
| `--riffdb-role` | `OPENFGA_RIFFDB_ROLE`, `RIFFDB_ROLE` | Optional (compiled default) | Explicit role assertion override |
| `--riffdb-role-hash` | `OPENFGA_RIFFDB_ROLE_HASH`, `RIFFDB_ROLE_HASH` | Optional (compiled default) | Explicit role definition SHA-256 assertion |
| `--riffdb-catalog-hash` | `OPENFGA_RIFFDB_CATALOG_HASH`, `RIFFDB_CATALOG_HASH` | Optional (compiled default) | Explicit operation catalog SHA-256 assertion |
| `--riffdb-manifest-hash` | `OPENFGA_RIFFDB_MANIFEST_HASH`, `RIFFDB_MANIFEST_HASH` | Optional (compiled default) | Explicit application manifest SHA-256 assertion |
| `--riffdb-bundle-hash` | `OPENFGA_RIFFDB_BUNDLE_HASH`, `RIFFDB_BUNDLE_HASH` | Optional (compiled default) | Explicit contract bundle SHA-256 assertion |
| `--riffdb-tenant` | `OPENFGA_RIFFDB_TENANT`, `RIFFDB_TENANT` | Optional | Optional RiffDB tenant scope |
| `--riffdb-command-attempts` | `OPENFGA_RIFFDB_COMMAND_ATTEMPTS` | Optional (default `3`, range `1..=10`) | Bounded retry budget for idempotent commands |

#### Complete Multi-Database Example

When one `riffdbd` process hosts both an application database (for example
`todos`) and an `openfga` database (`[databases.todos]` and `[databases.openfga]`
in `riffdbd.toml`), deploy the OpenFGA application tree specifically to
`--database openfga`, start `riffdb-driverd` for the OpenFGA role credential,
and pass `RIFFDB_REMOTE_HASH` from `--driver-env-output` to `openfga-riffdb`:

```bash
# 1. Deploy the bundled OpenFGA application tree into the `openfga` database alias
riffdb \
  --endpoint https://riffdbd:7443 \
  --tls-trust-root /run/secrets/ca.pem \
  --database openfga \
  --credential-file /var/lib/riffdb/bootstrap/operator-openfga.credential \
  application deploy \
  ./riffdb.application.json \
  --lock ./riffdb.application.lock.json \
  --provision-role OpenFGAServerProduction \
  --credential-output /run/secrets/openfga-role.credential \
  --driver-socket /run/riffdb/openfga-driver.sock \
  --driver-config-output /run/secrets/openfga-driverd.toml \
  --driver-env-output /run/secrets/openfga-driver.env

# 2. Load the generated identity variables (including RIFFDB_REMOTE_HASH)
set -a
. /run/secrets/openfga-driver.env
set +a

# 3. Start openfga-riffdb against the `openfga` database via riffdb-driverd
./openfga-riffdb run \
  --riffdb-socket /run/riffdb/openfga-driver.sock \
  --riffdb-database openfga \
  --riffdb-remote-identity-hash "${RIFFDB_REMOTE_HASH}" \
  --authn-method preshared \
  --authn-preshared-keys secret-key-1
```

#### Reliable Cross-System Authorization Writes

When your application stores domain records in its own RiffDB database and
stores ownership or sharing tuples in OpenFGA, do **not** dual-write both
systems sequentially inside an HTTP handler—a crash between the two writes
leaves an inaccessible record or a dangling tuple. Follow RiffDB's
[Reliable Cross-System Authorization Writes](https://github.com/riffdb/riffdb/blob/main/docs/integrations/RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md)
cookbook to emit durable outbox intents atomically with entity mutations,
deliver OpenFGA tuples idempotently with automatic crash recovery, reconcile
missing tuples, and fence mutations against concurrent authorization changes.

### 3. Programmatic Go Embedding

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
