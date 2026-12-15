# Packaging

Run a release build from any commit already on `main` by passing its full SHA (omitting `commit` builds `main`'s tip):

```sh
gh workflow run release.yml --ref main -f commit="$(git rev-parse HEAD)"
```

The commit must be in `main`'s history and pass the test matrix. By default `release.yml` runs as a dry run; it publishes only when dispatched on `main` with `publish` and approved in the `release` environment:

- Runs `packages.yml` to build and verify every artifact.
- Uploads `.deb` packages, the PGXN zip, the packed `kybersql` tarball, and `SHA256SUMS` to a GitHub Release.
- Pushes multi-arch (`amd64` + `arm64`) Docker images to `KYBER_IMAGE` (`ghcr.io/reylosql/kyber` by default) and CloudNativePG `ImageVolume` extension images to `${KYBER_IMAGE}-cnpg` (`ghcr.io/reylosql/kyber-cnpg`).
- Stages `kybersql` on npm for maintainer 2FA approval and uploads the zip to PGXN.

## Artifacts

Pushing to the `packaging` branch runs `packages.yml` alone, building and testing all artifacts without publishing:

| Artifact | Build | Checked by |
| --- | --- | --- |
| `kybersql-<version>.tgz` (npm package with JS + `.d.ts` in `dist/`) | `cd kybersql && nub install && npm pack` | `test/readme.ts` (type-checks and runs README examples in a fresh project) and `test/first-change.mjs` |
| `postgresql-<major>-kyber_<version>-1_<arch>.deb` (PGDG 14–19, `amd64`/`arm64`) | `packaging/pgdg.sh build <major>`, then `packaging/deb/build.sh <major>` (root on Debian/Ubuntu) | `test/deb-install.sh` on Debian 12/13 and Ubuntu 22.04/24.04 |
| `kyber_<version>-1.dsc` (PGDG Debian source package, PG 14+) | `packaging/pgdg/build-source.sh` (Debian/Ubuntu with `postgresql-server-dev-all`) | `dpkg-buildpackage`, `pg_buildext installcheck`, and `lintian` on Debian 13 |
| `kyber-postgres:<major>` (`postgres:<major>` with Kyber installed, `wal_level = logical` on 14–18, ML-KEM `ssl_groups` on 18+) | `docker build -f packaging/docker/Dockerfile --build-arg PG_MAJOR=<major> -t kyber-postgres:<major> .` | `test/docker-check.sh` |
| `kyber-cnpg:<major>` (CloudNativePG `ImageVolume` OCI extension image for PG 18–19) | `docker build -f packaging/cnpg/Dockerfile --build-arg PG_MAJOR=<major> -t kyber-cnpg:<major> .` | `test/cnpg-check.sh` (mounted read-only at `/extensions/kyber`, default and preloaded) |
| `kyber-<version>.zip` (PGXN release) | `make -C extension dist` | PGXN `META.json` validator + standalone zip build |

Every check ends with `CREATE EXTENSION kyber` and one live query from the packed `kybersql` package through its first change (Postgres 19 tested at default `wal_level`).

## CloudNativePG ImageVolume usage

On CloudNativePG 1.27+ with PostgreSQL 18+ and Kubernetes `ImageVolume`, attach `ghcr.io/reylosql/kyber-cnpg:<major>` to your `Cluster` resource (add `shared_preload_libraries: ["kyber"]` only if you need loss windows, expiry, coalesced writes, or tracked unlogged tables):

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: app-db
spec:
  imageName: ghcr.io/cloudnative-pg/postgresql:18-minimal-trixie
  instances: 1
  storage:
    size: 1Gi
  postgresql:
    parameters:
      wal_level: logical # omit on PostgreSQL 19+
    extensions:
      - name: kyber
        image:
          reference: ghcr.io/reylosql/kyber-cnpg:18
```

Then enable Kyber in a `Database` resource (or with `CREATE EXTENSION kyber`).

`kybersql` targets Node 18.18+ (18 line) and 20.4+ — the first versions supporting `Symbol.asyncDispose` for `await using`. CI tests Node 18.18.0, 20.4.0, and 22.0.0, and verifies that 18.17.1 and 20.3.1 fail only at `await using`.
