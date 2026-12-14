# Packaging

To try a release from the checked-out commit after `main` moves, pass its full SHA:

```sh
gh workflow run release.yml --ref main -f commit="$(git rev-parse HEAD)"
```

The workflow runs from `main`. The commit it builds and tags must be in that branch’s history and pass the matrix. Without `commit`, it builds the dispatch commit.

The release workflow publishes the artifacts: it calls `packages.yml`, then puts the `.deb` files, the PGXN zip, the packed kybersql and `SHA256SUMS` on a GitHub Release, pushes each major's image for amd64 and arm64 as one multi-arch image, stages kybersql on npm for a maintainer's two-factor approval, and uploads the zip to PGXN. It publishes only when dispatched on `main` with `publish`, after the `release` environment's reviewer approves; otherwise it is a dry run that publishes nothing. Where the images go is the repository variable `KYBER_IMAGE`, `ghcr.io/reylosql/kyber` by default.

## Artifacts

Pushing to `packaging` runs `packages.yml` alone. It builds and tests each artifact and keeps it in the run without publishing it.

| Artifact | Build | Checked by |
| --- | --- | --- |
| `kybersql-<version>.tgz`, the npm package: JavaScript and declarations in `dist/` | `cd kybersql && nub install && npm pack` | `test/readme.ts` (the README's examples, type-checked in a fresh project and run from the package) and `test/first-change.mjs` |
| `postgresql-<major>-kyber_<version>-1_<arch>.deb`, for PGDG's `postgresql-<major>`, 14 to 19, amd64 and arm64 | `packaging/pgdg.sh build <major>`, then `packaging/deb/build.sh <major>`, as root on Debian or Ubuntu | `test/deb-install.sh`, on Debian 12 and 13 and Ubuntu 22.04 and 24.04 |
| `kyber-postgres:<major>`, the official `postgres:<major>` image with kyber installed and created in `POSTGRES_DB`, `wal_level = logical` before 19, and from 18 `ssl_groups` that agrees TLS keys with ML-KEM first | `docker build -f packaging/docker/Dockerfile --build-arg PG_MAJOR=<major> -t kyber-postgres:<major> .` | `test/docker-check.sh` |
| `kyber-<version>.zip`, the PGXN release | `make -C extension dist` | PGXN's validator on `META.json`, and a build of the zip alone |

Every check ends the same way: `CREATE EXTENSION kyber`, then one live query from the packed `kybersql` to its first change. Postgres 19 is checked at its default `wal_level`.

kybersql runs on Node 18.18 and later in the 18 line, and 20.4 and later: the oldest releases with `Symbol.asyncDispose`, which `await using` on a live query needs. The workflow runs the driver's tests and the README's examples on 18.18.0, 20.4.0 and 22.0.0, and checks that 18.17.1 and 20.3.1, which have no `Symbol.asyncDispose`, fail only at `await using`.
