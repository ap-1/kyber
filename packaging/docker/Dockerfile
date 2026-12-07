# The official postgres image with kyber installed: CREATE EXTENSION kyber is run in POSTGRES_DB when the cluster is made, before Postgres 19 the cluster starts with wal_level = logical, and from Postgres 18, TLS, once turned on, agrees keys with ML-KEM first. Nothing else differs from the official image: its environment, port and volume are the same.
#
#   docker build -f packaging/docker/Dockerfile --build-arg PG_MAJOR=18 -t kyber-postgres:18 .
#   docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=postgres kyber-postgres:18
#
# PG_TAG is the official image's tag, PG_MAJOR by default; a major not yet released takes its candidate's, as 19rc2.
ARG PG_MAJOR=18
ARG PG_TAG=${PG_MAJOR}

FROM postgres:${PG_TAG} AS build
ARG PG_MAJOR
# pg_config, the headers and PGXS, without the clang and LLVM postgresql-server-dev asks for, which only build bitcode (with_llvm=no).
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends build-essential libpq-dev libssl-dev libkrb5-dev; \
    cd /tmp; \
    apt-get download "postgresql-server-dev-${PG_MAJOR}"; \
    dpkg -i --force-depends /tmp/postgresql-server-dev-*.deb
COPY extension /src/extension
RUN set -eux; \
    pg_config="/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"; \
    make -C /src/extension clean PG_CONFIG="$pg_config" with_llvm=no; \
    make -C /src/extension -j"$(nproc)" PG_CONFIG="$pg_config" with_llvm=no; \
    make -C /src/extension install PG_CONFIG="$pg_config" with_llvm=no DESTDIR=/out; \
    strip --strip-unneeded "/out$("$pg_config" --pkglibdir)/kyber.so"

FROM postgres:${PG_TAG}
ARG PG_MAJOR
COPY --from=build /out/ /
COPY packaging/docker/initdb-kyber.sh /docker-entrypoint-initdb.d/10-kyber.sh
# Postgres 19 turns logical WAL on by itself when the first live query needs it; before 19 the cluster has to start with it.
# Postgres 18's ssl_groups offers X25519 and P-256 alone by default; the image's OpenSSL 3.5 has the hybrid X25519MLKEM768 too, which Postgres 14 to 17 cannot offer.
RUN set -eux; \
    if [ "${PG_MAJOR}" -lt 19 ]; then \
      sed -ri "s/^#?wal_level = .*/wal_level = logical/" /usr/share/postgresql/postgresql.conf.sample; \
      grep -q "^wal_level = logical" /usr/share/postgresql/postgresql.conf.sample; \
    fi; \
    if [ "${PG_MAJOR}" -ge 18 ]; then \
      sed -ri "s/^#?ssl_groups = .*/ssl_groups = 'X25519MLKEM768:X25519:prime256v1'/" /usr/share/postgresql/postgresql.conf.sample; \
      grep -q "^ssl_groups = 'X25519MLKEM768:" /usr/share/postgresql/postgresql.conf.sample; \
    fi; \
    test -f "/usr/lib/postgresql/${PG_MAJOR}/lib/kyber.so"; \
    test -f "/usr/share/postgresql/${PG_MAJOR}/extension/kyber.control"
LABEL org.opencontainers.image.title="kyber-postgres" \
      org.opencontainers.image.description="PostgreSQL ${PG_MAJOR} with kyber, live queries for Postgres (preview)" \
      org.opencontainers.image.licenses="MIT AND PostgreSQL"
