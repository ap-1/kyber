# CloudNativePG ImageVolume extension image for kyber (PostgreSQL 18+).
# Follows the directory layout CloudNativePG mounts at /extensions/<name>:
#   /lib/kyber.so
#   /share/extension/kyber.control
#   /share/extension/kyber--*.sql
#   /licenses/kyber/copyright
#
# Built on Debian 12 (bookworm) against PGDG headers so one image per Postgres
# major runs on both Debian 12 (bookworm) and Debian 13 (trixie) operand images.
#
#   docker build -f packaging/cnpg/Dockerfile --build-arg PG_MAJOR=18 -t kyber-cnpg:18 .
ARG PG_MAJOR=18
ARG BUILD_IMAGE=debian:12

FROM ${BUILD_IMAGE} AS build
ARG PG_MAJOR
COPY packaging/pgdg.sh /tmp/pgdg.sh
RUN bash /tmp/pgdg.sh build "${PG_MAJOR}"
COPY extension /src/extension
RUN set -eux; \
    pg_config="/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config"; \
    make -C /src/extension clean PG_CONFIG="$pg_config" with_llvm=no; \
    make -C /src/extension -j"$(nproc)" PG_CONFIG="$pg_config" with_llvm=no; \
    make -C /src/extension install PG_CONFIG="$pg_config" with_llvm=no DESTDIR=/stage; \
    install -d /out/lib /out/share/extension /out/licenses/kyber; \
    cp "/stage$("$pg_config" --pkglibdir)/kyber.so" /out/lib/; \
    strip --strip-unneeded /out/lib/kyber.so; \
    cp "/stage$("$pg_config" --sharedir)/extension"/kyber.control \
       "/stage$("$pg_config" --sharedir)/extension"/kyber--*.sql \
       /out/share/extension/
COPY packaging/pgdg/debian/copyright /out/licenses/kyber/copyright

FROM scratch
ARG PG_MAJOR
COPY --from=build /out/ /
USER 65532:65532
LABEL org.opencontainers.image.title="kyber-cnpg" \
      org.opencontainers.image.description="CloudNativePG ImageVolume extension image for kyber (PostgreSQL ${PG_MAJOR})" \
      org.opencontainers.image.licenses="MIT"
