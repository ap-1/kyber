# A stand-in for the host that runs Draw: systemd as PID 1, Node at /opt/node, nothing else. The database it reaches
# is the stand-in on the machine running the test (deploy/standin.ts), through host.docker.internal.
FROM debian:trixie-slim
RUN apt-get update \
  && apt-get install -y --no-install-recommends systemd systemd-sysv dbus curl ca-certificates xz-utils procps util-linux sudo \
  && rm -rf /var/lib/apt/lists/*
ARG NODE_VERSION=24.24.0
RUN arch=$(dpkg --print-architecture | sed 's/amd64/x64/') \
  && curl -fsSL "https://nodejs.org/dist/v$NODE_VERSION/node-v$NODE_VERSION-linux-$arch.tar.xz" | tar -xJ -C /opt \
  && mv "/opt/node-v$NODE_VERSION-linux-$arch" /opt/node
STOPSIGNAL SIGRTMIN+3
CMD ["/sbin/init"]
