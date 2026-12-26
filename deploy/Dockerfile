# syntax=docker/dockerfile:1
# The yggd server image. Build from the repository root:
#   docker build -f deploy/Dockerfile -t yggd .
FROM rust:1.98-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p yggd \
    && cp target/release/yggd /usr/local/bin/yggd

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /data --no-create-home ygg \
    && install -d -o ygg -g ygg /data
COPY --from=build /usr/local/bin/yggd /usr/local/bin/yggd
COPY LICENSE /usr/share/doc/yggd/LICENSE
USER ygg
WORKDIR /data
VOLUME /data
EXPOSE 7878
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s \
    CMD curl -fsS http://127.0.0.1:7878/healthz || exit 1
ENTRYPOINT ["yggd"]
CMD ["serve", "--config", "/etc/yggd/config.yaml"]
