# syntax=docker/dockerfile:1

# ============================================================================
# RedDB - Multi-stage Docker build
# ============================================================================
# Stage 1: Build release binaries with protobuf support
# Stage 2: distroless glibc runtime with non-root user
# ============================================================================

# Keep this tag equal to rust-toolchain.toml.
FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS builder

ARG DEBIAN_FRONTEND=noninteractive
ARG REDDB_CARGO_FEATURES=""

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ARG TARGETARCH
ENV CARGO_HOME=/usr/local/cargo

COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY docs/legacy/spec/ docs/legacy/spec/
COPY src/ src/

# Cargo uses mtimes for local packages. Refresh inputs on cache misses so
# switching to an older checkout cannot reuse stale workspace binaries.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target,id=reddb-server-${TARGETARCH},sharing=locked \
    find crates src docs/legacy/spec -type f -exec touch {} + \
    && CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-Wl,-z,pack-relative-relocs" \
    CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
    cargo build --release --locked --bin red ${REDDB_CARGO_FEATURES:+--features ${REDDB_CARGO_FEATURES}} \
    && strip -o /red /app/target/release/red \
    && mkdir -p /image/data/red /image/etc/reddb \
    && touch /image/data/red/.keep /image/etc/reddb/.keep

FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f AS runtime

COPY --from=builder --chown=0:0 --chmod=0555 /red /usr/local/bin/red
COPY --from=builder --chown=nonroot:nonroot /image/data /data
COPY --from=builder --chown=nonroot:nonroot /image/etc/reddb /etc/reddb

WORKDIR /data
VOLUME /data
VOLUME /etc/reddb

# Wire (5050), gRPC/control-plane (55055), HTTP/Web (5000), optional TLS/extra (55555)
EXPOSE 5050 55055 5000 55555

ENV REDDB_DATA_PATH=/data/red/database.rdb
ENV REDDB_WIRE_BIND_ADDR=0.0.0.0:5050
ENV REDDB_GRPC_BIND_ADDR=0.0.0.0:55055
ENV REDDB_HTTP_BIND_ADDR=0.0.0.0:5000
ENV REDDB_VAULT=true
ENV REDDB_BOOTSTRAP_PRESET=production
# All listeners bind every interface, so the image requires durable
# authentication by default. First boot must receive REDDB_USERNAME,
# REDDB_PASSWORD, and REDDB_VAULT_PASSPHRASE (prefer their *_FILE forms).
# Certificate-backed bootstrap instead requires REDDB_BOOTSTRAP_CERT_OUT and
# the resulting certificate must be supplied through REDDB_CERTIFICATE_FILE.
# Set REDDB_NO_AUTH=true only for a throwaway, network-isolated container.
ENV REDDB_AUTH=true
ENV REDDB_REQUIRE_AUTH=true
ENV RUST_MIN_STACK=8388608

# Perf-parity config overlay — see docs/legacy/engine/perf-bench.md.
# RedDB self-heals the Tier A keys (durability.mode, concurrency.*,
# storage.wal.*, storage.bgwriter.*, storage.btree.lehman_yao) on
# first boot, so the image ships "opinionated by default" with no
# explicit ENV needed.
#
# To override a key on a running container:
#   docker run -e REDDB_DURABILITY_MODE=async -e REDDB_CONCURRENCY_LOCKING_ENABLED=true reddb
#
# To override via a mounted file instead:
#   docker run -v ./my-config.json:/etc/reddb/config.json reddb
# Format is JSON with dotted keys flattened: {"durability":{"mode":"async"}}
#
# REDDB_CONFIG_FILE overrides the default path if you need a non-standard
# location. Missing config files are treated as no-op overlays.

# Topology is intentionally not baked into the image. Use the same image for
# serverless, primary-replica, and cluster-shaped deployments; select the mode at
# runtime with REDDB_TOPOLOGY / REDDB_NODE_ROLE plus the REDDB_STORAGE_* envs.

# Topology is intentionally not baked into the image. Use the same image for
# serverless, primary-replica, and cluster-shaped deployments; select the mode at
# runtime with args plus REDDB_STORAGE_PRESET / REDDB_STORAGE_PROFILE.

# === Secrets via file mounts ====================================================
# DO NOT bake REDDB_CERTIFICATE / REDDB_PASSWORD into this image.
# Mount them at runtime via Docker/Swarm secrets, K8s Secret volumes, or any
# orchestrator-native secret store. The binary honours the *_FILE convention:
#
#   docker run -v ./cert.txt:/run/secrets/reddb_certificate:ro reddb \
#     # OR explicitly:
#     -e REDDB_CERTIFICATE_FILE=/run/secrets/reddb_certificate
#
# See examples/docker-compose.vault.yml for the canonical secure deploy.
# ===============================================================================

USER nonroot:nonroot

# PLAN.md (cloud-agnostic) Phase 1 — universal liveness probe.
# `/health/live` is the orchestrator-facing endpoint that every
# runtime (K8s, Docker, Fly, ECS, Nomad, systemd) understands. It
# returns 200 while the process is responsive, 503 only after
# Stopped. Cheap — no I/O.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/red", "health", "--http", "--bind", "127.0.0.1:5000"]

ENTRYPOINT ["/usr/local/bin/red"]
CMD ["server"]
