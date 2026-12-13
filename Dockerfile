# syntax=docker/dockerfile:1

# ============================================================================
# RedDB - Multi-stage Docker build
# ============================================================================
# Stage 1: Build release binaries with protobuf support
# Stage 2: distroless glibc runtime with non-root user
# ============================================================================

FROM rust:1.99-slim-bookworm AS builder

ARG DEBIAN_FRONTEND=noninteractive
ARG REDDB_CARGO_FEATURES=""

RUN apt-get update \
    && apt-get install -y --no-install-recommends protobuf-compiler curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy manifests first for layer caching
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY docs/legacy/spec/ docs/legacy/spec/

# Fetch dependencies before copying source so registry/git downloads stay cached
# without producing a dummy `red` binary in target/release.
RUN cargo fetch --locked

# Copy full source and build for real
COPY src/ src/

# Bookworm's loader supports packed ELF relative relocations on x86-64.
# opt-level=s keeps hot-loop vectorization fast while avoiding aggressive
# monomorphization bloat, keeping the source-built image comfortably below the
# Artifact Size Gate ceiling (GHCR release builds still use opt-level=3).
RUN CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="-C link-arg=-Wl,-z,pack-relative-relocs" \
    CARGO_PROFILE_RELEASE_OPT_LEVEL=s \
    cargo build --release --locked --bin red ${REDDB_CARGO_FEATURES:+--features ${REDDB_CARGO_FEATURES}} \
    && strip /app/target/release/red \
    && mkdir -p /image/data/red /image/etc/reddb \
    && touch /image/data/red/.keep /image/etc/reddb/.keep

# The S3 transport invokes curl. Keep its runtime dependencies out of local-only images.
RUN mkdir -p /image/transport && case ",$(echo "$REDDB_CARGO_FEATURES" | tr ' ' ',')," in \
    *,backend-s3,*) \
        mkdir -p /image/transport/usr/bin /image/transport/usr/lib && \
        cp /usr/bin/curl /image/transport/usr/bin/ && \
        ldd /usr/bin/curl | awk '$2 == "=>" && $3 ~ /^\// && $1 !~ /^(libc|libm|libpthread|libdl|libresolv|librt|libgcc_s)\.so/ {print $3}' \
        | xargs cp -L -t /image/transport/usr/lib/ ;; \
    esac

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime

COPY --from=builder /image/transport/ /

COPY --from=builder --chown=nonroot:nonroot /app/target/release/red /usr/local/bin/red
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
