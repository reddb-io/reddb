# RedDB container builds

The published server and client images package static musl binaries from the
release matrix on `distroless/static`. That base has no libc or OpenSSL
packages, so vulnerabilities in the Debian ones do not reach these images.
`Dockerfile.release` builds the same server on glibc for comparisons.

## Static and glibc servers

On the v1.62.23 release binaries, static musl changed these results relative to
glibc (median of 12 paired blocks per architecture):

| Measurement | AMD64 | ARM64 |
| --- | ---: | ---: |
| Inserts/s, 1 connection | -2.8% | +0.5% |
| Point reads/s, 1 connection | -4.1% | +1.6% |
| Point reads/s, 4 connections | -1.4% | +0.7% |
| 90% reads, 10% inserts, 4 connections | -1.7% | +0.6% |
| Server CPU time | +10.9% | -3.9% |
| Peak memory | -3.2% | -5.0% |

All 72 restarts kept the expected rows. TLS, authentication, replication and
large datasets were not measured. [This run](https://github.com/reddb-io/reddb/actions/runs/51144503614)
used the method described in the
[v1.61.1 comparison](https://github.com/reddb-io/reddb/blob/a125f50845650ce0dd3e9c05cf9833da17a5a037/bench/results/server-libc-1.61.1/README.md), which
favored glibc by a wider margin. Repeat it with
`gh workflow run ci.yml -f server_libc=true`.

## Compare release builds

From the repository root, stage binaries from the same verified release.
For Linux arm64 use `aarch64` and `arm64` in place of `x86_64` and `amd64`.
Run these commands on a matching native host for performance comparisons.

```sh
mkdir -p docker-bin/amd64
cp red-linux-x86_64 docker-bin/amd64/red
cp red-linux-x86_64-static docker-bin/amd64/red-static
cp red_client-linux-x86_64-static docker-bin/amd64/red_client
docker build -f docker/Dockerfile.release -t reddb:gnu .
docker build -f docker/Dockerfile.musl -t reddb:musl .
docker build -f docker/Dockerfile.client.release -t reddb:client .
python3 tests/system/test-container-data-path.py reddb:gnu
python3 tests/system/test-container-data-path.py reddb:musl
```

Run the persistence tests as a non-root Linux user. Both servers use the same
entrypoint, UID, health check, authentication defaults and volume layout.
Mount writable data at `/data` and configuration at `/etc/reddb`. Executables
are root-owned and read-only. For builds from source, use the root Dockerfiles
with BuildKit. Warm builds can reuse Cargo downloads and external dependencies
on the same builder.

## Check published images

```sh
python3 scripts/ci/check_images.py
python3 scripts/ci/check_images.py ghcr.io/reddb-io/reddb:1.61.0 ghcr.io/reddb-io/reddb-client:1.61.0
```

Without arguments, the command checks both stable `latest` tags. The manual
**Published image sizes and vulnerabilities** workflow runs the same check.
There is no schedule.

A release pushes each image as `candidate-<commit>` and scans that exact digest
on every platform. The server candidate must also boot and keep its data across
a restart. Only then does Actions sign the digest and point the version and
`latest` tags to it. A failed check leaves those tags where they were. The
candidate tag stays in GHCR for investigation and is not a supported release.

A `build_only=true` release run does the same boot test and scans before the
release is tagged, on images built and kept on the runner. To scan local images
yourself, name the platform each file must contain:

```sh
docker buildx build --platform linux/amd64 --provenance=false \
  -f docker/Dockerfile.musl --output type=docker,dest=server.tar .
python3 scripts/ci/check_images.py linux/amd64=server.tar
```

The release also measures the actual x86_64 static server artifact in `artifact-sizes.md`.
The summary lists the sum of compressed layer sizes for a cold pull and the
local Docker Engine size for each Linux manifest. Neither measures incremental
bandwidth when layers are shared. The local size warning defaults to 100 MiB
and honors `IMAGE_LIMIT_MIB`. The local `make image-size` target measures a
separate build from source.

Trivy scans the published platform digests for HIGH and CRITICAL vulnerabilities.
Findings or scanner errors fail the check. The scanner uses public registry
access and caches its database in the Docker volume `reddb-trivy-cache`.
Review the release SBOM and Rust dependency audit alongside these results,
especially for statically linked code.
