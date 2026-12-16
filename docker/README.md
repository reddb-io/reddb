# RedDB container builds

The default server stays on glibc. GHCR packages the GNU server and the static
musl client from the same release matrix. The client retains its command path
and arguments. The musl server is experimental. See the
[paired v1.61.1 benchmarks](../bench/results/server-libc-1.61.1/README.md)
for results and manual rerun instructions.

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
python3 scripts/test-container-data-path.py reddb:gnu
python3 scripts/test-container-data-path.py reddb:musl
```

Run the persistence tests as a non-root Linux user. Both servers use the same
entrypoint, UID, health check, authentication defaults and volume layout.
Mount writable data at `/data` and configuration at `/etc/reddb`. Executables
are root-owned and read-only. For builds from source, use the root Dockerfiles
with BuildKit. Warm builds can reuse Cargo downloads and external dependencies
on the same builder.

## Check published images

```sh
python3 scripts/check_images.py
python3 scripts/check_images.py ghcr.io/reddb-io/reddb:1.61.0 ghcr.io/reddb-io/reddb-client:1.61.0
```

Without arguments, the command checks both stable `latest` tags. The manual
**Published image sizes and vulnerabilities** workflow runs the same check.
There is no schedule. After publication, Actions checks the exact signed index
digest. A failing scan does not roll back published tags.

The release also measures the actual x86_64 static server artifact in `artifact-sizes.md`.\nThe summary lists the sum of compressed layer sizes for a cold pull and the
local Docker Engine size for each Linux manifest. Neither measures incremental
bandwidth when layers are shared. The local size warning defaults to 100 MiB
and honors `IMAGE_LIMIT_MIB`. The local `make image-size` target measures a
separate build from source.

Trivy scans the published platform digests for HIGH and CRITICAL vulnerabilities.
Findings or scanner errors fail the check. The scanner uses public registry
access and caches its database in the Docker volume `reddb-trivy-cache`.
Review the release SBOM and Rust dependency audit alongside these results,
especially for statically linked code.
