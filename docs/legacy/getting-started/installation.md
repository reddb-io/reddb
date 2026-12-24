# Installation

RedDB ships as a single executable called `red`.

That executable is the **`red` binary**, not the same thing as:

- the embedded Rust mode
- the wire binary protocol
- the binary `.rdb` file format

In JavaScript and TypeScript, use the `@reddb-io/sdk` driver package in application code and `@reddb-io/cli` only as the npm CLI launcher.

If you want the terminology first, read [Modes and Transports](/getting-started/modes-and-transports.md).

## Install from GitHub Releases

### Recommended: verified installer script

The installer resolves the correct GitHub Release asset for your platform,
downloads the release `SHA256SUMS` manifest, and refuses to install if the
selected binary does not match the published SHA-256 checksum:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash
```

Install a specific version:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --version v1.62.25
```

Install the prerelease channel:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --channel next
```

Change the install location:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --install-dir "$HOME/.local/bin"
```

Install under a prefix:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --prefix "$HOME/.local"
```

Install only the thin remote client:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --client-only
```

Remove the selected binary:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --uninstall
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash -s -- --client-only --uninstall
```

Verify:

```bash
red version
```

### Manual release download

If you want to manage the binary yourself, download the asset for your OS and architecture from:

`https://github.com/reddb-io/reddb/releases`

Then place `red` somewhere in your `PATH`:

```bash
chmod +x ./red
sudo install -m 0755 ./red /usr/local/bin/red
red version
```

## Runtime requirements

`red` is a self-contained binary — it does **not** require Rust, Node, a JVM, or any
RedDB-specific runtime to be installed. What it needs depends on which asset you use.

### Linux

Two Linux x86_64 assets are published per release:

| Asset | Runtime dependency | Use when |
|---|---|---|
| **`red-linux-x86_64-static`** | **None** — fully static (musl); runs on any Linux kernel | **Recommended.** Any distro old or new, containers, minimal/scratch images. |
| `red-linux-x86_64` | glibc ≥ the build runner's version (currently **2.39**) | Only on a recent distro (Ubuntu 24.04+, Debian 13+, Fedora 39+). |

The installer script prefers the **static** asset, and the npm packages pick the matching
libc variant (`-musl` on Alpine and other musl hosts), so you normally don't choose. If you download manually and hit:

```
red: /lib/x86_64-linux-gnu/libc.so.6: version `GLIBC_2.39' not found (required by red)
```

your host's glibc is older than the `red-linux-x86_64` build — switch to
**`red-linux-x86_64-static`**, which has no glibc dependency at all. Confirm a binary is
static with:

```bash
ldd ./red        # a static binary prints: "not a dynamic executable"
```

ARM Linux: `red-linux-aarch64-static` (static) or `red-linux-aarch64` (glibc).
For 32-bit ARM, build from source and set `REDDB_BIN` to that binary.

### macOS

Current releases have no file for macOS. [Build `red` yourself](#building-red-yourself),
also on Apple Silicon. To use it with the npm packages, set `REDDB_BIN` to that binary.

### Windows

`red-windows-x86_64.exe` is built with the MSVC toolchain and needs the Microsoft Visual
C++ runtime, present on current Windows. On a stripped-down image, install the
[VC++ redistributable](https://aka.ms/vs/17/release/vc_redist.x64.exe).

### Building `red` yourself

Building from source needs **Rust** and **`protoc`** (the Protocol Buffers compiler) on the
build host — these are *build-time only*, never runtime deps. For a fully static, runs-on-any-Linux
build, use the musl target (no openssl in the dependency tree, so it links cleanly):

```bash
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl --bin red
ldd target/x86_64-unknown-linux-musl/release/red   # → "not a dynamic executable"
```

## Install with `npx`

The `@reddb-io/cli` npm package installs the real `red` binary and forwards CLI arguments directly to it.

Run a command through `npx`:

```bash
npx @reddb-io/cli@latest version
```

Start an HTTP server through `npx`:

```bash
npx @reddb-io/cli@latest server --http --path ./data/reddb.rdb --bind 127.0.0.1:5000
```

If you use `pnpm`:

```bash
pnpm dlx @reddb-io/cli version
```

## Install the JavaScript / TypeScript driver

Use the `@reddb-io/sdk` package in app code:

```bash
pnpm add @reddb-io/sdk
```

```ts
import { connect } from '@reddb-io/sdk'

const db = await connect('memory://')
const result = await db.query('SELECT * FROM users LIMIT 10')
await db.close()
```

## Troubleshooting: `binary "red" not found` after `npm install @reddb-io/sdk`

`@reddb-io/sdk` and `@reddb-io/cli` run no install script and download nothing. The `red` binary arrives as a
per-platform package (`@reddb-io/red-<os>-<cpu>[-musl]`, e.g. `@reddb-io/red-linux-x64`) that your package
manager installs automatically because it is an `optionalDependency` matching your OS, CPU and libc.
`@reddb-io/client` is pure JavaScript and needs no binary at all.

If `connect()` says the binary was not found, the platform package was not installed. Common causes:

- **Optional dependencies were skipped** (`npm install --omit=optional`, `pnpm install --no-optional`, or a
  config that sets `optional=false`). Reinstall with optional dependencies enabled.
- **Your platform has no prebuilt package.** Supported: Linux x64/arm64 (glibc and musl) and Windows x64.
- **An old package manager** that ignores the `libc` field installs both Linux variants; that is harmless, the
  resolver tries the matching one first.

### Bring your own binary

The SDK consults `REDDB_BIN` before anything else, so this works on any platform:

```bash
curl -fsSL https://raw.githubusercontent.com/reddb-io/reddb/main/install.sh | bash
export REDDB_BIN="$(command -v red)"
```

### Env-var reference

| Variable                    | Effect                                                        |
|-----------------------------|---------------------------------------------------------------|
| `REDDB_BIN`                 | Runtime override consulted by `@reddb-io/sdk` and `@reddb-io/cli` before the installed platform package. |

## Build from source

RedDB requires Rust and `protoc`.

```bash
git clone https://github.com/reddb-io/reddb.git
cd reddb
cargo build --release --bin red
./target/release/red version
```

Install the built binary:

```bash
sudo install -m 0755 target/release/red /usr/local/bin/red
```

## Use as an embedded Rust dependency

For in-process usage, add `reddb-io` to your project:

```toml
[dependencies]
reddb-io = "1.0"
```

The crate publishes on crates.io as `reddb-io`; the in-code import path stays `use reddb::…`.

Optional feature flags:

| Feature | Description |
|:--------|:------------|
| `otel` | Enable OpenTelemetry scaffolding |
| `backend-s3` | Enable S3-compatible remote storage |
| `backend-turso` | Enable Turso/libSQL backend integration |
| `backend-d1` | Enable Cloudflare D1 backend integration |

Example:

```toml
[dependencies]
reddb-io = { version = "1.0", features = ["backend-s3", "otel"] }
```

## Docker

Prebuilt images are published to GHCR. If the package is private in your
environment, authenticate before pulling:

```bash
echo "$GITHUB_TOKEN" | docker login ghcr.io -u "$GITHUB_USER" --password-stdin
docker pull ghcr.io/reddb-io/reddb:latest
```

If you do not have GHCR access, build locally from the checkout instead.

Build the image locally:

```bash
docker build -t reddb .
```

Run it without a login, reachable only from your computer:

```bash
docker run --rm \
  -e REDDB_NO_AUTH=true \
  -p 127.0.0.1:5050:5050 \
  -p 127.0.0.1:55055:55055 \
  -p 127.0.0.1:5000:5000 \
  reddb
```

This serves RedWire on `5050`, gRPC on `55055` and HTTP on `5000`. To keep the data and use a
login, see [Docker](docker.md).

## Linux service install

```bash
sudo ./scripts/install-systemd-service.sh \
  --binary /usr/local/bin/red \
  --grpc \
  --path /var/lib/reddb/data.rdb \
  --bind 127.0.0.1:55055
```

## Next step

After installation, go to [Modes and Transports](/getting-started/modes-and-transports.md) to choose between embedded mode, the standalone `red` process, router, HTTP, gRPC, wire, and stdio bridge usage.
