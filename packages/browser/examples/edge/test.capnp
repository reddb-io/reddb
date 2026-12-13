using Workerd = import "/workerd/workerd.capnp";

const tests :Workerd.Config = (
  services = [
    (name = "main", worker = (
      compatibilityDate = "2026-01-01",
      modules = [
        (name = "worker.js", esModule = embed "worker.js"),
        (name = "@reddb-io/browser/portable", esModule = embed "../../src/portable.js"),
        (name = "@reddb-io/browser/wasm/embedded-host.js", esModule = embed "../../src/wasm/embedded-host.js"),
        (name = "@reddb-io/browser/wasm/embedded-driver.js", esModule = embed "../../src/wasm/embedded-driver.js"),
        (name = "@reddb-io/browser/engine.wasm", wasm = embed "../../src/wasm/reddb_ffi.wasm")
      ]
    )),
    (name = "internet", network = (allow = []))
  ]
);
