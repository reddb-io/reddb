//! Monotonic query timing on the host that executes the shared operators.
#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) use std::time::Instant;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(crate) struct Instant(f64);

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = performance, js_name = now)]
    fn performance_now() -> f64;
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
impl Instant {
    pub(crate) fn now() -> Self {
        Self(performance_now())
    }

    pub(crate) fn elapsed(&self) -> std::time::Duration {
        std::time::Duration::from_secs_f64((performance_now() - self.0).max(0.0) / 1000.0)
    }
}

/// Wall-clock seconds for entity, embedding and cross-reference timestamps.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) fn current_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = Date, js_name = now)]
    fn date_now() -> f64;
}

/// JS uses milliseconds; persisted native entity timestamps use whole seconds.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[allow(clippy::cast_possible_truncation)] // Deliberately discard subsecond precision.
pub(crate) fn current_unix_secs() -> u64 {
    (date_now() / 1000.0) as u64
}

/// Native query clock: retain the server's pre-epoch/error fallback to zero.
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
#[allow(clippy::cast_possible_truncation)] // Preserve the native millisecond representation.
pub fn current_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Browser wall clock uses the same millisecond unit as native query scalars.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
#[allow(clippy::cast_possible_truncation)] // Date.now supplies integral Unix milliseconds.
pub fn current_unix_ms() -> i64 {
    date_now().max(0.0) as i64
}
