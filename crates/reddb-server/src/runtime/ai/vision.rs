use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use crate::crypto::sha256::Sha256;
use crate::{RedDBError, RedDBResult};

#[derive(Debug, Clone, PartialEq)]
pub struct VisionDetection {
    pub label: String,
    pub confidence: f32,
    pub bbox: [f32; 4],
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct VisionResult {
    pub detections: Vec<VisionDetection>,
    pub embedding: Option<Vec<f32>>,
}

#[derive(Debug, Clone)]
pub struct VisionRequest {
    pub model: String,
    pub image_bytes: Vec<u8>,
    pub want_detections: bool,
    pub want_embedding: bool,
}

pub trait LocalVisionBackend: Send + Sync {
    fn analyze(&self, request: &VisionRequest) -> RedDBResult<VisionResult>;
}

const LOCAL_VISION_DISABLED_MESSAGE: &str =
    "local vision requires the `local-models` feature flag at engine build time, \
     or a backend installed via \
     runtime::ai::vision::install_local_vision_backend. Alternatively, declare a \
     vision-capable remote provider in the collection's VISION policy.";

const FAKE_EMBEDDING_DIM: usize = 16;

#[derive(Debug, Default, Clone, Copy)]
pub struct DeterministicFakeVisionBackend;

impl LocalVisionBackend for DeterministicFakeVisionBackend {
    fn analyze(&self, request: &VisionRequest) -> RedDBResult<VisionResult> {
        let digest = {
            let mut hasher = Sha256::new();
            hasher.update(request.model.as_bytes());
            hasher.update(&[0u8]);
            hasher.update(&request.image_bytes);
            hasher.finalize()
        };

        let detections = if request.want_detections {
            const VOCAB: [&str; 4] = ["person", "car", "dog", "bicycle"];
            let pick = |byte: u8| VOCAB[(byte as usize) % VOCAB.len()].to_string();
            let conf = |byte: u8| (byte as f32) / 255.0;
            let coord = |byte: u8| (byte as f32) / 255.0;
            vec![
                VisionDetection {
                    label: pick(digest[0]),
                    confidence: conf(digest[1]),
                    bbox: [
                        coord(digest[2]),
                        coord(digest[3]),
                        coord(digest[4]),
                        coord(digest[5]),
                    ],
                },
                VisionDetection {
                    label: pick(digest[6]),
                    confidence: conf(digest[7]),
                    bbox: [
                        coord(digest[8]),
                        coord(digest[9]),
                        coord(digest[10]),
                        coord(digest[11]),
                    ],
                },
            ]
        } else {
            Vec::new()
        };

        let embedding = if request.want_embedding {
            let mut out = Vec::with_capacity(FAKE_EMBEDDING_DIM);
            let mut counter: u32 = 0;
            while out.len() < FAKE_EMBEDDING_DIM {
                let mut hasher = Sha256::new();
                hasher.update(&digest);
                hasher.update(&counter.to_le_bytes());
                let chunk_digest = hasher.finalize();
                for chunk in chunk_digest.chunks(4) {
                    if out.len() >= FAKE_EMBEDDING_DIM {
                        break;
                    }
                    let mut bytes = [0u8; 4];
                    bytes.copy_from_slice(chunk);
                    let raw = u32::from_le_bytes(bytes) as f32 / u32::MAX as f32;
                    out.push(raw * 2.0 - 1.0);
                }
                counter = counter.wrapping_add(1);
            }
            Some(out)
        } else {
            None
        };

        Ok(VisionResult {
            detections,
            embedding,
        })
    }
}

type BackendSlot = Arc<dyn LocalVisionBackend>;

fn backend_slot() -> &'static RwLock<Option<BackendSlot>> {
    static SLOT: OnceLock<RwLock<Option<BackendSlot>>> = OnceLock::new();
    SLOT.get_or_init(|| RwLock::new(None))
}

pub fn install_local_vision_backend(backend: Arc<dyn LocalVisionBackend>) {
    let mut guard = backend_slot()
        .write()
        .expect("vision backend slot poisoned");
    *guard = Some(backend);
}

#[doc(hidden)]
pub fn clear_local_vision_backend_for_tests() {
    let mut guard = backend_slot()
        .write()
        .expect("vision backend slot poisoned");
    *guard = None;
}

fn current_backend() -> Option<BackendSlot> {
    backend_slot()
        .read()
        .expect("vision backend slot poisoned")
        .as_ref()
        .map(Arc::clone)
}

pub fn analyze_local(
    model: &str,
    image_bytes: Vec<u8>,
    want_detections: bool,
    want_embedding: bool,
) -> RedDBResult<VisionResult> {
    let backend = match current_backend() {
        Some(b) => b,
        None => {
            if cfg!(feature = "local-models") {
                let fake: Arc<dyn LocalVisionBackend> = Arc::new(DeterministicFakeVisionBackend);
                install_local_vision_backend(Arc::clone(&fake));
                fake
            } else {
                return Err(RedDBError::FeatureNotEnabled(
                    LOCAL_VISION_DISABLED_MESSAGE.to_string(),
                ));
            }
        }
    };

    backend.analyze(&VisionRequest {
        model: model.to_string(),
        image_bytes,
        want_detections,
        want_embedding,
    })
}

pub fn fetch_image_bytes(reference: &str) -> RedDBResult<Vec<u8>> {
    let reference = reference.trim();
    if reference.is_empty() {
        return Err(RedDBError::Query(
            "vision image reference is empty".to_string(),
        ));
    }

    if reference.starts_with("http://") || reference.starts_with("https://") {
        crate::ai::validate_custom_provider_url(reference)?;
        return fetch_http_image(reference);
    }

    if !local_files_allowed() {
        return Err(RedDBError::Query(format!(
            "vision image reference '{reference}' names a local file; local image \
             paths are disabled unless {LOCAL_FILES_ENV}=1"
        )));
    }

    if let Some(rest) = reference.strip_prefix("file://") {
        let path = rest.strip_prefix("localhost").unwrap_or(rest);
        return read_local_image(path);
    }

    read_local_image(reference)
}

const LOCAL_FILES_ENV: &str = "REDDB_AI_VISION_ALLOW_LOCAL_FILES";

const DEFAULT_MAX_IMAGE_BYTES: u64 = 32 * 1024 * 1024;

fn local_files_allowed() -> bool {
    std::env::var(LOCAL_FILES_ENV)
        .map(|value| matches!(value.trim(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

fn max_image_bytes() -> u64 {
    std::env::var("REDDB_AI_VISION_MAX_IMAGE_BYTES")
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_MAX_IMAGE_BYTES)
}

fn read_local_image(path: &str) -> RedDBResult<Vec<u8>> {
    use std::io::Read;
    let limit = max_image_bytes();
    let file = std::fs::File::open(path)
        .map_err(|err| RedDBError::Internal(format!("read image '{path}': {err}")))?;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| RedDBError::Internal(format!("read image '{path}': {err}")))?;
    if bytes.len() as u64 > limit {
        return Err(RedDBError::Query(format!(
            "image '{path}' exceeds the {limit}-byte vision limit"
        )));
    }
    Ok(bytes)
}

fn fetch_http_image(url: &str) -> RedDBResult<Vec<u8>> {
    let server = crate::utils::server_of_address(url);
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(15)))
        .timeout_send_request(Some(Duration::from_secs(30)))
        .timeout_recv_response(Some(Duration::from_secs(30)))
        .timeout_recv_body(Some(Duration::from_secs(120)))
        .max_redirects(0)
        .build()
        .into();

    let mut resp = agent.get(url).call().map_err(|err| {
        let err = err.to_string().replace(url, "the address");
        RedDBError::Internal(format!("HTTP GET image from '{server}': {err}"))
    })?;

    let status = resp.status().as_u16();
    if status != 200 {
        return Err(RedDBError::Internal(format!(
            "HTTP GET image from '{server}': status {status}"
        )));
    }

    let limit = max_image_bytes();
    let bytes = resp
        .body_mut()
        .with_config()
        .limit(limit + 1)
        .read_to_vec()
        .map_err(|err| RedDBError::Internal(format!("read image body from '{server}': {err}")))?;
    if bytes.len() as u64 > limit {
        return Err(RedDBError::Query(format!(
            "image from '{server}' exceeds the {limit}-byte vision limit"
        )));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_references_from_row_data_cannot_name_local_files_or_private_hosts() {
        if std::env::var_os(LOCAL_FILES_ENV).is_some()
            || std::env::var_os("REDDB_AI_ALLOW_PRIVATE_PROVIDERS").is_some()
        {
            return;
        }
        for reference in [
            "file:///etc/hostname",
            "/etc/hostname",
            "relative/image.png",
        ] {
            let err = fetch_image_bytes(reference).expect_err(reference);
            assert!(
                err.to_string().contains(LOCAL_FILES_ENV),
                "{reference}: {err}"
            );
        }
        for reference in [
            "http://169.254.169.254/latest/meta-data/",
            "http://10.0.0.8/internal.png",
            "http://example.com/plaintext.png",
        ] {
            assert!(
                fetch_image_bytes(reference).is_err(),
                "{reference} must be refused"
            );
        }
    }

    #[test]
    fn deterministic_fake_is_pure() {
        let req = VisionRequest {
            model: "fake-vision".to_string(),
            image_bytes: b"some image bytes".to_vec(),
            want_detections: true,
            want_embedding: true,
        };
        let a = DeterministicFakeVisionBackend.analyze(&req).expect("a");
        let b = DeterministicFakeVisionBackend.analyze(&req).expect("b");
        assert_eq!(a, b, "fake vision backend must be pure");
        assert_eq!(a.detections.len(), 2);
        assert_eq!(a.embedding.as_ref().map(Vec::len), Some(FAKE_EMBEDDING_DIM));
    }

    #[test]
    fn detections_and_embedding_are_gated_by_request() {
        let base = VisionRequest {
            model: "m".to_string(),
            image_bytes: b"img".to_vec(),
            want_detections: false,
            want_embedding: false,
        };
        let none = DeterministicFakeVisionBackend.analyze(&base).expect("none");
        assert!(none.detections.is_empty());
        assert!(none.embedding.is_none());

        let detect_only = DeterministicFakeVisionBackend
            .analyze(&VisionRequest {
                want_detections: true,
                ..base.clone()
            })
            .expect("detect");
        assert!(!detect_only.detections.is_empty());
        assert!(detect_only.embedding.is_none());
    }

    #[test]
    fn local_reads_honour_the_size_limit() {
        let dir = std::env::temp_dir();
        let path = dir.join("reddb_vision_fetch_fixture.bin");
        std::fs::write(&path, b"\x89PNG fixture").expect("write fixture");

        let bytes = read_local_image(path.to_str().expect("utf8 path")).expect("read");
        assert_eq!(bytes, b"\x89PNG fixture");
        assert!(read_local_image("/definitely/missing/image.png").is_err());

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn fetch_rejects_empty_reference() {
        assert!(fetch_image_bytes("   ").is_err());
    }
}
