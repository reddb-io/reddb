use super::{AiHttpMethod, AiHttpRequest, AiHttpResponse, Duration, TransportAttemptError};

#[link(wasm_import_module = "reddb_host")]
extern "C" {
    fn ai_http_send(request: *const u8, len: usize, timeout_ms: u32, response_len: *mut u32)
        -> i32;
    fn ai_http_read(buffer: *mut u8, len: usize);
    fn ai_retry_wait(delay_ms: f64);
}

pub(super) fn wait(delay: Duration) {
    // The host parks only this database's dedicated worker.
    unsafe { ai_retry_wait(delay.as_secs_f64() * 1000.0) }
}

pub(super) fn send(
    request: AiHttpRequest,
    timeout: Duration,
) -> Result<AiHttpResponse, TransportAttemptError> {
    let method = match request.method {
        AiHttpMethod::Get => "GET",
        AiHttpMethod::Post => "POST",
    };
    let descriptor = ::serde_json::to_vec(&(method, request.url, request.headers, request.body))
        .expect("invariant: provider request contains only JSON strings and arrays");
    let timeout_ms = u32::try_from(timeout.as_millis())
        .unwrap_or(u32::MAX)
        .max(1);
    let mut length = 0;
    // The host reads the descriptor during this call and retains one bounded
    // response until ai_http_read. The worker serializes all database calls.
    let status = unsafe {
        ai_http_send(
            descriptor.as_ptr(),
            descriptor.len(),
            timeout_ms,
            &mut length,
        )
    };
    if !(100..=599).contains(&status) || length > 10 * 1024 * 1024 {
        return Err(TransportAttemptError {
            retryable: status == 0,
            message: match status {
                -1 => "browser provider requests are disabled",
                -2 => "provider response exceeds 10 MiB",
                _ => "browser provider request failed or timed out",
            }
            .into(),
        });
    }
    let mut bytes = vec![0; length as usize];
    unsafe { ai_http_read(bytes.as_mut_ptr(), bytes.len()) }
    let body = String::from_utf8(bytes).map_err(|_| TransportAttemptError {
        retryable: false,
        message: "provider response is not UTF-8".into(),
    })?;
    Ok(AiHttpResponse {
        status_code: status as u16,
        body,
        attempt_count: 1,
        total_wait_ms: 0,
    })
}
