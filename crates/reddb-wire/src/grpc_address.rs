//! The address of a gRPC server as a person writes it.

/// `address` as the `http://` or `https://` address that the gRPC transport
/// takes. `host:port` stands for a connection without encryption.
///
/// Any other scheme is an error, because the transport takes only these two.
pub fn grpc_endpoint(address: &str) -> Result<String, String> {
    let address = address.trim();
    if address.is_empty() {
        return Err("the server address is empty".into());
    }
    let Some((scheme, host)) = address.split_once("://") else {
        return Ok(format!("http://{address}"));
    };
    match scheme.to_ascii_lowercase().as_str() {
        "http" | "grpc" => Ok(format!("http://{host}")),
        "https" | "grpcs" => Ok(format!("https://{host}")),
        _ => Err(format!(
            "`{scheme}://` can't be used here: this connection uses gRPC, so write \
             `grpc://host:port` or `host:port`"
        )),
    }
}

/// Largest gRPC message that RedDB's servers and clients accept, and that a
/// server sends. Bulk inserts ride on this, so it is generous, but it is no
/// longer 256 MiB: that let one request pin a quarter gigabyte of decoded
/// protobuf per stream before any handler ran. Override with
/// `REDDB_GRPC_MAX_MESSAGE_BYTES`; a malformed value keeps the default.
pub fn grpc_max_message_bytes() -> usize {
    const DEFAULT: usize = 32 * 1024 * 1024;
    std::env::var("REDDB_GRPC_MAX_MESSAGE_BYTES")
        .ok()
        .and_then(|raw| raw.trim().parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT)
}

#[cfg(test)]
mod tests {
    use super::grpc_endpoint;

    #[test]
    fn a_scheme_never_becomes_the_host() {
        for (address, endpoint) in [
            ("db:55055", "http://db:55055"),
            (" db:55055 ", "http://db:55055"),
            ("httpserver:55055", "http://httpserver:55055"),
            ("[::1]:55055", "http://[::1]:55055"),
            ("http://db:55055", "http://db:55055"),
            ("HTTP://db:55055", "http://db:55055"),
            ("http://db:55055/", "http://db:55055/"),
            ("http://db:55055?a=1", "http://db:55055?a=1"),
            ("db:55055?a=1", "http://db:55055?a=1"),
            ("grpc://db:55055", "http://db:55055"),
            ("https://db:55055", "https://db:55055"),
            ("HTTPS://db:55055", "https://db:55055"),
            ("GRPCS://db:55055", "https://db:55055"),
        ] {
            assert_eq!(grpc_endpoint(address).as_deref(), Ok(endpoint));
        }
        for address in [
            "",
            " ",
            "red://db:5050",
            "reds://db:5050",
            "wss://db",
            "://db:55055",
        ] {
            assert!(grpc_endpoint(address).is_err(), "{address}");
        }
        // The address can hold a password.
        let refusal = grpc_endpoint("reds://user:secret@db:5050").unwrap_err();
        assert!(!refusal.contains("secret"), "{refusal}");
    }
}
