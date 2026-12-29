#![allow(dead_code)]

use insta::internals::SettingsBindDropGuard;
use insta::Settings;

pub const TOKEN_PLACEHOLDER: &str = "<TOKEN-REDACTED>";

pub const JWT_PLACEHOLDER: &str = "<JWT-REDACTED>";

pub const BEARER_PLACEHOLDER: &str = "Bearer <REDACTED>";

pub const PARAM_PLACEHOLDER: &str = "<REDACTED>";

const JWT_PATTERN: &str = r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+";

const BEARER_PATTERN: &str = r"(?i)Bearer\s+[A-Za-z0-9._\-+/=]+";

const PARAM_PATTERN: &str = r"(?i)(?P<sep>[?&])(?P<name>token|cert|key|ca)=[^&#\s]+";

const API_KEY_PATTERN: &str = r"(?:sk|rs|reddb)_[A-Za-z0-9_]{16,}";

pub fn settings_with_redactions() -> Settings {
    let mut settings = Settings::clone_current();

    settings.add_filter(JWT_PATTERN, JWT_PLACEHOLDER);
    settings.add_filter(BEARER_PATTERN, BEARER_PLACEHOLDER);
    settings.add_filter(
        PARAM_PATTERN,
        format!("$sep$name={}", PARAM_PLACEHOLDER).as_str(),
    );
    settings.add_filter(API_KEY_PATTERN, TOKEN_PLACEHOLDER);

    settings
}

#[must_use = "drop the guard at the end of the test scope"]
pub fn install_redactions() -> SettingsBindDropGuard {
    settings_with_redactions().bind_to_scope()
}

pub fn redact(input: &str) -> String {
    use regex::Regex;
    let mut out = input.to_string();

    let jwt = Regex::new(JWT_PATTERN).expect("jwt regex compiles");
    out = jwt.replace_all(&out, JWT_PLACEHOLDER).into_owned();

    let bearer = Regex::new(BEARER_PATTERN).expect("bearer regex compiles");
    out = bearer.replace_all(&out, BEARER_PLACEHOLDER).into_owned();

    let param = Regex::new(PARAM_PATTERN).expect("param regex compiles");
    let param_replacement = format!("$sep$name={}", PARAM_PLACEHOLDER);
    out = param
        .replace_all(&out, param_replacement.as_str())
        .into_owned();

    let api = Regex::new(API_KEY_PATTERN).expect("api-key regex compiles");
    out = api.replace_all(&out, TOKEN_PLACEHOLDER).into_owned();

    out
}

pub fn find_unmasked_secrets(s: &str) -> Vec<UnmaskedHit> {
    use regex::Regex;
    let patterns: &[(&str, &str)] = &[
        ("jwt", JWT_PATTERN),
        ("bearer", BEARER_PATTERN),
        ("conn-string-credential-param", PARAM_PATTERN),
        ("api-key", API_KEY_PATTERN),
    ];

    let mut hits = Vec::new();
    for (label, pat) in patterns {
        let re = Regex::new(pat).expect("redactor regex compiles");
        for m in re.find_iter(s) {
            if is_known_placeholder_match(m.as_str()) {
                continue;
            }
            hits.push(UnmaskedHit {
                pattern: label,
                matched: m.as_str().to_string(),
                offset: m.start(),
            });
        }
    }
    hits
}

fn is_known_placeholder_match(matched: &str) -> bool {
    matched.contains("<REDACTED>")
        || matched.contains("<JWT-REDACTED>")
        || matched.contains("<TOKEN-REDACTED>")
}

#[derive(Debug, Clone)]
pub struct UnmaskedHit {
    pub pattern: &'static str,
    pub matched: String,
    pub offset: usize,
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::support::parser_hardening::secret_fixture_gen as gen;

    #[test]
    fn bearer_in_url_is_masked() {
        let bearer = gen::bearer_header(0x1001);
        let input = format!("GET /v1/keys with Authorization: {}", bearer);
        let redacted = redact(&input);
        let body = bearer.split_whitespace().nth(1).expect("bearer body");
        assert!(
            redacted.contains(BEARER_PLACEHOLDER),
            "expected bearer placeholder in: {}",
            redacted
        );
        assert!(
            !redacted.contains(body),
            "raw token leaked through: {}",
            redacted
        );
        assert!(find_unmasked_secrets(&redacted).is_empty());
    }

    #[test]
    fn jwt_in_error_message_is_masked() {
        let jwt = gen::jwt(0x1002);
        let input = format!("parse error: token={}", jwt);
        let redacted = redact(&input);
        let header = jwt.split('.').next().expect("jwt header");
        assert!(
            redacted.contains(JWT_PLACEHOLDER),
            "expected jwt placeholder in: {}",
            redacted
        );
        assert!(
            !redacted.contains(header),
            "jwt header leaked: {}",
            redacted
        );
        assert!(find_unmasked_secrets(&redacted).is_empty());
    }

    #[test]
    fn conn_string_token_param_is_masked() {
        let input =
            "red://primary.svc:5050?token=hunter2&cert=/etc/ssl/cert.pem&key=secretkey&ca=root";
        let redacted = redact(input);
        for name in ["token", "cert", "key", "ca"] {
            assert!(
                redacted.contains(&format!("{}={}", name, PARAM_PLACEHOLDER)),
                "{} param not masked: {}",
                name,
                redacted
            );
        }
        assert!(
            !redacted.contains("hunter2"),
            "raw token value leaked: {}",
            redacted
        );
        assert!(find_unmasked_secrets(&redacted).is_empty());
    }

    #[test]
    fn sk_style_api_key_is_masked() {
        let sk_token = gen::api_key_token(&["sk", "live"], 24, 0x2001);
        let sk_body = sk_token.rsplit('_').next().expect("body");
        let input_sk = format!("Auth header carried {}", sk_token);
        let red_sk = redact(&input_sk);
        assert!(
            red_sk.contains(TOKEN_PLACEHOLDER),
            "sk_ not masked: {}",
            red_sk
        );
        assert!(!red_sk.contains(sk_body), "sk_ body leaked: {}", red_sk);

        let rs_token = gen::api_key_token(&["rs"], 22, 0x2002);
        let input_rs = format!("issued {} for tenant", rs_token);
        let red_rs = redact(&input_rs);
        assert!(
            red_rs.contains(TOKEN_PLACEHOLDER),
            "rs_ not masked: {}",
            red_rs
        );

        let reddb_token = gen::api_key_token(&["reddb"], 20, 0x2003);
        let input_reddb = format!("key {}", reddb_token);
        let red_reddb = redact(&input_reddb);
        assert!(
            red_reddb.contains(TOKEN_PLACEHOLDER),
            "reddb_ not masked: {}",
            red_reddb
        );

        assert!(find_unmasked_secrets(&red_sk).is_empty());
        assert!(find_unmasked_secrets(&red_rs).is_empty());
        assert!(find_unmasked_secrets(&red_reddb).is_empty());
    }
}
