//! One way to start `curl(1)` for all backends. Every account of the machine
//! can read the arguments of a process, so the address and the headers go to
//! its standard input and the body of a request to a file of its own.

use std::ffi::OsString;
use std::io::Write;
use std::process::{Command, Output, Stdio};

use super::BackendError;

/// Run `curl` and return its output. `args` must hold nothing secret.
pub(super) fn run(
    args: &[&str],
    address: &str,
    headers: &[(&str, &str)],
    body: Option<&str>,
) -> Result<Output, BackendError> {
    let mut config = String::new();
    add_option(&mut config, "url", address, "the address of the server")?;
    for (name, value) in headers {
        let shown = format!("the header {name}");
        add_option(&mut config, "header", &format!("{name}: {value}"), &shown)?;
    }

    let mut cmd = command();
    cmd.args(args).args(["--config", "-"]);
    // Only the owner can read the file, and it is removed when this returns.
    let file = body.map(body_file).transpose()?;
    if let Some(file) = &file {
        let mut from = OsString::from("@");
        from.push(file.path());
        cmd.arg("--data-binary").arg(from);
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| BackendError::Transport(format!("curl not available: {e}")))?;
    // `curl` reads all of it before it does anything else.
    let sent = child
        .stdin
        .take()
        .map_or(Ok(()), |mut input| input.write_all(config.as_bytes()));
    let output = child
        .wait_with_output()
        .map_err(|e| BackendError::Transport(format!("curl gave no answer: {e}")))?;
    match sent {
        Err(e) if output.status.success() => Err(BackendError::Transport(format!(
            "curl did not read its options: {e}"
        ))),
        _ => Ok(output),
    }
}

fn body_file(body: &str) -> Result<tempfile::NamedTempFile, BackendError> {
    let write = || {
        let mut file = tempfile::Builder::new()
            .prefix("reddb-request-")
            .tempfile()?;
        file.write_all(body.as_bytes())?;
        Ok(file)
    };
    write().map_err(|e: std::io::Error| {
        BackendError::Transport(format!("write the request to a temporary file: {e}"))
    })
}

/// Add a line to the options that `curl` reads. A line break in the value
/// would start another option.
fn add_option(
    config: &mut String,
    option: &str,
    value: &str,
    shown: &str,
) -> Result<(), BackendError> {
    if value.contains(['\r', '\n', '\0']) {
        return Err(BackendError::Config(format!(
            "{shown} contains a line break or a NUL character"
        )));
    }
    let value = value.replace('\\', "\\\\").replace('"', "\\\"");
    config.push_str(&format!("{option} = \"{value}\"\n"));
    Ok(())
}

#[cfg(not(test))]
fn command() -> Command {
    Command::new("curl")
}

#[cfg(test)]
fn command() -> Command {
    tests::STAND_IN.with_borrow(|script| match script {
        Some(script) => {
            let mut cmd = Command::new("sh");
            cmd.arg(script);
            cmd
        }
        None => Command::new("curl"),
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::path::PathBuf;

    thread_local! {
        /// A shell script that this thread starts in the place of `curl`.
        pub(super) static STAND_IN: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    }

    /// What a stand-in for `curl` was given.
    #[cfg(unix)]
    pub(in crate::storage::backend) struct Seen {
        pub(in crate::storage::backend) args: String,
        pub(in crate::storage::backend) input: String,
        pub(in crate::storage::backend) body: String,
    }

    /// Run `request` with a stand-in for `curl` that prints `answer`. Returns
    /// what the last start of it was given.
    #[cfg(unix)]
    pub(in crate::storage::backend) fn with_stand_in<T>(
        answer: &str,
        request: impl FnOnce() -> T,
    ) -> (T, Seen) {
        let dir = tempfile::tempdir().expect("directory");
        let at = dir.path().display();
        let script = dir.path().join("curl.sh");
        let text = format!(
            r#"printf '%s\n' "$@" > '{at}/args'
cat > '{at}/input'
: > '{at}/body'
for arg in "$@"; do
  case "$arg" in
    @*) cp "${{arg#@}}" '{at}/body'; ls -l "${{arg#@}}" | cut -c1-10 > '{at}/rights';;
  esac
done
cat '{at}/answer'
"#
        );
        std::fs::write(&script, text).expect("script");
        std::fs::write(dir.path().join("answer"), answer).expect("answer");
        STAND_IN.set(Some(script));
        let result = request();
        STAND_IN.set(None);
        let read = |name: &str| std::fs::read_to_string(dir.path().join(name)).expect("read");
        let seen = Seen {
            args: read("args"),
            input: read("input"),
            body: read("body"),
        };
        if !seen.body.is_empty() {
            assert_eq!(read("rights").trim(), "-rw-------");
        }
        for file in seen.args.lines().filter_map(|arg| arg.strip_prefix('@')) {
            assert!(!std::path::Path::new(file).exists(), "{file} stays");
        }
        (result, seen)
    }

    #[cfg(unix)]
    #[test]
    fn only_the_input_and_a_file_hold_the_secrets() {
        let address = "https://user:made-up@store.example/files";
        let headers = [("Authorization", r#"Bearer to"k\en"#)];
        // More than Linux allows in one argument.
        let body = "private ".repeat(100_000);
        let (output, seen) = with_stand_in("fine", || {
            run(&["-sS", "-X", "POST"], address, &headers, Some(&body))
        });
        assert_eq!(output.expect("output").stdout, b"fine");
        assert!(seen.body == body);
        let input = r#"url = "https://user:made-up@store.example/files"
header = "Authorization: Bearer to\"k\\en"
"#;
        assert_eq!(seen.input, input);
        for secret in ["made-up", "Bearer", "private"] {
            assert!(!seen.args.contains(secret), "{}", seen.args);
        }
    }

    #[test]
    fn a_line_break_is_refused_without_showing_the_value() {
        for value in ["made-up\noutput = x", "made-up\r", "made-up\0"] {
            let headers = [("Authorization", value)];
            let in_header = run(&[], "http://127.0.0.1:1", &headers, None);
            let in_address = run(&[], value, &[], None);
            for result in [in_header, in_address] {
                let text = result.expect_err("refused").to_string();
                assert!(text.contains("contains a line break"), "{text}");
                assert!(!text.contains("made-up"), "{text}");
            }
        }
    }

    #[test]
    fn a_server_gets_the_headers_and_the_body_unchanged() {
        use std::io::{BufRead, BufReader, Read};
        const BODY: &str = "{\"a\":\r\n\"b\\\"\"}";
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        let server = listener.local_addr().expect("address");
        let address = format!("http://{server}/a%20b?x=1");
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            let mut stream = BufReader::new(stream);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert!(stream.read_line(&mut head).expect("head") > 0);
            }
            let mut body = vec![0; BODY.len()];
            stream.read_exact(&mut body).expect("body");
            let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfine";
            stream.get_mut().write_all(answer).expect("answer");
            (head, body)
        });
        let token = r#"Bearer a "b" \n \\  c#d"#;
        let headers = [("Authorization", token), ("If-Match", r#""v1""#)];
        let args = ["-sS", "--noproxy", "*"];
        let output = run(&args, &address, &headers, Some(BODY)).expect("curl");
        assert_eq!(output.stdout, b"fine", "{output:?}");
        let (head, body) = server.join().expect("server");
        assert!(head.starts_with("POST /a%20b?x=1 HTTP/1.1\r\n"), "{head}");
        for header in [
            format!("Authorization: {token}"),
            "If-Match: \"v1\"".to_string(),
            format!("Content-Length: {}", BODY.len()),
        ] {
            assert!(head.contains(&format!("\r\n{header}\r\n")), "{head}");
        }
        assert_eq!(body, BODY.as_bytes());
    }
}
