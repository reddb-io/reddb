use crate::api::RedDBResult;
use crate::application::{OperationContext, OperationContextFactory, OperationContextInput};
use crate::runtime::write_gate::WriteKind;

use super::RedDBServer;

impl RedDBServer {
    pub(crate) fn build_read_context(
        &self,
        request_id: Option<&str>,
        principal: Option<&str>,
    ) -> OperationContext {
        OperationContextFactory::build(OperationContextInput {
            request_id: request_id.map(str::to_string),
            principal: principal.map(str::to_string),
            ..OperationContextInput::default()
        })
    }

    pub(crate) fn build_write_context(
        &self,
        kind: WriteKind,
        request_id: Option<&str>,
        principal: Option<&str>,
    ) -> RedDBResult<OperationContext> {
        let consent = self.runtime.write_gate().check_consent(kind)?;
        self.runtime.validated_request_commit_policy(None)?;
        Ok(OperationContextFactory::build(OperationContextInput {
            request_id: request_id.map(str::to_string),
            principal: principal.map(str::to_string),
            write_consent: Some(consent),
            ..OperationContextInput::default()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBError, RedDBRuntime};

    #[test]
    fn commit_policy_context_child() {
        if std::env::var_os("REDDB_COMMIT_CONTEXT_CHILD").is_none() {
            return;
        }
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let server = RedDBServer::new(runtime);
        let error = server
            .build_write_context(WriteKind::Dml, None, None)
            .err()
            .expect("unsupported policy must not mint write consent");
        assert!(matches!(error, RedDBError::InvalidConfig(_)), "{error}");
    }

    #[test]
    fn commit_policy_write_context_rejects_unsupported_configuration() {
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "server::request_context::tests::commit_policy_context_child",
                "--nocapture",
            ])
            .env("REDDB_COMMIT_CONTEXT_CHILD", "1")
            .env("RED_PRIMARY_COMMIT_POLICY", "remote_wal")
            .output()
            .expect("run configured child");
        assert!(output.status.success(), "{output:?}");
    }
}
