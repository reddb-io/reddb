#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::path::PathBuf;
use std::time::Duration;

use reddb::replication::failover::NodeRole;
use reddb::replication::rollback::{
    DivergentTail, RollbackCoordinator, RollbackError, RollbackEvent, RollbackRequest,
    RollbackTransport, TailRecord,
};
use reddb::runtime::audit_log::AuditLogger;
use reddb::telemetry::operator_event::OperatorEvent;

struct DeposedPrimary {
    timeline: Vec<u64>,
    term_of: Vec<u64>,
    rollback_dir: PathBuf,
    audit: AuditLogger,
    role: Option<NodeRole>,
}

impl DeposedPrimary {
    fn new(timeline: Vec<(u64, u64)>, rollback_dir: PathBuf, audit: AuditLogger) -> Self {
        let term_of = timeline.iter().map(|(_, t)| *t).collect();
        let timeline = timeline.iter().map(|(lsn, _)| *lsn).collect();
        Self {
            timeline,
            term_of,
            rollback_dir,
            audit,
            role: None,
        }
    }

    fn frontier(&self) -> u64 {
        self.timeline.last().copied().unwrap_or(0)
    }
}

impl RollbackTransport for DeposedPrimary {
    fn read_divergent_tail(&mut self, from_exclusive: u64, to_inclusive: u64) -> Vec<TailRecord> {
        self.timeline
            .iter()
            .zip(self.term_of.iter())
            .filter(|(lsn, _)| **lsn > from_exclusive && **lsn <= to_inclusive)
            .map(|(lsn, term)| TailRecord::new(*lsn, *term, lsn.to_le_bytes().to_vec()))
            .collect()
    }

    fn persist_rollback_file(&mut self, tail: &DivergentTail) -> Result<String, String> {
        std::fs::create_dir_all(&self.rollback_dir).map_err(|e| e.to_string())?;
        let path = self.rollback_dir.join(format!(
            "rollback-lsn-{}-{}.rbk",
            tail.common_point_lsn, tail.to_lsn
        ));
        let mut body = format!(
            "# divergent tail discarded on rejoin: common_point={} to={}\n",
            tail.common_point_lsn, tail.to_lsn
        );
        for r in &tail.records {
            body.push_str(&format!(
                "lsn={} term={} bytes={}\n",
                r.lsn,
                r.term,
                r.payload.len()
            ));
        }
        std::fs::write(&path, body).map_err(|e| e.to_string())?;
        Ok(path.to_string_lossy().into_owned())
    }

    fn recover_to_lsn(&mut self, target_lsn: u64) -> Result<(), String> {
        let keep: Vec<usize> = self
            .timeline
            .iter()
            .enumerate()
            .filter(|(_, lsn)| **lsn <= target_lsn)
            .map(|(i, _)| i)
            .collect();
        self.timeline = keep.iter().map(|i| self.timeline[*i]).collect();
        self.term_of = keep.iter().map(|i| self.term_of[*i]).collect();
        Ok(())
    }

    fn emit_rollback_event(&mut self, event: RollbackEvent) {
        OperatorEvent::DeposedPrimaryRollback {
            common_point_lsn: event.common_point_lsn,
            tail_to_lsn: event.tail_to_lsn,
            tail_lsns: event.tail_lsns,
            commit_watermark: event.commit_watermark,
            rollback_file: event.rollback_file,
            new_primary_addr: event.new_primary_addr,
            new_term: event.new_term,
        }
        .emit(&self.audit);
    }

    fn rejoin_as_replica(&mut self, primary_addr: &str, term: u64) {
        self.role = Some(NodeRole::Replica {
            primary_addr: primary_addr.to_string(),
            term,
        });
    }
}

fn make_audit() -> (support::TempDataDir, AuditLogger, PathBuf) {
    let dir = support::temp_data_dir("840");
    let path = dir.join(".audit.log");
    (dir, AuditLogger::with_path(path.clone()), path)
}

fn last_audit_line(path: &std::path::Path) -> reddb::json::Value {
    let body = std::fs::read_to_string(path).unwrap();
    let line = body.lines().last().expect("at least one audit line");
    reddb::json::from_str(line).expect("valid JSON")
}

#[test]
fn deposed_primary_auto_rolls_back_divergent_tail_and_rejoins() {
    let (_dir, audit, audit_path) = make_audit();
    let rollback_dir = audit_path.parent().unwrap().join("rollback");

    let mut node = DeposedPrimary::new(
        vec![(180, 7), (200, 7), (210, 7), (220, 7), (230, 7)],
        rollback_dir.clone(),
        audit,
    );
    assert_eq!(node.frontier(), 230);

    let req = RollbackRequest {
        local_frontier: node.frontier(),
        common_point: 200,
        commit_watermark: 200,
        new_primary_addr: "http://node-b:55055".to_string(),
        new_term: 8,
    };

    let outcome = RollbackCoordinator::run(&req, &mut node).expect("auto-rollback succeeds");

    assert_eq!(outcome.recovered_to_lsn, 200);
    assert_eq!(
        node.role,
        Some(NodeRole::Replica {
            primary_addr: "http://node-b:55055".to_string(),
            term: 8,
        }),
    );

    assert_eq!(
        node.timeline,
        vec![180, 200],
        "tail above 200 removed, history kept"
    );
    assert_eq!(node.frontier(), 200);
    assert_eq!(outcome.tail_lsns, 30);

    let file = outcome.rollback_file.expect("rollback file written");
    let saved = std::fs::read_to_string(&file).expect("rollback file readable");
    assert!(saved.contains("lsn=210"));
    assert!(saved.contains("lsn=220"));
    assert!(saved.contains("lsn=230"));
    assert!(
        !saved.contains("lsn=200"),
        "committed LSN must not be in the rollback file"
    );

    assert!(outcome.event_fired);
    assert!(
        node.audit.wait_idle(Duration::from_secs(2)),
        "audit drain timed out"
    );
    let ev = last_audit_line(&audit_path);
    assert_eq!(
        ev.get("action").and_then(|x| x.as_str()),
        Some("operator/deposed_primary_rollback"),
    );
    let detail = ev.get("detail").expect("event detail");
    assert_eq!(
        detail.get("common_point_lsn").and_then(|x| x.as_i64()),
        Some(200)
    );
    assert_eq!(detail.get("tail_lsns").and_then(|x| x.as_i64()), Some(30));
    assert_eq!(
        detail.get("commit_watermark").and_then(|x| x.as_i64()),
        Some(200)
    );
}

#[test]
fn rollback_refuses_to_cross_the_commit_watermark() {
    let (_dir, audit, audit_path) = make_audit();
    let rollback_dir = audit_path.parent().unwrap().join("rollback");
    let mut node = DeposedPrimary::new(vec![(150, 7), (200, 7), (250, 7)], rollback_dir, audit);

    let req = RollbackRequest {
        local_frontier: 250,
        common_point: 150,
        commit_watermark: 200,
        new_primary_addr: "http://node-b:55055".to_string(),
        new_term: 8,
    };

    let err = RollbackCoordinator::run(&req, &mut node).expect_err("must refuse");
    assert!(matches!(err, RollbackError::WatermarkViolation { .. }));

    assert_eq!(node.timeline, vec![150, 200, 250]);
    assert!(node.role.is_none());
    assert!(
        !std::path::Path::new(&audit_path).exists() || {
            let body = std::fs::read_to_string(&audit_path).unwrap_or_default();
            !body.contains("deposed_primary_rollback")
        }
    );
}

#[test]
fn caught_up_ex_primary_rejoins_without_a_rollback() {
    let (_dir, audit, audit_path) = make_audit();
    let rollback_dir = audit_path.parent().unwrap().join("rollback");
    let mut node = DeposedPrimary::new(vec![(180, 7), (200, 7)], rollback_dir, audit);

    let req = RollbackRequest {
        local_frontier: 200,
        common_point: 200,
        commit_watermark: 200,
        new_primary_addr: "http://node-b:55055".to_string(),
        new_term: 8,
    };

    let outcome = RollbackCoordinator::run(&req, &mut node).expect("clean rejoin");
    assert_eq!(outcome.tail_lsns, 0);
    assert!(!outcome.event_fired);
    assert!(outcome.rollback_file.is_none());
    assert_eq!(node.timeline, vec![180, 200], "timeline untouched");
    assert!(matches!(node.role, Some(NodeRole::Replica { .. })));
}
