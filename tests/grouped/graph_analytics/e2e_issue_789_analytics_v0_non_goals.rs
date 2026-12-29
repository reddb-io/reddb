#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn err_for(rt: &RedDBRuntime, sql: &str) -> String {
    match rt.execute_query(sql) {
        Ok(_) => panic!("expected v0 non-goal rejection, got success: {sql}"),
        Err(err) => format!("{err}"),
    }
}

#[test]
fn create_analytics_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE ANALYTICS product");
    assert!(
        msg.contains("Analytics v0") && msg.contains("CREATE ANALYTICS"),
        "expected v0 non-goal message naming CREATE ANALYTICS, got: {msg}"
    );
}

#[test]
fn create_event_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE EVENT app_opened");
    assert!(
        msg.contains("Analytics v0") && msg.contains("CREATE EVENT"),
        "expected v0 non-goal message naming CREATE EVENT, got: {msg}"
    );
    assert!(
        msg.to_ascii_uppercase().contains("TABLE") || msg.to_ascii_uppercase().contains("DOCUMENT"),
        "expected message to point at TABLE/DOCUMENT collections, got: {msg}"
    );
}

#[test]
fn create_cohort_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE COHORT power_users");
    assert!(
        msg.contains("Analytics v0") && msg.contains("CREATE COHORT"),
        "expected v0 non-goal message naming CREATE COHORT, got: {msg}"
    );
}

#[test]
fn create_funnel_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE FUNNEL signup_to_activation");
    assert!(
        msg.contains("Analytics v0") && msg.contains("CREATE FUNNEL"),
        "expected v0 non-goal message naming CREATE FUNNEL, got: {msg}"
    );
}

#[test]
fn create_sla_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE SLA enterprise_uptime");
    assert!(
        msg.contains("Analytics v0") && msg.contains("CREATE SLA"),
        "expected v0 non-goal message naming CREATE SLA, got: {msg}"
    );
}

#[test]
fn create_adapter_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE ADAPTER prometheus");
    assert!(
        msg.contains("Analytics v0") && msg.contains("CREATE ADAPTER"),
        "expected v0 non-goal message naming CREATE ADAPTER, got: {msg}"
    );
}

#[test]
fn insert_into_metric_is_rejected_as_v0_non_goal() {
    let rt = runtime();
    let msg = err_for(
        &rt,
        "INSERT INTO METRIC infra.database.cpu.usage \
         (ts, value) VALUES (1, 0.5)",
    );
    assert!(
        msg.contains("Analytics v0") && msg.contains("INSERT INTO METRIC"),
        "expected v0 non-goal message naming INSERT INTO METRIC, got: {msg}"
    );
    assert!(
        msg.contains("CREATE METRIC") || msg.contains("red.analytics.metrics"),
        "expected message to steer to the supported metric path, got: {msg}"
    );
}

#[test]
fn supported_v0_metric_path_is_unaffected_by_non_goal_rules() {
    let rt = runtime();
    rt.execute_query("CREATE METRIC infra.database.cpu.usage TYPE gauge ROLE operational")
        .expect("CREATE METRIC must remain supported in v0");
    let result = rt
        .execute_query(
            "SELECT path FROM red.analytics.metrics \
             WHERE path = 'infra.database.cpu.usage'",
        )
        .expect("red.analytics.metrics catalog read must remain supported");
    assert_eq!(result.result.records.len(), 1);
}

#[test]
fn unrelated_create_form_still_falls_through_to_generic_error() {
    let rt = runtime();
    let msg = err_for(&rt, "CREATE FROBNICATOR foo");
    assert!(
        !msg.contains("Analytics v0"),
        "unrelated CREATE form should not be tagged Analytics v0, got: {msg}"
    );
}
