use reddb_rql::ast::{PolicyPrincipalRef, QueryExpr};
use reddb_rql::Parser;

fn parse(sql: &str) -> QueryExpr {
    let mut p = Parser::new(sql).expect("");
    p.parse().expect("")
}

#[test]
fn create_iam_policy_parses() {
    let json = r#"{"id":"p1","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:public.orders"]}]}"#;
    let sql = format!("CREATE POLICY 'p1' AS '{}'", json);
    let expr = parse(&sql);
    match expr {
        QueryExpr::CreateIamPolicy { id, json: body } => {
            assert_eq!(id, "p1");
            assert!(body.contains("\"id\":\"p1\""));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn drop_iam_policy_parses() {
    let expr = parse("DROP POLICY 'p1'");
    match expr {
        QueryExpr::DropIamPolicy { id } => assert_eq!(id, "p1"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn attach_policy_to_user_parses() {
    let expr = parse("ATTACH POLICY 'p1' TO USER alice");
    match expr {
        QueryExpr::AttachPolicy {
            policy_id,
            principal,
        } => {
            assert_eq!(policy_id, "p1");
            match principal {
                PolicyPrincipalRef::User(u) => {
                    assert_eq!(u.username, "alice");
                    assert!(u.tenant.is_none());
                }
                other => panic!("{other:?}"),
            }
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn attach_policy_to_group_parses() {
    let expr = parse("ATTACH POLICY 'p1' TO GROUP analysts");
    match expr {
        QueryExpr::AttachPolicy {
            policy_id,
            principal,
        } => {
            assert_eq!(policy_id, "p1");
            match principal {
                PolicyPrincipalRef::Group(g) => assert_eq!(g, "analysts"),
                other => panic!("{other:?}"),
            }
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn detach_policy_parses() {
    let expr = parse("DETACH POLICY 'p1' FROM USER alice");
    matches!(expr, QueryExpr::DetachPolicy { .. });
    match expr {
        QueryExpr::DetachPolicy { policy_id, .. } => assert_eq!(policy_id, "p1"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn show_policies_parses() {
    let e = parse("SHOW POLICIES");
    matches!(e, QueryExpr::ShowPolicies { filter: None });
}

#[test]
fn show_policies_for_user_parses() {
    let e = parse("SHOW POLICIES FOR USER alice");
    match e {
        QueryExpr::ShowPolicies {
            filter: Some(PolicyPrincipalRef::User(u)),
        } => {
            assert_eq!(u.username, "alice");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn show_effective_permissions_parses() {
    let e = parse("SHOW EFFECTIVE PERMISSIONS FOR alice");
    matches!(e, QueryExpr::ShowEffectivePermissions { .. });
}

#[test]
fn simulate_parses() {
    let e = parse("SIMULATE alice ACTION select ON table:public.orders");
    match e {
        QueryExpr::SimulatePolicy {
            user,
            action,
            resource,
        } => {
            assert_eq!(user.username, "alice");
            assert_eq!(action, "select");
            assert_eq!(resource.kind, "table");
            assert_eq!(resource.name, "public.orders");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn migrate_policy_mode_parses_basic() {
    let e = parse("MIGRATE POLICY MODE TO 'policy_only'");
    match e {
        QueryExpr::MigratePolicyMode { target, dry_run } => {
            assert_eq!(target, "policy_only");
            assert!(!dry_run);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn migrate_policy_mode_parses_dry_run() {
    let e = parse("MIGRATE POLICY MODE TO 'policy_only' DRY RUN");
    match e {
        QueryExpr::MigratePolicyMode { target, dry_run } => {
            assert_eq!(target, "policy_only");
            assert!(dry_run);
        }
        other => panic!("{other:?}"),
    }
}
