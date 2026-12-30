use crate::runtime_ext::rt;
use reddb::application::{
    CreateTableColumnInput, CreateTableInput, CreateTablePartitionKind, CreateTablePartitionSpec,
    SchemaUseCases,
};

fn column(name: &str, ty: &str) -> CreateTableColumnInput {
    CreateTableColumnInput {
        name: name.to_string(),
        data_type: ty.to_string(),
        ..Default::default()
    }
}

#[test]
fn create_table_accepts_partition_by_range() {
    let rt = rt();
    let schema = SchemaUseCases::new(&rt);
    schema
        .create_table(CreateTableInput {
            name: "events".to_string(),
            columns: vec![column("id", "INTEGER"), column("event_ts", "INTEGER")],
            partition_by: Some(CreateTablePartitionSpec {
                kind: CreateTablePartitionKind::Range,
                column: "event_ts".to_string(),
            }),
            ..Default::default()
        })
        .expect("partitioned table should land via app-level port");
}

#[test]
fn create_table_accepts_tenant_by() {
    let rt = rt();
    let schema = SchemaUseCases::new(&rt);
    schema
        .create_table(CreateTableInput {
            name: "tenant_rows".to_string(),
            columns: vec![column("id", "INTEGER"), column("tenant_id", "TEXT")],
            tenant_by: Some("tenant_id".to_string()),
            ..Default::default()
        })
        .expect("tenant-scoped table should land via app-level port");
}
