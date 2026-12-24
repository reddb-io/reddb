use super::*;
use crate::storage::entity::{EntityId, RowData};
use std::collections::BTreeMap;
use std::sync::Arc;

fn entity(row: RowData) -> UnifiedEntity {
    let mut entity = UnifiedEntity::table_row(EntityId::new(7), "things", 7, vec![]);
    entity.data = EntityData::Row(row);
    entity.created_at = 11;
    entity.updated_at = 12;
    entity
}

/// `beside` are fields of the row next to the document.
fn document(fields: &[(&str, Value)], beside: &[(&str, Value)]) -> UnifiedEntity {
    let fields: Vec<_> = fields.iter().map(|(name, value)| (*name, value)).collect();
    let mut body = Vec::new();
    reddb_types::document_body_codec::encode(&fields, &mut body).expect("document");
    let mut names = vec!["body".to_string()];
    let mut values = vec![Value::Json(body)];
    for (name, value) in beside {
        names.push(name.to_string());
        values.push(value.clone());
    }
    entity(RowData::with_names(values, names))
}

fn table_row(fields: &[(&str, Value)]) -> UnifiedEntity {
    let mut row = RowData::new(fields.iter().map(|(_, value)| value.clone()).collect());
    row.schema = Some(Arc::new(
        fields.iter().map(|(name, _)| name.to_string()).collect(),
    ));
    entity(row)
}

fn fields(record: &UnifiedRecord) -> BTreeMap<String, Value> {
    let fields: BTreeMap<_, _> = record
        .iter_fields()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect();
    assert_eq!(fields.len(), record.field_count(), "a name is there twice");
    fields
}

const LISTS: [&[&str]; 11] = [
    &["a"],
    &["a", "b"],
    &["a", "b", "tenant_id"],
    &["a", "absent"],
    &["absent"],
    &["a", "created_at"],
    &["a", "collection", "kind"],
    &["a", "tenant", "updated_at"],
    &["a", "rid"],
    &["a", "rkind", "rtenant"],
    &["a", "a"],
];

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|name| name.to_string()).collect()
}

#[test]
fn a_document_has_the_same_fields_in_both_layouts() {
    let int = Value::Integer;
    let all = [
        ("a", int(1)),
        ("b", Value::Null),
        ("collection", int(2)),
        ("created_at", int(3)),
        ("kind", int(4)),
        ("rid", int(5)),
        ("rkind", int(6)),
        ("tenant", int(7)),
        ("tenant_id", int(8)),
        ("updated_at", int(9)),
    ];
    let beside = [("a", int(10)), ("b", int(11)), ("tenant_id", int(12))];
    for entity in [
        document(&all, &[]),
        document(&all, &beside),
        document(&all[..1], &beside),
        document(&all[..2], &[]),
        document(&[], &beside),
        document(&[], &[]),
    ] {
        let row = entity.data.as_row().expect("row");
        let Some(Value::Json(body)) = row.get_field("body") else {
            panic!("no document")
        };
        for list in LISTS {
            let columns = names(list);
            let mut expected = row_fields_by_name(&entity, row, &columns);
            for (name, value) in document_body::body_fields(body).expect("fields") {
                if columns.contains(&name) {
                    expected.set(&name, value);
                }
            }
            let record = runtime_document_record_from_entity_ref_projected(&entity, &columns)
                .expect("record");
            assert_eq!(fields(&record), fields(&expected), "{list:?}");
        }
    }
}

#[test]
fn a_table_row_has_the_same_fields_in_both_layouts() {
    let int = Value::Integer;
    let all = [
        ("a", int(1)),
        ("b", Value::Null),
        ("created_at", int(3)),
        ("kind", int(4)),
        ("collection", int(5)),
        ("tenant_id", int(6)),
    ];
    for entity in [
        table_row(&all),
        table_row(&all[..2]),
        table_row(&all[..1]),
        entity(RowData::with_names(vec![int(1)], vec!["a".into()])),
    ] {
        let row = entity.data.as_row().expect("row");
        for list in LISTS {
            let columns = names(list);
            let expected = fields(&row_fields_by_name(&entity, row, &columns));
            let record =
                runtime_table_record_from_entity_ref_projected(&entity, &columns).expect("record");
            assert_eq!(fields(&record), expected, "{list:?}");
            let Some(schema) = &row.schema else { continue };
            let places: Vec<_> = columns
                .iter()
                .enumerate()
                .filter_map(|(ci, name)| Some((ci, schema.iter().position(|own| own == name)?)))
                .collect();
            if let Some(record) = runtime_table_record_with_col_indices(&entity, &columns, &places)
            {
                assert_eq!(fields(&record), expected, "by place: {list:?}");
            }
        }
    }
}

#[test]
fn rows_with_every_column_share_one_layout() {
    let columns = names(&["a", "b"]);
    let record = |a| {
        let fields = [("a", Value::Integer(a)), ("b", Value::Null)];
        let document = document(&fields, &[]);
        let row = table_row(&fields);
        [
            runtime_document_record_from_entity_ref_projected(&document, &columns),
            runtime_table_record_from_entity_ref_projected(&row, &columns),
            runtime_table_record_with_col_indices(&row, &columns, &[(0, 0), (1, 1)]),
        ]
        .map(|record| record.expect("record"))
    };
    let (first, second) = (record(1), record(2));
    for record in first.iter().chain(&second) {
        assert!(record.overflow().is_none());
        let (layout, shared) = (record.columnar_schema(), first[0].columnar_schema());
        assert!(Arc::ptr_eq(
            layout.expect("layout"),
            shared.expect("layout")
        ));
    }
}
