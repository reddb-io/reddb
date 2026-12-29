use super::*;
use crate::storage::entity::{EntityId, RowData};
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn timeseries_tags_match_canonical_json_bytes() {
    use std::collections::HashMap;

    let mut tags = HashMap::new();
    let check = |tags: &HashMap<String, String>| {
        let expected = crate::json::Value::Object(
            tags.iter()
                .map(|(key, value)| (key.clone(), decode_stored_tag_value(value)))
                .collect(),
        );
        assert_eq!(
            timeseries_tags_value(tags),
            Value::Json(crate::json::to_vec(&expected).unwrap())
        );
    };
    check(&tags);
    for (name, raw) in [
        ("region", "\x01\"r0\""),
        ("host", "\x01\"h17\""),
        ("ação", "\x01\"São Paulo\""),
        ("", "\x01\"\""),
        ("a\n\"b", "42"),
        ("quoted", "\"plain\""),
        ("text", "a\\b\t\n\x00"),
        ("escape", "\x01\"\\u0061\\n\\\"\\\\\""),
        ("count", "\x011.2300"),
        ("nested", "\x01{\"z\":false,\"a\":[1,null]}"),
        ("malformed", "\x01\"a\"b\""),
        ("control", "\x01\"a\nb\""),
        ("missing", "\x01"),
    ] {
        tags.insert(name.to_owned(), raw.to_owned());
        check(&tags);
    }
}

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

#[test]
fn a_built_record_has_the_last_value_of_every_name() {
    let shapes: [&[&str]; 9] = [
        &["a", "b", "c"],
        &["a", "b"],
        &["a", "b", "a"],
        &["b", "a", "b", "a", "a"],
        &["a", "b", "c", "d"],
        &["x"],
        &[],
        &["c", "b", "a"],
        &["a"],
    ];
    // Every shape follows every other one, and itself.
    for first in shapes {
        for second in shapes {
            for shape in [first, second, second, first] {
                let mut builder = RowRecordBuilder::with_capacity(4);
                let mut expected = BTreeMap::new();
                for (place, name) in shape.iter().enumerate() {
                    let value = Value::Integer(place as i64);
                    builder.push(name, value.clone());
                    expected.insert(name.to_string(), value);
                }
                let record = builder.finish();
                assert_eq!(fields(&record), expected, "{first:?}, {second:?}");
                for (name, value) in &expected {
                    assert_eq!(record.get(name), Some(value));
                }
            }
        }
    }
}

/// Every reader of whole rows.
fn whole_rows(entity: &UnifiedEntity) -> [UnifiedRecord; 4] {
    [
        runtime_table_record_from_entity(entity.clone()),
        runtime_table_record_from_entity_ref(entity),
        runtime_table_record_lean(entity.clone()),
        runtime_table_record_lean_ref(entity),
    ]
    .map(|record| record.expect("record"))
}

#[test]
fn whole_rows_share_their_names() {
    let row = |a| {
        table_row(&[
            ("a", Value::Integer(a)),
            ("b", Value::Null),
            ("created_at", Value::Integer(3)),
        ])
    };
    let document = |a| {
        document(
            &[("a", Value::Integer(a)), ("kind", Value::Integer(4))],
            &[("note", Value::Null), ("a", Value::Integer(9))],
        )
    };
    // A document that was read back from the disk holds its fields as columns.
    let stored = |a| {
        let mut entity = document(a);
        let row = entity.data.as_row().expect("row");
        let mut fields: Vec<_> = row
            .iter_fields()
            .map(|(n, v)| (n.to_string(), v.clone()))
            .collect();
        fields.sort_by(|(a, _), (b, _)| a.cmp(b));
        let (names, values): (Vec<_>, Vec<_>) = fields.into_iter().unzip();
        let mut row = RowData::new(values);
        row.schema = Some(Arc::new(names));
        entity.data = EntityData::Row(row);
        entity
    };
    // The rows of a table share the list of its columns.
    let first_row = row(1);
    let mut second_row = first_row.clone();
    if let EntityData::Row(row) = &mut second_row.data {
        row.columns[0] = Value::Integer(2);
    }
    for (first, second) in [
        (first_row, second_row),
        (document(1), document(2)),
        (stored(1), stored(2)),
    ] {
        for (first, second) in whole_rows(&first).iter().zip(&whole_rows(&second)) {
            assert!(first.overflow().is_none() && second.overflow().is_none());
            assert!(Arc::ptr_eq(
                first.columnar_schema().expect("layout"),
                second.columnar_schema().expect("layout")
            ));
            assert_eq!(first.get("a"), Some(&Value::Integer(1)));
            assert_eq!(second.get("a"), Some(&Value::Integer(2)));
            assert_eq!(first.get("rid"), Some(&Value::UnsignedInteger(7)));
        }
    }
    for record in whole_rows(&row(1)) {
        assert_eq!(fields(&record).len(), 3 + 6 + 4);
        assert_eq!(record.get("created_at"), Some(&Value::Integer(3)));
        assert_eq!(record.get("updated_at"), Some(&Value::UnsignedInteger(12)));
    }
    for record in whole_rows(&document(1))
        .into_iter()
        .chain(whole_rows(&stored(1)))
    {
        // The fields, `note` and `body`, and the server's own without `kind`.
        assert_eq!(fields(&record).len(), 2 + 2 + 6 + 4);
        assert_eq!(record.get("kind"), Some(&Value::Integer(4)));
        assert_eq!(record.get("rkind"), Some(&Value::text("document")));
    }
}

#[test]
fn points_and_nodes_share_their_names() {
    use crate::storage::entity::{TimeSeriesData, TimeSeriesPointKind};
    use std::collections::HashMap;

    // The names come out of a map in another order each time.
    let more = |value: i64| -> HashMap<String, Value> {
        let names = ["created_at", "red_kind", "x", "y", "z"];
        names
            .map(|name| (name.to_string(), Value::Integer(value)))
            .into()
    };
    let point = |value: f64| {
        let mut entity = entity(RowData::new(vec![]));
        entity.kind = EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
            series: "things".into(),
            metric: "cpu".into(),
        }));
        entity.data = EntityData::TimeSeries(Box::new(TimeSeriesData {
            metric: "cpu".into(),
            series_id: None,
            timestamp_ns: 5,
            value,
            tags: HashMap::from([("host".to_string(), "a".to_string())]),
            fields: more(3),
        }));
        entity
    };
    let node = |value: f64| {
        let mut properties = more(3);
        properties.insert("value".into(), Value::Float(value));
        UnifiedEntity::graph_node(EntityId::new(7), "Host", "server", properties)
    };
    let readers: [fn(&UnifiedEntity) -> Option<UnifiedRecord>; 4] = [
        |entity| runtime_table_record_from_entity(entity.clone()),
        runtime_table_record_from_entity_ref,
        |entity| runtime_any_record_from_entity(entity.clone()),
        runtime_any_record_from_entity_ref,
    ];
    for (kind, first, second) in [
        ("timeseries", point(1.0), point(2.0)),
        ("graph_node", node(1.0), node(2.0)),
    ] {
        for read in readers {
            let (first, second) = (read(&first).expect(kind), read(&second).expect(kind));
            assert!(first.overflow().is_none() && second.overflow().is_none());
            assert!(Arc::ptr_eq(
                first.columnar_schema().expect("layout"),
                second.columnar_schema().expect("layout")
            ));
            assert_eq!(fields(&first).len(), fields(&second).len());
            assert_eq!(first.get("value"), Some(&Value::Float(1.0)));
            assert_eq!(second.get("value"), Some(&Value::Float(2.0)));
            // A field counts more than the time of the entry.
            assert_eq!(second.get("created_at"), Some(&Value::Integer(3)));
            assert_eq!(second.get("red_entity_type"), Some(&Value::text(kind)));
        }
    }
}
