//! Persisted graph node/edge record frames.
//!
//! The graph engine owns indexes, label resolution, and page locations. This
//! module owns the durable byte layout for graph records stored inside pages.

pub const GRAPH_MAX_ID_SIZE: usize = 256;
pub const GRAPH_MAX_LABEL_SIZE: usize = 512;

pub const GRAPH_NODE_HEADER_SIZE_V1: usize = 10;
pub const GRAPH_NODE_HEADER_SIZE: usize = 13;
pub const GRAPH_TABLE_REF_SIZE: usize = 10;
pub const GRAPH_NODE_FLAG_HAS_TABLE_REF: u8 = 0x01;
pub const GRAPH_NODE_FLAG_HAS_VECTOR_REF: u8 = 0x02;
pub const GRAPH_VECTOR_REF_HEADER_SIZE: usize = 10;

pub const GRAPH_EDGE_HEADER_SIZE_V1: usize = 9;
pub const GRAPH_EDGE_HEADER_SIZE: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GraphTableRef {
    pub table_id: u16,
    pub row_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphVectorRef {
    pub collection: String,
    pub vector_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNodeRecord {
    pub id: String,
    pub label: String,
    pub label_id: u32,
    pub flags: u8,
    pub out_edge_count: u32,
    pub in_edge_count: u32,
    pub table_ref: Option<GraphTableRef>,
    pub vector_ref: Option<GraphVectorRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyGraphNodeRecord {
    pub id: String,
    pub label: String,
    pub legacy_type: u8,
    pub flags: u8,
    pub out_edge_count: u32,
    pub in_edge_count: u32,
    pub table_ref: Option<GraphTableRef>,
    pub vector_ref: Option<GraphVectorRef>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GraphEdgeRecord {
    pub source_id: String,
    pub target_id: String,
    pub label_id: u32,
    pub weight: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LegacyGraphEdgeRecord {
    pub source_id: String,
    pub target_id: String,
    pub legacy_type: u8,
    pub weight: f32,
}

fn le_u16(data: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(data.get(at..at + 2)?.try_into().ok()?))
}

fn le_u32(data: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(data.get(at..at + 4)?.try_into().ok()?))
}

fn le_u64(data: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(data.get(at..at + 8)?.try_into().ok()?))
}

fn le_f32(data: &[u8], at: usize) -> Option<f32> {
    Some(f32::from_le_bytes(data.get(at..at + 4)?.try_into().ok()?))
}

pub fn encode_graph_table_ref(table_ref: GraphTableRef) -> [u8; GRAPH_TABLE_REF_SIZE] {
    let mut buf = [0u8; GRAPH_TABLE_REF_SIZE];
    buf[0..2].copy_from_slice(&table_ref.table_id.to_le_bytes());
    buf[2..10].copy_from_slice(&table_ref.row_id.to_le_bytes());
    buf
}

pub fn decode_graph_table_ref(data: &[u8]) -> Option<GraphTableRef> {
    Some(GraphTableRef {
        table_id: le_u16(data, 0)?,
        row_id: le_u64(data, 2)?,
    })
}

pub fn encode_graph_node_record_v2(record: &GraphNodeRecord) -> Vec<u8> {
    let (id_bytes, label_bytes) = (record.id.as_bytes(), record.label.as_bytes());
    let mut flags =
        record.flags & !(GRAPH_NODE_FLAG_HAS_TABLE_REF | GRAPH_NODE_FLAG_HAS_VECTOR_REF);
    if record.table_ref.is_some() {
        flags |= GRAPH_NODE_FLAG_HAS_TABLE_REF;
    }
    if record.vector_ref.is_some() {
        flags |= GRAPH_NODE_FLAG_HAS_VECTOR_REF;
    }

    let mut buf = Vec::with_capacity(graph_node_record_v2_encoded_size(record));
    buf.extend_from_slice(&(id_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(label_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(&record.label_id.to_le_bytes());
    buf.push(flags);
    buf.extend_from_slice(&(record.out_edge_count as u16).to_le_bytes());
    buf.extend_from_slice(&(record.in_edge_count as u16).to_le_bytes());
    buf.extend_from_slice(id_bytes);
    buf.extend_from_slice(label_bytes);
    if let Some(table_ref) = record.table_ref {
        buf.extend_from_slice(&encode_graph_table_ref(table_ref));
    }
    if let Some(vector_ref) = &record.vector_ref {
        let collection = vector_ref.collection.as_bytes();
        buf.extend_from_slice(&(collection.len() as u16).to_le_bytes());
        buf.extend_from_slice(collection);
        buf.extend_from_slice(&vector_ref.vector_id.to_le_bytes());
    }
    buf
}

pub fn decode_graph_node_record_v2(data: &[u8]) -> Option<GraphNodeRecord> {
    if data.len() < GRAPH_NODE_HEADER_SIZE {
        return None;
    }
    let (id_len, label_len, label_id, flags) = (
        le_u16(data, 0)? as usize,
        le_u16(data, 2)? as usize,
        le_u32(data, 4)?,
        data[8],
    );
    let (out_edge_count, in_edge_count) = (le_u16(data, 9)? as u32, le_u16(data, 11)? as u32);
    let (id, label, table_ref, vector_ref) =
        decode_graph_node_payload(data, GRAPH_NODE_HEADER_SIZE, id_len, label_len, flags)?;
    Some(GraphNodeRecord {
        id,
        label,
        label_id,
        flags,
        out_edge_count,
        in_edge_count,
        table_ref,
        vector_ref,
    })
}

pub fn decode_graph_node_record_v1(data: &[u8]) -> Option<LegacyGraphNodeRecord> {
    if data.len() < GRAPH_NODE_HEADER_SIZE_V1 {
        return None;
    }
    let (id_len, label_len, legacy_type, flags) = (
        le_u16(data, 0)? as usize,
        le_u16(data, 2)? as usize,
        data[4],
        data[5],
    );
    let (out_edge_count, in_edge_count) = (le_u16(data, 6)? as u32, le_u16(data, 8)? as u32);
    let (id, label, table_ref, vector_ref) =
        decode_graph_node_payload(data, GRAPH_NODE_HEADER_SIZE_V1, id_len, label_len, flags)?;
    Some(LegacyGraphNodeRecord {
        id,
        label,
        legacy_type,
        flags,
        out_edge_count,
        in_edge_count,
        table_ref,
        vector_ref,
    })
}

fn decode_graph_node_payload(
    data: &[u8],
    header_size: usize,
    id_len: usize,
    label_len: usize,
    flags: u8,
) -> Option<(
    String,
    String,
    Option<GraphTableRef>,
    Option<GraphVectorRef>,
)> {
    let has_table_ref = (flags & GRAPH_NODE_FLAG_HAS_TABLE_REF) != 0;
    let has_vector_ref = (flags & GRAPH_NODE_FLAG_HAS_VECTOR_REF) != 0;
    let label_end = header_size + id_len + label_len;
    let mut offset = label_end + usize::from(has_table_ref) * GRAPH_TABLE_REF_SIZE;
    if data.len() < offset {
        return None;
    }
    let id = String::from_utf8_lossy(&data[header_size..header_size + id_len]).into_owned();
    let label = String::from_utf8_lossy(&data[header_size + id_len..label_end]).into_owned();
    let table_ref = has_table_ref
        .then(|| decode_graph_table_ref(&data[label_end..]))
        .flatten();
    let vector_ref = if has_vector_ref {
        let collection_len = le_u16(data, offset)? as usize;
        offset += 2;
        if data.len() < offset + collection_len + 8 {
            return None;
        }
        let collection =
            String::from_utf8_lossy(&data[offset..offset + collection_len]).into_owned();
        let vector_id = le_u64(data, offset + collection_len)?;
        Some(GraphVectorRef {
            collection,
            vector_id,
        })
    } else {
        None
    };
    Some((id, label, table_ref, vector_ref))
}

pub fn graph_node_record_v2_encoded_size(record: &GraphNodeRecord) -> usize {
    GRAPH_NODE_HEADER_SIZE
        + record.id.len()
        + record.label.len()
        + usize::from(record.table_ref.is_some()) * GRAPH_TABLE_REF_SIZE
        + record
            .vector_ref
            .as_ref()
            .map_or(0, |v| 10 + v.collection.len())
}

pub fn encode_graph_edge_record_v2(record: &GraphEdgeRecord) -> Vec<u8> {
    let (src, dst) = (record.source_id.as_bytes(), record.target_id.as_bytes());
    let mut buf = Vec::with_capacity(GRAPH_EDGE_HEADER_SIZE + src.len() + dst.len());
    buf.extend_from_slice(&(src.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(dst.len() as u16).to_le_bytes());
    buf.extend_from_slice(&record.label_id.to_le_bytes());
    buf.extend_from_slice(&record.weight.to_le_bytes());
    buf.extend_from_slice(src);
    buf.extend_from_slice(dst);
    buf
}

fn decode_edge_endpoints(data: &[u8], header_size: usize) -> Option<(String, String)> {
    let (src_len, dst_len) = (le_u16(data, 0)? as usize, le_u16(data, 2)? as usize);
    let mid = header_size + src_len;
    if data.len() < mid + dst_len {
        return None;
    }
    Some((
        String::from_utf8_lossy(&data[header_size..mid]).into_owned(),
        String::from_utf8_lossy(&data[mid..mid + dst_len]).into_owned(),
    ))
}

pub fn decode_graph_edge_record_v2(data: &[u8]) -> Option<GraphEdgeRecord> {
    if data.len() < GRAPH_EDGE_HEADER_SIZE {
        return None;
    }
    let (source_id, target_id) = decode_edge_endpoints(data, GRAPH_EDGE_HEADER_SIZE)?;
    Some(GraphEdgeRecord {
        source_id,
        target_id,
        label_id: le_u32(data, 4)?,
        weight: le_f32(data, 8)?,
    })
}

pub fn decode_graph_edge_record_v1(data: &[u8]) -> Option<LegacyGraphEdgeRecord> {
    if data.len() < GRAPH_EDGE_HEADER_SIZE_V1 {
        return None;
    }
    let (source_id, target_id) = decode_edge_endpoints(data, GRAPH_EDGE_HEADER_SIZE_V1)?;
    Some(LegacyGraphEdgeRecord {
        source_id,
        target_id,
        legacy_type: data[4],
        weight: le_f32(data, 5)?,
    })
}

pub fn graph_edge_record_v2_encoded_size(record: &GraphEdgeRecord) -> usize {
    GRAPH_EDGE_HEADER_SIZE + record.source_id.len() + record.target_id.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_table_ref_round_trips() {
        let table_ref = GraphTableRef {
            table_id: 7,
            row_id: 42,
        };
        assert_eq!(
            decode_graph_table_ref(&encode_graph_table_ref(table_ref)),
            Some(table_ref)
        );
    }

    #[test]
    fn graph_node_v2_round_trips_with_refs() {
        let record = GraphNodeRecord {
            id: "node-1".into(),
            label: "Node One".into(),
            label_id: 64,
            flags: 0x80,
            out_edge_count: 2,
            in_edge_count: 3,
            table_ref: Some(GraphTableRef {
                table_id: 9,
                row_id: 10,
            }),
            vector_ref: Some(GraphVectorRef {
                collection: "embeddings".into(),
                vector_id: 11,
            }),
        };
        let decoded = decode_graph_node_record_v2(&encode_graph_node_record_v2(&record)).unwrap();
        assert_eq!(
            (
                decoded.id,
                decoded.label,
                decoded.label_id,
                decoded.flags & 0x80
            ),
            (record.id, record.label, record.label_id, 0x80)
        );
        assert_eq!(
            (decoded.table_ref, decoded.vector_ref),
            (record.table_ref, record.vector_ref)
        );
    }

    #[test]
    fn graph_edge_v2_round_trips() {
        let record = GraphEdgeRecord {
            source_id: "a".into(),
            target_id: "b".into(),
            label_id: 10,
            weight: 1.5,
        };
        assert_eq!(
            decode_graph_edge_record_v2(&encode_graph_edge_record_v2(&record)).unwrap(),
            record
        );
    }

    #[test]
    fn legacy_records_decode_shape() {
        let mut node = vec![1, 0, 1, 0, 0, 0, 0, 0, 0, 0];
        node.extend_from_slice(b"ab");
        assert_eq!(decode_graph_node_record_v1(&node).unwrap().legacy_type, 0);

        let mut edge = vec![1, 0, 1, 0, 0];
        edge.extend_from_slice(&1.0f32.to_le_bytes());
        edge.extend_from_slice(b"ab");
        assert_eq!(decode_graph_edge_record_v1(&edge).unwrap().legacy_type, 0);
    }
}
