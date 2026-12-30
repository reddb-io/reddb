use super::super::{EntityId, RefType, UnifiedEntity};

#[derive(Debug, Clone)]
pub struct SimilarResult {
    pub entity_id: EntityId,
    pub score: f32,
    pub distance: f32,
    pub entity: UnifiedEntity,
}

#[derive(Debug, Clone)]
pub struct LinkedEntity {
    pub entity: UnifiedEntity,
    pub ref_type: RefType,
    pub collection: String,
}
