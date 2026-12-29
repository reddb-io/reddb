use super::entity::{EntityData, UnifiedEntity};
use crate::transaction::read::{record_serializable_read, SnapshotContext};
use reddb_types::Value;

pub const MODERATION_STATUS_FIELD: &str = "__moderation_status";

pub const MODERATION_STATUS_PENDING: &str = "pending";

pub const MODERATION_STATUS_REJECTED: &str = "rejected";

#[inline]
pub fn entity_moderation_hidden(entity: &UnifiedEntity) -> bool {
    let EntityData::Row(row) = &entity.data else {
        return false;
    };
    matches!(
        row.get_field(MODERATION_STATUS_FIELD),
        Some(Value::Text(status))
            if status.as_ref() == MODERATION_STATUS_PENDING
                || status.as_ref() == MODERATION_STATUS_REJECTED
    )
}

#[inline]
pub fn entity_visible_with_context(ctx: Option<&SnapshotContext>, entity: &UnifiedEntity) -> bool {
    if entity_moderation_hidden(entity) {
        return false;
    }
    match ctx {
        Some(ctx) => {
            let visible = crate::transaction::read::entity_visibility_check(ctx, entity);
            if visible {
                record_serializable_read(ctx, entity);
            }
            visible
        }
        None => true,
    }
}
