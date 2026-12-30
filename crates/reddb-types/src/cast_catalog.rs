use crate::types::DataType;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CastContext {
    Implicit,
    Assignment,
    Explicit,
}

impl CastContext {
    pub fn allows(self, other: CastContext) -> bool {
        use CastContext::*;
        matches!(
            (self, other),
            (Explicit, Explicit)
                | (Assignment, Assignment)
                | (Assignment, Implicit)
                | (Implicit, Implicit)
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CastEntry {
    pub src: DataType,
    pub target: DataType,
    pub context: CastContext,
    pub lossy: bool,
}

pub const CAST_CATALOG: &[CastEntry] = {
    use CastContext::*;
    use DataType::*;
    &[
        entry(Integer, BigInt, Implicit, false),
        entry(Integer, Float, Implicit, false),
        entry(Integer, Decimal, Implicit, false),
        entry(UnsignedInteger, Integer, Implicit, false),
        entry(UnsignedInteger, Float, Implicit, false),
        entry(BigInt, Float, Implicit, false),
        entry(Float, Integer, Assignment, true),
        entry(Float, BigInt, Assignment, true),
        entry(Float, UnsignedInteger, Assignment, true),
        entry(Integer, UnsignedInteger, Assignment, true),
        entry(Integer, Text, Explicit, false),
        entry(UnsignedInteger, Text, Explicit, false),
        entry(Float, Text, Explicit, false),
        entry(Boolean, Text, Explicit, false),
        entry(Timestamp, Text, Explicit, false),
        entry(Date, Text, Explicit, false),
        entry(Time, Text, Explicit, false),
        entry(Uuid, Text, Explicit, false),
        entry(IpAddr, Text, Explicit, false),
        entry(Text, Integer, Explicit, true),
        entry(Text, Float, Explicit, true),
        entry(Text, Boolean, Explicit, true),
        entry(Text, Email, Explicit, true),
        entry(Text, Url, Explicit, true),
        entry(Text, Phone, Explicit, true),
        entry(Text, Semver, Explicit, true),
        entry(Text, Cidr, Explicit, true),
        entry(Text, Date, Explicit, true),
        entry(Text, Time, Explicit, true),
        entry(Text, Uuid, Explicit, true),
        entry(Text, Color, Explicit, true),
        entry(Text, AssetCode, Explicit, true),
        entry(Text, Money, Explicit, true),
        entry(Text, Cron, Explicit, true),
        entry(Text, Temperature, Explicit, true),
        entry(Text, IpAddr, Explicit, true),
        entry(Boolean, Integer, Explicit, false),
        entry(Integer, Boolean, Explicit, false),
        entry(Integer, Integer, Implicit, false),
        entry(Float, Float, Implicit, false),
        entry(Text, Text, Implicit, false),
        entry(Boolean, Boolean, Implicit, false),
    ]
};

const fn entry(src: DataType, target: DataType, context: CastContext, lossy: bool) -> CastEntry {
    CastEntry {
        src,
        target,
        context,
        lossy,
    }
}

pub fn find_cast(src: DataType, target: DataType, ctx: CastContext) -> Option<CastEntry> {
    if src == target {
        return Some(CastEntry {
            src,
            target,
            context: CastContext::Implicit,
            lossy: false,
        });
    }
    CAST_CATALOG
        .iter()
        .find(|e| e.src == src && e.target == target && e.context.allows(ctx))
        .copied()
}

pub fn can_implicit_cast(src: DataType, target: DataType) -> bool {
    find_cast(src, target, CastContext::Implicit).is_some()
}

pub fn can_assignment_cast(src: DataType, target: DataType) -> bool {
    find_cast(src, target, CastContext::Assignment).is_some()
}

pub fn can_explicit_cast(src: DataType, target: DataType) -> bool {
    find_cast(src, target, CastContext::Explicit).is_some()
}
