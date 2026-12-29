use crate::types::DataType;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorKind {
    Infix,
    Prefix,
    Postfix,
}

#[derive(Debug, Clone, Copy)]
pub struct OperatorEntry {
    pub name: &'static str,
    pub lhs_type: DataType,
    pub rhs_type: DataType,
    pub return_type: DataType,
    pub kind: OperatorKind,
}

const fn infix(name: &'static str, lhs: DataType, rhs: DataType, ret: DataType) -> OperatorEntry {
    OperatorEntry {
        name,
        lhs_type: lhs,
        rhs_type: rhs,
        return_type: ret,
        kind: OperatorKind::Infix,
    }
}

const fn prefix(name: &'static str, operand: DataType, ret: DataType) -> OperatorEntry {
    OperatorEntry {
        name,
        lhs_type: DataType::Nullable,
        rhs_type: operand,
        return_type: ret,
        kind: OperatorKind::Prefix,
    }
}

pub const OPERATOR_CATALOG: &[OperatorEntry] = {
    use DataType::*;
    &[
        infix("=", Temperature, Temperature, Boolean),
        infix("<>", Temperature, Temperature, Boolean),
        infix("<", Temperature, Temperature, Boolean),
        infix("<=", Temperature, Temperature, Boolean),
        infix(">", Temperature, Temperature, Boolean),
        infix(">=", Temperature, Temperature, Boolean),
        infix("+", Integer, Integer, Integer),
        infix("+", Integer, Float, Float),
        infix("+", Float, Integer, Float),
        infix("+", Float, Float, Float),
        infix("+", BigInt, BigInt, BigInt),
        infix("+", Decimal, Decimal, Decimal),
        infix("-", Integer, Integer, Integer),
        infix("-", Float, Float, Float),
        infix("-", BigInt, BigInt, BigInt),
        infix("-", Decimal, Decimal, Decimal),
        prefix("-", Integer, Integer),
        prefix("-", Float, Float),
        prefix("-", BigInt, BigInt),
        prefix("-", Decimal, Decimal),
        infix("*", Integer, Integer, Integer),
        infix("*", Float, Float, Float),
        infix("*", BigInt, BigInt, BigInt),
        infix("/", Integer, Integer, Integer),
        infix("/", Integer, BigInt, BigInt),
        infix("/", BigInt, Integer, BigInt),
        infix("/", BigInt, BigInt, BigInt),
        infix("/", Float, Float, Float),
        infix("%", Integer, Integer, Integer),
        infix("%", BigInt, BigInt, BigInt),
        infix("||", Text, Text, Text),
        infix("=", Integer, Integer, Boolean),
        infix("=", Float, Float, Boolean),
        infix("=", Text, Text, Boolean),
        infix("=", Boolean, Boolean, Boolean),
        infix("=", Uuid, Uuid, Boolean),
        infix("=", Timestamp, Timestamp, Boolean),
        infix("<>", Integer, Integer, Boolean),
        infix("<>", Float, Float, Boolean),
        infix("<>", Text, Text, Boolean),
        infix("<", Integer, Integer, Boolean),
        infix("<", Float, Float, Boolean),
        infix("<", Text, Text, Boolean),
        infix("<", Timestamp, Timestamp, Boolean),
        infix("<=", Integer, Integer, Boolean),
        infix("<=", Float, Float, Boolean),
        infix("<=", Text, Text, Boolean),
        infix(">", Integer, Integer, Boolean),
        infix(">", Float, Float, Boolean),
        infix(">", Text, Text, Boolean),
        infix(">=", Integer, Integer, Boolean),
        infix(">=", Float, Float, Boolean),
        infix(">=", Text, Text, Boolean),
        infix("=", TimestampMs, TimestampMs, Boolean),
        infix("<>", TimestampMs, TimestampMs, Boolean),
        infix("<", TimestampMs, TimestampMs, Boolean),
        infix("<=", TimestampMs, TimestampMs, Boolean),
        infix(">", TimestampMs, TimestampMs, Boolean),
        infix(">=", TimestampMs, TimestampMs, Boolean),
        infix("AND", Boolean, Boolean, Boolean),
        infix("OR", Boolean, Boolean, Boolean),
        prefix("NOT", Boolean, Boolean),
    ]
};

pub fn lookup(name: &str) -> Vec<&'static OperatorEntry> {
    OPERATOR_CATALOG.iter().filter(|e| e.name == name).collect()
}

pub fn resolve(
    name: &str,
    kind: OperatorKind,
    lhs: DataType,
    rhs: DataType,
) -> Option<&'static OperatorEntry> {
    let candidates: Vec<&'static OperatorEntry> = OPERATOR_CATALOG
        .iter()
        .filter(|e| e.name == name && e.kind == kind)
        .collect();

    if candidates.is_empty() {
        return None;
    }

    let mut best: Option<(usize, &'static OperatorEntry)> = None;
    for entry in candidates {
        let lhs_match = match kind {
            OperatorKind::Infix => (entry.lhs_type == lhs) as usize,
            OperatorKind::Prefix | OperatorKind::Postfix => 0,
        };
        let rhs_match = (entry.rhs_type == rhs) as usize;
        let score = lhs_match + rhs_match;
        if score == 0 && OPERATOR_CATALOG.iter().filter(|e| e.name == name).count() > 1 {
            continue;
        }

        match best {
            None => best = Some((score, entry)),
            Some((prev_score, prev_entry)) => {
                if score > prev_score
                    || (score == prev_score
                        && entry.return_type.is_preferred()
                        && !prev_entry.return_type.is_preferred())
                {
                    best = Some((score, entry));
                }
            }
        }
    }

    best.map(|(_, entry)| entry)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookup_returns_all_overloads_for_symbol() {
        let plus = lookup("+");
        assert!(plus.len() >= 6);
        assert!(plus.iter().all(|entry| entry.name == "+"));
        assert!(lookup("??").is_empty());
    }

    #[test]
    fn resolve_picks_exact_infix_and_prefix_overloads() {
        let add = resolve("+", OperatorKind::Infix, DataType::Integer, DataType::Float)
            .expect("int + float overload");
        assert_eq!(add.return_type, DataType::Float);
        assert_eq!(add.kind, OperatorKind::Infix);

        let not = resolve(
            "NOT",
            OperatorKind::Prefix,
            DataType::Nullable,
            DataType::Boolean,
        )
        .expect("NOT boolean overload");
        assert_eq!(not.lhs_type, DataType::Nullable);
        assert_eq!(not.return_type, DataType::Boolean);
    }

    #[test]
    fn resolve_rejects_unknown_and_mismatched_overloads() {
        assert!(resolve(
            "??",
            OperatorKind::Infix,
            DataType::Integer,
            DataType::Integer
        )
        .is_none());
        assert!(resolve(
            "+",
            OperatorKind::Postfix,
            DataType::Integer,
            DataType::Integer
        )
        .is_none());
        assert!(resolve("+", OperatorKind::Infix, DataType::Boolean, DataType::Text).is_none());
    }
}
