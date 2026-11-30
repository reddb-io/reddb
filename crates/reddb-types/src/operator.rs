//! Binary-operator vocabulary.
//!
//! `BinOp` is the syntactic binary-operator enum the query AST emits and
//! the coercion spine keys overload resolution on. It is **coercion
//! vocabulary** as much as it is parser vocabulary: the spine
//! (`coercion_spine::resolve_binop`) cannot resolve an operator overload
//! without it, and that spine lives in this keystone crate (ADR 0052).
//!
//! Re-homing only the spine while leaving `BinOp` in the server would force
//! this crate to depend back on `reddb-server` — the exact cycle ADR 0052
//! exists to prevent. So the operator vocabulary moves here and the query
//! AST in `reddb-rql` imports it directly, keeping one operator definition.
//!
//! The move is byte-faithful: the enum, its variant set, and the
//! `precedence()` table was relocated verbatim from the former server AST.

/// Syntactic binary operators. Parsed precedence determines grouping;
/// this enum only identifies the operator itself. Comparison and logical
/// operators live alongside arithmetic so a single `Expr::BinaryOp`
/// walker can cover every infix form the parser emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    // Arithmetic
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    // String
    Concat,
    // Comparison
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsDistinctFrom,
    IsNotDistinctFrom,
    // Logical
    And,
    Or,
}

impl BinOp {
    pub fn is_distinctness_comparison(self) -> bool {
        matches!(self, Self::IsDistinctFrom | Self::IsNotDistinctFrom)
    }

    /// Left-binding precedence for Pratt parsing. Higher = binds tighter.
    /// Mirrors PG gram.y's precedence table for the operators we have.
    pub fn precedence(self) -> u8 {
        match self {
            BinOp::Or => 10,
            BinOp::And => 20,
            BinOp::IsDistinctFrom | BinOp::IsNotDistinctFrom => 28,
            BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => 30,
            BinOp::Concat => 40,
            BinOp::Add | BinOp::Sub => 50,
            BinOp::Mul | BinOp::Div | BinOp::Mod => 60,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn precedence_groups_match_parser_contract() {
        assert_eq!(BinOp::Or.precedence(), 10);
        assert_eq!(BinOp::And.precedence(), 20);
        for op in [
            BinOp::Eq,
            BinOp::Ne,
            BinOp::Lt,
            BinOp::Le,
            BinOp::Gt,
            BinOp::Ge,
        ] {
            assert_eq!(op.precedence(), 30, "{op:?}");
        }
        assert_eq!(BinOp::Concat.precedence(), 40);
        for op in [BinOp::Add, BinOp::Sub] {
            assert_eq!(op.precedence(), 50, "{op:?}");
        }
        for op in [BinOp::Mul, BinOp::Div, BinOp::Mod] {
            assert_eq!(op.precedence(), 60, "{op:?}");
        }
    }
}
