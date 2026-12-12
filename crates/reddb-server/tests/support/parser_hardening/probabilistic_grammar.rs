//! Proptest strategies for valid probabilistic data-structure statements (issue #105).

use proptest::prelude::*;

use super::one_of_static;

pub fn ident() -> impl Strategy<Value = String> {
    "p_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn string_element() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 _.@-]{1,16}".prop_map(|s| format!("'{s}'"))
}

pub fn opt_if_not_exists() -> impl Strategy<Value = &'static str> {
    one_of_static(&["", " IF NOT EXISTS"])
}

pub fn opt_if_exists() -> impl Strategy<Value = &'static str> {
    one_of_static(&["", " IF EXISTS"])
}

pub fn create_drop_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (
            one_of_static(&["HLL", "SKETCH", "FILTER"]),
            opt_if_not_exists(),
            ident()
        )
            .prop_map(|(k, ine, n)| format!("CREATE {k}{ine} {n}")),
        (opt_if_not_exists(), ident(), 1u32..=10_000u32)
            .prop_map(|(ine, n, w)| format!("CREATE SKETCH{ine} {n} WIDTH {w}")),
        (opt_if_not_exists(), ident(), 1u32..=128u32)
            .prop_map(|(ine, n, d)| format!("CREATE SKETCH{ine} {n} DEPTH {d}")),
        (
            opt_if_not_exists(),
            ident(),
            1u32..=10_000u32,
            1u32..=128u32
        )
            .prop_map(|(ine, n, w, d)| format!("CREATE SKETCH{ine} {n} WIDTH {w} DEPTH {d}")),
        (opt_if_not_exists(), ident(), 1u32..=1_000_000u32)
            .prop_map(|(ine, n, c)| format!("CREATE FILTER{ine} {n} CAPACITY {c}")),
        (
            one_of_static(&["HLL", "SKETCH", "FILTER"]),
            opt_if_exists(),
            ident()
        )
            .prop_map(|(k, ie, n)| format!("DROP {k}{ie} {n}")),
    ]
}

pub fn hll_op_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (ident(), prop::collection::vec(string_element(), 1..=8))
            .prop_map(|(name, els)| format!("HLL ADD {name} {}", els.join(" "))),
        prop::collection::vec(ident(), 1..=4).prop_map(|ns| format!("HLL COUNT {}", ns.join(" "))),
        (ident(), prop::collection::vec(ident(), 1..=4))
            .prop_map(|(dest, srcs)| format!("HLL MERGE {dest} {}", srcs.join(" "))),
        ident().prop_map(|n| format!("HLL INFO {n}")),
    ]
}

pub fn sketch_op_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (
            ident(),
            string_element(),
            proptest::option::of(1u64..=1_000_000u64)
        )
            .prop_map(|(n, e, c)| match c {
                Some(cnt) => format!("SKETCH ADD {n} {e} {cnt}"),
                None => format!("SKETCH ADD {n} {e}"),
            }),
        (ident(), string_element()).prop_map(|(n, e)| format!("SKETCH COUNT {n} {e}")),
        (ident(), prop::collection::vec(ident(), 1..=4))
            .prop_map(|(dest, srcs)| format!("SKETCH MERGE {dest} {}", srcs.join(" "))),
        ident().prop_map(|n| format!("SKETCH INFO {n}")),
    ]
}

pub fn filter_op_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (
            one_of_static(&["ADD", "CHECK", "DELETE"]),
            ident(),
            string_element()
        )
            .prop_map(|(op, n, e)| format!("FILTER {op} {n} {e}")),
        (one_of_static(&["COUNT", "INFO"]), ident()).prop_map(|(op, n)| format!("FILTER {op} {n}")),
    ]
}

pub fn modifier_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (opt_if_not_exists(), ident(), 1u32..=1_000_000u32)
            .prop_map(|(ine, n, c)| format!("CREATE FILTER{ine} {n} CAPACITY {c}")),
        (opt_if_not_exists(), ident(), 1u32..=10_000u32)
            .prop_map(|(ine, n, w)| format!("CREATE SKETCH{ine} {n} WIDTH {w}")),
        (ident(), 1u32..=128u32).prop_map(|(n, d)| format!("CREATE SKETCH {n} DEPTH {d}")),
        (ident(), 1u32..=10_000u32, 1u32..=128u32)
            .prop_map(|(n, w, d)| format!("CREATE SKETCH {n} WIDTH {w} DEPTH {d}")),
    ]
}

pub fn any_probabilistic_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        create_drop_stmt(),
        hll_op_stmt(),
        sketch_op_stmt(),
        filter_op_stmt(),
        modifier_stmt(),
    ]
}
