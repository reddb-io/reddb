use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "p_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn string_element() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 _.@-]{1,16}".prop_map(|s| format!("'{}'", s))
}

pub fn opt_if_not_exists() -> impl Strategy<Value = &'static str> {
    prop_oneof![Just(""), Just(" IF NOT EXISTS")]
}

pub fn opt_if_exists() -> impl Strategy<Value = &'static str> {
    prop_oneof![Just(""), Just(" IF EXISTS")]
}

pub fn create_drop_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (opt_if_not_exists(), ident()).prop_map(|(ine, n)| format!("CREATE HLL{} {}", ine, n)),
        (opt_if_not_exists(), ident()).prop_map(|(ine, n)| format!("CREATE SKETCH{} {}", ine, n)),
        (opt_if_not_exists(), ident(), 1u32..=10_000u32)
            .prop_map(|(ine, n, w)| format!("CREATE SKETCH{} {} WIDTH {}", ine, n, w)),
        (opt_if_not_exists(), ident(), 1u32..=128u32)
            .prop_map(|(ine, n, d)| format!("CREATE SKETCH{} {} DEPTH {}", ine, n, d)),
        (
            opt_if_not_exists(),
            ident(),
            1u32..=10_000u32,
            1u32..=128u32
        )
            .prop_map(|(ine, n, w, d)| {
                format!("CREATE SKETCH{} {} WIDTH {} DEPTH {}", ine, n, w, d)
            }),
        (opt_if_not_exists(), ident()).prop_map(|(ine, n)| format!("CREATE FILTER{} {}", ine, n)),
        (opt_if_not_exists(), ident(), 1u32..=1_000_000u32)
            .prop_map(|(ine, n, c)| format!("CREATE FILTER{} {} CAPACITY {}", ine, n, c)),
        (
            prop_oneof![Just("HLL"), Just("SKETCH"), Just("FILTER")],
            opt_if_exists(),
            ident(),
        )
            .prop_map(|(kind, ie, n)| format!("DROP {}{} {}", kind, ie, n)),
    ]
}

pub fn hll_op_stmt() -> impl Strategy<Value = String> {
    let add = (ident(), prop::collection::vec(string_element(), 1..=8))
        .prop_map(|(name, els)| format!("HLL ADD {} {}", name, els.join(" ")));
    let count = prop::collection::vec(ident(), 1..=4)
        .prop_map(|names| format!("HLL COUNT {}", names.join(" ")));
    let merge = (ident(), prop::collection::vec(ident(), 1..=4))
        .prop_map(|(dest, srcs)| format!("HLL MERGE {} {}", dest, srcs.join(" ")));
    let info = ident().prop_map(|n| format!("HLL INFO {}", n));
    prop_oneof![add, count, merge, info]
}

pub fn sketch_op_stmt() -> impl Strategy<Value = String> {
    let add_with_count = (ident(), string_element(), 1u64..=1_000_000u64)
        .prop_map(|(n, e, c)| format!("SKETCH ADD {} {} {}", n, e, c));
    let add_no_count =
        (ident(), string_element()).prop_map(|(n, e)| format!("SKETCH ADD {} {}", n, e));
    let count = (ident(), string_element()).prop_map(|(n, e)| format!("SKETCH COUNT {} {}", n, e));
    let merge = (ident(), prop::collection::vec(ident(), 1..=4))
        .prop_map(|(dest, srcs)| format!("SKETCH MERGE {} {}", dest, srcs.join(" ")));
    let info = ident().prop_map(|n| format!("SKETCH INFO {}", n));
    prop_oneof![add_with_count, add_no_count, count, merge, info]
}

pub fn filter_op_stmt() -> impl Strategy<Value = String> {
    let add = (ident(), string_element()).prop_map(|(n, e)| format!("FILTER ADD {} {}", n, e));
    let check = (ident(), string_element()).prop_map(|(n, e)| format!("FILTER CHECK {} {}", n, e));
    let delete =
        (ident(), string_element()).prop_map(|(n, e)| format!("FILTER DELETE {} {}", n, e));
    let count = ident().prop_map(|n| format!("FILTER COUNT {}", n));
    let info = ident().prop_map(|n| format!("FILTER INFO {}", n));
    prop_oneof![add, check, delete, count, info]
}

pub fn modifier_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (ident(), 1u32..=1_000_000u32)
            .prop_map(|(n, c)| format!("CREATE FILTER {} CAPACITY {}", n, c)),
        (ident(), 1u32..=1_000_000u32)
            .prop_map(|(n, c)| format!("CREATE FILTER IF NOT EXISTS {} CAPACITY {}", n, c)),
        (ident(), 1u32..=10_000u32).prop_map(|(n, w)| format!("CREATE SKETCH {} WIDTH {}", n, w)),
        (ident(), 1u32..=10_000u32)
            .prop_map(|(n, w)| format!("CREATE SKETCH IF NOT EXISTS {} WIDTH {}", n, w)),
        (ident(), 1u32..=128u32).prop_map(|(n, d)| format!("CREATE SKETCH {} DEPTH {}", n, d)),
        (ident(), 1u32..=10_000u32, 1u32..=128u32)
            .prop_map(|(n, w, d)| format!("CREATE SKETCH {} WIDTH {} DEPTH {}", n, w, d)),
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
