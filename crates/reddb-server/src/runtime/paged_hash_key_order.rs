//! The order in which a HASH index stores its keys.
//!
//! A stored key has 32 bytes. As a hash of the column's value alone it lies
//! anywhere in the tree, whatever order the rows arrive in, so a load writes
//! nearly every page of a large index again and again. In the order of the
//! values, new keys that follow each other share a few pages (B-992).
//!
//! The front keeps the order and the rest stays a hash. Readers compare the
//! whole value with the row, so keys that share both cannot give a wrong row.
use super::*;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use reddb_types::DataType;

/// Bytes of a stored key that can hold the start of the value.
const FRONT_BYTES: usize = 16;

/// How the bytes of a column's value are ordered. The numbers are stored on
/// disk as a part of the index's identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum KeyOrder {
    Signed = 1,
    Unsigned = 2,
    Text = 3,
    Uuid = 4,
}

impl KeyOrder {
    /// Only types whose rows already hold the value as it is. A secret, a
    /// password and every type that is not named here keep the hash.
    fn of(ty: DataType) -> Option<Self> {
        match ty {
            DataType::Integer | DataType::BigInt => Some(Self::Signed),
            DataType::UnsignedInteger => Some(Self::Unsigned),
            DataType::Text => Some(Self::Text),
            DataType::Uuid => Some(Self::Uuid),
            _ => None,
        }
    }

    /// Writes the start of `value` to `front`. `false` if the value is not of
    /// the declared type: such a key keeps the hash.
    fn write(self, value: &[u8], front: &mut [u8]) -> bool {
        match self {
            Self::Signed | Self::Unsigned => {
                let Ok(number) = <[u8; 8]>::try_from(value) else {
                    return false;
                };
                let mut number = u64::from_le_bytes(number);
                if self == Self::Signed {
                    // -1 comes before 0.
                    number ^= 1 << 63;
                }
                front[..8].copy_from_slice(&number.to_be_bytes());
            }
            Self::Text | Self::Uuid => {
                if self == Self::Uuid && value.len() != 16 {
                    return false;
                }
                let bytes = value.len().min(front.len());
                front[..bytes].copy_from_slice(&value[..bytes]);
                front[bytes..].fill(0);
            }
        }
        true
    }
}

/// The orders of the first columns of an index, up to the first column without
/// one. Empty: the index keeps the hash.
pub(super) fn of_columns(
    contract: Option<&CollectionContract>,
    columns: &[String],
) -> Vec<KeyOrder> {
    let Some(contract) = contract.filter(|c| c.declared_model == CollectionModel::TABLE) else {
        return Vec::new();
    };
    columns
        .iter()
        .take(2)
        .map_while(|name| {
            let column = (contract.declared_columns.iter()).find(|column| column.name == *name)?;
            KeyOrder::of(DataType::from_sql_name(&column.data_type)?)
        })
        .collect()
}

/// The identity of an index whose keys are stored in `order`, from the one it
/// has with hashes alone. A program that does not know the order does not know
/// the identity either, and builds its own index instead of searching this one.
pub(super) fn identity(
    hashed: &SecondaryIndexIdentity,
    order: &[KeyOrder],
) -> SecondaryIndexIdentity {
    let mut definition = Sha256::new();
    definition.update(b"runtime-hash-key-order-v1");
    definition.update([order.len() as u8]);
    for column in order {
        definition.update([*column as u8]);
    }
    definition.update(hashed.definition);
    SecondaryIndexIdentity {
        codec_version: hashed.codec_version,
        definition: definition.finalize().into(),
    }
}

/// Puts the start of `raw`, the canonical bytes of the index's columns, in
/// front of its hash. The result depends on `order` and `raw` alone.
pub(super) fn put_in_front(
    order: &[KeyOrder],
    composite: bool,
    mut raw: &[u8],
    key: &mut [u8; 32],
) {
    let width = if composite {
        FRONT_BYTES / 2
    } else {
        FRONT_BYTES
    };
    for (column, front) in order.iter().zip(key[..FRONT_BYTES].chunks_exact_mut(width)) {
        let value = if composite {
            // The length of every column's bytes stands before them.
            let Some((length, rest)) = raw.split_first_chunk::<4>() else {
                return;
            };
            let Some((value, rest)) = rest.split_at_checked(u32::from_le_bytes(*length) as usize)
            else {
                return;
            };
            raw = rest;
            value
        } else {
            raw
        };
        if !column.write(value, front) {
            return;
        }
    }
}

#[cfg(test)]
#[path = "paged_hash_key_order_tests.rs"]
mod disk_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::index_store::hash_index_key;
    use reddb_types::Value;

    fn stored(order: &[KeyOrder], values: &[Value]) -> [u8; 32] {
        let columns: Vec<String> = (0..values.len()).map(|n| format!("c{n}")).collect();
        let fields: Vec<_> = columns
            .iter()
            .cloned()
            .zip(values.iter().cloned())
            .collect();
        let raw = hash_index_key(&columns, &fields).expect("key");
        let mut key = Sha256::digest(&raw).into();
        put_in_front(order, values.len() > 1, &raw, &mut key);
        key
    }

    #[test]
    fn stored_keys_have_the_order_of_their_values() {
        let numbers = [
            i64::MIN,
            -70_000,
            -256,
            -1,
            0,
            1,
            255,
            256,
            70_000,
            i64::MAX,
        ];
        let texts = [
            "",
            "a",
            "a!",
            "customer-000122",
            "customer-000123",
            "customer-1",
            "é",
        ];
        let ids = [0u128, 1, 1 << 64, u128::MAX].map(|id| Value::Uuid(id.to_be_bytes()));
        for (order, values) in [
            (KeyOrder::Signed, numbers.map(Value::Integer).to_vec()),
            (KeyOrder::Signed, numbers.map(Value::BigInt).to_vec()),
            (
                KeyOrder::Unsigned,
                [0, 1, 256, u64::MAX].map(Value::UnsignedInteger).to_vec(),
            ),
            (KeyOrder::Text, texts.map(Value::text).to_vec()),
            (KeyOrder::Uuid, ids.to_vec()),
        ] {
            let keys: Vec<_> = (values.iter())
                .map(|value| stored(&[order], std::slice::from_ref(value)))
                .collect();
            assert!(keys.is_sorted_by(|a, b| a < b), "{order:?}: {values:?}");
        }

        let pairs: Vec<_> = [(-1, "z"), (7, "a"), (7, "b"), (7, "b1"), (8, "")]
            .map(|(tenant, id)| [Value::Integer(tenant), Value::text(id)])
            .iter()
            .map(|pair| stored(&[KeyOrder::Signed, KeyOrder::Text], pair))
            .collect();
        assert!(pairs.is_sorted_by(|a, b| a < b));

        // `no_index_leaves_a_secret_in_plain_text` searches for this many letters.
        let pair = [Value::Integer(1), Value::text("zq901secret")];
        let key = stored(&[KeyOrder::Signed, KeyOrder::Text], &pair);
        assert_eq!(&key[8..16], b"zq901sec");
    }

    #[test]
    fn values_that_share_their_start_keep_their_own_key() {
        let text = |value: &str| stored(&[KeyOrder::Text], &[Value::text(value)]);
        let (short, long) = (text("customer-0001231"), text("customer-00012312"));
        assert_eq!(short[..16], long[..16]);
        assert_ne!(short, long);
        // An empty end is not the same as a zero byte.
        assert_ne!(text("a"), text("a\0"));
    }

    #[test]
    fn a_value_of_another_type_keeps_the_hash() {
        for (order, value) in [
            (KeyOrder::Signed, Value::Null),
            (KeyOrder::Signed, Value::text("text")),
            (KeyOrder::Uuid, Value::text("not an id")),
        ] {
            let fields = [("c0".to_string(), value.clone())];
            let raw = hash_index_key(&["c0".into()], &fields).expect("key");
            let hash: [u8; 32] = Sha256::digest(&raw).into();
            assert_eq!(
                stored(&[order], std::slice::from_ref(&value)),
                hash,
                "{value:?}"
            );
        }
    }

    /// The index must not show more of a value than the row does.
    #[test]
    fn only_types_that_are_stored_as_they_are_get_an_order() {
        let ordered: Vec<DataType> = (0..=u8::MAX)
            .filter_map(DataType::from_byte)
            .filter(|ty| KeyOrder::of(*ty).is_some())
            .collect();
        assert_eq!(
            ordered,
            [
                DataType::Integer,
                DataType::UnsignedInteger,
                DataType::Text,
                DataType::Uuid,
                DataType::BigInt,
            ]
        );
        for name in ["SECRET", "PASSWORD", "secret", " Password "] {
            let ty = DataType::from_sql_name(name);
            assert!(
                matches!(ty, Some(DataType::Secret | DataType::Password)),
                "{name}: {ty:?}"
            );
        }
    }
}
