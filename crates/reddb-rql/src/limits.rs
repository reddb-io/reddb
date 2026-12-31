#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParserLimits {
    pub max_depth: usize,
    pub max_input_bytes: usize,
    pub max_identifier_chars: usize,
    pub max_tokens: usize,
}

impl Default for ParserLimits {
    fn default() -> Self {
        Self {
            max_depth: 16,
            max_input_bytes: 1024 * 1024,
            max_identifier_chars: 256,
            max_tokens: 8192,
        }
    }
}

impl ParserLimits {
    pub fn permissive() -> Self {
        Self {
            max_depth: 1024,
            max_input_bytes: 16 * 1024 * 1024,
            max_identifier_chars: 4096,
            max_tokens: 65_536,
        }
    }
}

pub const MAX_CHAINED_JOINS: usize = 256;

pub(crate) const MAX_VALUES_CELLS: usize = 65_536;

pub(crate) const MAX_EXTRA_IN_TOKENS: usize = 32_768;

pub const JSON_LITERAL_MAX_DEPTH: u32 = 128;

pub const PARTIAL_INDEX_PREDICATE_MAX_DEPTH: usize = 64;

pub const PARTIAL_INDEX_MAX_CONJUNCTS: usize = 64;
