use super::super::entity::{EntityId, UnifiedEntity};

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub matches: Vec<ScoredMatch>,
    pub scanned: usize,
    pub execution_time_us: u64,
    pub explanation: String,
}

impl QueryResult {
    pub fn empty() -> Self {
        Self {
            matches: Vec::new(),
            scanned: 0,
            execution_time_us: 0,
            explanation: String::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.matches.len()
    }

    pub fn is_empty(&self) -> bool {
        self.matches.is_empty()
    }

    pub fn top(&self, n: usize) -> Vec<&ScoredMatch> {
        self.matches.iter().take(n).collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &ScoredMatch> {
        self.matches.iter()
    }

    pub fn entities(&self) -> Vec<&UnifiedEntity> {
        self.matches.iter().map(|m| &m.entity).collect()
    }
}

#[derive(Debug, Clone)]
pub struct ScoredMatch {
    pub entity: UnifiedEntity,
    pub score: f32,
    pub components: MatchComponents,
    pub path: Option<Vec<EntityId>>,
}

#[derive(Debug, Clone, Default)]
pub struct MatchComponents {
    pub vector_similarity: Option<f32>,
    pub text_relevance: Option<f32>,
    pub graph_match: Option<f32>,
    pub structured_match: Option<f32>,
    pub filter_match: bool,
    pub hop_distance: Option<u32>,
    pub final_score: Option<f32>,
}
