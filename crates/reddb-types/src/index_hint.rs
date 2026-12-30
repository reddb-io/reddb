#[derive(Debug, Clone)]
pub struct IndexHint {
    pub method: IndexHintMethod,
    pub column: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexHintMethod {
    Hash,
    BTree,
    Bitmap,
    Spatial,
}
