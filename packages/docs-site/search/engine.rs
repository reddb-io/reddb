//! Standalone docs search. The site builder and the worker use the same
//! WordPiece encoder. Each Wasm instance owns one index and one input buffer.
use std::{cell::RefCell, collections::BTreeMap};

const DIM: usize = 256;
const VOCAB: usize = 29_525;
const TABLE: usize = 2_000 * DIM;
const CANDIDATES: usize = 30;
type Vector = [f32; DIM];

#[derive(Default)]
struct Model {
    rows: Vec<u8>,
    tokens: BTreeMap<String, (usize, f32)>,
}

impl Model {
    // Layout produced by pack-model.mjs. All offsets are byte offsets.
    fn load(mut data: Vec<u8>) -> Self {
        let mapping = TABLE + VOCAB * 4;
        let vocab = std::str::from_utf8(&data[mapping + VOCAB * 2..]).unwrap();
        let mut tokens = BTreeMap::new();
        for (i, word) in vocab.lines().enumerate() {
            let w = TABLE + 4 * i;
            let m = mapping + 2 * i;
            let weight = f32::from_le_bytes(data[w..w + 4].try_into().unwrap());
            let row = u16::from_le_bytes([data[m], data[m + 1]]) as usize * DIM;
            assert!(row < TABLE && weight.is_finite());
            tokens.insert(word.to_owned(), (row, weight));
        }
        assert_eq!(tokens.len(), VOCAB);
        data.truncate(TABLE);
        Self { rows: data, tokens }
    }

    fn encode(&self, text: &str) -> Vector {
        let mut vector = [0.0; DIM];
        let mut tokens = Vec::new();
        // The English model uses greedy longest-match WordPiece, splitting
        // punctuation before tokenization and ignoring unknown words.
        let mut rest = text;
        while !rest.is_empty() && tokens.len() < 512 {
            let first = rest.chars().next().unwrap();
            let len = if first.is_alphanumeric() {
                rest.find(|c: char| !c.is_alphanumeric())
                    .unwrap_or(rest.len())
            } else {
                first.len_utf8()
            };
            let (word, tail) = rest.split_at(len);
            rest = tail;
            if first.is_whitespace() || word.chars().count() > 100 {
                continue;
            }
            let before = tokens.len();
            let mut piece = word;
            while !piece.is_empty() {
                let prefix = if piece.len() == word.len() { "" } else { "##" };
                let mut key = format!("{prefix}{piece}");
                while key.len() > prefix.len() && !self.tokens.contains_key(&key) {
                    key.pop();
                }
                if key.len() == prefix.len() {
                    tokens.truncate(before);
                    break;
                }
                tokens.push(self.tokens[&key]);
                piece = &piece[key.len() - prefix.len()..];
            }
        }
        for (row, weight) in tokens.into_iter().take(512) {
            for (value, &byte) in vector.iter_mut().zip(&self.rows[row..row + DIM]) {
                *value += weight * byte as i8 as f32;
            }
        }
        normalize(vector)
    }
}

fn normalize(mut v: Vector) -> Vector {
    let norm = v
        .iter()
        .map(|x| x * x)
        .sum::<f32>()
        .sqrt()
        .max(f32::EPSILON);
    for x in &mut v {
        *x /= norm;
    }
    v
}

fn terms(s: &str) -> impl Iterator<Item = &str> {
    const STOP: &str = "a an the of to for on in by its and or with after from is are be i me my do does how this that what can could there where when which who why will would should into between as it we you our have has if about using use take get show make find want reddb";
    s.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|s| s.len() > 1 && !STOP.split_ascii_whitespace().any(|w| w == *s))
}

#[derive(Default)]
struct Index {
    postings: BTreeMap<String, Vec<(usize, f32)>>,
    titles: Vec<String>,
    lengths: Vec<f32>,
    vectors: Vec<Vector>,
}

impl Index {
    fn add(&mut self, row: &[u8]) {
        let (bytes, text) = row.split_at(DIM);
        let (title, body) = std::str::from_utf8(text).unwrap().split_once('\t').unwrap();
        let mut counts = BTreeMap::new();
        for term in terms(title)
            .chain(terms(title))
            .chain(terms(title))
            .chain(terms(body))
        {
            *counts.entry(term).or_insert(0.0) += 1.0;
        }
        let id = self.lengths.len();
        self.titles
            .push(title.split(" · ").next().unwrap().to_owned());
        self.lengths.push(counts.values().sum());
        for (word, count) in counts {
            self.postings
                .entry(word.to_owned())
                .or_default()
                .push((id, count));
        }
        self.vectors
            .push(normalize(std::array::from_fn(|i| bytes[i] as i8 as f32)));
    }

    fn search(&self, query: &str, model: Option<&Model>) -> Vec<u32> {
        let n = self.lengths.len();
        let mut scores = vec![0.0_f32; n];
        let avg = (self.lengths.iter().sum::<f32>() / n as f32).max(1.0);
        let mut words = Vec::new();
        for word in terms(query) {
            if words.contains(&word) {
                continue;
            }
            words.push(word);
            if let Some(hits) = self.postings.get(word) {
                // BM25 with extra weight on titles.
                let idf = ((n as f32 + 1.0) / (hits.len() as f32 + 0.5)).ln();
                for &(id, tf) in hits {
                    scores[id] +=
                        idf * tf * 2.2 / (tf + 1.2 * (0.45 + 0.55 * self.lengths[id] / avg));
                }
            }
        }
        let mut ids: Vec<_> = (0..n).filter(|&i| scores[i] > 0.0).collect();
        ids.sort_by(|&a, &b| scores[b].total_cmp(&scores[a]));
        // Preserve exact lookups. Unknown words can use Pagefind and the
        // palette's typo matching instead of returning arbitrary neighbors.
        if let Some(model) = model.filter(|_| words.len() > 1 && !ids.is_empty()) {
            let v = model.encode(query);
            let cosine: Vec<f32> = self
                .vectors
                .iter()
                .map(|row| v.iter().zip(row).map(|(a, b)| a * b).sum())
                .collect();
            let mut nearest: Vec<_> = (0..n).collect();
            nearest.sort_by(|&a, &b| cosine[b].total_cmp(&cosine[a]));
            scores.fill(0.0);
            // Weighted reciprocal rank fusion. Favor literal SQL names.
            for (order, weight) in [(&ids, 1.0), (&nearest, 0.5)] {
                for (rank, &id) in order.iter().take(CANDIDATES).enumerate() {
                    scores[id] += weight / (11 + rank) as f32;
                }
            }
            ids = (0..n).filter(|&i| scores[i] > 0.0).collect();
            ids.sort_by(|&a, &b| scores[b].total_cmp(&scores[a]));
        }
        // A literal heading always beats a related example that mentions it.
        ids.sort_by_key(|&id| self.titles[id] != query);
        ids.into_iter().take(12).map(|id| id as u32).collect()
    }
}

thread_local! {
    static INPUT: RefCell<Vec<u8>> = RefCell::default();
    static MODEL: RefCell<Option<Model>> = RefCell::default();
    static INDEX: RefCell<Index> = RefCell::default();
    static RESULTS: RefCell<Vec<u32>> = RefCell::default();
}

// The host writes exactly len bytes before invoking an operation. Returned
// pointers remain valid until the next call on this instance.
#[unsafe(no_mangle)]
pub extern "C" fn input(len: usize) -> *mut u8 {
    INPUT.with_borrow_mut(|buf| {
        buf.resize(len, 0);
        buf.as_mut_ptr()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn load_model() {
    MODEL.set(Some(Model::load(INPUT.take())));
}

#[unsafe(no_mangle)]
pub extern "C" fn embed() -> *const u8 {
    INPUT.with_borrow_mut(|buf| {
        let v = MODEL.with_borrow(|m| {
            m.as_ref()
                .unwrap()
                .encode(std::str::from_utf8(buf).unwrap())
        });
        buf.clear();
        buf.extend(v.map(|x| (x * 127.0).round() as i8 as u8));
        buf.as_ptr()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn add() {
    INDEX.with_borrow_mut(|index| INPUT.with_borrow(|row| index.add(row)));
}

#[unsafe(no_mangle)]
pub extern "C" fn search() -> usize {
    let hits = INDEX.with_borrow(|i| {
        MODEL.with_borrow(|m| {
            INPUT.with_borrow(|q| i.search(std::str::from_utf8(q).unwrap(), m.as_ref()))
        })
    });
    let count = hits.len();
    RESULTS.set(hits);
    count
}

#[unsafe(no_mangle)]
pub extern "C" fn results() -> *const u32 {
    RESULTS.with_borrow(|r| r.as_ptr())
}
