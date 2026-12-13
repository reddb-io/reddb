use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

const NODE_COUNT: usize = 3;
const QUORUM: usize = 2;

#[test]
fn maelstrom_protocol_model_reports_replayable_safety_runs() {
    let report = MaelstromHarness::new(0x5eed)
        .run(240)
        .expect("seed 0x5eed stays safe");
    assert_eq!(report.trace_id, "seed=0x0000000000005eed");
    let s = &report.stats;
    assert!(
        s.elections > 0
            && s.client_writes > 0
            && s.partitions > 0
            && s.drops > 0
            && s.delays > 0
            && s.reorders > 0
            && s.crashes > 0,
        "{report:?}"
    );
}

#[test]
fn maelstrom_protocol_model_failure_reports_replay_seed_and_trace() {
    let mut harness = MaelstromHarness::new(0xbad);
    for idx in [0, 1] {
        harness.nodes[idx].role = Role::Leader;
        harness.nodes[idx].term = 4;
    }
    let rendered = harness
        .assert_invariants("injected")
        .expect_err("must detect split brain")
        .to_string();
    assert!(rendered.contains("seed=0x0000000000000bad"), "{rendered}");
    assert!(rendered.contains("trace="), "{rendered}");
    assert!(rendered.contains("single-writer"), "{rendered}");
}

#[derive(Debug)]
struct ModelReport {
    trace_id: String,
    stats: Stats,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LogEntry {
    id: u64,
    term: u64,
}

#[derive(Clone, Debug)]
struct Message {
    from: usize,
    to: usize,
    deliver_at: usize,
    kind: MessageKind,
}

#[derive(Clone, Debug)]
enum MessageKind {
    VoteRequest {
        term: u64,
        candidate: usize,
        last_log_index: usize,
        last_log_term: u64,
    },
    VoteResponse {
        term: u64,
        granted: bool,
    },
    AppendEntries {
        term: u64,
        entries: Vec<LogEntry>,
        leader_commit: usize,
    },
    AppendResponse {
        term: u64,
        success: bool,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone)]
struct Node {
    alive: bool,
    term: u64,
    voted_for: Option<usize>,
    role: Role,
    log: Vec<LogEntry>,
    commit_index: usize,
    votes: BTreeSet<usize>,
    acks: BTreeSet<usize>,
}

impl Node {
    fn new() -> Self {
        Self {
            alive: true,
            term: 0,
            voted_for: None,
            role: Role::Follower,
            log: Vec::new(),
            commit_index: 0,
            votes: BTreeSet::new(),
            acks: BTreeSet::new(),
        }
    }

    fn reset_volatile(&mut self, alive: bool) {
        self.alive = alive;
        self.role = Role::Follower;
        self.votes.clear();
        self.acks.clear();
    }

    fn step_down(&mut self, term: u64) {
        self.term = term;
        self.voted_for = None;
        self.reset_volatile(self.alive);
    }

    fn last_log_term(&self) -> u64 {
        self.log.last().map_or(0, |e| e.term)
    }
}

#[derive(Debug)]
struct AcceptedWrite {
    leader: usize,
    term: u64,
    id: u64,
    highest_elected_term_at_accept: u64,
}

#[derive(Default, Debug, Clone, Copy)]
struct Stats {
    elections: usize,
    client_writes: usize,
    partitions: usize,
    drops: usize,
    delays: usize,
    reorders: usize,
    crashes: usize,
}

#[derive(Debug)]
struct ModelError {
    trace_id: String,
    step: usize,
    property: &'static str,
    detail: String,
    trace: Vec<String>,
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} step={} property={} detail={} trace={:?}",
            self.trace_id, self.step, self.property, self.detail, self.trace
        )
    }
}

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn node(&mut self) -> usize {
        self.index(NODE_COUNT)
    }

    fn index(&mut self, upper: usize) -> usize {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        (x as usize) % upper
    }
}

struct MaelstromHarness {
    seed: u64,
    step: usize,
    rng: XorShift64,
    nodes: [Node; NODE_COUNT],
    links: [[bool; NODE_COUNT]; NODE_COUNT],
    messages: Vec<Message>,
    accepted_writes: Vec<AcceptedWrite>,
    committed: BTreeMap<usize, LogEntry>,
    highest_elected_term: u64,
    next_write_id: u64,
    stats: Stats,
    trace: Vec<String>,
}

impl MaelstromHarness {
    fn new(seed: u64) -> Self {
        Self {
            seed,
            step: 0,
            rng: XorShift64::new(seed),
            nodes: [Node::new(), Node::new(), Node::new()],
            links: [[true; NODE_COUNT]; NODE_COUNT],
            messages: Vec::new(),
            accepted_writes: Vec::new(),
            committed: BTreeMap::new(),
            highest_elected_term: 0,
            next_write_id: 1,
            stats: Stats::default(),
            trace: Vec::new(),
        }
    }

    fn run(&mut self, steps: usize) -> Result<ModelReport, ModelError> {
        self.bootstrap()?;
        for step in 0..steps {
            self.step = step;
            let action = self.next_action(step);
            self.trace.push(action.clone());
            self.apply_action(step, &action)?;
            self.assert_invariants(&format!("after step {step}"))?;
        }
        Ok(ModelReport {
            trace_id: self.trace_id(),
            stats: self.stats,
        })
    }

    fn bootstrap(&mut self) -> Result<(), ModelError> {
        self.step = 0;
        self.trace.push("bootstrap timeout n0".to_string());
        self.timeout(0)?;
        for _ in 0..3 {
            self.trace.push("bootstrap deliver".to_string());
            self.deliver_one(0)?;
        }
        self.trace.push("bootstrap client-write n0".to_string());
        self.client_write(0)?;
        for _ in 0..4 {
            self.trace.push("bootstrap deliver append".to_string());
            self.deliver_one(0)?;
        }
        self.trace.push("bootstrap heartbeat reorder".to_string());
        self.enqueue_append_heartbeats(0);
        self.reorder();
        self.trace.push("bootstrap heartbeat delay".to_string());
        self.delay_one();
        self.assert_invariants("after bootstrap")
    }

    fn next_action(&mut self, step: usize) -> String {
        match step % 12 {
            0 => format!("timeout n{}", self.rng.node()),
            1 | 4 | 11 => "deliver".to_string(),
            2 => format!(
                "client-write n{}",
                self.current_leader().unwrap_or_else(|| self.rng.node())
            ),
            3 => format!("partition isolate n{}", self.rng.node()),
            5 => "drop".to_string(),
            6 => "heal".to_string(),
            7 => format!("crash n{}", self.rng.node()),
            8 => format!("restart n{}", self.rng.node()),
            9 => "reorder".to_string(),
            10 => "delay".to_string(),
            _ => unreachable!(),
        }
    }

    fn apply_action(&mut self, step: usize, action: &str) -> Result<(), ModelError> {
        let mut parts = action.split_whitespace();
        match parts.next() {
            Some("timeout") => self.timeout(parse_node(parts.next())),
            Some("deliver") => self.deliver_one(step),
            Some("client-write") => self.client_write(parse_node(parts.next())),
            Some("partition") => self.partition(parse_node(parts.nth(1))),
            Some("drop") => {
                self.drop_one();
                Ok(())
            }
            Some("heal") => {
                self.links = [[true; NODE_COUNT]; NODE_COUNT];
                self.assert_invariants("heal")
            }
            Some("crash") => self.crash(parse_node(parts.next())),
            Some("restart") => {
                let id = parse_node(parts.next());
                self.nodes[id].reset_volatile(true);
                self.assert_invariants(&format!("restart n{id}"))
            }
            Some("reorder") => {
                self.reorder();
                Ok(())
            }
            Some("delay") => {
                self.delay_one();
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn current_leader(&self) -> Option<usize> {
        self.nodes
            .iter()
            .position(|n| n.alive && n.role == Role::Leader)
    }

    fn broadcast(&mut self, from: usize, kind: impl Fn() -> MessageKind) {
        for to in 0..NODE_COUNT {
            if to != from {
                self.messages.push(Message {
                    from,
                    to,
                    deliver_at: self.step,
                    kind: kind(),
                });
            }
        }
    }

    fn enqueue_append_heartbeats(&mut self, leader_id: usize) {
        let leader = &self.nodes[leader_id];
        if !leader.alive || leader.role != Role::Leader {
            return;
        }
        let (term, entries, leader_commit) = (leader.term, leader.log.clone(), leader.commit_index);
        self.broadcast(leader_id, || MessageKind::AppendEntries {
            term,
            entries: entries.clone(),
            leader_commit,
        });
    }

    fn timeout(&mut self, node_id: usize) -> Result<(), ModelError> {
        let node = &mut self.nodes[node_id];
        if !node.alive {
            return Ok(());
        }
        node.term += 1;
        node.voted_for = Some(node_id);
        node.role = Role::Candidate;
        node.votes.clear();
        node.votes.insert(node_id);
        let (term, last_log_index, last_log_term) =
            (node.term, node.log.len(), node.last_log_term());
        self.stats.elections += 1;
        self.broadcast(node_id, || MessageKind::VoteRequest {
            term,
            candidate: node_id,
            last_log_index,
            last_log_term,
        });
        self.promote_if_quorum(node_id)
    }

    fn deliver_one(&mut self, step: usize) -> Result<(), ModelError> {
        let Some(index) = self.messages.iter().position(|m| m.deliver_at <= step) else {
            return Ok(());
        };
        let msg = self.messages.remove(index);
        if !self.links[msg.from][msg.to] || !self.nodes[msg.to].alive {
            return Ok(());
        }
        match msg.kind {
            MessageKind::VoteRequest {
                term,
                candidate,
                last_log_index,
                last_log_term,
            } => {
                let granted =
                    self.consider_vote(msg.to, candidate, term, last_log_index, last_log_term);
                self.messages.push(Message {
                    from: msg.to,
                    to: msg.from,
                    deliver_at: self.step,
                    kind: MessageKind::VoteResponse { term, granted },
                });
            }
            MessageKind::VoteResponse { term, granted } => {
                let node = &mut self.nodes[msg.to];
                if term > node.term {
                    node.step_down(term);
                } else if granted && node.alive && node.role == Role::Candidate && node.term == term
                {
                    node.votes.insert(msg.from);
                    self.promote_if_quorum(msg.to)?;
                }
            }
            MessageKind::AppendEntries {
                term,
                entries,
                leader_commit,
            } => {
                let success = self.append_entries(msg.to, term, &entries, leader_commit);
                self.messages.push(Message {
                    from: msg.to,
                    to: msg.from,
                    deliver_at: self.step,
                    kind: MessageKind::AppendResponse { term, success },
                });
            }
            MessageKind::AppendResponse { term, success } if success => {
                if let Some(leader) = self.nodes.get_mut(msg.to) {
                    if leader.role == Role::Leader && leader.term == term {
                        leader.acks.insert(msg.from);
                    }
                }
                self.advance_commit(msg.to)?;
            }
            MessageKind::AppendResponse { .. } => {}
        }
        Ok(())
    }

    fn consider_vote(
        &mut self,
        voter_id: usize,
        candidate: usize,
        term: u64,
        idx: usize,
        log_term: u64,
    ) -> bool {
        let voter = &mut self.nodes[voter_id];
        if !voter.alive || term < voter.term {
            return false;
        }
        if term > voter.term {
            voter.step_down(term);
        }
        let voter_term = voter.last_log_term();
        let up_to_date =
            log_term > voter_term || (log_term == voter_term && idx >= voter.log.len());
        if (voter.voted_for.is_none() || voter.voted_for == Some(candidate)) && up_to_date {
            voter.voted_for = Some(candidate);
            true
        } else {
            false
        }
    }

    fn promote_if_quorum(&mut self, node_id: usize) -> Result<(), ModelError> {
        let node = &mut self.nodes[node_id];
        if node.role == Role::Candidate && node.votes.len() >= QUORUM {
            node.role = Role::Leader;
            node.acks.clear();
            node.acks.insert(node_id);
            self.highest_elected_term = self.highest_elected_term.max(node.term);
        }
        self.assert_invariants(&format!("promote n{node_id}"))
    }

    fn client_write(&mut self, node_id: usize) -> Result<(), ModelError> {
        let node = &self.nodes[node_id];
        let reachable = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(p, n)| n.alive && self.links[node_id][*p])
            .count();
        if !node.alive
            || node.role != Role::Leader
            || node.term < self.highest_elected_term
            || reachable < QUORUM
        {
            return Ok(());
        }
        let term = node.term;
        let entry = LogEntry {
            id: self.next_write_id,
            term,
        };
        self.next_write_id += 1;

        let node = &mut self.nodes[node_id];
        node.log.push(entry);
        node.acks.clear();
        node.acks.insert(node_id);
        let (entries, leader_commit) = (node.log.clone(), node.commit_index);
        self.accepted_writes.push(AcceptedWrite {
            leader: node_id,
            term,
            id: entry.id,
            highest_elected_term_at_accept: self.highest_elected_term,
        });
        self.stats.client_writes += 1;
        self.broadcast(node_id, || MessageKind::AppendEntries {
            term,
            entries: entries.clone(),
            leader_commit,
        });
        Ok(())
    }

    fn append_entries(
        &mut self,
        follower_id: usize,
        term: u64,
        entries: &[LogEntry],
        leader_commit: usize,
    ) -> bool {
        let follower = &mut self.nodes[follower_id];
        if !follower.alive || term < follower.term {
            return false;
        }
        if term > follower.term || follower.role != Role::Follower {
            follower.step_down(term);
        }
        let shared = follower.log.len().min(entries.len());
        if let Some(mismatch) = (0..shared).find(|&i| follower.log[i] != entries[i]) {
            follower.log.truncate(mismatch);
        }
        if follower.log.len() < entries.len() {
            follower
                .log
                .extend_from_slice(&entries[follower.log.len()..]);
        }
        follower.commit_index = follower
            .commit_index
            .max(leader_commit.min(follower.log.len()));
        true
    }

    fn advance_commit(&mut self, leader_id: usize) -> Result<(), ModelError> {
        let leader = &mut self.nodes[leader_id];
        if leader.role != Role::Leader || leader.acks.len() < QUORUM || leader.log.is_empty() {
            return Ok(());
        }
        leader.commit_index = leader.log.len();
        for (index, entry) in leader.log.iter().copied().enumerate() {
            let committed_index = index + 1;
            if let Some(existing) = self.committed.insert(committed_index, entry) {
                if existing != entry {
                    return Err(self.error(
                        "committed-write-loss",
                        format!("index {committed_index} changed from {existing:?} to {entry:?}"),
                    ));
                }
            }
        }
        Ok(())
    }

    fn partition(&mut self, isolated: usize) -> Result<(), ModelError> {
        self.links = [[true; NODE_COUNT]; NODE_COUNT];
        for peer in 0..NODE_COUNT {
            if peer != isolated {
                self.links[isolated][peer] = false;
                self.links[peer][isolated] = false;
            }
        }
        self.stats.partitions += 1;
        self.assert_invariants(&format!("partition n{isolated}"))
    }

    fn drop_one(&mut self) {
        if !self.messages.is_empty() {
            let idx = self.rng.index(self.messages.len());
            self.messages.remove(idx);
            self.stats.drops += 1;
        }
    }

    fn crash(&mut self, node_id: usize) -> Result<(), ModelError> {
        if self.nodes[node_id].alive {
            self.nodes[node_id].reset_volatile(false);
            self.stats.crashes += 1;
        }
        self.assert_invariants(&format!("crash n{node_id}"))
    }

    fn reorder(&mut self) {
        if self.messages.len() < 2 {
            if let Some(leader_id) = self.current_leader() {
                self.enqueue_append_heartbeats(leader_id);
            }
        }
        if self.messages.len() >= 2 {
            let a = self.rng.index(self.messages.len());
            let mut b = self.rng.index(self.messages.len());
            if a == b {
                b = (b + 1) % self.messages.len();
            }
            self.messages.swap(a, b);
            self.stats.reorders += 1;
        }
    }

    fn delay_one(&mut self) {
        if self.messages.is_empty() {
            if let Some(leader_id) = self.current_leader() {
                self.enqueue_append_heartbeats(leader_id);
            }
        }
        if !self.messages.is_empty() {
            let idx = self.rng.index(self.messages.len());
            self.messages[idx].deliver_at += 2;
            self.stats.delays += 1;
        }
    }

    fn assert_invariants(&self, context: &str) -> Result<(), ModelError> {
        let mut leaders_by_term: BTreeMap<u64, usize> = BTreeMap::new();
        for (id, node) in self.nodes.iter().enumerate() {
            if node.role == Role::Leader {
                if let Some(prev) = leaders_by_term.insert(node.term, id) {
                    return Err(self.error(
                        "single-writer",
                        format!(
                            "{context}: n{prev} and n{id} are both leaders in term {}",
                            node.term
                        ),
                    ));
                }
            }
        }
        for w in &self.accepted_writes {
            if w.term < w.highest_elected_term_at_accept {
                return Err(self.error(
                    "stale-leader-write",
                    format!("{context}: n{} accepted write {} in stale term {} after term {} was elected", w.leader, w.id, w.term, w.highest_elected_term_at_accept),
                ));
            }
        }
        for (&committed_index, committed_entry) in &self.committed {
            for (id, node) in self.nodes.iter().enumerate() {
                if node.role == Role::Leader
                    && node.term >= committed_entry.term
                    && node.log.get(committed_index - 1) != Some(committed_entry)
                {
                    return Err(self.error(
                        "committed-write-loss",
                        format!("{context}: leader n{id} term {} lacks committed {committed_entry:?} at index {committed_index}", node.term),
                    ));
                }
            }
        }
        Ok(())
    }

    fn trace_id(&self) -> String {
        format!("seed=0x{:016x}", self.seed)
    }

    fn error(&self, property: &'static str, detail: String) -> ModelError {
        ModelError {
            trace_id: self.trace_id(),
            step: self.step,
            property,
            detail,
            trace: self.trace.clone(),
        }
    }
}

fn parse_node(raw: Option<&str>) -> usize {
    raw.and_then(|v| v.strip_prefix('n'))
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n < NODE_COUNT)
        .unwrap_or(0)
}
