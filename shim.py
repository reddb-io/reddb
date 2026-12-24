p = "crates/reddb-engine/src/storage/btree/impl.rs"
s = open(p, encoding="utf8").read()
m = "    /// Bulk insert for sorted key-value pairs.\n"
assert s.count(m) == 1
s = s.replace(m, """    pub fn change_sorted(&self, removed: &[&[u8]], added: &[(Vec<u8>, Vec<u8>)]) -> BTreeResult<bool> {
        self.insert_sorted(added)?;
        if removed.is_empty() { return Ok(true); }
        self.delete_sorted_postings(removed)
    }

""" + m)
open(p, "w", encoding="utf8", newline="\n").write(s)
