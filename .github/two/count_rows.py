"""Makes the program say how many rows in memory each longer walk looked at. Only for this measurement."""
p = "crates/reddb-engine/src/storage/segment.rs"
s = open(p, newline="").read().replace("\r\n", "\n")
old = "    pub fn for_each_fast<F>(&self, mut f: F) -> bool\n    where\n        F: FnMut(&UnifiedEntity) -> bool,\n    {\n"
assert s.count(old) == 1
new = old.replace("mut f: F", "f: F") + """        struct Walked(u64);
        impl Drop for Walked {
            fn drop(&mut self) {
                if self.0 >= 1_000 {
                    let thread = std::thread::current();
                    eprintln!("WALK {} {}", self.0, thread.name().unwrap_or("?").replace(' ', "_"));
                }
            }
        }
        let (mut walked, mut inner) = (Walked(0), f);
        let mut f = |entity: &UnifiedEntity| {
            walked.0 += 1;
            inner(entity)
        };
"""
open(p, "w", newline="").write(s.replace(old, new))
