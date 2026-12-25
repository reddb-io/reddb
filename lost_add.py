import re
p='crates/reddb-server/src/runtime/paged_btree_index.rs'
s=open(p,encoding='utf-8',newline='').read()
s+='''
#[cfg(test)]
impl IndexStore {
    /// What each on-disk BTREE index has of a row version.
    pub(crate) fn describe_btree_row(&self, collection: &str, id: EntityId) -> String {
        let mut text = String::new();
        for provider in self.paged_btrees.read().values() {
            if provider.collection != collection {
                continue;
            }
            let overlay = provider.overlay.read();
            text += &format!(
                " [{} overlay {:?} at revision {} of {}",
                provider.name,
                overlay.touched.get(&id),
                overlay.touched.get(&id).map_or(0, |entry| entry.0),
                overlay.revision
            );
            drop(overlay);
            let inner = provider.runtime.upgrade().expect("runtime");
            let runtime = RedDBRuntime {
                inner,
                background_tasks: None,
            };
            let store = runtime.db().store();
            let manager = store.get_collection(collection).expect("collection");
            match provider.postings(&store, &manager, false) {
                None => text += ", no tree]",
                Some(index) => {
                    let mut key = [0; SECONDARY_KEY_BYTES_MAX];
                    let mut found = false;
                    let mut cursor = index.ordered_range(Unbounded, Unbounded).expect("range");
                    while let Some((_, entity)) = cursor.next_posting(&mut key).expect("posting") {
                        found |= entity == id;
                    }
                    text += if found { ", in the tree]" } else { ", not in the tree]" };
                }
            }
        }
        text
    }
}
'''
open(p,'w',encoding='utf-8',newline='').write(s)
p='crates/reddb-server/src/runtime.rs'
s=open(p,encoding='utf-8',newline='').read()
s,n=re.subn(r'(\r?\n)(mod unique_index_admission;)',r'\1#[cfg(test)]\1mod lost_entries_tests;\1\2',s,count=1); assert n==1
open(p,'w',encoding='utf-8',newline='').write(s)
