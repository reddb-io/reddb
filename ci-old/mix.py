import sys
p='crates/reddb-server/src/runtime/serverless_snapshot_publication.rs'
m='#[cfg(test)]\nmod tests {'
rd=lambda f: open(f,encoding='utf-8',newline='').read().replace('\r\n','\n')
old,new=rd('ci-old/before.rs'),rd(p)
assert old.count(m)==1 and new.count(m)==1
open(p,'w',encoding='utf-8',newline='\n').write(old.split(m)[0]+m+new.split(m)[1])
