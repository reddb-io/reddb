import re
s="surrogateescape"
p="crates/reddb-server/src/wire/postgres/server.rs"; t=open(p,errors=s).read()
def sub(t,a,b):
    assert t.count(a)==1,(t.count(a),a); return t.replace(a,b)
t=sub(t,"        && !runtime.has_cluster_coordinator()\n","")
t=sub(t,"        if let Some(res) = fast {\n            return res","        eprintln!(\"WHY fast {} rows {:?}\", fast.is_some(), fast.as_ref().and_then(|r| r.as_ref().ok()).map(|r| r.result.records.len()));\n        if let Some(res) = fast {\n            return res")
a="    let executor = QueryRequestExecutor::new(runtime, prepared_registry);\n    let bound = executor\n        .bind(QueryRequest::prepared(prepared_id, params.to_vec()).pinned())"
t=sub(t,a,"    eprintln!(\"WHY executor epoch {:?} {} status {} params {}\", prepared_registry.ddl_epoch(prepared_id), runtime.ddl_epoch(), transaction_status() != TransactionStatus::Failed, params.len());\n"+a)
open(p,"w",errors=s).write(t)
p="crates/reddb-server/src/runtime/impl_fast_path.rs"; lines=open(p,errors=s).read().split("\n")
names=["fn try_fast_param_indexed_lookup(","fn fast_path_base_context_eligible(","fn compile_fast_point_lookup_plan(","fn execute_fast_point_lookup_core<","fn try_fast_param_range_limit_lookup(","fn resolve_fast_point_lookup_plan_uncached("]
for n in names:
    at=[i for i,l in enumerate(lines) if n in l]; assert len(at)==1,(n,at); i=at[0]
    while lines[i]!="    }":
        m=re.match(r"^(\s*)return (None|false|Some\(Err\(\(\)\)\));$",lines[i])
        if m: lines[i]=f'{m[1]}eprintln!("WHY {n.split("(")[0][3:].strip("<")} line {i+1}"); return {m[2]};'
        i+=1
open(p,"w",errors=s).write("\n".join(lines))
