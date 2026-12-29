#[path = "support/adr0089_cluster.rs"]
mod support;

use std::collections::HashSet;
use std::ffi::OsStr;
use std::path::Path;

#[test]
fn adr0089_cluster_support_allocates_distinct_ports_and_cleans_temp_dir() {
    assert_eq!(support::LOOPBACK_HOST, "127.0.0.1");

    let single = support::bind_free_port().expect("invariant: loopback port allocation succeeds");
    assert!(single > 0);

    let batch = support::reserve_ports(4).expect("invariant: batch port allocation succeeds");
    assert_eq!(batch.len(), 4);
    let unique_batch: HashSet<u16> = batch.iter().copied().collect();
    assert_eq!(unique_batch.len(), 4);

    let nodes = support::reserve_node_ports(3).expect("invariant: node port triples allocate");
    assert_eq!(nodes.len(), 3);
    let unique_node_ports: HashSet<u16> = nodes
        .iter()
        .flat_map(|node: &support::NodePorts| [node.http, node.grpc, node.wire])
        .collect();
    assert_eq!(unique_node_ports.len(), 9);

    let leaked_path = {
        let dir = support::TempDirGuard::new("smoke").expect("invariant: temp dir creates");
        let root_path: &Path = dir.as_ref();
        let root_os: &OsStr = dir.as_ref();
        assert_eq!(dir.path(), root_path);
        assert_eq!(dir.as_os_str(), root_os);
        let child = dir
            .child_dir("node-0")
            .expect("invariant: child dir creates");
        assert!(child.is_dir());
        dir.path().to_path_buf()
    };
    assert!(
        !leaked_path.exists(),
        "TempDirGuard must clean up directory on drop"
    );

    match support::locate_red_binary() {
        Ok(path) => assert!(path.is_file()),
        Err(message) => assert!(message.contains("unable to locate `red` binary")),
    }
}
