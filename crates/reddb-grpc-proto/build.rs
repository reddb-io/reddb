fn main() {
    println!("cargo:rerun-if-changed=proto/reddb.proto");
    println!("cargo:rerun-if-changed=proto/reddb_supervisor.proto");
    println!("cargo:rerun-if-changed=proto/reddb_dist_txn.proto");
    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .bytes(".reddb.v1.WalStreamRecord.data")
        .compile_protos(
            &[
                "proto/reddb.proto",
                "proto/reddb_supervisor.proto",
                "proto/reddb_dist_txn.proto",
            ],
            &["proto"],
        )
        .expect("failed to compile reddb gRPC protobufs");
}
