#![allow(clippy::all)]
#![allow(clippy::too_many_lines)]

tonic::include_proto!("reddb.v1");

pub mod supervisor {
    tonic::include_proto!("reddb.supervisor.v1");
}

pub mod dist_txn {
    tonic::include_proto!("reddb.dist_txn.v1");
}

pub mod multi_raft {
    tonic::include_proto!("reddb.multi_raft.v1");
}

pub mod topology {
    tonic::include_proto!("reddb.topology.v1");
}

pub use tonic;
pub use tonic_prost::ProstCodec;

#[cfg(test)]
mod runtime_type_tests {
    #[test]
    fn public_runtime_rejects_metadata_header_injection() {
        for input in [
            "ok\r\nauthorization: injected",
            "ok\nheader: injected",
            "bad\0value",
        ] {
            assert!(super::tonic::metadata::MetadataValue::try_from(input).is_err());
        }
        let value =
            super::tonic::metadata::MetadataValue::try_from("Bearer example-test-token").expect("");
        let mut request = super::tonic::Request::new(super::Empty {});
        request.metadata_mut().insert("authorization", value);
        assert_eq!(
            request.metadata().get("authorization").expect(""),
            "Bearer example-test-token"
        );
    }
}

mod client;
pub use client::RedDBClient;

pub use reddb_wire::topology as topology_schema;
pub use reddb_wire::{
    decode_topology, encode_topology, grpc_max_message_bytes, Endpoint as TopologyEndpoint,
    ReplicaInfo as TopologyReplica, Topology, TopologyError, MAX_KNOWN_TOPOLOGY_VERSION,
    TOPOLOGY_HEADER_SIZE, TOPOLOGY_WIRE_VERSION_V1,
};

#[cfg(test)]
mod topology_tests {
    use super::*;
    fn fixture() -> Topology {
        Topology {
            epoch: 7,
            primary: TopologyEndpoint {
                addr: "primary:5050".into(),
                region: "eu-west-1".into(),
            },
            replicas: vec![TopologyReplica {
                addr: "r1:5050".into(),
                region: "eu-west-1".into(),
                healthy: true,
                lag_ms: 4,
                last_applied_lsn: 99,
                rebootstrapping: false,
            }],
        }
    }
    #[test]
    fn topology_round_trip_through_grpc_message() {
        let t = fixture();
        let canonical = encode_topology(&t);
        let reply = TopologyReply {
            topology_bytes: canonical.clone(),
        };
        assert_eq!(reply.topology_bytes, canonical);
        let decoded = decode_topology(&reply.topology_bytes).expect("").expect("");
        assert_eq!(decoded, t);
    }
    #[test]
    fn topology_unknown_version_drops_cleanly() {
        let t = fixture();
        let mut bytes = encode_topology(&t);
        bytes[0] = 0x80;
        let reply = TopologyReply {
            topology_bytes: bytes,
        };
        let decoded = decode_topology(&reply.topology_bytes).expect("");
        assert!(decoded.is_none());
    }
}
