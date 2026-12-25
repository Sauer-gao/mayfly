//! The messages between mayflyd and the runtime inside a function's machine, and the two calls virtax's init makes of
//! a guest service.

// A message or two at a time, never a store of them.
#[allow(clippy::large_enum_variant)]
pub mod v1 {
    tonic::include_proto!("mayfly.v1");
}

pub mod init {
    tonic::include_proto!("virtax.init");
}

/// The guest service's name in `cluster.toml`.
pub const SERVICE: &str = "mayfly";

/// Where virtax's init puts the guest service's program inside a machine.
pub const PROGRAM: &str = "/virtax/services/mayfly/bin/mayfly-runtime";

pub const BEGIN: &str = "/mayfly.v1.Function/Begin";
pub const READY: &str = "/mayfly.v1.Function/Ready";
pub const INVOKE: &str = "/mayfly.v1.Function/Invoke";
pub const RECALL: &str = "/mayfly.v1.Function/Recall";

/// The most a payload may be in either direction, as Lambda has it: 6 MB.
pub const MOST_PAYLOAD: usize = 6 * 1024 * 1024;

/// How much of a payload one message carries. gRPC refuses messages over 4 MiB.
pub const CHUNK: usize = 1024 * 1024;
