//! The communication with the server: the connections, the calls made on them and the protobuf
//! messages that they carry.

pub(crate) mod action;
pub(crate) mod budget;
pub(crate) mod connection;
pub(crate) use mosaicod_proto::v1 as proto;
pub(crate) mod resend;
pub(crate) mod socket;
