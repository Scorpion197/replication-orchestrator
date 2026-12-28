//! Exact Protobuf bytes of commands and snapshots, for storing outside the
//! RPC path: a command replayed from the outbox is bit-for-bit the same
//! request, and a shared observation is the snapshot as the worker sent it.

use prost::Message;

use crate::{
    IntentCommand, Inventory, RetireCommand, WorkerInfo,
    convert::{
        command_from_pb, command_to_pb, info_from_pb, info_to_pb, inventory_from_pb,
        inventory_to_pb, retire_from_pb, retire_to_pb,
    },
    pb,
};

pub fn encode_command(c: &IntentCommand) -> Vec<u8> {
    command_to_pb(c).encode_to_vec()
}

pub fn decode_command(bytes: &[u8]) -> Result<IntentCommand, String> {
    let m = pb::ApplyIntentRequest::decode(bytes).map_err(|e| e.to_string())?;
    command_from_pb(m)
}

pub fn encode_retire(c: &RetireCommand) -> Vec<u8> {
    retire_to_pb(c).encode_to_vec()
}

pub fn decode_retire(bytes: &[u8]) -> Result<RetireCommand, String> {
    let m = pb::RetireAssignmentRequest::decode(bytes).map_err(|e| e.to_string())?;
    retire_from_pb(m)
}

pub fn encode_inventory(i: &Inventory) -> Vec<u8> {
    inventory_to_pb(i).encode_to_vec()
}

pub fn decode_inventory(bytes: &[u8]) -> Result<Inventory, String> {
    let m = pb::ListExecutionsResponse::decode(bytes).map_err(|e| e.to_string())?;
    inventory_from_pb(m)
}

pub fn encode_info(i: &WorkerInfo) -> Vec<u8> {
    info_to_pb(i).encode_to_vec()
}

pub fn decode_info(bytes: &[u8]) -> Result<WorkerInfo, String> {
    let m = pb::DescribeWorkerResponse::decode(bytes).map_err(|e| e.to_string())?;
    info_from_pb(m)
}
