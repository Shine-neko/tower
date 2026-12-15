pub mod catalog;
pub mod fs;

#[cfg_attr(not(test), allow(dead_code))]
mod document;

pub use document::{
    InstructionDocumentError, InstructionTarget, MarkerKind, SyncAction, select_instruction_target,
};
