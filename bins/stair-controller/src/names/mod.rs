// SPDX-License-Identifier: Apache-2.0
//! Physical and label names, and the Lake-wave table decode (P7.15 kept slice).

pub(crate) mod label;
pub(crate) mod storage;
pub(crate) mod tables;

pub(crate) use label::{
    LabelKey, LabelResolver, label_slot, table_definition_body, table_entry_key,
};
pub(crate) use tables::{TableEntryDecl, decode_tables};
