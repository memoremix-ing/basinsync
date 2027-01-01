//! Tests of compaction and branches, and replays of their specs, against a Basin's rows.
use super::{cleanup::strings, *};
use crate::{
    compaction::{Command, Erasure, Kept, Progress, Span, Step},
    deltaflow::Leases,
    erasure, flow_orders,
    rounds::{due, progress, recheck, round, unsettled},
    store::{Read, texts},
};
use anyhow::Context;
use num_bigint::BigUint;

mod mbt;
mod tests;
