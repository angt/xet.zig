//! Parallel work within one batch. The runtime controls how many jobs can
//! run across batches, files and transfers.
const std = @import("std");
const Compute = @This();

/// Runtime for chunking, hashing, frame encoding and verification.
io: std.Io,
/// Maximum parallelism including the calling task. Zero or one runs the
/// batch inline. Fixed scratch bounds a batch to eight lanes.
lanes: u8 = max_lanes,
/// Smaller batches stay on the calling task.
min_bytes: u32 = 512 << 10,

pub const max_lanes = 8;

pub fn width(c: Compute, bytes: usize) usize {
    if (bytes == 0 or bytes < c.min_bytes) return 1;
    return std.math.clamp(c.lanes, 1, max_lanes);
}
