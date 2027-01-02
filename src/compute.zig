//! Choose a runtime and width for a single compute batch. Concurrent files
//! can each run a batch on the same runtime.

const std = @import("std");
const Compute = @This();

/// Runtime for chunking, hashing, frame encoding and verification.
io: std.Io,
/// Maximum parallelism including the calling task. Zero or one runs the
/// batch inline. Fixed scratch bounds a batch to eight lanes.
lanes: u8 = max_lanes,
/// Smaller batches stay on the calling task.
min_bytes: u32 = 512 << 10,

/// Maximum number of lanes supported by the fixed scratch arrays.
pub const max_lanes = 8;

/// Return the lane count including the caller. Small and empty batches use one.
pub fn width(c: Compute, bytes: usize) usize {
    if (bytes == 0 or bytes < c.min_bytes) return 1;
    return std.math.clamp(c.lanes, 1, max_lanes);
}
