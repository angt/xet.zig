//! Shared execution limits. A request can wait for capacity. Read-ahead and
//! speculative work only borrow spare capacity, so they cannot block progress.

const std = @import("std");
const Compute = @import("compute.zig");
const Io = std.Io;

/// Configure before sharing. All clients must use the same transfer runtime.
/// Keep the budget at a stable address until their last operation finishes.
pub const Budget = struct {
    /// Maximum simultaneous CAS requests, including metadata and lookups.
    requests: usize = 16,
    /// Shared runtime for parallel hashing and verification. Null uses the transfer runtime.
    compute: ?Compute = null,
    /// Queued encoded uploads and logical read-ahead outside the decoded cache.
    staging_bytes: usize = 128 << 20,

    mutex: Io.Mutex = .init,
    available: Io.Condition = .init,
    active: usize = 0,
    staged: usize = 0,
};

pub fn acquire(budget: ?*Budget, io: Io) !void {
    const b = budget orelse return;
    if (b.requests == 0) return error.InvalidConcurrency;
    try b.mutex.lock(io);
    defer b.mutex.unlock(io);
    while (b.active == b.requests) try b.available.wait(io, &b.mutex);
    b.active += 1;
}

// A producer can leave a speculative response unread between files. Always
// leave one slot for an ordinary request, even with multiple producers.
pub fn tryProbe(budget: ?*Budget, io: Io) bool {
    const b = budget orelse return true;
    b.mutex.lockUncancelable(io);
    defer b.mutex.unlock(io);
    if (b.active + 1 >= b.requests) return false;
    b.active += 1;
    return true;
}

pub fn release(budget: ?*Budget, io: Io) void {
    const b = budget orelse return;
    b.mutex.lockUncancelable(io);
    defer b.mutex.unlock(io);
    b.active -= 1;
    b.available.signal(io);
}

// Reserve only whole buffers. A single upload can be queued, but parallel
// read-ahead needs at least two slots to improve on serial streaming.
pub fn reserve(budget: ?*Budget, io: Io, size: usize, count: usize) usize {
    const b = budget orelse return count;
    if (size == 0) return count;
    b.mutex.lockUncancelable(io);
    defer b.mutex.unlock(io);
    const n = @min(count, (b.staging_bytes - b.staged) / size);
    if (n == 1 and count > 1) return 0;
    b.staged += n * size;
    return n;
}

pub fn releaseBytes(budget: ?*Budget, io: Io, size: usize) void {
    const b = budget orelse return;
    if (size == 0) return;
    b.mutex.lockUncancelable(io);
    defer b.mutex.unlock(io);
    b.staged -= size;
}
