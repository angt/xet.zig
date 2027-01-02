//! Track logical file progress and payload traffic separately. Reading a
//! snapshot requires no allocation and invokes no application callbacks.

const std = @import("std");
const builtin = @import("builtin");
const Counter = std.atomic.Value(u64);

/// Share across clients or keep separate totals per transfer. Keep at a
/// stable address and only reset once all producers have stopped.
pub const Stats = struct {
    logical: Counter = .init(0),
    reused: Counter = .init(0),
    deduplicated: Counter = .init(0),
    verified: Counter = .init(0),
    sent: Counter = .init(0),
    received: Counter = .init(0),
    active_requests: Counter = .init(0),

    /// Individual counters can advance during a snapshot. Sample again after joining
    /// all producers for final totals.
    pub const Snapshot = struct {
        /// File bytes packed or restored. Unfinished files can roll back.
        logical: u64,
        /// Download bytes served from a local base, cache or duplicate output.
        reused: u64,
        /// Upload bytes referenced instead of packed into a new Xorb.
        deduplicated: u64,
        /// Download bytes covered by a verified file ID.
        verified: u64,
        /// Flushed Xorb and shard bodies, including retries.
        sent: u64,
        /// Xorb payload consumed and lookup shards read, including replays.
        received: u64,
        /// CAS requests in flight, including metadata and open responses.
        active_requests: u64,
    };

    /// Each counter is independent. A live sample can span several updates.
    pub fn snapshot(s: *const Stats) Snapshot {
        var result: Snapshot = undefined;
        inline for (@typeInfo(Snapshot).@"struct".field_names) |name| {
            const counter = &@field(s, name);
            @field(result, name) = if (builtin.single_threaded) counter.raw else counter.load(.monotonic);
        }
        return result;
    }
};

pub fn add(counter: *Counter, n: u64) void {
    if (builtin.single_threaded) {
        counter.raw +%= n;
    } else {
        _ = counter.fetchAdd(n, .monotonic);
    }
}

pub fn sub(counter: *Counter, n: u64) void {
    if (builtin.single_threaded) {
        counter.raw -%= n;
    } else {
        _ = counter.fetchSub(n, .monotonic);
    }
}

/// Only the file coordinator reports progress. Rollback removes just its
/// contribution, even when other files are updating the same counters.
pub const Progress = struct {
    stats: ?*Stats = null,
    reported: u64 = 0,
    reused: u64 = 0,

    pub fn update(p: *Progress, position: u64) void {
        const s = p.stats orelse return;
        if (position != p.reported) add(&s.logical, position - p.reported);
        p.reported = position;
    }

    pub fn rollback(p: *Progress) void {
        if (p.reported != 0) sub(&p.stats.?.logical, p.reported);
    }

    pub fn finish(p: *Progress, size: u64, verified: bool) void {
        const s = p.stats orelse return;
        p.update(size);
        if (p.reused != 0) add(&s.reused, p.reused);
        if (verified) add(&s.verified, size);
    }
};

pub fn download(stats: ?*Stats, n: u64, reused: u64, verified: bool) void {
    var p: Progress = .{ .stats = stats, .reused = reused };
    p.finish(n, verified);
}
