//! Storage backends and counters for the snapshot benchmark.

const std = @import("std");
const builtin = @import("builtin");
const xet = @import("xet");
const Self = @This();
const Io = std.Io;
const window = 8;
const Ring = if (builtin.os.tag == .linux) std.os.linux.IoUring else void;

/// How the benchmark submits object writes
pub const Mode = enum { serial, threaded, evented, uring };
/// What one measured case reported
pub const Counts = struct {
    /// Xorbs written
    objects: usize = 0,
    /// Reference operations reported by the session
    refs: usize = 0,
    /// Shards written
    shards: usize = 0,
    /// Bytes written by the store
    bytes: u64 = 0,
    /// Most object writes that were pending at once
    peak_ops: usize = 0,
    /// Xorb write jobs, or submission calls in raw io_uring mode.
    submits: usize = 0,
    /// Bytes written for shards
    shard_bytes: usize = 0,
};
/// One object write that may still be running
const Job = struct {
    /// The session operation that owns the payload
    op: xet.Upload.Operation,
    /// Byte offset of the payload in the temporary file
    offset: u64,
    /// Pending write on the selected `std.Io` runtime.
    future: ?Io.Future(Io.File.WritePositionalError!void) = null,
};

/// Runtime for file operations and scheduled writes.
io: Io,
/// Temporary file written at increasing offsets.
file: Io.File,
/// Backend that runs the writes
mode: Mode,
/// io_uring used by the uring backend
ring: ?Ring = null,
/// End of the written data
offset: u64 = 0,
/// Pending writes
jobs: [window]Job = undefined,
/// Number of pending writes
len: usize = 0,
/// io_uring submissions issued so far
submitted: usize = 0,
/// Results of the current case
counts: Counts = .{},
/// When set, receives a checksum of every written object
seed_checksum: ?*u64 = null,

/// Creates a writer over a caller-owned temporary file.
pub fn init(io: Io, file: Io.File, mode: Mode) !Self {
    var self: Self = .{ .io = io, .file = file, .mode = mode };
    if (mode == .uring) {
        if (builtin.os.tag != .linux) return error.UnsupportedPlatform;
        self.ring = try Ring.init(window, 0);
    }
    return self;
}

/// Releases the io_uring, if one was created
pub fn deinit(self: *Self) void {
    std.debug.assert(self.len == 0);
    if (builtin.os.tag == .linux) if (self.ring) |*ring| ring.deinit();
}

/// Returns a store that writes objects through this writer
pub fn store(self: *Self) xet.Store {
    return .{ .context = self, .put_fn = publish };
}

fn publish(raw: *anyopaque, item: xet.Store.Item) !void {
    const self: *Self = @ptrCast(@alignCast(raw));
    std.debug.assert(item.kind == .shard and self.len == 0);
    try self.file.writePositionalAll(self.io, item.data, self.offset);
    self.offset += item.data.len;
    self.counts.bytes += item.data.len;
    self.counts.shards += 1;
    self.counts.shard_bytes += item.data.len;
}

/// Drains the session and writes every issued object
pub fn pump(self: *Self, upload: *xet.Upload) !void {
    errdefer self.abort();
    while (upload.next()) |issued| {
        var op = issued;
        if (op.work == .reference) {
            self.counts.refs += 1;
            op.complete();
            continue;
        }
        const bytes = op.work.store.data;
        if (self.seed_checksum) |hash| hash.* = std.hash.Wyhash.hash(0, bytes);
        const job = &self.jobs[self.len];
        job.* = .{ .op = op, .offset = self.offset };
        self.len += 1;
        self.offset += bytes.len;
        self.counts.objects += 1;
        self.counts.bytes += bytes.len;
        self.counts.peak_ops = @max(self.counts.peak_ops, self.len);
        if (self.mode != .uring) self.counts.submits += 1;
        if (self.mode == .threaded or self.mode == .evented) {
            job.future = try self.io.concurrent(Io.File.writePositionalAll, .{ self.file, self.io, bytes, job.offset });
        }
        if (self.mode == .serial or self.len == window) try self.flush();
    }
    if (builtin.os.tag == .linux and self.mode == .uring and self.len - self.submitted >= window / 2)
        try self.submitRing();
}

/// Joins the workers and releases the payloads of a failed case
pub fn abort(self: *Self) void {
    if (builtin.os.tag == .linux and self.submitted != 0) self.drainRing() catch {};
    for (self.jobs[0..self.len]) |*job| {
        if (job.future) |*f| f.await(self.io) catch {};
        job.op.deinit();
    }
    self.len = 0;
}

/// Waits for every pending write
pub fn flush(self: *Self) !void {
    if (self.len == 0) return;
    errdefer self.abort();
    switch (self.mode) {
        .serial => for (self.jobs[0..self.len]) |job|
            try self.file.writePositionalAll(self.io, job.op.work.store.data, job.offset),
        .threaded, .evented => for (self.jobs[0..self.len]) |*job| {
            const result = job.future.?.await(self.io);
            job.future = null;
            try result;
        },
        .uring => if (builtin.os.tag == .linux) {
            try self.submitRing();
            try self.drainRing();
        } else unreachable,
    }
    for (self.jobs[0..self.len]) |*job| job.op.complete();
    self.len = 0;
}

fn submitRing(self: *Self) !void {
    const ring = &self.ring.?;
    for (self.jobs[self.submitted..self.len], self.submitted..) |job, i| {
        _ = try ring.write(i, self.file.handle, job.op.work.store.data, job.offset);
    }
    defer self.submitted = self.len - ring.sq_ready();
    while (ring.sq_ready() != 0) {
        self.counts.submits += 1;
        const n = ring.submit() catch |err| switch (err) {
            error.SignalInterrupt => continue,
            else => return err,
        };
        if (n == 0) return error.NoSubmissionProgress;
    }
}

fn drainRing(self: *Self) !void {
    const ring = &self.ring.?;
    var failure: ?anyerror = null;
    defer self.submitted = 0;
    var remaining = self.submitted;
    var cqes: [window]std.os.linux.io_uring_cqe = undefined;
    while (remaining != 0) {
        const n = while (true) {
            break ring.copy_cqes(cqes[0..remaining], 1) catch |err| switch (err) {
                error.SignalInterrupt => continue,
                else => std.process.fatal("lost io_uring completion: {s}", .{@errorName(err)}),
            };
        };
        remaining -= n;
        for (cqes[0..n]) |cqe| {
            const job = self.jobs[@intCast(cqe.user_data)];
            const bytes = job.op.work.store.data;
            if (cqe.res <= 0) {
                failure = error.WriteFailed;
            } else if (@as(usize, @intCast(cqe.res)) < bytes.len and failure == null) {
                const written: usize = @intCast(cqe.res);
                self.file.writePositionalAll(self.io, bytes[written..], job.offset + written) catch |err| {
                    failure = err;
                };
            }
        }
    }
    if (failure) |err| return err;
}
