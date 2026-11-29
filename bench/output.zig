const std = @import("std");
const builtin = @import("builtin");
const xet = @import("xet");
const Self = @This();
const Io = std.Io;
const window = 8;
const Ring = if (builtin.os.tag == .linux) std.os.linux.IoUring else void;

pub const Mode = enum { serial, threaded, uring };
pub const Counts = struct {
    objects: usize = 0,
    refs: usize = 0,
    shards: usize = 0,
    bytes: u64 = 0,
    peak_ops: usize = 0,
    submits: usize = 0,
    shard_bytes: usize = 0,
};
const Job = struct {
    op: xet.Upload.Operation,
    offset: u64,
    future: ?Io.Future(Io.File.WritePositionalError!void) = null,
};

io: Io,
file: Io.File,
mode: Mode,
ring: ?Ring = null,
offset: u64 = 0,
jobs: [window]Job = undefined,
len: usize = 0,
submitted: usize = 0,
counts: Counts = .{},
seed_checksum: ?*u64 = null,

pub fn init(io: Io, file: Io.File, mode: Mode) !Self {
    var self: Self = .{ .io = io, .file = file, .mode = mode };
    if (mode == .uring) {
        if (builtin.os.tag != .linux) return error.UnsupportedPlatform;
        self.ring = try Ring.init(window, 0);
    }
    return self;
}

pub fn deinit(self: *Self) void {
    std.debug.assert(self.len == 0);
    if (builtin.os.tag == .linux) if (self.ring) |*ring| ring.deinit();
}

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
        if (self.mode == .threaded) {
            job.future = try self.io.concurrent(Io.File.writePositionalAll, .{ self.file, self.io, bytes, job.offset });
        }
        if (self.mode == .serial or self.len == window) try self.flush();
    }
    if (builtin.os.tag == .linux and self.mode == .uring and self.len - self.submitted >= window / 2)
        try self.submitRing();
}

/// A worker error still joins the other workers before releasing their payloads
pub fn abort(self: *Self) void {
    // An outstanding operation owns its data until terminal completion
    if (builtin.os.tag == .linux and self.submitted != 0) self.drainRing() catch {};
    for (self.jobs[0..self.len]) |*job| {
        if (job.future) |*f| f.await(self.io) catch {};
        job.op.deinit();
    }
    self.len = 0;
}

pub fn flush(self: *Self) !void {
    if (self.len == 0) return;
    errdefer self.abort();
    switch (self.mode) {
        .serial => for (self.jobs[0..self.len]) |job|
            try self.file.writePositionalAll(self.io, job.op.work.store.data, job.offset),
        .threaded => for (self.jobs[0..self.len]) |*job| {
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
    // A partial submission still leaves accepted entries in the kernel queue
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
