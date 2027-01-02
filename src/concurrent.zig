//! Schedule transfer tasks on the I/O runtime and compute work on the
//! selected compute runtime. Join outstanding work before reclaiming buffers.

const std = @import("std");
const Compute = @import("compute.zig");
const fill = @import("fill.zig");
const metrics = @import("stats.zig");
const budgets = @import("budget.zig");
const constants = @import("constants.zig");
const hashing = @import("hash.zig");
const chunker = @import("chunker.zig");
const verify = @import("verify.zig");
const recon = @import("recon.zig");
const storage = @import("store.zig");
const stream = @import("stream.zig");
const xorb = @import("xorb.zig");

const UploadCompletion = union(enum) { result: *UploadTask };

/// Runs identical workers and joins every task before releasing its arguments.
pub fn runWorkers(a: std.mem.Allocator, io: std.Io, count: usize, comptime worker: anytype, args: anytype) !void {
    std.debug.assert(count != 0);
    const Task = struct {
        fn run(parameters: @TypeOf(args)) anyerror!void {
            return @call(.auto, worker, parameters);
        }
    };
    if (count == 1) return Task.run(args);
    const Completion = union(enum) { done: anyerror!void };
    const slots = try a.alloc(Completion, count);
    defer a.free(slots);
    var jobs = std.Io.Select(Completion).init(io, slots);
    defer jobs.cancelDiscard();
    for (0..count) |_| jobs.concurrent(.done, Task.run, .{args}) catch jobs.async(.done, Task.run, .{args});
    for (0..count) |_| try (try jobs.await()).done;
}

/// Queues Xorb writes. Shards wait for preceding writes. The allocator and
/// downstream store must support concurrent use.
pub const UploadStore = struct {
    /// One budget per upload session.
    pub const Limits = struct {
        /// Simultaneous requests, including HTTP deduplication lookups.
        max_requests: usize = 2,
        /// Encoded Xorb bytes in flight. Zero sends every Xorb synchronously.
        max_bytes: usize = 64 << 20,
    };

    /// Allocator for the task pool and the staged copies
    allocator: std.mem.Allocator,
    /// Runtime for storage writes.
    io: std.Io,
    /// Store that receives every object
    downstream: storage.Store,
    /// Slots for the finished tasks
    completions: []UploadCompletion,
    /// One reusable task per slot
    pool: []UploadTask,
    /// Tasks that are ready to run
    free_head: ?*UploadTask = null,
    /// Waits for the next finished task
    select: std.Io.Select(UploadCompletion),
    /// Tasks that are still running
    in_flight: usize = 0,
    /// Encoded Xorb bytes in flight. An oversized Xorb goes straight to the store.
    max_bytes: usize,
    pending_bytes: usize = 0,
    budget: ?*budgets.Budget = null,
    /// First error a task reported
    first_error: ?anyerror = null,

    /// Creates a store that bounds both requests and encoded bytes in flight.
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        downstream: storage.Store,
        limits: Limits,
    ) !UploadStore {
        const window = limits.max_requests;
        if (window == 0) return error.InvalidConcurrency;
        const completions = try allocator.alloc(UploadCompletion, window);
        errdefer allocator.free(completions);
        const pool = try allocator.alloc(UploadTask, window);
        var free_head: ?*UploadTask = null;
        for (pool) |*task| {
            task.* = .{ .next_free = free_head };
            free_head = task;
        }
        return .{
            .allocator = allocator,
            .io = io,
            .downstream = downstream,
            .completions = completions,
            .max_bytes = limits.max_bytes,
            .pool = pool,
            .free_head = free_head,
            .select = .init(io, completions),
        };
    }

    /// Cancels outstanding work and waits for it to stop before releasing the buffers.
    /// Call `finish` first to observe write failures.
    pub fn deinit(self: *UploadStore) void {
        self.cancel(error.Canceled);
        self.allocator.free(self.pool);
        self.allocator.free(self.completions);
    }

    /// Stop this queue before returning its staging space to other uploads.
    pub fn cancel(self: *UploadStore, err: anyerror) void {
        if (self.first_error != null) return;
        self.first_error = err;
        self.select.cancelDiscard();
        budgets.releaseBytes(self.budget, self.io, self.pending_bytes);
        self.pending_bytes = 0;
        self.in_flight = 0;
        for (self.pool) |*task| task.releaseBuffer(self.allocator);
    }

    /// Returns a store that forwards to this queue
    pub fn store(self: *UploadStore) storage.Store {
        return .{ .context = self, .put_fn = put };
    }

    fn put(raw: *anyopaque, object: storage.Object) !void {
        const self: *UploadStore = @ptrCast(@alignCast(raw));
        return self.enqueue(object, null);
    }

    /// With no owner, copies Xorb bytes before queuing. With an owner, takes the bytes
    /// on success and eventually frees them through that allocator. Shards are written
    /// synchronously after pending Xorbs finish.
    pub fn enqueue(self: *UploadStore, object: storage.Object, owner: ?std.mem.Allocator) !void {
        if (object.kind == .shard) return self.direct(object, owner);
        const task = try self.acquire(object.data.len) orelse return self.direct(object, owner);
        errdefer budgets.releaseBytes(self.budget, self.io, object.data.len);
        var staged = object;
        if (owner) |a| {
            task.releaseBuffer(self.allocator);
            task.owned = .{ .allocator = a, .bytes = object.data };
        } else {
            staged.data = try task.copyData(self.allocator, object.data);
        }
        self.submit(task, staged);
    }

    /// Takes an Xorb allocated by this queue's allocator on success. A completed
    /// upload can supply the empty output buffer for packing the next Xorb.
    pub fn enqueueXorb(self: *UploadStore, object: storage.Object, output: *std.ArrayList(u8)) !void {
        std.debug.assert(object.kind == .xorb and output.capacity == 0);
        const task = try self.acquire(object.data.len) orelse return self.direct(object, self.allocator);
        output.* = .fromOwnedSlice(task.buffer);
        output.clearRetainingCapacity();
        task.buffer = @constCast(object.data);
        self.submit(task, object);
    }

    /// The producer also uses the request window for lookups.
    pub fn waitBelow(self: *UploadStore, limit: usize) !void {
        std.debug.assert(limit != 0);
        while (self.in_flight >= limit) try self.reap(true);
        if (self.first_error) |err| return err;
    }

    fn direct(self: *UploadStore, object: storage.Object, owner: ?std.mem.Allocator) !void {
        try self.finish();
        try self.downstream.put(object);
        if (owner) |a| a.free(object.data);
    }

    fn acquire(self: *UploadStore, size: usize) !?*UploadTask {
        if (size > self.max_bytes) return null;
        if (self.in_flight != 0) try self.reap(self.in_flight == self.pool.len);
        while (size > self.max_bytes - self.pending_bytes) try self.reap(true);
        if (self.first_error) |err| return err;
        if (!budgets.reserve(self.budget, self.io, size)) return null;
        return self.free_head.?;
    }

    fn submit(self: *UploadStore, task: *UploadTask, staged: storage.Object) void {
        self.free_head = task.next_free;
        self.in_flight += 1;
        task.size = staged.data.len;
        self.pending_bytes += task.size;
        self.select.concurrent(.result, upload, .{ self.downstream, task, staged }) catch |err| switch (err) {
            error.ConcurrencyUnavailable => self.select.async(.result, upload, .{ self.downstream, task, staged }),
        };
    }

    fn upload(downstream: storage.Store, task: *UploadTask, object: storage.Object) *UploadTask {
        task.err = if (downstream.put(object)) null else |err| err;
        return task;
    }

    fn reap(self: *UploadStore, wait: bool) !void {
        var ready: [8]UploadCompletion = undefined;
        const n = try self.select.awaitMany(&ready, @intFromBool(wait));
        for (ready[0..n]) |done| {
            const task = done.result;
            if (task.err) |err| {
                self.cancel(err);
                return err;
            }
            self.pending_bytes -= task.size;
            budgets.releaseBytes(self.budget, self.io, task.size);
            task.releaseOwned();
            // Keep at most one completed buffer for the next enqueue.
            if (self.free_head) |idle| idle.releaseBuffer(self.allocator);
            task.next_free = self.free_head;
            self.free_head = task;
        }
        self.in_flight -= n;
    }

    /// Waits for every running task and reports the first error
    pub fn finish(self: *UploadStore) !void {
        while (self.in_flight != 0) try self.reap(true);
        for (self.pool) |*task| task.releaseBuffer(self.allocator);
        if (self.first_error) |err| return err;
    }
};

const UploadTask = struct {
    size: usize = 0,
    buffer: []u8 = &.{},
    owned: ?struct { allocator: std.mem.Allocator, bytes: []const u8 } = null,
    next_free: ?*UploadTask,
    err: ?anyerror = null,

    fn copyData(self: *UploadTask, allocator: std.mem.Allocator, bytes: []const u8) ![]const u8 {
        if (self.buffer.len < bytes.len) {
            if (allocator.resize(self.buffer, bytes.len)) {
                self.buffer.len = bytes.len;
            } else {
                self.releaseBuffer(allocator);
                self.buffer = try allocator.alloc(u8, bytes.len);
            }
        }
        const dst = self.buffer[0..bytes.len];
        @memcpy(dst, bytes);
        return dst;
    }

    fn releaseOwned(self: *UploadTask) void {
        if (self.owned) |owned| owned.allocator.free(owned.bytes);
        self.owned = null;
    }

    fn releaseBuffer(self: *UploadTask, allocator: std.mem.Allocator) void {
        self.releaseOwned();
        allocator.free(self.buffer);
        self.buffer = &.{};
    }
};

pub const Local = struct {
    file: ?std.Io.File,
    offsets: []const ?u64,
    files: []const ?std.Io.File = &.{},

    // Take one remote term or a bounded run of adjacent bytes in the base.
    fn take(local: ?Local, io: std.Io, terms: []const recon.Term, next: *usize, limit: usize) struct { ?verify.File, u32 } {
        const start = next.*;
        next.* += 1;
        var size = terms[start].unpacked_length;
        const base = local orelse return .{ null, size };
        const pos = base.offsets[start] orelse return .{ null, size };
        if (base.files.len != 0) {
            if (base.files[start]) |file| return .{ .{ .io = io, .file = file }, size };
        }
        while (next.* < terms.len) : (next.* += 1) {
            const len = terms[next.*].unpacked_length;
            if (len > limit -| size) break;
            const end = std.math.add(u64, pos, size) catch break;
            if (base.offsets[next.*] != end) break;
            size += len;
        }
        return .{ .{ .io = io, .file = base.file.?, .pos = pos }, size };
    }
};

/// Limits for one concurrent download
pub const ConsumeOptions = struct {
    progress: ?*metrics.Progress = null,
    local: ?Local = null,
    flights: ?*Flights = null,
    /// Runtime for parallel verification. Fetches always use the transfer runtime.
    compute: ?Compute = null,
    /// Shared staging for speculative reads and parallel verification.
    budget: ?*budgets.Budget = null,
    prefetch_bytes: usize = std.math.maxInt(usize),
    /// Terms fetched at once
    window: usize = 4,
    /// Bounds prefetched term data by `window * max_term_size`. Larger terms stream
    /// serially.
    max_term_size: usize = constants.max_xorb_size,
    /// Caller chunk boundaries used for the whole-file check
    strategy: ?chunker.Strategy = null,
    chunks: ?*std.ArrayList(hashing.Node) = null,

    // Range workers already run in parallel. Divide the default hashing
    // lanes across them without changing an explicit compute policy.
    fn rangeCompute(opts: ConsumeOptions, io: std.Io, width: usize) Compute {
        return opts.compute orelse .{
            .io = io,
            .lanes = if (opts.local == null) @intCast(@divCeil(Compute.max_lanes, width)) else Compute.max_lanes,
        };
    }

    fn reserve(opts: ConsumeOptions, io: std.Io, staged: *usize, bytes: usize) bool {
        if (bytes > opts.prefetch_bytes - staged.* or !budgets.reserve(opts.budget, io, bytes)) return false;
        staged.* += bytes;
        return true;
    }
};

/// Decodes prefetched terms in file order and returns the byte count, even when
/// requests finish out of order.
pub fn consume(
    allocator: std.mem.Allocator,
    io: std.Io,
    plan: *const recon.Plan,
    opener: stream.Opener,
    sink: *std.Io.Writer,
    opts: ConsumeOptions,
) !u64 {
    return consumePass(allocator, io, plan, opener, sink, opts, false);
}

/// Decodes an immutable plan, sharing signed ranges across terms. A whole
/// file also checks its ID using the selected chunk boundaries.
pub fn consumeFile(
    allocator: std.mem.Allocator,
    io: std.Io,
    plan: *const recon.Plan,
    opener: stream.Opener,
    sink: *std.Io.Writer,
    opts: ConsumeOptions,
) !u64 {
    return consumePass(allocator, io, plan, opener, sink, opts, true);
}

const Grants = recon.RangeSet(recon.Location);

const Reuse = struct {
    terms: []const recon.Term = &.{},
    offsets: ?[]const ?u64 = null,
    selected: Grants = .{},
    repeated: [Grants.capacity]bool = @splat(false),
    cursor: usize = 0,
    ranges: []Shared = &.{},
    storage: []u8 = &.{},
    budget: usize = 0,
    scratch: []u8 = &.{},

    fn note(self: *Reuse, loc: *const recon.Location) void {
        if (loc.range.end - loc.range.start > constants.max_xorb_chunks) return;
        if (self.selected.find(loc)) |i| {
            self.repeated[i] = true;
            return;
        }
        const i = self.selected.len;
        if (i == Grants.capacity) {
            for (0..Grants.capacity) |_| {
                const j = self.cursor;
                self.cursor = (j + 1) % Grants.capacity;
                if (self.repeated[j]) continue;
                self.record(j, loc);
                return;
            }
        } else self.record(i, loc);
    }

    fn record(self: *Reuse, i: usize, loc: *const recon.Location) void {
        self.selected.put(i, loc);
        var j = self.selected.next[i];
        while (j < Grants.capacity) : (j = self.selected.next[j]) {
            if (Grants.contains(loc, self.selected.items[j])) {
                self.repeated[i] = true;
                self.repeated[j] = false;
            }
        }
    }

    fn prepare(self: *Reuse, a: std.mem.Allocator, limit: usize) !void {
        const picks = self.selected;
        self.selected = .{};
        const capacity = @min(limit, constants.max_xorb_size);
        self.budget = capacity;
        var frames: usize = 2 * constants.max_xorb_chunks;
        for (picks.items[0..picks.len], 0..) |loc, i| {
            if (!self.repeated[i]) continue;
            const size = try stream.rangeLength(loc.byte_range.?);
            const count = loc.range.end - loc.range.start;
            if (size > self.budget or count > frames) continue;
            self.budget -= @intCast(size);
            frames -= count;
            self.selected.put(self.selected.len, loc);
        }
        if (self.selected.len == 0) return;
        self.storage = a.alloc(u8, capacity - self.budget) catch return;
        self.ranges = try a.alloc(Shared, self.selected.len);
        var data = self.storage;
        for (self.ranges, 0..) |*r, i| {
            const loc = self.selected.items[i];
            const size: usize = @intCast(try stream.rangeLength(loc.byte_range.?));
            r.* = .{ .location = loc, .data = data[0..size] };
            data = data[size..];
        }
    }

    fn find(self: *Reuse, loc: *const recon.Location) ?*Shared {
        if (self.ranges.len == 0) return null;
        return &self.ranges[self.selected.find(loc) orelse return null];
    }

    fn deinit(self: *Reuse, a: std.mem.Allocator) void {
        for (self.ranges) |r| {
            for (r.decoded) |frame| a.free(frame.bytes);
            a.free(r.decoded);
            a.free(r.hashes);
            a.free(r.offsets);
        }
        a.free(self.ranges);
        a.free(self.storage);
        a.free(self.scratch);
    }
};

const Shared = struct {
    location: *const recon.Location,
    scheduled: bool = false,
    data: []u8,
    offsets: []u32 = &.{},
    hashes: []?hashing.Hash = &.{},
    decoded: []Decoded = &.{},

    const Decoded = struct {
        bytes: []u8 = &.{},
        uses: isize = 0,
    };

    // A shared grant need not mean shared frames. Mark interval endpoints
    // so even long repeated terms take constant work to count.
    fn countUses(r: *Shared, a: std.mem.Allocator, reuse: *const Reuse) !void {
        const loc = r.location;
        r.decoded = try a.alloc(Decoded, loc.range.end - loc.range.start);
        @memset(r.decoded, .{});
        for (reuse.terms, 0..) |*term, i| {
            if (reuse.offsets) |base| if (base[i] != null) continue;
            const span = term.range;
            if (span.start < loc.range.start or span.end > loc.range.end or
                !hashing.eql(term.hash, loc.hash)) continue;
            r.decoded[span.start - loc.range.start].uses += 1;
            if (span.end < loc.range.end) r.decoded[span.end - loc.range.start].uses -= 1;
        }
        var uses: isize = 0;
        for (r.decoded) |*f| {
            uses += f.uses;
            f.uses = uses;
        }
    }

    fn load(r: *Shared, ctx: *Context, source: *std.Io.Reader) !void {
        const loc = r.location;
        const a = ctx.allocator;
        source.readSliceAll(r.data) catch |err| switch (err) {
            error.ReadFailed => return ctx.opener.readError(source, err),
            error.EndOfStream => return error.InvalidSize,
        };
        const count = loc.range.end - loc.range.start;
        r.offsets = try a.alloc(u32, 1 + @as(usize, count));
        try xorb.indexFrames(r.data, r.offsets);
        r.hashes = try a.alloc(?hashing.Hash, count);
        @memset(r.hashes, null);
        if (ctx.hash_terms) {
            for (r.hashes, 0..) |*slot, i| {
                const raw = xorb.rawFrame(r.data[r.offsets[i]..r.offsets[i + 1]]) orelse continue;
                slot.* = hashing.data(raw);
            }
        }
    }

    fn frame(r: *Shared, a: std.mem.Allocator, k: usize, reuse: *Reuse) ![]const u8 {
        const enc = r.data[r.offsets[k]..r.offsets[k + 1]];
        if (xorb.rawFrame(enc)) |raw| return raw;
        if (r.decoded.len != 0 and r.decoded[k].bytes.len != 0) return r.decoded[k].bytes;
        const size = std.mem.readInt(u24, enc[5..8], .little);
        const fits = size != 0 and size <= constants.max_chunk_size and size <= reuse.budget;
        if (fits and r.decoded.len == 0) try r.countUses(a, reuse);
        const dst = if (fits and r.decoded[k].uses > 1) dst: {
            r.decoded[k].bytes = try a.alloc(u8, size);
            reuse.budget -= size;
            break :dst r.decoded[k].bytes;
        } else dst: {
            if (size > reuse.scratch.len) {
                const capacity = @min(constants.max_chunk_size, std.ArrayList(u8).growCapacity(size));
                reuse.scratch = try a.realloc(reuse.scratch, capacity);
            }
            break :dst reuse.scratch;
        };
        var src: std.Io.Reader = .fixed(enc);
        var out: std.Io.Writer = .fixed(dst);
        _ = try xorb.decodeStream(a, &src, 0, 1, &out);
        return out.buffered();
    }

    fn write(r: *Shared, ctx: *Context, reuse: *Reuse, check: ?*verify.Verifier, term: recon.Term) !void {
        const lo = term.range.start - r.location.range.start;
        const hi = term.range.end - r.location.range.start;
        var range = ctx.rangeWriter();
        const sink = if (check) |v| v.output.? else &range.writer;
        var n: u64 = 0;
        var parts: [verify.frame_group][]const u8 = undefined;
        var len: usize = 0;
        for (lo..hi) |k| {
            const bytes = try r.frame(ctx.allocator, k, reuse);
            n += bytes.len;
            if (n > term.unpacked_length) return error.SizeMismatch;
            if (check) |v| try v.updateFrame(bytes, &r.hashes[k]);
            parts[len] = bytes;
            len += 1;
            if (len == parts.len or (reuse.scratch.len != 0 and bytes.ptr == reuse.scratch.ptr)) {
                try sink.writeVecAll(parts[0..len]);
                len = 0;
            }
        }
        if (len != 0) try sink.writeVecAll(parts[0..len]);
        if (n != term.unpacked_length) return error.SizeMismatch;
        if (check != null) ctx.written += n;
    }
};

/// A file writer can start in positional mode even on a pipe.
pub fn canOverwrite(out: *std.Io.File.Writer) !bool {
    if (out.mode != .positional and out.mode != .positional_simple) return false;
    const stat = out.file.stat(out.io) catch |err| switch (err) {
        error.Canceled, error.SystemResources => return err,
        else => return false,
    };
    if (stat.kind != .file) return false;
    if (@import("builtin").os.tag == .linux) {
        // Linux pwrite ignores the offset on append-only descriptors.
        const linux = std.os.linux;
        const flags = linux.fcntl(out.file.handle, linux.F.GETFL, 0);
        const append: u32 = @bitCast(linux.O{ .APPEND = true });
        if (linux.errno(flags) != .SUCCESS or flags & append != 0) return false;
    }
    return true;
}

/// Two alternating groups of decoded frames per streaming worker.
const frame_buffer_size = 2 * verify.frame_group * constants.max_chunk_size;
// Reuse a smaller pair across a sequence of requests.
const serial_buffer_size = frame_buffer_size / 2;

pub const default_window = 8;
const positional_workers = fill.workers;

// Both drains require an embedded File.Writer.interface. Adapters that
// transform bytes before forwarding them keep their own drain.
pub fn fileWriter(w: *std.Io.Writer) ?*std.Io.File.Writer {
    if (w.vtable.drain != std.Io.File.Writer.drain and w.vtable.drain != fill.drain) return null;
    return @alignCast(@fieldParentPtr("interface", w));
}

// Reserve room for one decode group per remote range. Local runs can
// be much smaller and reserve their actual size as they are scheduled.
fn positionalWindow(terms: []const recon.Term, length: u64, opts: ConsumeOptions, limit: usize) usize {
    if (terms.len < 2 or opts.strategy != null or limit == 0) return 0;
    const capacity = if (opts.local != null) default_window else @min(positional_workers, limit / serial_buffer_size);
    const width = @min(opts.window, terms.len, capacity);
    if (width == 0 or (width == 1 and opts.flights == null)) return 0;
    if (opts.local != null) return width;
    // When a full window of average-sized terms fits, ordered prefetch
    // avoids sustained contention between writers across multiple windows.
    const prefetch = width > default_window and terms.len > width and length / terms.len <= limit / width;
    for (terms[0 .. terms.len - 1]) |term| {
        // Keep large plans off the ordered path to bound decoded memory.
        if (terms.len >= 4 and term.unpacked_length >= constants.max_xorb_size / 2) continue;
        if (prefetch or term.unpacked_length < verify.parallel_threshold) return 0;
        // With only maximum-sized chunks and a tail, a split may force
        // readback to EOF. Prefer verifying those bytes while still in memory.
        const frames = term.range.end -| term.range.start;
        if (frames <= @divCeil(term.unpacked_length, constants.max_chunk_size)) return 0;
    }
    return width;
}

// At the default width, avoid competing writes to a growing file.
// Keep the whole window within one Xorb of decoded data, even when
// the plan mixes large and small ranges or ends with a short tail.
fn prefetchFile(terms: []const recon.Term, opts: ConsumeOptions) bool {
    if (opts.local != null or opts.flights != null or opts.window != default_window or terms.len <= default_window)
        return false;
    const slot = @min(opts.prefetch_bytes, constants.max_xorb_size) / default_window;
    for (terms) |term| if (term.unpacked_length > slot) return false;
    return true;
}

fn writeIndependent(
    read: *recon.Prepared,
    io: std.Io,
    opener: stream.Opener,
    out: *std.Io.File.Writer,
    opts: ConsumeOptions,
) !?u64 {
    const id = read.plan.file_hash orelse return null;
    if (out.mode != .positional or out.interface.end != 0 or !try canOverwrite(out)) return null;
    const terms = read.plan.terms;
    const a = read.locator.allocator;
    const length = read.length;
    if (length > std.math.maxInt(u64) - out.pos) return error.InvalidSize;
    if (!try read.independent(if (opts.local) |base| base.offsets else null)) return null;

    // A split may need readback. Fall back before fetching any terms.
    var byte: [1]u8 = undefined;
    const existing = out.file.readPositionalAll(out.io, &byte, out.pos) catch |err| switch (err) {
        error.Canceled, error.SystemResources => return err,
        else => return null,
    };
    if (existing == 0 and out.interface.vtable.drain == std.Io.File.Writer.drain and prefetchFile(terms, opts))
        return null;
    const saved = if (opts.chunks) |list| list.items.len else 0;
    errdefer if (opts.chunks) |list| list.shrinkRetainingCapacity(saved);
    var file_hash: FileHash = .{
        .out = .{ .io = out.io, .file = out.file, .pos = out.pos },
        .verifier = .{ .allocator = a, .chunks = opts.chunks },
    };
    defer file_hash.deinit();
    const width = opts.window;
    std.debug.assert(width > 0 and width <= positional_workers);
    // With a separate compute runtime, keep decoding into the other
    // half of the buffer while verification runs.
    const parallel = opts.local == null and width > 1;
    const compact = parallel and (width > default_window or width * frame_buffer_size > opts.prefetch_bytes);
    const compute = opts.rangeCompute(io, width);
    var dest = Destination{
        .out = out,
        .pos = out.pos,
        // Local repairs may rewind the output and retry after a stale base.
        .flights = if (opts.local == null) opts.flights else null,
        .inline_verify = parallel and opts.compute == null,
        .overwrite = existing != 0 and opts.flights == null and out.interface.vtable.drain != fill.drain,
    };
    const fragmented = opts.local != null and terms.len > width and length / terms.len < verify.parallel_threshold;
    const block: usize = if (fragmented or compact) constants.max_chunk_size else 2 * constants.max_chunk_size;
    const remote: usize = if (dest.inline_verify)
        if (compact) serial_buffer_size / 2 - constants.max_chunk_size else serial_buffer_size
    else
        verify.frame_group * block;
    var staged: usize = 0;
    defer budgets.releaseBytes(opts.budget, io, staged);
    // With one slot keep the serial reader's scratch across requests.
    if (width == 1) {
        if (!opts.reserve(io, &staged, serial_buffer_size)) return null;
        dest.scratch = try a.alloc(u8, serial_buffer_size);
    }
    defer a.free(dest.scratch);
    var parts: [positional_workers]Part = undefined;
    for (parts[0..width], 0..) |*part, i| part.* = .{ .index = @intCast(i) };
    defer for (parts[0..width]) |*part| part.nodes.deinit(a);
    const Completion = union(enum) { done: anyerror!u8 };
    var slots: [positional_workers]Completion = undefined;
    var jobs = std.Io.Select(Completion).init(io, slots[0..width]);
    defer jobs.cancelDiscard();

    var next: usize = 0;
    var submitted: usize = 0;
    var merged: usize = 0;
    while (next < terms.len or merged < submitted) {
        var inline_done: ?u8 = null;
        var room = true;
        while (room and next < terms.len and submitted - merged < width) : (submitted += 1) {
            const term = terms[next];
            const part = &parts[submitted % width];
            var end = next;
            const base, part.size = Local.take(opts.local, io, terms, &end, verify.parallel_threshold);
            const bytes = if (base != null) @min(part.size, block) else remote;
            room = width == 1 or opts.reserve(io, &staged, bytes);
            if (!room and merged != submitted) break;
            if (!room and submitted == 0) return null;
            part.bytes = if (room and width > 1) bytes else 0;
            next = end;
            const source: RangeSource = if (base) |file|
                .{ .local = file }
            else
                .{ .remote = .{ .term = term, .loc = try read.location(term) } };
            const args = .{ a, compute, opener, source, dest, part, next == terms.len, bytes };
            if (width == 1) {
                inline_done = try @call(.auto, writeRange, args);
            } else jobs.concurrent(.done, writeRange, args) catch jobs.async(.done, writeRange, args);
            dest.pos += part.size;
        }
        const done = &parts[inline_done orelse try (try jobs.await()).done];
        budgets.releaseBytes(opts.budget, io, done.bytes);
        staged -= done.bytes;
        done.ready = true;
        while (merged < submitted) : (merged += 1) {
            const part = &parts[merged % width];
            if (!part.ready) break;
            try file_hash.merge(part.size, part.nodes.items);
            if (opts.progress) |p| {
                if (part.reused) p.reused += part.size;
                p.update(file_hash.pos);
            }
            part.nodes.clearRetainingCapacity();
            part.ready = false;
        }
    }
    file_hash.verifier.finish(id) catch |err| {
        if (err != error.HashMismatch) return err;
        file_hash.verifier.restart();
        file_hash.pos = 0;
        while (file_hash.pos < length) try file_hash.read(@min(constants.max_chunk_size, length - file_hash.pos));
        try file_hash.verifier.finish(id);
    };
    out.pos = dest.pos;
    return length;
}

const FileHash = struct {
    out: verify.File,
    verifier: verify.Verifier,
    pos: u64 = 0,
    buf: []u8 = &.{},

    fn deinit(c: *FileHash) void {
        c.verifier.allocator.free(c.buf);
        c.verifier.deinit();
    }

    fn merge(c: *FileHash, len: u32, nodes: []const hashing.Node) !void {
        const end = c.pos + len;
        for (nodes) |node| {
            if (node.size > end - c.pos) return error.SizeMismatch;
            // Only complete chunks count towards nodes.size. After a split,
            // resume using worker hashes at the first shared boundary.
            if (c.verifier.nodes.size == c.pos) {
                try c.verifier.addNode(node);
                c.pos += node.size;
            } else try c.read(node.size);
        }
        if (c.pos < end) try c.read(end - c.pos);
    }

    fn read(c: *FileHash, len: u64) !void {
        // Workers leave at most one unfinished chunk per term.
        if (len > constants.max_chunk_size) return error.SizeMismatch;
        if (c.buf.len == 0) c.buf = try c.verifier.allocator.alloc(u8, constants.max_chunk_size);
        const buf = c.buf[0..@intCast(len)];
        if (try c.out.file.readPositionalAll(c.out.io, buf, c.out.pos + c.pos) != buf.len) return error.SizeMismatch;
        try c.verifier.update(buf);
        c.pos += len;
    }
};

/// Use the batch's exclusive output files as backing storage. Each entry
/// names one contiguous run. Only unpinned entries may be replaced.
pub const Flights = struct {
    io: std.Io,
    allocator: std.mem.Allocator,
    mutex: std.Io.Mutex = .init,
    entries: [Grants.capacity]Entry = undefined,
    // At most one Xorb's worth of complete chunk hashes across all slots.
    remaining: usize = constants.max_xorb_chunks,
    len: usize = 0,
    next: usize = 0,

    const Entry = struct {
        term: recon.Term,
        source: verify.File,
        nodes: []hashing.Node,
        changed: std.Io.Condition = .init,
        users: usize = 1,
        written: u64 = 0,
        result: ?anyerror!void = null,
    };

    pub fn deinit(f: *Flights) void {
        for (f.entries[0..f.len]) |e| f.allocator.free(e.nodes);
    }

    // Claim from a running worker, before acquiring any request permit.
    fn claim(f: *Flights, term: recon.Term, dest: Destination, base: *?verify.File) !?*Entry {
        if (term.unpacked_length == 0) return null;
        try f.mutex.lock(f.io);
        defer f.mutex.unlock(f.io);
        for (f.entries[0..f.len]) |*e| {
            if (!std.meta.eql(e.term, term)) continue;
            e.users += 1;
            base.* = e.source;
            return e;
        }
        // A follower needs the exact stored boundaries even for a short run.
        // Reserve them before allowing another worker to join.
        const count = term.range.end - term.range.start;
        const fresh = f.len < f.entries.len and count <= f.remaining;
        const e = if (fresh) &f.entries[f.len] else for (0..f.len) |_| {
            const old = &f.entries[f.next];
            f.next = (f.next + 1) % f.len;
            if (old.users == 0 and count <= f.remaining + old.nodes.len) break old;
        } else return null;
        const nodes = f.allocator.alloc(hashing.Node, count) catch return null;
        if (fresh) {
            f.len += 1;
        } else {
            f.remaining += e.nodes.len;
            f.allocator.free(e.nodes);
        }
        f.remaining -= count;
        e.* = .{
            .term = term,
            .nodes = nodes,
            .source = .{ .io = dest.out.io, .file = dest.out.file, .pos = dest.pos },
        };
        return e;
    }

    fn release(f: *Flights, e: *Entry) void {
        f.mutex.lockUncancelable(f.io);
        defer f.mutex.unlock(f.io);
        e.users -= 1;
    }

    fn publish(f: *Flights, e: *Entry, end: u64, result: ?anyerror!void, nodes: []const hashing.Node) void {
        f.mutex.lockUncancelable(f.io);
        defer f.mutex.unlock(f.io);
        e.written = end - e.source.pos;
        if (result) |res| {
            if (res) |_| @memcpy(e.nodes, nodes) else |_| {}
        }
        e.result = result;
        if (e.users > 1) e.changed.broadcast(f.io);
    }

    fn wait(f: *Flights, e: *Entry, end: u64) !void {
        try f.mutex.lock(f.io);
        defer f.mutex.unlock(f.io);
        // The last block also waits for verification work and the end of
        // the HTTP body. Only then is the list of complete chunks stable.
        while (e.result == null) {
            if (end <= e.written and end < e.term.unpacked_length) return;
            try e.changed.wait(f.io, &f.mutex);
        }
        try e.result.?;
    }
};

const RangeSource = union(enum) {
    local: verify.File,
    remote: struct { term: recon.Term, loc: *const recon.Location },
};

const Part = struct {
    index: u8,
    reused: bool = false,
    size: u32 = 0,
    bytes: usize = 0,
    nodes: std.ArrayList(hashing.Node) = .empty,
    ready: bool = false,
};

// Each worker has its own cursor. The coordinator advances the writer once.
const Destination = struct {
    overwrite: bool = false,
    inline_verify: bool = false,
    scratch: []u8 = &.{},
    owner: ?*Flights.Entry = null,
    flights: ?*Flights = null,
    out: *std.Io.File.Writer,
    pos: u64,

    fn buffer(d: Destination, a: std.mem.Allocator, size: usize) ![]u8 {
        return if (d.scratch.len != 0) d.scratch[0..@min(size, d.scratch.len)] else a.alloc(u8, size);
    }

    fn writeAll(d: *Destination, bytes: []const u8) !void {
        try d.out.file.writePositionalAll(d.out.io, bytes, d.pos);
        fill.publish(d.out, d.pos, d.pos + bytes.len);
        d.pos += bytes.len;
        if (d.owner) |e| d.flights.?.publish(e, d.pos, null, &.{});
    }
};

fn writeRange(
    a: std.mem.Allocator,
    compute: Compute,
    opener: stream.Opener,
    source: RangeSource,
    dest: Destination,
    slot: *Part,
    last: bool,
    bytes: usize,
) !u8 {
    if (source == .remote) {
        const range = source.remote.term.range;
        try slot.nodes.ensureTotalCapacityPrecise(a, range.end - range.start);
    }
    var sink = dest;
    var local: ?verify.File = if (source == .local) source.local else null;
    const entry = if (dest.flights) |f| try f.claim(source.remote.term, dest, &local) else null;
    defer if (entry) |e| dest.flights.?.release(e);
    slot.reused = local != null;
    if (local) |base| {
        var collector: verify.Collector = .{ .allocator = a, .chunks = &slot.nodes };
        defer collector.deinit();
        const size = @min(bytes, 2 * constants.max_chunk_size);
        const buf = try dest.buffer(a, size);
        defer if (dest.scratch.len == 0) a.free(buf);
        var offset: usize = 0;
        while (offset < slot.size) : (offset += buf.len) {
            const block = buf[0..@min(buf.len, slot.size - offset)];
            if (entry) |e| try dest.flights.?.wait(e, offset + block.len);
            try base.read(block, offset);
            if (entry == null) try collector.update(null, block);
            try sink.writeAll(block);
        }
        if (entry) |e| {
            slot.nodes.appendSliceAssumeCapacity(e.nodes);
        } else if (last) try collector.finish();
    } else {
        sink.owner = entry;
        const term = source.remote.term;
        const nodes = slot.nodes.addManyAsSliceAssumeCapacity(term.range.end - term.range.start);
        const result = writeRemote(a, compute, opener, term, source.remote.loc.*, &sink, nodes, bytes);
        if (entry) |e| dest.flights.?.publish(e, sink.pos, result, slot.nodes.items);
        try result;
    }
    return slot.index;
}

fn writeRemote(
    a: std.mem.Allocator,
    compute: Compute,
    opener: stream.Opener,
    term: recon.Term,
    location: recon.Location,
    sink: *Destination,
    nodes: []hashing.Node,
    bytes: usize,
) !void {
    // A worker hashing in place knows its exact metadata cost.
    const size = if (sink.inline_verify)
        @min(term.unpacked_length, bytes -| std.mem.sliceAsBytes(nodes).len)
    else
        bytes;
    const buf = try sink.buffer(a, @max(constants.max_chunk_size, size));
    defer if (sink.scratch.len == 0) a.free(buf);
    const source = try openRange(opener, location);
    defer opener.close(source);
    try streamFrames(a, compute, opener, term, location, source, sink, nodes, .{
        .buffer = buf,
        .inline_verify = sink.inline_verify,
    });
}

fn openRange(opener: stream.Opener, loc: recon.Location) !*std.Io.Reader {
    return opener.open(.{ .hash = loc.hash, .url = loc.url, .byte_range = loc.byte_range });
}

/// Decode directly when the term fits. Otherwise use one group or pipeline two.
pub fn streamFrames(
    allocator: std.mem.Allocator,
    compute: Compute,
    opener: stream.Opener,
    term: recon.Term,
    loc: recon.Location,
    source: *std.Io.Reader,
    sink: anytype,
    target: anytype,
    opts: struct { ends: ?[]u64 = null, buffer: []u8 = &.{}, inline_verify: bool = false },
) !void {
    const io = compute.io;
    const range = loc.byte_range.?;
    var buffer: [64 * 1024]u8 = undefined;
    var limited = std.Io.Reader.Limited.init(
        source,
        .limited64(try stream.rangeLength(range)),
        &buffer,
    );
    var decoder: xorb.Decoder = .{ .allocator = allocator, .source = &limited.interface };
    defer decoder.clearAndFree();
    const ordered = @TypeOf(sink) == *std.Io.Writer;
    const direct = ordered and sink.unusedCapacityLen() >= term.unpacked_length;
    // With several ranges verifying in parallel, a worker can hash one
    // group in place before reusing its buffer.
    const inline_verify = @TypeOf(target) == []hashing.Node and opts.inline_verify;
    const capacity = if (inline_verify) opts.buffer.len else opts.buffer.len / 2;
    if (!direct and capacity < constants.max_chunk_size) return error.BufferTooSmall;
    // Let file readers see the header before decoding a full group.
    var batch: u32 = if (@TypeOf(sink) == *Destination and sink.out.interface.vtable.drain == fill.drain)
        3
    else
        verify.frame_group;
    var ends: [2][verify.frame_group]u64 = undefined;
    var job: ?std.Io.Future(anyerror!void) = null;
    errdefer if (job) |*active| active.await(io) catch {};
    var slot: usize = 0;
    // Only the inline verifier has finished with the buffer before each write.
    const overwrite = @TypeOf(sink) == *Destination and inline_verify and sink.overwrite;
    var pending: usize = 0;
    var remaining = term.range.end - term.range.start;
    var skip = term.range.start - loc.range.start;
    var total: u64 = 0;
    while (remaining != 0) {
        const limit = @min(remaining, batch);
        batch = verify.frame_group;
        const dest = if (direct)
            sink.buffer[sink.end..][0..@intCast(term.unpacked_length - total)]
        else
            opts.buffer[slot * capacity ..][0..capacity];
        var out: std.Io.Writer = .fixed(dest[pending..]);
        const decoded = decoder.decode(skip, skip + limit, &out, .{
            .ends = ends[slot][0..limit],
            .bounded = !direct and out.buffer.len < serial_buffer_size,
        }) catch |err| switch (err) {
            error.ReadFailed => return opener.readError(source, err),
            error.WriteFailed => return error.SizeMismatch,
            else => return err,
        };
        const count = decoded.count;
        // Release codec scratch as soon as the last frame is decoded.
        if (count == remaining) decoder.clearAndFree();
        total += decoded.bytes;
        if (total > term.unpacked_length) return error.SizeMismatch;
        if (opts.ends) |offsets| {
            const start = offsets.len - remaining;
            const base = total - out.end;
            for (offsets[start..][0..count], ends[slot][0..count]) |*dst, end| dst.* = base + end;
        }
        const offsets = ends[slot][0..count];
        if (job) |*active| try active.await(io);
        if (@TypeOf(target) == []hashing.Node) {
            const nodes = target[target.len - remaining ..][0..count];
            if (inline_verify) {
                try verify.Verifier.prepareFrames(compute, out.buffered(), offsets, nodes);
            } else {
                job = io.async(verify.Verifier.prepareFrames, .{ compute, out.buffered(), offsets, nodes });
            }
        } else {
            job = io.async(verify.Verifier.updateFrames, .{ target, compute, out.buffered(), offsets });
        }
        if (!inline_verify) slot ^= 1;
        if (direct) {
            sink.end += out.end;
        } else if (overwrite) {
            // Avoid reading old file pages at every group boundary. Carry only
            // verified bytes and leave room for a maximum-sized frame.
            const len = pending + out.end;
            const page = std.heap.pageSize();
            pending = if (count < remaining and capacity >= constants.max_chunk_size + page)
                @intCast(@min(len, (sink.pos + len) % page))
            else
                0;
            const end = len - pending;
            if (end != 0) try sink.writeAll(dest[0..end]);
            std.mem.copyForwards(u8, dest[0..pending], dest[end..len]);
        } else try sink.writeAll(out.buffered());
        remaining -= count;
        skip = 0;
    }
    if (total != term.unpacked_length) return error.SizeMismatch;
    _ = limited.interface.discardRemaining() catch return opener.readError(
        source,
        error.ReadFailed,
    );
    if (limited.remaining != .nothing) return error.InvalidSize;
    if (job) |*active| try active.await(io);
}

// Keep one verifier across terms, including split chunks and a short tail.
fn streamFile(
    read: *recon.Prepared,
    cpu: Compute,
    buffer: []u8,
    opener: stream.Opener,
    sink: *std.Io.Writer,
    opts: ConsumeOptions,
) !u64 {
    const plan = &read.plan;
    const a = read.locator.allocator;
    var check: verify.Verifier = .{ .allocator = a, .output = sink, .chunks = opts.chunks };
    defer check.deinit();
    var written: u64 = 0;
    for (plan.terms) |term| {
        const loc = (try read.location(term)).*;
        const reader = try openRange(opener, loc);
        defer opener.close(reader);
        if (term.unpacked_length >= verify.parallel_threshold) {
            try streamFrames(a, cpu, opener, term, loc, reader, sink, &check, .{ .buffer = buffer });
        } else {
            const n = recon.decodeLocatedFrames(a, term, loc, reader, sink, .{ .verifier = &check }) catch |err|
                return if (err == error.ReadFailed) opener.readError(reader, err) else check.failure(err);
            if (n != term.unpacked_length) return error.SizeMismatch;
        }
        written += term.unpacked_length;
        if (opts.progress) |p| p.update(written);
    }
    try check.finish(plan.file_hash.?);
    return written;
}

fn consumePass(
    allocator: std.mem.Allocator,
    io: std.Io,
    plan: *const recon.Plan,
    opener: stream.Opener,
    sink: *std.Io.Writer,
    opts: ConsumeOptions,
    repeatable: bool,
) !u64 {
    if (opts.window == 0 or opts.max_term_size == 0) return error.InvalidConcurrency;
    if (opts.local) |local| if (local.offsets.len != plan.terms.len) return error.InvalidOptions;
    var read = try recon.Prepared.init(allocator, plan);
    defer read.deinit();
    return consumePrepared(&read, io, opener, sink, opts, repeatable);
}

pub fn consumePrepared(
    read: *recon.Prepared,
    io: std.Io,
    opener: stream.Opener,
    sink: *std.Io.Writer,
    opts: ConsumeOptions,
    repeatable: bool,
) !u64 {
    const plan = &read.plan;
    const wanted = read.length;
    const limit = if (opts.budget) |b| @min(opts.prefetch_bytes, b.staging_bytes) else opts.prefetch_bytes;
    if (repeatable) if (fileWriter(sink)) |out| {
        var positional = opts;
        positional.prefetch_bytes = limit;
        positional.window = positionalWindow(plan.terms, wanted, opts, limit);
        if (positional.window != 0) {
            if (try writeIndependent(read, io, opener, out, positional)) |n| return n;
        }
    };

    if (wanted == 0 or (repeatable and opts.local == null and plan.terms.len == 1 and
        (plan.file_hash == null or opts.strategy != null or wanted < verify.parallel_threshold)))
        return recon.consumeRecording(read, null, opener, sink, opts.strategy, opts.chunks, opts.progress);
    // Keep the range and verification scratch off the single-term path.
    return consumeTerms(read, io, opener, sink, opts, repeatable, limit);
}

fn consumeTerms(
    read: *recon.Prepared,
    io: std.Io,
    opener: stream.Opener,
    sink: *std.Io.Writer,
    opts: ConsumeOptions,
    repeatable: bool,
    limit: usize,
) !u64 {
    const plan = &read.plan;
    const allocator = read.locator.allocator;
    const wanted = read.length;
    const bounds = read.bounds(repeatable);
    const first = bounds.first;
    const needed = bounds.end;
    const skip = bounds.skip;
    const terms = plan.terms[first..needed];
    const cpu = opts.compute orelse Compute{ .io = io };
    var hash_terms = plan.file_hash != null and opts.strategy == null and
        (opts.local != null or wanted >= verify.parallel_threshold);
    if (hash_terms) for (terms) |term| {
        if (!term.fits(opts.max_term_size)) {
            hash_terms = false;
            break;
        }
    };
    const local = if (hash_terms) opts.local else null;
    const offsets = if (local) |base| base.offsets else null;
    const width = if (local != null) @min(opts.window, 4) else opts.window;
    var serial = local == null and (limit == 0 or width == 1 or (repeatable and plan.terms.len == 1));
    var largest: u32 = 0;
    var large_local = false;
    var reuse = Reuse{
        .terms = terms,
        .offsets = if (offsets) |base| base[first..needed] else null,
    };
    defer reuse.deinit(allocator);
    var run_head: ?*const recon.Term = null;
    for (terms, first..) |*term, i| {
        largest = @max(largest, term.unpacked_length);
        if (offsets != null and offsets.?[i] != null) {
            if (term.unpacked_length > serial_buffer_size) large_local = true;
            run_head = null;
            continue;
        }
        const location = try read.location(term.*);
        const byte_range = location.byte_range orelse
            return recon.consumeRecording(read, null, opener, sink, opts.strategy, opts.chunks, opts.progress);
        const size = try stream.rangeLength(byte_range);
        if (size > opts.max_term_size)
            return recon.consumeRecording(read, null, opener, sink, opts.strategy, opts.chunks, opts.progress);
        if (!hash_terms and size > limit) serial = true;
        if (!repeatable or terms.len < 2) continue;
        if (hash_terms and !serial) {
            if (run_head) |head| {
                if (recon.RangeSet(recon.Term).contains(head, term)) continue;
            }
            run_head = term;
        }
        reuse.note(location);
    }
    if (reuse.selected.len != 0) try reuse.prepare(allocator, opts.max_term_size);
    var staged: usize = 0;
    defer budgets.releaseBytes(opts.budget, io, staged);
    // A single request needs no task queue. Shared ranges still use the
    // ordered reader so each signed range is fetched only once.
    if (serial and reuse.ranges.len == 0) {
        const size: usize = if (plan.terms.len == 1) frame_buffer_size else serial_buffer_size;
        const bytes = if (sink.unusedCapacityLen() >= wanted) 0 else size;
        if (repeatable and hash_terms and largest >= verify.parallel_threshold and
            cpu.width(size / 2) > 1 and opts.reserve(io, &staged, bytes))
        {
            // Optional scratch must never force a second request.
            const scratch = allocator.alloc(u8, bytes) catch null;
            if (scratch) |buffer| {
                defer allocator.free(buffer);
                return streamFile(read, cpu, buffer, opener.verified(), sink, opts);
            }
        }
        return recon.consumeRecording(read, bounds, opener, sink, opts.strategy, opts.chunks, opts.progress);
    }
    if (serial) hash_terms = false;

    var verifier: ?verify.Verifier = if (plan.file_hash != null)
        verify.Verifier.initWith(allocator, sink, opts.strategy)
    else
        null;
    if (verifier) |*value| value.chunks = opts.chunks;
    defer if (verifier) |*value| value.deinit();
    const window = if (serial or limit == 0) 1 else @min(terms.len, width);
    var context = Context{
        .allocator = allocator,
        .opener = opener,
        .sink = sink,
        .wanted = wanted,
        .hash_terms = hash_terms,
        .compute = opts.rangeCompute(io, @max(window, 1)),
        .inline_verify = opts.compute == null and window >= Compute.max_lanes,
        .skip = skip,
    };
    // Large local ranges alternate two full reads during verification.
    const scratch: usize = if (limit >= frame_buffer_size and (window > 1 or large_local)) frame_buffer_size else serial_buffer_size;
    // Only grow a local read when it cannot compete with queued terms.
    const block = if (window == 1) @min(largest, serial_buffer_size, limit) else 0;
    const tasks = try allocator.alloc(TermTask, window);
    defer allocator.free(tasks);
    for (tasks) |*task| task.* = .{ .context = &context };
    defer for (tasks) |*task| task.deinit();
    var jobs: std.Io.Group = .init;
    defer jobs.cancel(io);

    var dest: []u8 = if (hash_terms) sink.unusedCapacitySlice() else &.{};
    var next: usize = first;
    var submitted: usize = 0;
    var consumed: usize = 0;
    while (next < needed or consumed < submitted) {
        var room = true;
        while (room and submitted - consumed < window and next < needed) {
            const start = next;
            const term = plan.terms[start];
            const task = &tasks[submitted % window];
            task.nodes.clearRetainingCapacity();
            task.ends.clearRetainingCapacity();
            const capacity = if (term.unpacked_length <= dest.len) @min(dest.len, frame_buffer_size) else block;
            task.base, task.size = Local.take(local, io, plan.terms[0..needed], &next, capacity);
            task.shared = null;
            if (task.base == null) task.location = try read.location(term);
            if (repeatable and task.base == null) {
                task.shared = reuse.find(task.location);
                var subsets = false;
                while (next < needed) : (next += 1) {
                    if (offsets != null and offsets.?[next] != null) break;
                    const other = plan.terms[next];
                    if (task.shared) |r| {
                        const loc = try read.location(other);
                        if (!Grants.contains(r.location, loc)) break;
                    } else if (!std.meta.eql(term, other)) {
                        if (!hash_terms or !recon.RangeSet(recon.Term).contains(&term, &other)) break;
                        subsets = true;
                    }
                }
                if (subsets) {
                    try task.ends.resize(allocator, 1 + @as(usize, term.range.end - term.range.start));
                    task.ends.items[0] = 0;
                }
            }
            task.run = plan.terms[start..next];
            task.direct = task.shared == null and (task.base != null or task.run.len == 1) and
                task.size != 0 and task.size <= dest.len;
            const at_head = submitted == consumed;
            const streaming = if (task.base != null) !task.direct else repeatable and hash_terms and
                at_head and task.run.len == 1 and term.unpacked_length >= verify.parallel_threshold;
            const bytes: usize = if (task.direct or task.shared != null)
                0
            else if (!hash_terms)
                @intCast(try stream.rangeLength(task.location.byte_range.?))
            else if (streaming) @min(task.size, scratch) else task.size;
            room = opts.reserve(io, &staged, bytes);
            if (!room and !at_head) {
                next = start;
                break;
            }
            // We can still switch to the serial decoder before the first request.
            if (!room and submitted == 0 and local == null and reuse.ranges.len == 0)
                return recon.consumeRecording(read, null, opener, sink, opts.strategy, opts.chunks, opts.progress);
            task.bytes = if (room) bytes else 0;
            if (task.direct) {
                task.data = dest[0..task.size];
                dest = dest[task.data.len..];
            } else dest = &.{};

            submitted += 1;
            task.prefetched = false;
            if (task.shared) |r| {
                if (r.scheduled) continue;
                r.scheduled = true;
                task.location = r.location;
            } else if (streaming) continue;

            task.prefetched = true;
            task.ready.reset();
            if (window == 1 or !room) {
                fetch(task, io);
            } else jobs.concurrent(io, fetch, .{ task, io }) catch fetch(task, io);
        }
        // Only the next slot matters. On error the group joins all workers
        // before any of their buffers are freed.
        const head = consumed;
        const task = &tasks[head % window];
        consumed += 1;
        defer if (opts.progress) |p| p.update(context.written);
        if (task.prefetched) {
            try task.ready.wait(io);
            try task.result;
        }
        defer for (head..consumed) |i| {
            const done = &tasks[i % window];
            // Keep a large outlier from growing every slot in the ring.
            if (window > 1 and done.buffer.len > limit / window) done.releaseBuffer();
            staged -= done.bytes;
            budgets.releaseBytes(opts.budget, io, done.bytes);
        };
        const term = task.run[0];
        if (task.shared) |r| {
            const check = if (verifier) |*v| v else null;
            for (task.run) |part| try r.write(&context, &reuse, check, part);
        } else if (!task.prefetched) {
            // A single slot can reuse the same storage across local and remote runs.
            const direct = task.base == null and sink.unusedCapacityLen() >= task.size;
            try task.resize(if (direct) 0 else @min(task.size, scratch));
            if (task.base) |src| {
                try src.scan(&verifier.?, task.size, task.data, sink, .{ .compute = cpu });
            } else {
                defer if (window > 1) task.releaseBuffer();
                const loc = task.location.*;
                const source = try openRange(opener, loc);
                defer opener.close(source);
                try streamFrames(allocator, cpu, opener, term, loc, source, sink, &verifier.?, .{ .buffer = task.data });
            }
            context.written += task.size;
        } else if (task.direct) {
            try verifier.?.updateTerm(task.data, task.nodes.items);
            sink.advance(task.size);
            context.written += task.size;
        } else if (hash_terms) {
            if (window >= default_window and local == null and sink.vtable.drain == std.Io.File.Writer.drain) {
                const n = try TermTask.writeReady(tasks, head, submitted, &verifier.?);
                if (n != 0) {
                    consumed = head + n;
                    continue;
                }
            }
            try task.writeRun(&verifier.?);
        } else for (task.run) |part| {
            const n = try decode(task, &context, if (verifier) |*v| v else null);
            if (n != part.unpacked_length) return error.SizeMismatch;
        }
        if (task.base != null) {
            if (opts.progress) |p| p.reused += task.size;
        }
    }
    if (context.skip != 0 or context.written != wanted) return error.SizeMismatch;
    if (verifier) |*value| try value.finish(plan.file_hash.?);
    return context.written;
}

/// State shared by the tasks of one pass
const Context = struct {
    compute: Compute,
    inline_verify: bool,
    /// Allocator for the task buffers
    allocator: std.mem.Allocator,
    /// Opens the term sources
    opener: stream.Opener,
    /// Writer that receives the decoded bytes
    sink: *std.Io.Writer,
    /// Bytes the caller asked for
    wanted: u64,
    /// True when the verifier hashes whole terms
    hash_terms: bool,
    /// Bytes still to skip before the first write
    skip: u64,
    /// Bytes written so far
    written: u64 = 0,

    fn rangeWriter(ctx: *Context) recon.RangeWriter {
        return .{ .output = ctx.sink, .skip = &ctx.skip, .wanted = ctx.wanted, .written = &ctx.written };
    }
};

const TermTask = struct {
    shared: ?*Shared = null,
    size: u32 = 0,
    base: ?verify.File = null,
    /// Shared state for this reconstruction pass.
    context: *Context,
    /// Consecutive terms served by one request.
    run: []const recon.Term = undefined,
    location: *const recon.Location = undefined,
    bytes: usize = 0,
    prefetched: bool = false,
    ready: std.Io.Event = .unset,
    result: anyerror!void = undefined,
    /// Storage the fetched bytes land in
    buffer: []u8 = &.{},
    /// Only a contiguous prefix may borrow the writer buffer. A drain can move it.
    direct: bool = false,
    /// The fetched bytes
    data: []u8 = &.{},
    /// Hashes and sizes of the fetched chunks
    nodes: std.ArrayList(hashing.Node) = .empty,
    ends: std.ArrayList(u64) = .empty,

    // Join adjacent complete terms without waiting for a vector partner.
    // Keep the slots and their staging credits until the write finishes.
    fn writeReady(tasks: []TermTask, head: usize, submitted: usize, verifier: *verify.Verifier) !usize {
        var slices: [4][]const u8 = undefined;
        var n: usize = 0;
        for (0..@min(submitted - head, slices.len)) |i| {
            const task = &tasks[(head + i) % tasks.len];
            if (!task.prefetched or task.direct or task.shared != null or
                task.run.len != 1 or !task.ready.isSet()) break;
            task.result catch break;
            if (task.data.len != task.run[0].unpacked_length) return error.SizeMismatch;
            slices[n] = task.data;
            n += 1;
        }
        if (n < 2) return 0;
        const ctx = tasks[head % tasks.len].context;
        var size: u64 = 0;
        for (slices[0..n], 0..) |data, i| {
            try verifier.updateTerm(data, tasks[(head + i) % tasks.len].nodes.items);
            size += data.len;
        }
        try ctx.sink.writeVecAll(slices[0..n]);
        ctx.written += size;
        return n;
    }

    fn writeRun(self: *TermTask, verifier: *verify.Verifier) !void {
        const base = self.run[0].range;
        var run = self.run;
        while (run.len != 0) {
            const term = run[0];
            const limit = @min(run.len, @max(1, constants.max_xorb_size / @max(1, term.unpacked_length)));
            var count: usize = 1;
            while (count < limit and std.meta.eql(term, run[count])) count += 1;
            var bytes = self.data;
            var nodes: []const hashing.Node = self.nodes.items;
            if (!std.meta.eql(base, term.range)) {
                const first = term.range.start - base.start;
                const last = term.range.end - base.start;
                const ends = self.ends.items;
                bytes = bytes[@intCast(ends[first])..@intCast(ends[last])];
                nodes = nodes[first..last];
            }
            if (bytes.len != term.unpacked_length) return error.SizeMismatch;
            try verifier.writeTerm(bytes, nodes, count);
            self.context.written += @as(u64, bytes.len) * count;
            run = run[count..];
        }
    }

    fn resize(self: *TermTask, size: usize) !void {
        if (self.buffer.len < size) {
            const capacity = if (size >= constants.max_chunk_size)
                std.mem.alignForward(usize, size, constants.max_chunk_size)
            else
                size;
            self.releaseBuffer();
            self.buffer = try self.context.allocator.alloc(u8, capacity);
        }
        self.data = self.buffer[0..size];
    }

    fn releaseBuffer(self: *TermTask) void {
        self.context.allocator.free(self.buffer);
        self.buffer = &.{};
    }

    fn deinit(self: *TermTask) void {
        self.ends.deinit(self.context.allocator);
        self.nodes.deinit(self.context.allocator);
        self.releaseBuffer();
    }
};

fn fetch(task: *TermTask, io: std.Io) void {
    task.result = fetchInner(task);
    task.ready.set(io);
}

fn fetchInner(task: *TermTask) !void {
    const context = task.context;
    if (task.base) |src| {
        try src.read(task.data, 0);
        var collector: verify.Collector = .{ .allocator = context.allocator, .chunks = &task.nodes };
        defer collector.deinit();
        return collector.update(context.compute, task.data);
    }
    const location = task.location.*;
    const source = try openRange(context.opener, location);
    defer context.opener.close(source);
    if (task.shared) |r| return r.load(context, source);
    const byte_range = location.byte_range orelse return error.InvalidSize;
    const size_u64 = try stream.rangeLength(byte_range);
    const size = std.math.cast(usize, size_u64) orelse return error.InvalidSize;
    if (context.hash_terms) {
        const term = task.run[0];
        if (!task.direct) try task.resize(term.unpacked_length);
        var output: std.Io.Writer = .fixed(task.data);
        const ends = if (task.ends.items.len == 0) null else task.ends.items[1..];
        const count = term.range.end - term.range.start;
        try task.nodes.ensureTotalCapacityPrecise(context.allocator, count);
        return streamFrames(
            context.allocator,
            context.compute,
            context.opener,
            term,
            location,
            source,
            &output,
            task.nodes.addManyAsSliceAssumeCapacity(count),
            .{ .ends = ends, .inline_verify = context.inline_verify or term.unpacked_length < verify.parallel_threshold },
        );
    }
    try task.resize(size);
    source.readSliceAll(task.data) catch |err| switch (err) {
        error.EndOfStream => return error.InvalidSize,
        error.ReadFailed => return context.opener.readError(source, error.ReadFailed),
    };
}

fn decode(task: *TermTask, context: *Context, verifier: ?*verify.Verifier) !u64 {
    var source: std.Io.Reader = .fixed(task.data);
    var output = context.rangeWriter();
    output.borrow();
    defer output.commit();
    return recon.decodeLocatedFrames(
        context.allocator,
        task.run[0],
        task.location.*,
        &source,
        &output.writer,
        .{ .verifier = verifier },
    );
}

const TestFetch = struct {
    const Failure = enum { none, fetch, decode, sink };

    bytes: []const u8,
    failure: Failure = .none,
    active: std.atomic.Value(usize) = .init(0),
    overlapped: std.atomic.Value(bool) = .init(false),
    opened: std.atomic.Value(usize) = .init(0),
    output: std.ArrayList(u8) = .empty,
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
    ordered: bool = false,
    finished: [6]std.atomic.Value(bool) = @splat(.init(false)),
    completion_log: [6]usize = @splat(0),
    completion_count: [2]std.atomic.Value(usize) = @splat(.init(0)),

    const State = struct {
        parent: *TestFetch,
        position: usize = 0,
        index: usize,
        delayed: bool = false,
        failure: ?anyerror = null,
        reader: std.Io.Reader = .{
            .vtable = &.{ .stream = read },
            .buffer = &.{},
            .seek = 0,
            .end = 0,
        },
    };

    fn open(raw: *anyopaque, _: stream.Request) !*std.Io.Reader {
        const self: *TestFetch = @ptrCast(@alignCast(raw));
        const state = try std.testing.allocator.create(State);
        state.* = .{ .parent = self, .index = self.opened.fetchAdd(1, .monotonic) };
        if (self.active.fetchAdd(1, .acq_rel) != 0) self.overlapped.store(true, .release);
        return &state.reader;
    }

    fn read(
        reader: *std.Io.Reader,
        writer: *std.Io.Writer,
        limit: std.Io.Limit,
    ) std.Io.Reader.StreamError!usize {
        const self: *State = @fieldParentPtr("reader", reader);
        const parent = self.parent;
        if (parent.failure == .fetch and self.index == 0) {
            self.failure = error.InjectedFailure;
            return error.ReadFailed;
        }
        if (parent.failure == .decode and self.index == 0 and self.position == 0) {
            try writer.writeAll(&.{1});
            self.position = 1;
            return 1;
        }
        if (parent.failure == .none and !parent.ordered and self.index == 0 and !self.delayed) {
            self.delayed = true;
            for (0..1000) |_| {
                if (parent.active.load(.acquire) > 1) break;
                std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(1), .awake) catch {};
            }
        }
        if (parent.ordered and !self.delayed) {
            self.delayed = true;
            const prerequisite: ?usize = switch (self.index) {
                0 => 1,
                1 => 2,
                4 => 3,
                5 => 4,
                else => null,
            };
            if (prerequisite) |index| {
                for (0..1000) |_| {
                    if (parent.finished[index].load(.acquire)) break;
                    std.Io.sleep(
                        std.testing.io,
                        std.Io.Duration.fromMilliseconds(1),
                        .awake,
                    ) catch {};
                }
            }
        }
        if (parent.failure != .none and self.index != 0 and !self.delayed) {
            self.delayed = true;
            std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(50), .awake) catch {};
        }
        if (self.position == parent.bytes.len or limit == .nothing) return error.EndOfStream;
        const count = @min(limit.minInt(3), parent.bytes.len - self.position);
        try writer.writeAll(parent.bytes[self.position..][0..count]);
        self.position += count;
        if (parent.failure == .none and !parent.ordered and self.index % 3 != 0) {
            std.Io.sleep(std.testing.io, std.Io.Duration.fromMilliseconds(2), .awake) catch {};
        }
        if (self.position == parent.bytes.len) {
            parent.finished[self.index].store(true, .release);
            const window = self.index / 3;
            const slot = parent.completion_count[window].fetchAdd(1, .acq_rel);
            parent.completion_log[window * 3 + slot] = self.index;
        }
        return count;
    }

    fn readError(_: *anyopaque, reader: *std.Io.Reader) ?anyerror {
        const self: *State = @fieldParentPtr("reader", reader);
        return self.failure;
    }

    fn close(_: *anyopaque, reader: *std.Io.Reader) void {
        const self: *State = @fieldParentPtr("reader", reader);
        _ = self.parent.active.fetchSub(1, .acq_rel);
        std.testing.allocator.destroy(self);
    }

    fn drain(
        writer: *std.Io.Writer,
        data: []const []const u8,
        splat: usize,
    ) std.Io.Writer.Error!usize {
        const self: *TestFetch = @fieldParentPtr("writer", writer);
        if (self.failure == .sink) return error.WriteFailed;
        const bytes = std.Io.Writer.countSplat(data, splat);
        for (data[0 .. data.len - 1]) |part| self.output.appendSlice(
            std.testing.allocator,
            part,
        ) catch
            return error.WriteFailed;
        for (0..splat) |_| self.output.appendSlice(std.testing.allocator, data[data.len - 1]) catch
            return error.WriteFailed;
        return bytes;
    }
};

test "small-term prefetch overlaps reads and preserves output order" {
    try checkPrefetch(2, false);
}

test "consumer handles out-of-order completions across slot reuse" {
    try checkPrefetch(3, true);
}

fn checkPrefetch(window: usize, ordered: bool) !void {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta", .hash = hashing.data("beta") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{
        .{ .hash = object.hash, .unpacked_length = 5, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 4, .range = .{ .start = 1, .end = 2 } },
        .{ .hash = object.hash, .unpacked_length = 5, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 4, .range = .{ .start = 1, .end = 2 } },
        .{ .hash = object.hash, .unpacked_length = 5, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 4, .range = .{ .start = 1, .end = 2 } },
    };
    const locations = [_]recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://object",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    var test_fetch = TestFetch{ .bytes = object.bytes, .ordered = ordered };
    defer test_fetch.output.deinit(allocator);
    const count = try consume(allocator, std.testing.io, &plan, .{
        .context = &test_fetch,
        .open_fn = TestFetch.open,
        .close_fn = TestFetch.close,
        .read_error_fn = TestFetch.readError,
    }, &test_fetch.writer, .{
        .window = window,
        .max_term_size = object.bytes.len,
    });
    try std.testing.expectEqual(@as(u64, 27), count);
    try std.testing.expectEqualStrings("alphabetaalphabetaalphabeta", test_fetch.output.items);
    if (ordered)
        try std.testing.expectEqualSlices(usize, &.{ 2, 1, 0, 3, 4, 5 }, &test_fetch.completion_log)
    else
        try std.testing.expect(test_fetch.overlapped.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), test_fetch.active.load(.acquire));
}

test "default concurrent reads cover normal xorb sizes without empty writes" {
    const allocator = std.testing.allocator;
    try std.testing.expectEqual(
        @as(usize, constants.max_xorb_size),
        (ConsumeOptions{}).max_term_size,
    );
    const chunks = [_]xorb.Chunk{
        .{ .data = "AAA", .hash = hashing.data("AAA") },
        .{ .data = "BBB", .hash = hashing.data("BBB") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{
        .{ .hash = object.hash, .unpacked_length = 6, .range = .{ .start = 0, .end = 2 } },
        .{ .hash = object.hash, .unpacked_length = 6, .range = .{ .start = 0, .end = 2 } },
    };
    const locations = [_]recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://object",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    plan.output_length = 1;
    const Counting = struct {
        empty: usize = 0,
        writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
        fn drain(
            writer: *std.Io.Writer,
            data: []const []const u8,
            splat: usize,
        ) std.Io.Writer.Error!usize {
            const self: *@This() = @fieldParentPtr("writer", writer);
            if (std.Io.Writer.countSplat(data, splat) == 0) self.empty += 1;
            return std.Io.Writer.countSplat(data, splat);
        }
    };
    var counting = Counting{};
    var test_fetch = TestFetch{ .bytes = object.bytes };
    defer test_fetch.output.deinit(allocator);
    _ = try consume(allocator, std.testing.io, &plan, .{
        .context = &test_fetch,
        .open_fn = TestFetch.open,
        .close_fn = TestFetch.close,
        .read_error_fn = TestFetch.readError,
    }, &counting.writer, .{});
    try std.testing.expectEqual(@as(usize, 0), counting.empty);
}

test "concurrent consumption skips overflowing ranges when a whole object is available" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "abc", .hash = hashing.data("abc") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const whole = recon.Location{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://whole",
        .byte_range = null,
    };
    const overflowing = recon.Location{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://overflowing",
        .byte_range = .{ .start = 0, .end = std.math.maxInt(u64) },
    };
    const Reader = struct {
        bytes: []const u8,
        opens: usize = 0,
        reader: std.Io.Reader = undefined,
        output: std.Io.Writer.Allocating,
        writer: std.Io.Writer = undefined,

        fn init(bytes: []const u8) @This() {
            return .{ .bytes = bytes, .output = .init(std.testing.allocator) };
        }
        fn open(raw: *anyopaque, request: stream.Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.opens += 1;
            try std.testing.expect(request.byte_range == null);
            try std.testing.expectEqualStrings("memory://whole", request.url);
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
        fn drain(
            writer: *std.Io.Writer,
            data: []const []const u8,
            splat: usize,
        ) std.Io.Writer.Error!usize {
            const self: *@This() = @fieldParentPtr("writer", writer);
            for (data[0 .. data.len - 1]) |part| self.output.writer.writeAll(part) catch
                return error.WriteFailed;
            for (0..splat) |_| self.output.writer.writeAll(data[data.len - 1]) catch
                return error.WriteFailed;
            return std.Io.Writer.countSplat(data, splat);
        }
    };
    var orders = [_][2]recon.Location{
        .{ whole, overflowing },
        .{ overflowing, whole },
    };
    for (&orders) |*locations| {
        var terms = [_]recon.Term{.{
            .hash = object.hash,
            .unpacked_length = 3,
            .range = .{ .start = 0, .end = 1 },
        }};
        var plan = recon.Plan{ .terms = &terms, .locations = locations };
        try plan.validate();
        var reader = Reader.init(object.bytes);
        reader.writer = .{ .vtable = &.{ .drain = Reader.drain }, .buffer = &.{} };
        defer reader.output.deinit();
        const count = try consume(allocator, std.testing.io, &plan, .{
            .context = &reader,
            .open_fn = Reader.open,
            .close_fn = Reader.close,
        }, &reader.writer, .{});
        try std.testing.expectEqual(@as(u64, 3), count);
        try std.testing.expectEqualStrings("abc", reader.output.written());
        try std.testing.expectEqual(@as(usize, 1), reader.opens);
    }
}

test "concurrent fallback rejects an overflow-only term after a whole-object term" {
    const allocator = std.testing.allocator;
    const hash = hashing.data("object");
    var terms = [_]recon.Term{
        .{ .hash = hash, .unpacked_length = 1, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = hash, .unpacked_length = 1, .range = .{ .start = 1, .end = 2 } },
    };
    var locations = [_]recon.Location{
        .{
            .hash = hash,
            .range = .{ .start = 0, .end = 1 },
            .url = "memory://whole",
            .byte_range = null,
        },
        .{
            .hash = hash,
            .range = .{ .start = 1, .end = 2 },
            .url = "memory://overflowing",
            .byte_range = .{ .start = 0, .end = std.math.maxInt(u64) },
        },
    };
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    var test_fetch = TestFetch{ .bytes = "" };
    defer test_fetch.output.deinit(allocator);
    try std.testing.expectError(error.InvalidRange, consume(allocator, std.testing.io, &plan, .{
        .context = &test_fetch,
        .open_fn = TestFetch.open,
        .close_fn = TestFetch.close,
    }, &test_fetch.writer, .{}));
    try std.testing.expectEqual(@as(usize, 0), test_fetch.opened.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 0), test_fetch.output.items.len);
}

test "download failures cancel outstanding reads before freeing tasks" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta", .hash = hashing.data("beta") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{
        .{ .hash = object.hash, .unpacked_length = 5, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 4, .range = .{ .start = 1, .end = 2 } },
        .{ .hash = object.hash, .unpacked_length = 5, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 4, .range = .{ .start = 1, .end = 2 } },
    };
    const locations = [_]recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://object",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};

    for ([_]TestFetch.Failure{ .fetch, .decode, .sink }) |failure| {
        var plan = recon.Plan{ .terms = &terms, .locations = &locations };
        var test_fetch = TestFetch{ .bytes = object.bytes, .failure = failure };
        defer test_fetch.output.deinit(allocator);
        const expected = switch (failure) {
            .fetch => error.InjectedFailure,
            .decode => error.UnsupportedVersion,
            .sink => error.WriteFailed,
            .none => unreachable,
        };
        var budget: budgets.Budget = .{ .staged = 1 };
        const result = consume(allocator, std.testing.io, &plan, .{
            .context = &test_fetch,
            .open_fn = TestFetch.open,
            .close_fn = TestFetch.close,
            .read_error_fn = TestFetch.readError,
        }, &test_fetch.writer, .{
            .window = 4,
            .budget = &budget,
            .max_term_size = object.bytes.len,
        });
        try std.testing.expectEqual(1, budget.staged);
        if (result) |_| {
            return error.TestUnexpectedResult;
        } else |err| {
            if (err != expected) return err;
        }
        try std.testing.expectEqual(@as(usize, 0), test_fetch.active.load(.acquire));
    }
}

test "whole-file identity rejects corruption without changing the consume API" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta!", .hash = hashing.data("beta!") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{.{
        .hash = object.hash,
        .unpacked_length = 10,
        .range = .{ .start = 0, .end = 2 },
    }};
    const locations = [_]recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://verified",
        .byte_range = .{ .start = 0, .end = @intCast(object.body_length - 1) },
    }};
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    plan.file_hash = try hashing.file(allocator, object.nodes);
    var test_fetch = TestFetch{ .bytes = object.bytes };
    defer test_fetch.output.deinit(allocator);
    const count = try consume(allocator, std.testing.io, &plan, .{
        .context = &test_fetch,
        .open_fn = TestFetch.open,
        .close_fn = TestFetch.close,
        .read_error_fn = TestFetch.readError,
    }, &test_fetch.writer, .{
        .window = 2,
        .max_term_size = object.body_length,
    });
    try std.testing.expectEqual(@as(u64, 10), count);
    try std.testing.expectEqualStrings("alphabeta!", test_fetch.output.items);

    @memcpy(object.bytes[21..26], "gamma");
    test_fetch.output.clearRetainingCapacity();
    try std.testing.expectError(error.HashMismatch, consume(allocator, std.testing.io, &plan, .{
        .context = &test_fetch,
        .open_fn = TestFetch.open,
        .close_fn = TestFetch.close,
        .read_error_fn = TestFetch.readError,
    }, &test_fetch.writer, .{
        .window = 2,
        .max_term_size = object.body_length,
    }));
}

test "concurrent fallbacks keep the caller chunk strategy for whole-file verification" {
    const allocator = std.testing.allocator;
    const data = "alphabeta!";
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta!", .hash = hashing.data("beta!") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{.{
        .hash = object.hash,
        .unpacked_length = 10,
        .range = .{ .start = 0, .end = 2 },
    }};
    var fixed = try chunker.Fixed.init(5);
    const fixed_chunks = try chunker.chunkWith(allocator, data, fixed.strategy());
    defer allocator.free(fixed_chunks);
    try std.testing.expectEqual(@as(usize, 2), fixed_chunks.len);
    const nodes = try allocator.alloc(hashing.Node, fixed_chunks.len);
    defer allocator.free(nodes);
    for (fixed_chunks, nodes) |chunk, *node| node.* = .{
        .hash = chunk.hash,
        .size = chunk.data.len,
    };
    const expected = try hashing.file(allocator, nodes);

    const cases = [_]struct {
        name: []const u8,
        location: recon.Location,
        opts: ConsumeOptions,
    }{
        .{
            .name = "complete object fallback",
            .location = .{
                .hash = object.hash,
                .range = .{ .start = 0, .end = 2 },
                .url = "memory://strategy",
                .byte_range = null,
            },
            .opts = .{ .window = 2 },
        },
        .{
            .name = "oversized term fallback",
            .location = .{
                .hash = object.hash,
                .range = .{ .start = 0, .end = 2 },
                .url = "memory://strategy",
                .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
            },
            .opts = .{ .window = 2, .max_term_size = 1 },
        },
    };
    for (cases) |case| {
        var plan = recon.Plan{ .terms = &terms, .locations = &[_]recon.Location{case.location} };
        plan.file_hash = expected;
        var test_fetch = TestFetch{ .bytes = object.bytes };
        defer test_fetch.output.deinit(allocator);
        var opts = case.opts;
        opts.strategy = fixed.strategy();
        _ = try consume(allocator, std.testing.io, &plan, .{
            .context = &test_fetch,
            .open_fn = TestFetch.open,
            .close_fn = TestFetch.close,
            .read_error_fn = TestFetch.readError,
        }, &test_fetch.writer, opts);
        try std.testing.expectEqualStrings(data, test_fetch.output.items);

        test_fetch.output.clearRetainingCapacity();
        var plain = case.opts;
        var wrong = try chunker.Fixed.init(4);
        plain.strategy = wrong.strategy();
        try std.testing.expectError(error.HashMismatch, consume(
            allocator,
            std.testing.io,
            &plan,
            .{
                .context = &test_fetch,
                .open_fn = TestFetch.open,
                .close_fn = TestFetch.close,
                .read_error_fn = TestFetch.readError,
            },
            &test_fetch.writer,
            plain,
        ));
    }
}

test "concurrent prefetch verifies with the caller chunk strategy" {
    const allocator = std.testing.allocator;
    const data = "alphabeta!";
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta!", .hash = hashing.data("beta!") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{.{
        .hash = object.hash,
        .unpacked_length = 10,
        .range = .{ .start = 0, .end = 2 },
    }};
    const locations = [_]recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://strategy",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var fixed = try chunker.Fixed.init(5);
    const fixed_chunks = try chunker.chunkWith(allocator, data, fixed.strategy());
    defer allocator.free(fixed_chunks);
    const nodes = try allocator.alloc(hashing.Node, fixed_chunks.len);
    defer allocator.free(nodes);
    for (fixed_chunks, nodes) |chunk, *node| node.* = .{
        .hash = chunk.hash,
        .size = chunk.data.len,
    };
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    plan.file_hash = try hashing.file(allocator, nodes);
    var test_fetch = TestFetch{ .bytes = object.bytes };
    defer test_fetch.output.deinit(allocator);
    const count = try consume(allocator, std.testing.io, &plan, .{
        .context = &test_fetch,
        .open_fn = TestFetch.open,
        .close_fn = TestFetch.close,
        .read_error_fn = TestFetch.readError,
    }, &test_fetch.writer, .{
        .window = 2,
        .max_term_size = object.bytes.len,
        .strategy = fixed.strategy(),
    });
    try std.testing.expectEqual(@as(u64, 10), count);
    try std.testing.expectEqualStrings(data, test_fetch.output.items);
}

/// Serves only the packed range the ranking should pick
const RangeFetch = struct {
    allocator: std.mem.Allocator = std.testing.allocator,
    bytes: []const u8,
    start: u64,
    end: u64,
    opens: std.atomic.Value(usize) = .init(0),

    fn open(raw: *anyopaque, request: stream.Request) !*std.Io.Reader {
        const self: *RangeFetch = @ptrCast(@alignCast(raw));
        _ = self.opens.fetchAdd(1, .monotonic);
        try std.testing.expectEqualStrings("memory://better", request.url);
        const range = request.byte_range orelse return error.TestMissingRequest;
        try std.testing.expectEqual(self.start, range.start);
        try std.testing.expectEqual(self.end, range.end);
        const reader = try self.allocator.create(std.Io.Reader);
        reader.* = .fixed(
            self.bytes[@intCast(range.start)..][0..@intCast(range.end - range.start + 1)],
        );
        return reader;
    }

    fn close(raw: *anyopaque, reader: *std.Io.Reader) void {
        const self: *RangeFetch = @ptrCast(@alignCast(raw));
        self.allocator.destroy(reader);
    }
};

test "concurrent prefetch decodes through the better location listed last" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "a", .hash = hashing.data("a") },
        .{ .data = "b", .hash = hashing.data("b") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const count = 64;
    const terms = try allocator.alloc(recon.Term, count);
    defer allocator.free(terms);
    for (terms) |*term| term.* = .{
        .hash = object.hash,
        .unpacked_length = 1,
        .range = .{ .start = 1, .end = 2 },
    };
    const locations = try allocator.alloc(recon.Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://decoy",
        .byte_range = .{ .start = 0, .end = @intCast(object.body_length - 1) },
    };
    const packed_start: u64 = 8 + chunks[0].data.len;
    const packed_end = packed_start + 8 + chunks[1].data.len - 1;
    locations[count - 1] = .{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 2 },
        .url = "memory://better",
        .byte_range = .{ .start = packed_start, .end = packed_end },
    };
    var plan = recon.Plan{ .terms = terms, .locations = locations };
    var context = RangeFetch{
        .bytes = object.bytes,
        .start = packed_start,
        .end = packed_end,
    };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const written = try consume(allocator, std.testing.io, &plan, .{
        .context = &context,
        .open_fn = RangeFetch.open,
        .close_fn = RangeFetch.close,
    }, &output.writer, .{ .window = 1 });
    try std.testing.expectEqual(@as(u64, count), written);
    try std.testing.expectEqual(@as(usize, count), context.opens.load(.monotonic));
    try std.testing.expectEqual(count, output.written().len);
    for (output.written()) |byte| try std.testing.expectEqual(@as(u8, 'b'), byte);
}

test "concurrent prefetch decodes cycled ranges through their own location" {
    const allocator = std.testing.allocator;
    const cycle = 16;
    const pattern = "abcdefghijklmnop";
    var chunks: [cycle]xorb.Chunk = undefined;
    for (&chunks, 0..) |*chunk, index| {
        const byte = pattern[index..][0..1];
        chunk.* = .{ .data = byte, .hash = hashing.data(byte) };
    }
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const count = 256;
    const terms = try allocator.alloc(recon.Term, count);
    defer allocator.free(terms);
    for (terms, 0..) |*term, index| {
        const start: u32 = @intCast(index % cycle);
        term.* = .{
            .hash = object.hash,
            .unpacked_length = 1,
            .range = .{ .start = start, .end = start + 1 },
        };
    }
    const locations = try allocator.alloc(recon.Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = object.hash,
        .range = .{ .start = 0, .end = cycle },
        .url = "memory://broad",
        .byte_range = .{ .start = 0, .end = @intCast(object.body_length - 1) },
    };
    for (0..cycle) |index| {
        const start: u64 = index * 9;
        locations[count - cycle + index] = .{
            .hash = object.hash,
            .range = .{ .start = @intCast(index), .end = @intCast(index + 1) },
            .url = "memory://tight",
            .byte_range = .{ .start = start, .end = start + 8 },
        };
    }
    var plan = recon.Plan{ .terms = terms, .locations = locations };

    const CycledFetch = struct {
        bytes: []const u8,
        allocator: std.mem.Allocator = std.testing.allocator,
        opens: std.atomic.Value(usize) = .init(0),

        fn open(raw: *anyopaque, request: stream.Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("memory://tight", request.url);
            const range = request.byte_range orelse return error.TestMissingRequest;
            if (range.end - range.start != 8) return error.TestMissingRequest;
            if ((range.start % 9) != 0) return error.TestMissingRequest;
            if (range.start / 9 >= cycle) return error.TestMissingRequest;
            _ = self.opens.fetchAdd(1, .monotonic);
            const reader = try self.allocator.create(std.Io.Reader);
            reader.* = .fixed(
                self.bytes[@intCast(range.start)..][0..@intCast(range.end - range.start + 1)],
            );
            return reader;
        }
        fn close(raw: *anyopaque, reader: *std.Io.Reader) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.allocator.destroy(reader);
        }
    };
    var context = CycledFetch{ .bytes = object.bytes };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const written = try consume(allocator, std.testing.io, &plan, .{
        .context = &context,
        .open_fn = CycledFetch.open,
        .close_fn = CycledFetch.close,
    }, &output.writer, .{ .window = 4 });
    try std.testing.expectEqual(@as(u64, count), written);
    try std.testing.expectEqual(@as(usize, count), context.opens.load(.monotonic));
    try std.testing.expectEqual(count, output.written().len);
    for (output.written(), 0..) |byte, index|
        try std.testing.expectEqual(@as(u8, pattern[index % cycle]), byte);
}

/// Serves each term URL separately and can fail one term's fetch
const GateFetch = struct {
    bytes: []const u8,
    budget: ?*budgets.Budget = null,
    peak: usize = 0,
    fail_index: ?usize = null,
    gate: bool = false,
    opens: std.atomic.Value(usize) = .init(0),
    failed: std.atomic.Value(bool) = .init(false),
    output: std.ArrayList(u8) = .empty,
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },

    const State = struct {
        reader: std.Io.Reader,
    };

    fn termIndex(url: []const u8) !usize {
        const prefix = "memory://term/";
        if (!std.mem.startsWith(u8, url, prefix)) return error.TestUnexpectedRequest;
        return std.fmt.parseInt(usize, url[prefix.len..], 10);
    }

    fn open(raw: *anyopaque, request: stream.Request) !*std.Io.Reader {
        const self: *GateFetch = @ptrCast(@alignCast(raw));
        _ = self.opens.fetchAdd(1, .monotonic);
        const index = try termIndex(request.url);
        if (self.fail_index) |fail| {
            if (index == fail) {
                self.failed.store(true, .release);
                return error.InjectedFailure;
            }
            if (self.gate and index == 0) {
                for (0..1000) |_| {
                    if (self.failed.load(.acquire)) break;
                    std.Io.sleep(
                        std.testing.io,
                        std.Io.Duration.fromMilliseconds(1),
                        .awake,
                    ) catch {};
                }
            }
        }
        const range = request.byte_range orelse return error.TestUnexpectedRequest;
        const state = try std.testing.allocator.create(State);
        state.* = .{
            .reader = .fixed(
                self.bytes[@intCast(range.start)..][0..@intCast(range.end - range.start + 1)],
            ),
        };
        return &state.reader;
    }

    fn close(_: *anyopaque, reader: *std.Io.Reader) void {
        const state: *State = @fieldParentPtr("reader", reader);
        std.testing.allocator.destroy(state);
    }

    fn drain(
        writer: *std.Io.Writer,
        data: []const []const u8,
        splat: usize,
    ) std.Io.Writer.Error!usize {
        const self: *GateFetch = @fieldParentPtr("writer", writer);
        if (self.budget) |b| self.peak = @max(self.peak, b.staged);
        for (data[0 .. data.len - 1]) |part| self.output.appendSlice(
            std.testing.allocator,
            part,
        ) catch
            return error.WriteFailed;
        for (0..splat) |_| self.output.appendSlice(std.testing.allocator, data[data.len - 1]) catch
            return error.WriteFailed;
        return std.Io.Writer.countSplat(data, splat);
    }
};

/// Static URLs so a per-term fetch can be identified without allocation
const term_urls = [_][]const u8{
    "memory://term/0", "memory://term/1", "memory://term/2", "memory://term/3",
    "memory://term/4", "memory://term/5", "memory://term/6", "memory://term/7",
};

fn termLocation(hash: hashing.Hash, index: usize) recon.Location {
    const start: u32 = @intCast(index);
    const record_start: u64 = index * 9;
    return .{
        .hash = hash,
        .range = .{ .start = start, .end = start + 1 },
        .url = term_urls[index],
        .byte_range = .{ .start = record_start, .end = record_start + 8 },
    };
}

test "range reads never prefetch terms beyond the requested output" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "A", .hash = hashing.data("A") },
        .{ .data = "B", .hash = hashing.data("B") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{
        .{ .hash = object.hash, .unpacked_length = 1, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 1, .range = .{ .start = 1, .end = 2 } },
    };
    const locations = [_]recon.Location{
        termLocation(object.hash, 0),
        termLocation(object.hash, 1),
    };
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    plan.output_length = 1;
    var source = GateFetch{ .bytes = object.bytes, .fail_index = 1 };
    defer source.output.deinit(allocator);
    const count = try consume(allocator, std.testing.io, &plan, .{
        .context = &source,
        .open_fn = GateFetch.open,
        .close_fn = GateFetch.close,
    }, &source.writer, .{
        .window = 2,
        .max_term_size = object.bytes.len,
    });
    try std.testing.expectEqual(@as(u64, 1), count);
    try std.testing.expectEqualStrings("A", source.output.items);
    try std.testing.expectEqual(@as(usize, 1), source.opens.load(.monotonic));
}

test "ordered prefetch accounts for skipped bytes and unequal ranges" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "A", .hash = hashing.data("A") },
        .{ .data = "B", .hash = hashing.data("B") },
        .{ .data = "C", .hash = hashing.data("C") },
        .{ .data = "D", .hash = hashing.data("D") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var locations: [4]recon.Location = undefined;
    var terms: [4]recon.Term = undefined;
    for (&terms, &locations, 0..) |*term, *loc, i| {
        loc.* = termLocation(object.hash, i);
        term.* = .{ .hash = object.hash, .range = loc.range, .unpacked_length = 1 };
    }
    const cases = [_]struct { offset: u64, length: u64, expected: []const u8 }{
        .{ .offset = 1, .length = 1, .expected = "B" },
        .{ .offset = 1, .length = 2, .expected = "BC" },
        .{ .offset = 2, .length = 2, .expected = "CD" },
    };
    for (cases) |case| {
        var plan = recon.Plan{ .terms = &terms, .locations = &locations };
        plan.offset_into_first_range = case.offset;
        plan.output_length = case.length;
        var source = GateFetch{ .bytes = object.bytes };
        defer source.output.deinit(allocator);
        const count = try consume(allocator, std.testing.io, &plan, .{
            .context = &source,
            .open_fn = GateFetch.open,
            .close_fn = GateFetch.close,
        }, &source.writer, .{
            .window = 2,
            .max_term_size = object.bytes.len,
        });
        try std.testing.expectEqual(case.length, count);
        try std.testing.expectEqualStrings(case.expected, source.output.items);
        try std.testing.expectEqual(
            @as(usize, @intCast(case.offset + case.length)),
            source.opens.load(.monotonic),
        );
    }
    // Merge the first two frames into a single, larger range.
    terms[1].range.start = 0;
    terms[1].unpacked_length = 2;
    locations[1].range.start = 0;
    locations[1].byte_range.?.start = 0;
    const plan: recon.Plan = .{ .terms = terms[1..], .locations = locations[1..] };
    // A sibling has one byte reserved. Exactly two ranges fit (18 + 9).
    for ([_]usize{ 28, 64 }, [_]usize{ 64, 27 }) |shared, per_file| {
        var budget: budgets.Budget = .{ .staging_bytes = shared, .staged = 1 };
        var src: GateFetch = .{ .bytes = object.bytes, .budget = &budget };
        defer src.output.deinit(allocator);
        const op: stream.Opener = .{ .context = &src, .open_fn = GateFetch.open, .close_fn = GateFetch.close };
        _ = try consumeFile(allocator, std.testing.io, &plan, op, &src.writer, .{ .window = 16, .budget = &budget, .prefetch_bytes = per_file });
        try std.testing.expectEqualStrings("ABCD", src.output.items);
        try std.testing.expectEqual(28, src.peak);
        try std.testing.expectEqual(1, budget.staged);
        try std.testing.expectEqual(3, src.opens.load(.monotonic));
    }
}

test "prefetch reports a fetch error only when its term reaches file order" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "A", .hash = hashing.data("A") },
        .{ .data = "B", .hash = hashing.data("B") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{
        .{ .hash = object.hash, .unpacked_length = 1, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 1, .range = .{ .start = 1, .end = 2 } },
    };
    const locations = [_]recon.Location{
        termLocation(object.hash, 0),
        termLocation(object.hash, 1),
    };
    var plan = recon.Plan{ .terms = &terms, .locations = &locations };
    var source = GateFetch{ .bytes = object.bytes, .fail_index = 1, .gate = true };
    defer source.output.deinit(allocator);
    try std.testing.expectError(error.InjectedFailure, consume(allocator, std.testing.io, &plan, .{
        .context = &source,
        .open_fn = GateFetch.open,
        .close_fn = GateFetch.close,
    }, &source.writer, .{
        .window = 2,
        .max_term_size = object.bytes.len,
    }));
    try std.testing.expectEqualStrings("A", source.output.items);
}

test "validated empty ranges write nothing without opening a source" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{.{ .data = "A", .hash = hashing.data("A") }};
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]recon.Term{.{
        .hash = object.hash,
        .unpacked_length = 1,
        .range = .{ .start = 0, .end = 1 },
    }};
    const locations = [_]recon.Location{termLocation(object.hash, 0)};
    const cases = [_]struct { offset: u64, length: u64 }{
        .{ .offset = 1, .length = 0 },
        .{ .offset = 0, .length = 0 },
    };
    for (cases) |case| {
        var plan = recon.Plan{ .terms = &terms, .locations = &locations };
        plan.offset_into_first_range = case.offset;
        plan.output_length = case.length;
        var source = GateFetch{ .bytes = object.bytes };
        defer source.output.deinit(allocator);
        const count = try consume(allocator, std.testing.io, &plan, .{
            .context = &source,
            .open_fn = GateFetch.open,
            .close_fn = GateFetch.close,
        }, &source.writer, .{
            .window = 2,
            .max_term_size = object.bytes.len,
        });
        try std.testing.expectEqual(@as(u64, 0), count);
        try std.testing.expectEqual(@as(usize, 0), source.opens.load(.monotonic));
        try std.testing.expectEqualStrings("", source.output.items);
    }
}

test "whole empty files still verify their file hash" {
    const allocator = std.testing.allocator;
    var plan = recon.Plan{ .terms = &.{}, .locations = &.{} };
    plan.file_hash = hashing.zero;
    var source = GateFetch{ .bytes = "" };
    defer source.output.deinit(allocator);
    const opts = recon.Opener{
        .context = &source,
        .open_fn = GateFetch.open,
        .close_fn = GateFetch.close,
    };
    try std.testing.expectEqual(@as(
        u64,
        0,
    ), try consume(allocator, std.testing.io, &plan, opts, &source.writer, .{
        .window = 2,
        .max_term_size = 1,
    }));
    plan.file_hash = hashing.data("not the empty file");
    try std.testing.expectError(error.HashMismatch, consume(
        allocator,
        std.testing.io,
        &plan,
        opts,
        &source.writer,
        .{
            .window = 2,
            .max_term_size = 1,
        },
    ));
    try std.testing.expectEqual(@as(usize, 0), source.opens.load(.monotonic));
    try std.testing.expectEqualStrings("", source.output.items);
}

test "upload slots survive allocation failure and release staging at finish" {
    const Receiver = struct {
        count: usize = 0,

        fn put(raw: *anyopaque, item: storage.Object) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!std.mem.eql(u8, item.data, "xorb")) return error.BadPayload;
            self.count += 1;
        }
    };
    var receiver = Receiver{};
    var tracked = std.testing.FailingAllocator.init(std.testing.allocator, .{});
    var uploader = try UploadStore.init(tracked.allocator(), std.testing.io, .{
        .context = &receiver,
        .put_fn = Receiver.put,
    }, .{ .max_requests = 1 });
    defer uploader.deinit();
    const metadata_bytes = tracked.allocated_bytes;
    const item = storage.Object{ .kind = .xorb, .hash = hashing.zero, .data = "xorb", .raw_size = 4 };
    for (0..2) |_| {
        tracked.fail_index = tracked.alloc_index;
        try std.testing.expectError(error.OutOfMemory, uploader.store().put(item));
        tracked.fail_index = std.math.maxInt(usize);
        try uploader.store().put(item);
        tracked.fail_index = tracked.alloc_index;
        try uploader.store().put(item);
        try uploader.finish();
        try std.testing.expectEqual(metadata_bytes, tracked.allocated_bytes - tracked.freed_bytes);
    }
    try std.testing.expectEqual(@as(usize, 4), receiver.count);
}

test "Xorb packing reuses only completed queue buffers" {
    const a = std.testing.allocator;
    var queue = try UploadStore.init(a, std.testing.io, storage.noStore(), .{ .max_requests = 1 });
    defer queue.deinit();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    var first: [*]u8 = undefined;
    for (0..2) |i| {
        const data = try a.dupe(u8, "payload");
        errdefer a.free(data);
        if (i == 0) first = data.ptr;
        try queue.enqueueXorb(.{ .kind = .xorb, .hash = hashing.zero, .data = data, .raw_size = data.len }, &out);
    }
    try std.testing.expectEqual(first, out.items.ptr);
    try std.testing.expectEqual(0, out.items.len);
    out.appendSliceAssumeCapacity("reused");
    try queue.finish();
    try std.testing.expectEqualStrings("reused", out.items);
}

test "upload byte limit charges encoded bytes and drains before oversized writes" {
    const a = std.testing.allocator;
    var queue = try UploadStore.init(a, std.testing.io, storage.noStore(), .{ .max_requests = 4, .max_bytes = 7 });
    defer queue.deinit();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    for ([_][]const u8{ "1234567", "abcd", "oversize" }) |payload| {
        const bytes = try a.dupe(u8, payload);
        queue.enqueueXorb(.{
            .kind = .xorb,
            .hash = hashing.zero,
            .data = bytes,
            .raw_size = 100,
        }, &out) catch |err| {
            a.free(bytes);
            return err;
        };
        try std.testing.expectEqual(if (payload.len > 7) 0 else payload.len, queue.pending_bytes);
        try std.testing.expect(queue.in_flight <= 1);
        if (payload.len == 4) try std.testing.expectEqual(7, out.capacity);
        out.deinit(a);
        out = .empty;
    }
    try std.testing.expectEqual(0, queue.in_flight);
    try queue.finish();
}

test "ready uploads release owned bytes before the window fills" {
    const a = std.testing.allocator;
    var queue = try UploadStore.init(a, std.testing.io, storage.noStore(), .{ .max_requests = 8 });
    defer queue.deinit();
    for (0..3) |_| {
        const data = try a.dupe(u8, "payload");
        queue.enqueue(.{ .kind = .xorb, .hash = hashing.zero, .data = data, .raw_size = data.len }, a) catch |err| {
            a.free(data);
            return err;
        };
        try queue.select.group.await(std.testing.io);
        try std.testing.expectEqual(@as(usize, 1), queue.in_flight);
    }
    try queue.finish();
}

test "upload errors drain outstanding tasks before finish returns" {
    const allocator = std.testing.allocator;
    const TestStore = struct {
        calls: std.atomic.Value(usize) = .init(0),
        fn put(raw: *anyopaque, object: storage.Object) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.calls.fetchAdd(1, .monotonic) == 0) return error.InjectedFailure;
            _ = object;
        }
    };
    var test_store = TestStore{};
    var uploader = try UploadStore.init(allocator, std.testing.io, .{
        .context = &test_store,
        .put_fn = TestStore.put,
    }, .{ .max_requests = 3 });
    defer uploader.deinit();
    const destination = uploader.store();
    for (0..3) |_| destination.put(.{
        .kind = .xorb,
        .hash = hashing.zero,
        .data = "x",
        .raw_size = 1,
    }) catch |err| {
        try std.testing.expectEqual(error.InjectedFailure, err);
        break;
    };
    try std.testing.expectError(error.InjectedFailure, uploader.finish());
    try std.testing.expectEqual(@as(usize, 0), uploader.in_flight);
}

test "concurrent upload completes every xorb before storing the shard" {
    const allocator = std.testing.allocator;
    const TestStore = struct {
        completed: std.atomic.Value(usize) = .init(0),
        shard_after_complete: bool = false,
        fn put(raw: *anyopaque, object: storage.Object) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (object.kind == .shard) {
                self.shard_after_complete = self.completed.load(.monotonic) == 8;
                return;
            }
            _ = self.completed.fetchAdd(1, .monotonic);
        }
    };
    var test_store = TestStore{};
    var uploader = try UploadStore.init(allocator, std.testing.io, .{
        .context = &test_store,
        .put_fn = TestStore.put,
    }, .{ .max_requests = 3 });
    defer uploader.deinit();
    const destination = uploader.store();
    for (0..8) |_| try destination.put(.{
        .kind = .xorb,
        .hash = hashing.zero,
        .data = "x",
        .raw_size = 1,
    });
    try destination.put(.{ .kind = .shard, .hash = hashing.zero, .data = "s", .raw_size = 1 });
    try std.testing.expect(test_store.shard_after_complete);
}

test "whole-file verification accepts alternative framing and reads its source once" {
    const gpa = std.testing.allocator;
    const data = try gpa.alloc(u8, verify.parallel_threshold);
    defer gpa.free(data);
    var framed: [2]xorb.Serialized = undefined;
    var made: usize = 0;
    defer for (framed[0..made]) |*encoded| encoded.deinit(gpa);
    var ids: [2]hashing.Hash = undefined;
    for (&framed, &ids, 0..) |*encoded, *id, i| {
        @memset(data, @intCast(i + 1));
        var fixed = try chunker.Fixed.init(32 * 1024);
        const wire = try chunker.chunkWith(gpa, data, fixed.strategy());
        defer gpa.free(wire);
        encoded.* = try xorb.serialize(gpa, wire, .none);
        made += 1;
        const canonical = try chunker.chunkWith(gpa, data, null);
        defer gpa.free(canonical);
        var root: hashing.Aggregator = .{};
        for (canonical) |chunk| try root.add(.{ .hash = chunk.hash, .size = chunk.data.len });
        id.* = try root.fileHash();
    }
    const Source = struct {
        first: []const u8,
        second: []const u8,
        reader: std.Io.Reader = .fixed(""),
        opens: usize = 0,
        fn open(raw: *anyopaque, _: stream.Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reader = .fixed(if (self.opens == 0) self.first else self.second);
            self.opens += 1;
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var terms = [_]recon.Term{.{
        .hash = framed[0].hash,
        .unpacked_length = @intCast(data.len),
        .range = .{ .start = 0, .end = @intCast(framed[0].nodes.len) },
    }};
    var locations = [_]recon.Location{.{
        .hash = terms[0].hash,
        .range = terms[0].range,
        .url = "memory",
        .byte_range = .{ .start = 0, .end = framed[0].body_length - 1 },
    }};
    var plan = recon.Plan{ .terms = &terms, .locations = &locations, .file_hash = ids[0] };
    var source = Source{ .first = framed[0].bytes, .second = framed[0].bytes };
    const opener: stream.Opener = .{
        .context = &source,
        .open_fn = Source.open,
        .close_fn = Source.close,
    };
    var sink: std.Io.Writer = .fixed(data);
    try std.testing.expectEqual(data.len, try consumeFile(
        gpa,
        std.testing.io,
        &plan,
        opener,
        &sink,
        .{ .window = 1 },
    ));
    try std.testing.expectEqual(@as(usize, 1), source.opens);
    try std.testing.expect(std.mem.allEqual(u8, sink.buffered(), 1));
    source.opens = 0;
    source.second = framed[1].bytes;
    plan.file_hash = ids[1];
    sink.end = 0;
    try std.testing.expectError(error.HashMismatch, consumeFile(
        gpa,
        std.testing.io,
        &plan,
        opener,
        &sink,
        .{ .window = 1 },
    ));
    try std.testing.expectEqual(@as(usize, 1), source.opens);

    source.opens = 0;
    plan.file_hash = try hashing.file(gpa, framed[0].nodes);
    sink.end = 0;
    try std.testing.expectEqual(data.len, try consumeFile(
        gpa,
        std.testing.io,
        &plan,
        opener,
        &sink,
        .{ .window = 8 },
    ));
    try std.testing.expectEqual(@as(usize, 1), source.opens);
}

test "verified downloads fetch each shared range once and emit every occurrence in order" {
    const a = std.testing.allocator;
    const input = "AAAABBABBB";
    const chunks = [_]xorb.Chunk{
        .{ .data = "A", .hash = hashing.data("A") },
        .{ .data = "B", .hash = hashing.data("B") },
    };
    var object = try xorb.serialize(a, &chunks, .none);
    defer object.deinit(a);
    var terms: [input.len]recon.Term = undefined;
    for (input, &terms) |byte, *term| {
        const i: u32 = if (byte == 'A') 0 else 1;
        term.* = .{ .hash = object.hash, .unpacked_length = 1, .range = .{ .start = i, .end = i + 1 } };
    }
    var locations = [_]recon.Location{ termLocation(object.hash, 0), termLocation(object.hash, 1) };
    const root = try hashing.file(a, &.{.{ .hash = hashing.data(input), .size = input.len }});
    const plan = recon.Plan{ .terms = &terms, .locations = &locations, .file_hash = root };
    var source = GateFetch{ .bytes = object.bytes };
    var result: [input.len]u8 = undefined;
    var sink: std.Io.Writer = .fixed(&result);
    const size = try consumeFile(a, std.testing.io, &plan, .{
        .context = &source,
        .open_fn = GateFetch.open,
        .close_fn = GateFetch.close,
    }, &sink, .{ .window = 2 });
    try std.testing.expectEqual(input.len, size);
    try std.testing.expectEqualStrings(input, sink.buffered());
    try std.testing.expectEqual(@as(usize, 2), source.opens.load(.monotonic));
}

test "contained terms share decoded bytes including noncanonical frame boundaries" {
    const a = std.testing.allocator;
    const input = try a.alloc(u8, verify.parallel_threshold);
    defer a.free(input);
    for (input, 0..) |*b, i| b.* = @truncate(i / (constants.max_chunk_size / 2));
    for ([_]u32{ constants.max_chunk_size, constants.max_chunk_size / 2 }) |frame_size| {
        var fixed = try chunker.Fixed.init(frame_size);
        const chunks = try chunker.chunkWith(a, input, fixed.strategy());
        defer a.free(chunks);
        var encoded = try xorb.serialize(a, chunks, .lz4);
        defer encoded.deinit(a);
        const last: u32 = @intCast(chunks.len);
        const terms = [_]recon.Term{
            .{
                .hash = encoded.hash,
                .range = .{ .start = 0, .end = last },
                .unpacked_length = @intCast(input.len),
            },
            .{
                .hash = encoded.hash,
                .range = .{ .start = 1, .end = last - 1 },
                .unpacked_length = @intCast(input.len - 2 * frame_size),
            },
        };
        var repeated = [_]recon.Term{ terms[0], terms[1], terms[1] };
        var locations = [_]recon.Location{.{
            .hash = encoded.hash,
            .range = terms[0].range,
            .url = "memory://term/0",
            .byte_range = .{ .start = 0, .end = encoded.body_length - 1 },
        }};
        var source = GateFetch{ .bytes = encoded.bytes };
        const opener = stream.Opener{
            .context = &source,
            .open_fn = GateFetch.open,
            .close_fn = GateFetch.close,
        };
        const subset = input[frame_size .. input.len - frame_size];
        const expected = try std.mem.concat(a, u8, &.{ input, subset, subset });
        defer a.free(expected);
        const canonical = try chunker.chunkBuffer(a, expected);
        defer a.free(canonical);
        var root: hashing.Aggregator = .{};
        for (canonical) |chunk| try root.add(.{ .hash = chunk.hash, .size = chunk.data.len });
        const plan = recon.Plan{
            .terms = &repeated,
            .locations = &locations,
            .file_hash = try root.fileHash(),
        };
        var output: std.Io.Writer.Allocating = .init(a);
        defer output.deinit();
        var captured: std.ArrayList(hashing.Node) = .empty;
        defer captured.deinit(a);
        try std.testing.expectEqual(expected.len, try consumeFile(a, std.testing.io, &plan, opener, &output.writer, .{ .chunks = &captured }));
        try std.testing.expectEqualSlices(u8, expected, output.written());
        try std.testing.expectEqual(canonical.len, captured.items.len);
        for (canonical, captured.items) |chunk, node| {
            try std.testing.expectEqual(chunk.hash, node.hash);
            try std.testing.expectEqual(chunk.data.len, node.size);
        }
        try std.testing.expectEqual(@as(usize, 1), source.opens.load(.monotonic));
        var corrupt = plan;
        corrupt.file_hash = hashing.zero;
        var discard: std.Io.Writer.Discarding = .init(&.{});
        try std.testing.expectError(error.HashMismatch, consumeFile(a, std.testing.io, &corrupt, opener, &discard.writer, .{}));
        var failing = std.Io.Writer.failing;
        try std.testing.expectError(error.WriteFailed, consumeFile(a, std.testing.io, &plan, opener, &failing, .{}));
        repeated[1].unpacked_length -= 1;
        output.clearRetainingCapacity();
        try std.testing.expectError(error.SizeMismatch, consumeFile(a, std.testing.io, &plan, opener, &output.writer, .{}));
    }
}

test "queued upload takes the original bytes and frees them on completion or cancellation" {
    const a = std.testing.allocator;
    const Receiver = struct {
        bytes: []const u8,
        seen: bool = false,
        fn put(raw: *anyopaque, item: storage.Object) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(self.bytes.ptr == item.data.ptr);
            self.seen = true;
        }
    };
    for ([_]bool{ true, false }) |finish_queue| {
        var receiver: Receiver = .{ .bytes = try a.dupe(u8, "payload") };
        var queue = try UploadStore.init(a, std.testing.io, .{ .context = &receiver, .put_fn = Receiver.put }, .{ .max_requests = 1 });
        defer queue.deinit();
        try queue.enqueue(.{ .kind = .xorb, .hash = hashing.zero, .data = receiver.bytes, .raw_size = 7 }, a);
        if (finish_queue) {
            try queue.finish();
            try std.testing.expect(receiver.seen);
        }
    }
}

test "streamed and prefetched terms preserve canonical chunks across a frame split" {
    const a = std.testing.allocator;
    const frame_size = 64 * 1024;
    const split = verify.parallel_threshold + frame_size;
    const input = try a.alloc(u8, split + verify.parallel_threshold + 7);
    defer a.free(input);
    for (input, 0..) |*b, i| b.* = @truncate(i / frame_size);
    var fixed = try chunker.Fixed.init(frame_size);
    const wire = try chunker.chunkWith(a, input, fixed.strategy());
    defer a.free(wire);
    var object = try xorb.serialize(a, wire, .none);
    defer object.deinit(a);
    const canonical = try chunker.chunkBuffer(a, input);
    defer a.free(canonical);
    var root: hashing.Aggregator = .{};
    for (canonical) |chunk| try root.add(.{ .hash = chunk.hash, .size = chunk.data.len });
    const cut = split / frame_size;
    var terms = [_]recon.Term{
        .{ .hash = object.hash, .range = .{ .start = 0, .end = cut }, .unpacked_length = split },
        .{ .hash = object.hash, .range = .{ .start = cut, .end = @intCast(wire.len) }, .unpacked_length = @intCast(input.len - split) },
    };
    var locations = [_]recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = @intCast(wire.len) },
        .url = "memory://term/0",
        .byte_range = .{ .start = 0, .end = object.body_length - 1 },
    }};
    var source = GateFetch{ .bytes = object.bytes };
    defer source.output.deinit(a);
    const opener: stream.Opener = .{ .context = &source, .open_fn = GateFetch.open, .close_fn = GateFetch.close };
    const plan: recon.Plan = .{ .terms = &terms, .locations = &locations, .file_hash = try root.fileHash() };
    var nodes: std.ArrayList(hashing.Node) = .empty;
    defer nodes.deinit(a);
    var stored = plan;
    stored.file_hash = try hashing.file(a, object.nodes);
    try std.testing.expectEqual(input.len, try consumeFile(a, std.testing.io, &stored, opener, &source.writer, .{ .chunks = &nodes }));
    try std.testing.expectEqualSlices(hashing.Node, object.nodes, nodes.items);
    try std.testing.expectEqualSlices(u8, input, source.output.items);
    try std.testing.expectEqual(1, source.opens.swap(0, .monotonic));
    nodes.clearRetainingCapacity();
    source.output.clearRetainingCapacity();

    // A streaming sink cannot replay a differently framed source.
    // Ask for the original boundaries explicitly on this pass.
    var original = try chunker.Fixed.init(constants.max_chunk_size);
    try std.testing.expectEqual(input.len, try consumeFile(a, std.testing.io, &plan, opener, &source.writer, .{
        .chunks = &nodes,
        .strategy = original.strategy(),
    }));
    try std.testing.expectEqualSlices(u8, input, source.output.items);
    try std.testing.expectEqual(@as(usize, 1), source.opens.load(.monotonic));
    try std.testing.expectEqual(canonical.len, nodes.items.len);
    for (canonical, nodes.items) |chunk, node| {
        try std.testing.expectEqual(chunk.hash, node.hash);
        try std.testing.expectEqual(chunk.data.len, node.size);
    }
    const dest = try a.alloc(u8, input.len + 2);
    defer a.free(dest);
    var out: std.Io.Writer = .fixed(dest);
    try out.writeByte('>');
    dest[dest.len - 1] = '!';
    const scratch = try a.alloc(u8, 1024 * 1024);
    defer a.free(scratch);
    var limited = std.heap.FixedBufferAllocator.init(scratch);
    var captured: std.ArrayList(hashing.Node) = .empty;
    const n = try consumeFile(limited.threadSafeAllocator(), std.testing.io, &plan, opener, &out, .{
        .window = std.math.maxInt(usize),
        .chunks = &captured,
    });
    try std.testing.expectEqual(3, source.opens.load(.monotonic));
    try std.testing.expectEqual(input.len, n);
    try std.testing.expectEqualSlices(u8, input, out.buffered()[1..]);
    try std.testing.expectEqual('>', dest[0]);
    try std.testing.expectEqual('!', dest[dest.len - 1]);
    try std.testing.expectEqualSlices(hashing.Node, nodes.items, captured.items);

    out.end = 1;
    source.fail_index = 0;
    try std.testing.expectError(error.InjectedFailure, consumeFile(a, std.testing.io, &plan, opener, &out, .{}));
    try std.testing.expectEqualStrings(">", out.buffered());
    source.fail_index = null;
    var failing = std.Io.Writer.failing;
    try std.testing.expectError(error.WriteFailed, consumeFile(a, std.testing.io, &plan, opener, &failing, .{}));
    terms[0].unpacked_length -= 1;
    source.output.clearRetainingCapacity();
    try std.testing.expectError(error.SizeMismatch, consumeFile(a, std.testing.io, &plan, opener, &source.writer, .{}));
}

test "one request shares frame buffers across terms and falls back before opening" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const frame = constants.max_chunk_size;
    const n = verify.parallel_threshold / frame;
    const first = 2 * n + 1;
    const input = try a.alloc(u8, (first + n) * frame + 7);
    defer a.free(input);
    @memset(input, 0x77);
    input[serial_buffer_size + 13] ^= 1;
    input[input.len - 1] ^= 1;
    var fixed = try chunker.Fixed.init(frame);
    const chunks = try chunker.chunkWith(a, input, fixed.strategy());
    defer a.free(chunks);
    var object = try xorb.serialize(a, chunks, .none);
    defer object.deinit(a);
    const frames = try xorb.Frames.init(object.bytes);

    // The seven-byte tail is a complete stored chunk.
    var terms: [3]recon.Term = undefined;
    var locations: [3]recon.Location = undefined;
    var start: u32 = 0;
    for (&terms, &locations, [_]u32{ first, first + n, first + n + 1 }) |*term, *loc, end| {
        const bytes = try frames.range(start, end);
        term.* = .{
            .hash = object.hash,
            .range = .{ .start = start, .end = end },
            .unpacked_length = @intCast(try stream.rangeLength(bytes) - 8 * (end - start)),
        };
        loc.* = .{ .hash = term.hash, .range = term.range, .byte_range = bytes, .url = "memory://term/0" };
        start = end;
    }
    const canonical = try chunker.chunkBuffer(a, input);
    defer a.free(canonical);
    var root: hashing.Aggregator = .{};
    for (canonical) |chunk| try root.add(chunk.node());
    const plan: recon.Plan = .{ .terms = &terms, .locations = &locations, .file_hash = try root.fileHash() };
    var src = GateFetch{ .bytes = object.bytes };
    defer src.output.deinit(a);
    const opener: stream.Opener = .{ .context = &src, .open_fn = GateFetch.open, .close_fn = GateFetch.close };
    // A nonzero offset and a first term larger than the entire transfer workspace.
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "base", .{ .read = true });
    defer file.close(io);
    const size = terms[0].unpacked_length;
    try file.writePositionalAll(io, input, 17);
    const base: Local = .{ .file = file, .offsets = &.{ 17, null, null } };
    const scratch = try a.alloc(u8, serial_buffer_size + (1 << 20));
    defer a.free(scratch);
    var budget: budgets.Budget = .{ .requests = 1, .staging_bytes = serial_buffer_size };
    var opts: ConsumeOptions = .{ .budget = &budget, .window = 1 };
    const Mode = enum { enabled, disabled, busy, inline_cpu, small_allocator, local, local_tail };
    for (std.enums.values(Mode)) |mode| {
        src.output.clearRetainingCapacity();
        src.opens.store(0, .monotonic);
        const capacity = if (mode == .small_allocator) 1 << 20 else scratch.len;
        var arena = std.heap.FixedBufferAllocator.init(scratch[0..capacity]);
        var progress: metrics.Progress = .{};
        opts.progress = &progress;
        // Two large remote terms followed by a local tail must also fit in one slot.
        opts.local = switch (mode) {
            .local => base,
            .local_tail => .{ .file = file, .offsets = &.{ null, null, 17 + input.len - 7 } },
            else => null,
        };
        var nodes: std.ArrayList(hashing.Node) = .empty;
        opts.chunks = &nodes;
        opts.prefetch_bytes = if (mode == .disabled) 0 else serial_buffer_size;
        opts.compute = .{ .io = io, .lanes = if (mode == .inline_cpu) 1 else 4 };
        const before: usize = if (mode == .busy) 1 else 0;
        budget.staged = before;
        try std.testing.expectEqual(input.len, try consumeFile(arena.threadSafeAllocator(), io, &plan, opener, &src.writer, opts));
        try std.testing.expectEqual(before, budget.staged);
        try std.testing.expectEqual(mode == .enabled or opts.local != null, arena.end_index >= serial_buffer_size);
        const reused: u64 = if (mode == .local) size else if (mode == .local_tail) 7 else 0;
        try std.testing.expectEqual(reused, progress.reused);
        try std.testing.expectEqual(terms.len - @intFromBool(opts.local != null), src.opens.load(.monotonic));
        try std.testing.expectEqualSlices(u8, input, src.output.items);
        try std.testing.expectEqual(canonical.len, nodes.items.len);
        for (canonical, nodes.items) |chunk, node| try std.testing.expectEqual(chunk.node(), node);
    }

    // A local run needs no range request, even if its remote location
    // only offers the whole object.
    locations[0].byte_range = null;
    src.opens.store(0, .monotonic);
    // Direct workers may fill disjoint parts of the caller's buffer.
    var dest = std.Io.Writer.fixed(src.output.items);
    @memset(dest.buffer, 0);
    try std.testing.expectEqual(input.len, try consumeFile(a, io, &plan, opener, &dest, .{ .window = 2, .local = base }));
    try std.testing.expectEqualSlices(u8, input, dest.buffered());
    try std.testing.expectEqual(terms.len - 1, src.opens.load(.monotonic));

    // A full-size frame after a short one can straddle two canonical chunks.
    const max = constants.max_chunk_size;
    const sizes = [_]u32{ max - 1, max, 1, max, max };
    var split: [sizes.len + terms.len]recon.Term = @splat(terms[0]);
    @memcpy(split[sizes.len..], &terms);
    var offsets: [split.len]?u64 = @splat(null);
    var pos: u64 = 17;
    for (sizes, 0..) |len, i| {
        split[i].range = .{ .start = @intCast(i), .end = @intCast(i + 1) };
        split[i].unpacked_length = len;
        offsets[i] = pos;
        pos += len;
    }
    split[sizes.len].range.start = 4;
    split[sizes.len].unpacked_length -= 4 * max;
    offsets[sizes.len] = pos;
    var fragmented = plan;
    fragmented.terms = &split;
    src.output.clearRetainingCapacity();
    try std.testing.expectEqual(input.len, try consumeFile(a, io, &fragmented, opener, &src.writer, .{
        .window = 1,
        .local = .{ .file = file, .offsets = &offsets },
    }));
    try std.testing.expectEqualSlices(u8, input, src.output.items);

    try file.setLength(io, size + 16);
    try std.testing.expectError(error.InvalidBase, consumeFile(a, io, &plan, opener, &src.writer, .{ .window = 1, .local = base }));

    src.fail_index = 0;
    try std.testing.expectError(error.InjectedFailure, consumeFile(a, io, &plan, opener, &src.writer, .{ .window = 1, .budget = &budget }));
    try std.testing.expectEqual(0, budget.staged);
}

test "single term file checks concurrency before opening the source" {
    var terms = [_]recon.Term{.{
        .hash = hashing.zero,
        .unpacked_length = verify.parallel_threshold,
        .range = .{ .start = 0, .end = 1 },
    }};
    const plan: recon.Plan = .{ .terms = &terms, .locations = &.{}, .file_hash = hashing.zero };
    var sink = std.Io.Writer.fixed(&.{});
    try std.testing.expectError(error.InvalidConcurrency, consumeFile(
        std.testing.allocator,
        std.testing.io,
        &plan,
        undefined,
        &sink,
        .{ .window = 0 },
    ));
}

test "interleaved file terms read a common signed range once and verify the result" {
    const a = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "a", .hash = hashing.data("a") },
        .{ .data = "b", .hash = hashing.data("b") },
    };
    var obj = try xorb.serialize(a, &chunks, .none);
    defer obj.deinit(a);
    var terms: [5]recon.Term = undefined;
    for (&terms, [_]u32{ 1, 0, 1, 1, 0 }) |*term, i|
        term.* = .{ .hash = obj.hash, .range = .{ .start = i, .end = i + 1 }, .unpacked_length = 1 };
    var locs = [_]recon.Location{.{
        .hash = obj.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://better",
        .byte_range = .{ .start = 0, .end = 17 },
    }};
    const node: hashing.Node = .{ .hash = hashing.data("babba"), .size = 5 };
    var plan: recon.Plan = .{ .locations = &locs, .terms = &terms, .file_hash = try hashing.file(a, &.{node}) };
    var src: RangeFetch = .{ .bytes = obj.bytes, .start = 0, .end = 17 };
    const op: stream.Opener = .{ .context = &src, .open_fn = RangeFetch.open, .close_fn = RangeFetch.close };
    var bytes: [5]u8 = undefined;
    var out: std.Io.Writer = .fixed(&bytes);
    var list: std.ArrayList(hashing.Node) = .empty;
    defer list.deinit(a);
    try std.testing.expectEqual(5, try consumeFile(a, std.testing.io, &plan, op, &out, .{ .chunks = &list }));
    try std.testing.expectEqualStrings("babba", &bytes);
    try std.testing.expectEqual(1, src.opens.load(.monotonic));
    try std.testing.expectEqualSlices(hashing.Node, &.{node}, list.items);
    plan.file_hash = hashing.zero;
    out.end = 0;
    try std.testing.expectError(error.HashMismatch, consumeFile(a, std.testing.io, &plan, op, &out, .{}));
    obj.bytes[1] = 255;
    out.end = 0;
    try std.testing.expectError(error.InvalidXorb, consumeFile(a, std.testing.io, &plan, op, &out, .{}));
}

test "contained signed grants only reuse a fully requested outer range" {
    var terms: [6]recon.Term = undefined;
    var locs: [6]recon.Location = undefined;
    const hash = hashing.data("one object");
    for (&terms, &locs, 0..) |*term, *loc, i| {
        const end: u32 = @intCast(i + 1);
        term.* = .{ .hash = hash, .range = .{ .start = 0, .end = end }, .unpacked_length = end };
        loc.* = .{
            .hash = hash,
            .range = term.range,
            .url = "small",
            .byte_range = .{ .start = 0, .end = end * 10 - 1 },
        };
    }
    locs[5].url = "large";
    var reuse: Reuse = .{};
    defer reuse.deinit(std.testing.allocator);
    for (&locs) |*loc| reuse.note(loc);
    try reuse.prepare(std.testing.allocator, 60);
    try std.testing.expectEqual(1, reuse.ranges.len);
    try std.testing.expectEqualStrings("large", reuse.find(&locs[0]).?.location.url);
    var outside = locs[0];
    outside.byte_range.?.end = 70;
    try std.testing.expect(reuse.find(&outside) == null);
    var other = locs[0];
    other.hash = hashing.zero;
    try std.testing.expect(reuse.find(&other) == null);
    var narrow: Reuse = .{};
    defer narrow.deinit(std.testing.allocator);
    for (locs[0..5]) |*loc| narrow.note(loc);
    try narrow.prepare(std.testing.allocator, 60);
    try std.testing.expect(narrow.find(&locs[5]) == null);
}

test "a failing signed grant joins the other selected reads" {
    const State = struct {
        calls: std.atomic.Value(usize) = .init(0),

        fn open(raw: *anyopaque, _: stream.Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.calls.fetchAdd(1, .monotonic);
            return error.GrantFailed;
        }

        fn close(_: *anyopaque, _: *std.Io.Reader) void {
            unreachable;
        }
    };
    var state: State = .{};
    var terms: [6]recon.Term = undefined;
    var locs: [6]recon.Location = undefined;
    for (&terms, &locs, 0..) |*term, *loc, i| {
        const hash = hashing.data(if (i < 3) "first" else "second");
        const end: u32 = @intCast(i % 3 + 1);
        term.* = .{ .hash = hash, .range = .{ .start = 0, .end = end }, .unpacked_length = end };
        loc.* = .{
            .hash = hash,
            .range = term.range,
            .url = "memory://grant",
            .byte_range = .{ .start = 0, .end = end * 10 - 1 },
        };
    }
    const plan: recon.Plan = .{ .terms = &terms, .locations = &locs, .file_hash = hashing.zero };
    var out: std.Io.Writer = .fixed(&.{});
    try std.testing.expectError(error.GrantFailed, consumeFile(
        std.testing.allocator,
        std.testing.io,
        &plan,
        .{ .context = &state, .open_fn = State.open, .close_fn = State.close },
        &out,
        .{ .window = 2 },
    ));
    try std.testing.expectEqual(2, state.calls.load(.monotonic));
}

test "late non-adjacent ranges survive a long unique prefix, duplicate grants and a tight budget" {
    const a = std.testing.allocator;
    const prefix = 96;
    const n = prefix + 2048;
    var terms: [n]recon.Term = undefined;
    var locations: [n]recon.Location = undefined;
    var input: [n]u8 = undefined;
    var chunks: [prefix + 2]xorb.Chunk = undefined;
    for (0..n) |i| {
        const index = if (i < prefix) i else prefix + i % 2;
        input[i] = @intCast(index);
        if (i < chunks.len) {
            const bytes = input[i..][0..1];
            chunks[i] = .{ .data = bytes, .hash = hashing.data(bytes) };
        }
    }
    var obj = try xorb.serialize(a, &chunks, .none);
    defer obj.deinit(a);
    for (&terms, &locations, input) |*term, *loc, index| {
        term.* = .{ .hash = obj.hash, .range = .{ .start = index, .end = index + 1 }, .unpacked_length = 1 };
        const start = @as(u64, index) * 9;
        loc.* = .{ .hash = obj.hash, .range = term.range, .url = "memory://term/0", .byte_range = .{ .start = start, .end = start + 8 } };
    }
    const root = try hashing.file(a, &.{.{ .hash = hashing.data(&input), .size = n }});
    var plan = recon.Plan{ .terms = &terms, .locations = &locations, .file_hash = root };
    var source = GateFetch{ .bytes = obj.bytes };
    const op = stream.Opener{ .context = &source, .open_fn = GateFetch.open, .close_fn = GateFetch.close };
    var out: [n]u8 = undefined;
    for ([_]usize{ 1, 2, 8 }) |window| {
        source.opens.store(0, .monotonic);
        var sink: std.Io.Writer = .fixed(&out);
        try std.testing.expectEqual(n, try consumeFile(a, std.testing.io, &plan, op, &sink, .{ .window = window, .max_term_size = 18 }));
        try std.testing.expectEqualSlices(u8, &input, sink.buffered());
        try std.testing.expectEqual(chunks.len, source.opens.load(.monotonic));
    }
    plan.terms = terms[prefix..][0..12];
    plan.file_hash = null;
    plan.offset_into_first_range = 1;
    plan.output_length = 8;
    for ([_]usize{ 9, 18 }, [_]usize{ 5, 2 }) |limit, opens| {
        source.opens.store(0, .monotonic);
        var sink: std.Io.Writer = .fixed(&out);
        try std.testing.expectEqual(8, try consumeFile(a, std.testing.io, &plan, op, &sink, .{ .window = 1, .max_term_size = limit }));
        try std.testing.expectEqualSlices(u8, input[prefix + 1 ..][0..8], sink.buffered());
        try std.testing.expectEqual(opens, source.opens.load(.monotonic));
    }
}

test "shared compressed ranges keep only frames used by multiple remote terms" {
    const a = std.testing.allocator;
    const bytes = &@as([4096]u8, @splat(1));
    const chunks: [4]xorb.Chunk = @splat(.{ .data = bytes, .hash = hashing.data(bytes) });
    var obj = try xorb.serialize(a, &chunks, .lz4);
    defer obj.deinit(a);
    const loc = recon.Location{
        .hash = obj.hash,
        .range = .{ .start = 2, .end = 6 },
        .url = term_urls[0],
        .byte_range = .{ .start = 0, .end = obj.body_length - 1 },
    };
    const terms = [_]recon.Term{
        .{ .hash = obj.hash, .range = .{ .start = 2, .end = 4 }, .unpacked_length = 2 * bytes.len },
        .{ .hash = obj.hash, .range = loc.range, .unpacked_length = 4 * bytes.len },
        .{ .hash = hashing.zero, .range = loc.range, .unpacked_length = 4 * bytes.len },
        .{ .hash = obj.hash, .range = .{ .start = 3, .end = 6 }, .unpacked_length = 3 * bytes.len },
    };
    var reuse = Reuse{ .terms = &terms, .offsets = &.{ null, 0, null, null } };
    defer reuse.deinit(a);
    reuse.note(&loc);
    reuse.note(&loc);
    try reuse.prepare(a, obj.body_length + bytes.len);
    const r = reuse.find(&loc).?;
    @memcpy(r.data, obj.bytes[0..r.data.len]);
    r.offsets = try a.alloc(u32, chunks.len + 1);
    try xorb.indexFrames(r.data, r.offsets);

    // Just one frame fits. The first frame must leave room for the overlap.
    for ([_]usize{ 0, 1, 1, 2, 3 }) |k| {
        const frame = try r.frame(a, k, &reuse);
        try std.testing.expectEqualSlices(u8, bytes, frame);
        try std.testing.expectEqual(k != 1, frame.ptr == reuse.scratch.ptr);
    }
    try std.testing.expectEqual(0, reuse.budget);
    try std.testing.expect(reuse.scratch.len < 2 * bytes.len);
}

test "shared compressed ranges clip partial replies, check custom chunks and reuse decoded frames" {
    const a = std.testing.allocator;
    const left = &@as([2048]u8, @splat(1));
    const right = &@as([2560]u8, @splat(2));
    const pair = left ++ right;
    const data = pair ++ pair ++ pair ++ pair;
    const chunks = [_]xorb.Chunk{
        .{ .data = left, .hash = hashing.data(left) },
        .{ .data = right, .hash = hashing.data(right) },
    };
    var fixed = try chunker.Fixed.init(997);
    const canonical = try chunker.chunkWith(a, data, fixed.strategy());
    defer a.free(canonical);
    var root: hashing.Aggregator = .{};
    for (canonical) |c| try root.add(.{ .hash = c.hash, .size = c.data.len });
    const id = try root.fileHash();
    for ([_]xorb.Compression{ .none, .lz4, .bg4_lz4 }) |mode| {
        var obj = try xorb.serialize(a, &chunks, mode);
        defer obj.deinit(a);
        const frames = try xorb.Frames.init(obj.bytes);
        var terms: [8]recon.Term = undefined;
        var locs: [2]recon.Location = undefined;
        for (&terms, 0..) |*term, i| {
            const k: u32 = @intCast(i % 2);
            term.* = .{ .hash = obj.hash, .range = .{ .start = k, .end = k + 1 }, .unpacked_length = @intCast(chunks[k].data.len) };
            locs[k] = .{ .hash = obj.hash, .range = term.range, .url = term_urls[k], .byte_range = try frames.range(k, k + 1) };
        }
        var plan = recon.Plan{ .terms = &terms, .locations = &locs, .file_hash = id };
        var source = GateFetch{ .bytes = obj.bytes };
        const op = stream.Opener{ .context = &source, .open_fn = GateFetch.open, .close_fn = GateFetch.close };
        var result: [data.len]u8 = undefined;
        var sink: std.Io.Writer = .fixed(&result);
        var nodes: std.ArrayList(hashing.Node) = .empty;
        defer nodes.deinit(a);
        try std.testing.expectEqual(data.len, try consumeFile(a, std.testing.io, &plan, op, &sink, .{ .chunks = &nodes, .strategy = fixed.strategy(), .window = 4 }));
        try std.testing.expectEqual(2, source.opens.load(.monotonic));
        try std.testing.expectEqualSlices(u8, data, sink.buffered());
        try std.testing.expectEqual(canonical.len, nodes.items.len);
        for (canonical, nodes.items) |c, node| try std.testing.expectEqual(c.hash, node.hash);
        plan.file_hash = null;
        plan.offset_into_first_range = left.len - 3;
        plan.output_length = data.len - left.len - 7;
        sink.end = 0;
        const encoded_len: usize = @intCast(obj.body_length);
        _ = try consumeFile(a, std.testing.io, &plan, op, &sink, .{ .window = 2, .max_term_size = encoded_len });
        try std.testing.expectEqualSlices(u8, data[left.len - 3 .. data.len - 10], sink.buffered());
        try std.testing.expectEqual(4, source.opens.load(.monotonic));
        terms[4].unpacked_length -= 1;
        sink.end = 0;
        try std.testing.expectError(error.SizeMismatch, consumeFile(a, std.testing.io, &plan, op, &sink, .{}));
    }
}

test "ready writes wrap the ring and stop at gaps and errors" {
    const t = std.testing;
    var bytes = "abcd".*;
    var buf: [4]u8 = undefined;
    var out: std.Io.Writer = .fixed(&buf);
    var context: Context = undefined;
    context.sink = &out;
    context.written = 0;
    var check = verify.Verifier.initWith(t.allocator, &out, null);
    defer check.deinit();
    var nodes: std.ArrayList(hashing.Node) = .empty;
    defer nodes.deinit(t.allocator);
    check.chunks = &nodes;
    const term: recon.Term = .{ .hash = @splat(0), .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    var tasks: [4]TermTask = @splat(.{ .context = &context });
    defer for (&tasks) |*task| task.nodes.deinit(t.allocator);
    for (0..tasks.len) |i| {
        const task = &tasks[(3 + i) % tasks.len];
        task.run = &.{term};
        task.data = bytes[i..][0..1];
        try task.nodes.append(t.allocator, .{ .hash = hashing.data(task.data), .size = 1 });
        task.result = {};
        task.prefetched = true;
        if (i != 2) task.ready.set(t.io);
    }
    try t.expectEqual(2, try TermTask.writeReady(&tasks, 3, 7, &check));
    try t.expectEqualStrings("ab", out.buffered());
    tasks[1].ready.set(t.io);
    tasks[2].result = error.InjectedFailure;
    try t.expectEqual(0, try TermTask.writeReady(&tasks, 5, 7, &check));
    try t.expectEqualStrings("ab", out.buffered());
    tasks[2].result = {};
    try t.expectEqual(2, try TermTask.writeReady(&tasks, 5, 7, &check));
    try t.expectEqualStrings("abcd", out.buffered());
    try t.expectEqual(4, context.written);
    try t.expectEqual(4, nodes.items.len);
    for (nodes.items, 0..) |node, i| try t.expectEqual(hashing.data(bytes[i..][0..1]), node.hash);
}

test "default file prefetch needs a full window and bounds each slot" {
    const size = constants.max_xorb_size / default_window;
    var terms: [default_window + 1]recon.Term = @splat(.{
        .hash = hashing.zero,
        .unpacked_length = size,
        .range = .{ .start = 0, .end = 128 },
    });
    const opts: ConsumeOptions = .{ .window = default_window, .prefetch_bytes = constants.max_xorb_size };
    try std.testing.expect(prefetchFile(&terms, opts));
    try std.testing.expect(!prefetchFile(terms[0..default_window], opts));
    try std.testing.expect(!prefetchFile(&terms, .{ .window = 7 }));
    try std.testing.expect(!prefetchFile(&terms, .{ .window = 16 }));
    var flights: Flights = .{ .io = std.testing.io, .allocator = std.testing.allocator };
    defer flights.deinit();
    try std.testing.expect(!prefetchFile(&terms, .{ .window = default_window, .flights = &flights }));
    terms[default_window].unpacked_length = 1;
    try std.testing.expect(!prefetchFile(&terms, .{ .window = default_window, .prefetch_bytes = opts.prefetch_bytes - 1 }));
    terms[2].unpacked_length += 1;
    try std.testing.expect(!prefetchFile(&terms, .{ .window = default_window }));
}

test "positional scheduling respects the request window and staging limit" {
    const size = constants.target_xorb_size;
    const term: recon.Term = .{ .hash = hashing.zero, .unpacked_length = size, .range = .{ .start = 0, .end = 128 } };
    var terms: [32]recon.Term = @splat(term);
    var flights: Flights = .{ .io = std.testing.io, .allocator = std.testing.allocator };
    defer flights.deinit();
    const t = std.testing;
    const length = size * terms.len;
    const limit = 128 << 20;
    const wide: ConsumeOptions = .{ .window = 16 };
    try t.expectEqual(0, positionalWindow(&terms, length, .{ .window = 1 }, limit));
    try t.expectEqual(1, positionalWindow(&terms, length, .{ .window = 1, .flights = &flights }, limit));
    try t.expectEqual(0, positionalWindow(terms[0..1], size, wide, limit));
    try t.expectEqual(2, positionalWindow(terms[0..2], 2 * size, wide, limit));
    try t.expectEqual(8, positionalWindow(&terms, length, .{ .window = 8 }, limit));
    try t.expectEqual(16, positionalWindow(terms[0..16], 16 * size, wide, limit));
    try t.expectEqual(0, positionalWindow(&terms, length, wide, limit));
    try t.expectEqual(16, positionalWindow(&terms, length, .{ .window = 99 }, limit / 2));
    try t.expectEqual(0, positionalWindow(&terms, length, wide, 0));
    try t.expectEqual(0, positionalWindow(&terms, length, wide, serial_buffer_size));
    try t.expectEqual(2, positionalWindow(&terms, length, wide, frame_buffer_size));
    try t.expectEqual(8, positionalWindow(&terms, length, wide, 8 * serial_buffer_size));
    try t.expectEqual(9, positionalWindow(&terms, length, wide, 9 * serial_buffer_size));
    terms[1].unpacked_length = 1;
    try t.expectEqual(2, positionalWindow(terms[0..2], 2 * size, wide, limit));
    try t.expectEqual(0, positionalWindow(&terms, length, wide, limit / 2));
    terms[0].range.end = size / constants.max_chunk_size;
    terms[0].unpacked_length -= 1;
    try t.expectEqual(0, positionalWindow(terms[0..2], 2 * size, wide, limit));

    for (&terms) |*part| part.unpacked_length = constants.max_xorb_size;
    try t.expectEqual(16, positionalWindow(&terms, terms.len * constants.max_xorb_size, wide, 1 << 30));
}

test "positional overwrites carry a short group before maximum-sized frames" {
    const t = std.testing;
    const a = t.allocator;
    const n = verify.frame_group;
    const data: [constants.max_chunk_size]u8 = @splat(1);
    var chunks: [2 * n]xorb.Chunk = undefined;
    @memset(chunks[0..n], .{ .data = "abc", .hash = hashing.data("abc") });
    @memset(chunks[n..], .{ .data = &data, .hash = hashing.data(&data) });
    var object = try xorb.serialize(a, &chunks, .lz4);
    defer object.deinit(a);
    var src: RangeFetch = .{ .bytes = object.bytes, .start = 0, .end = object.body_length - 1 };
    const opener: stream.Opener = .{ .context = &src, .open_fn = RangeFetch.open, .close_fn = RangeFetch.close };
    const term: recon.Term = .{
        .hash = object.hash,
        .range = .{ .start = 0, .end = chunks.len },
        .unpacked_length = n * (3 + data.len),
    };
    const loc: recon.Location = .{ .hash = object.hash, .range = term.range, .url = "memory://better", .byte_range = .{ .start = 0, .end = src.end } };
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(t.io, "out", .{ .read = true });
    defer file.close(t.io);
    try file.writePositionalAll(t.io, "prefix?", 0);
    var out = file.writer(t.io, &.{});
    var dest = Destination{ .out = &out, .pos = 6, .inline_verify = true, .overwrite = true };
    var nodes: [chunks.len]hashing.Node = undefined;
    const bytes = serial_buffer_size + std.mem.sliceAsBytes(&nodes).len;
    try writeRemote(a, .{ .io = t.io, .lanes = 1 }, opener, term, loc, &dest, &nodes, bytes);
    try t.expectEqual(6 + term.unpacked_length, dest.pos);
    var buf: [data.len]u8 = undefined;
    try t.expectEqual(6, try file.readPositionalAll(t.io, buf[0..6], 0));
    try t.expectEqualStrings("prefix", buf[0..6]);
    var pos: u64 = 6;
    for (chunks, nodes) |chunk, node| {
        try t.expectEqual(chunk.node(), node);
        const block = buf[0..chunk.data.len];
        try t.expectEqual(block.len, try file.readPositionalAll(t.io, block, pos));
        try t.expectEqualSlices(u8, chunk.data, block);
        pos += block.len;
    }
}

test "positional reads reuse slots across split chunks" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const n = positional_workers + 1;
    const frames = verify.frame_group + 1;
    // Identical subranges in distinct Xorbs. Neither frame nor term ends
    // are canonical chunk boundaries. Each worker decodes two groups.
    const data: [constants.max_chunk_size / 2 + 1]u8 = @splat(1);
    const chunks: [frames]xorb.Chunk = @splat(.{ .data = &data, .hash = hashing.data(&data) });
    var object = try xorb.serialize(a, &chunks, .lz4);
    defer object.deinit(a);
    var src: RangeFetch = .{ .bytes = object.bytes, .start = 0, .end = object.body_length - 1 };
    const opener: stream.Opener = .{ .context = &src, .open_fn = RangeFetch.open, .close_fn = RangeFetch.close };
    var terms: [n]recon.Term = undefined;
    var locs: [n]recon.Location = undefined;
    const size = data.len * frames;
    for (&terms, &locs, 0..) |*term, *loc, i| {
        var id = object.hash;
        id[0] = @intCast(i);
        term.* = .{ .hash = id, .range = .{ .start = 0, .end = frames }, .unpacked_length = size };
        loc.* = .{ .hash = id, .range = term.range, .url = "memory://better", .byte_range = .{ .start = 0, .end = src.end } };
    }
    const bytes = try a.alloc(u8, n * size);
    defer a.free(bytes);
    @memset(bytes, 1);
    const expected = try chunker.chunkBuffer(a, bytes);
    defer a.free(expected);
    var nodes: std.ArrayList(hashing.Node) = .empty;
    defer nodes.deinit(a);
    for (expected) |c| try nodes.append(a, c.node());
    const plan: recon.Plan = .{ .terms = &terms, .locations = &locs, .file_hash = try hashing.file(a, nodes.items) };
    var read = try recon.Prepared.init(a, &plan);
    defer read.deinit();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "output", .{ .read = true });
    defer file.close(io);
    var out = file.writer(io, &.{});
    var budget: budgets.Budget = .{ .staging_bytes = positional_workers * serial_buffer_size };
    var captured: std.ArrayList(hashing.Node) = .empty;
    defer captured.deinit(a);
    const separate: Compute = .{ .io = io, .lanes = 2 };
    for ([_]usize{ 4, 8, 8, positional_workers, positional_workers }, [_]?Compute{ null, null, separate, null, separate }) |window, compute| {
        try out.seekTo(0);
        captured.clearRetainingCapacity();
        src.opens.store(0, .monotonic);
        const written = try writeIndependent(&read, io, opener, &out, .{
            .window = window,
            .chunks = &captured,
            .budget = &budget,
            .compute = compute,
        });
        try t.expectEqual(bytes.len, written.?);
        try t.expectEqual(n, src.opens.load(.monotonic));
        try t.expectEqualSlices(hashing.Node, nodes.items, captured.items);
        try t.expectEqual(0, budget.staged);
    }
}

test "positional downloads verify split chunks across windows and keep the prefix" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Source = struct {
        frames: [3][]const u8 = @splat(&.{}),
        opens: std.atomic.Value(usize) = .init(0),
        third: std.Io.Event = .unset,
        fail: bool = false,

        fn open(raw: *anyopaque, req: stream.Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.opens.fetchAdd(1, .monotonic);
            // With two slots, term 2 must start while term 1 is still waiting.
            const i = req.url[0] - '0';
            if (i == 2 and self.fail) return error.InjectedFailure;
            if (!@import("builtin").single_threaded) switch (i) {
                1 => try self.third.waitTimeout(std.testing.io, .{ .duration = .{
                    .raw = .fromSeconds(5),
                    .clock = .awake,
                } }),
                2 => self.third.set(std.testing.io),
                else => {},
            };
            const r = try std.testing.allocator.create(std.Io.Reader);
            r.* = .fixed(self.frames[i]);
            return r;
        }

        fn close(_: *anyopaque, r: *std.Io.Reader) void {
            std.testing.allocator.destroy(r);
        }
    };
    var src: Source = .{};
    defer for (src.frames) |frame| a.free(frame);
    const opener: stream.Opener = .{
        .context = &src,
        .open_fn = Source.open,
        .close_fn = Source.close,
    };
    const size = constants.max_chunk_size;
    const bytes = try a.alloc(u8, 2 * size + 7);
    defer a.free(bytes);
    @memset(bytes[0..size], 1);
    @memset(bytes[size..], 2);
    const chunks = try chunker.chunkBuffer(a, bytes);
    defer a.free(chunks);
    try std.testing.expectEqual(3, chunks.len);
    var nodes: [3]hashing.Node = undefined;
    var terms: [3]recon.Term = undefined;
    var locs: [3]recon.Location = undefined;
    for (chunks, &terms, &locs, &nodes, 0..) |chunk, *term, *loc, *node, i| {
        var obj = try xorb.serialize(a, &.{chunk}, .lz4);
        defer obj.deinit(a);
        src.frames[i] = try a.dupe(u8, obj.bytes[0..obj.body_length]);
        node.* = .{ .hash = chunk.hash, .size = chunk.data.len };
        term.* = .{
            .hash = obj.hash,
            .range = .{ .start = 0, .end = 1 },
            .unpacked_length = @intCast(chunk.data.len),
        };
        loc.* = .{
            .hash = obj.hash,
            .range = term.range,
            .url = "012"[i..][0..1],
            .byte_range = .{ .start = 0, .end = obj.body_length - 1 },
        };
    }
    var plan: recon.Plan = .{
        .terms = &terms,
        .locations = &locs,
        .file_hash = try hashing.file(a, &nodes),
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "output", .{ .read = true });
    defer file.close(io);
    var out = file.writer(io, &.{});
    try out.interface.writeAll("prefix");
    var captured: std.ArrayList(hashing.Node) = .empty;
    defer captured.deinit(a);
    try captured.append(a, nodes[2]);
    var budget: budgets.Budget = .{ .staging_bytes = 2 * frame_buffer_size };
    var read = try recon.Prepared.init(a, &plan);
    defer read.deinit();
    const written = try writeIndependent(&read, io, opener, &out, .{ .window = 2, .chunks = &captured, .budget = &budget });
    try std.testing.expectEqual(bytes.len, written.?);
    try std.testing.expectEqualSlices(hashing.Node, &nodes, captured.items[1..]);
    captured.shrinkRetainingCapacity(1);
    try std.testing.expectEqual(6 + bytes.len, out.logicalPos());
    const result = try a.alloc(u8, 6 + bytes.len);
    defer a.free(result);
    try std.testing.expectEqual(result.len, try file.readPositionalAll(io, result, 0));
    try std.testing.expectEqualStrings("prefix", result[0..6]);
    try std.testing.expectEqualSlices(u8, bytes, result[6..]);

    // Fail after merging the first slot, with the second still waiting.
    try out.seekTo(6);
    src.third.reset();
    src.fail = true;
    try std.testing.expectError(error.InjectedFailure, writeIndependent(&read, io, opener, &out, .{ .window = 2, .chunks = &captured, .budget = &budget }));
    try std.testing.expectEqual(0, budget.staged);
    try std.testing.expectEqual(6, out.pos);
    try std.testing.expectEqualSlices(hashing.Node, &.{nodes[2]}, captured.items);
    src.fail = false;
    src.third.set(io);

    // A contiguous local suffix starts at a nonzero offset and includes EOF.
    try tmp.dir.writeFile(io, .{ .sub_path = "old", .data = bytes });
    const old = try tmp.dir.openFile(io, "old", .{ .mode = .read_write });
    defer old.close(io);
    const base: Local = .{ .file = old, .offsets = &.{ null, size, 2 * size } };
    locs[1].url = "0";
    try out.seekTo(6);
    budget.staging_bytes = frame_buffer_size + size;
    const mixed: ConsumeOptions = .{ .window = 16, .local = base, .chunks = &captured, .budget = &budget };
    try std.testing.expectEqual(bytes.len, try consumeFile(a, io, &plan, opener, &out.interface, mixed));
    try std.testing.expectEqual(0, budget.staged);
    try std.testing.expectEqualSlices(hashing.Node, &nodes, captured.items[1..]);
    captured.shrinkRetainingCapacity(1);

    // The ordered reader can place the whole local suffix in the writer.
    var next: usize = 1;
    const run = Local.take(base, io, &terms, &next, bytes.len);
    try std.testing.expectEqual(terms.len, next);
    try std.testing.expectEqual(bytes.len - size, run[1]);
    var direct: std.Io.Writer = .fixed(result[6..]);
    @memset(direct.buffer, 0);
    var ordered = mixed;
    ordered.window = 1;
    try std.testing.expectEqual(bytes.len, try consumeFile(a, io, &plan, opener, &direct, ordered));
    try std.testing.expectEqualSlices(u8, bytes, direct.buffered());
    try std.testing.expectEqualSlices(hashing.Node, &nodes, captured.items[1..]);
    captured.shrinkRetainingCapacity(1);

    if (@import("builtin").os.tag == .linux) {
        const linux = std.os.linux;
        var fds: [2]std.posix.fd_t = undefined;
        try std.testing.expectEqual(.SUCCESS, linux.errno(linux.pipe2(&fds, .{ .CLOEXEC = true })));
        defer _ = linux.close(fds[0]);
        defer _ = linux.close(fds[1]);
        const pipe: std.Io.File = .{ .handle = fds[1], .flags = .{ .nonblocking = false } };
        var writer = pipe.writer(io, &.{});
        try std.testing.expect(!try canOverwrite(&writer));
    }
    try old.writePositionalAll(io, "x", size + 7);
    try out.seekTo(6);
    try std.testing.expectError(error.HashMismatch, consumeFile(a, io, &plan, opener, &out.interface, mixed));
    try old.setLength(io, 2 * size - 1);
    try std.testing.expectError(error.InvalidBase, consumeFile(a, io, &plan, opener, &out.interface, mixed));
    try std.testing.expectEqual(6, out.pos);

    locs[1].url = "1";
    read.plan.file_hash = hashing.zero;
    try std.testing.expectError(
        error.HashMismatch,
        writeIndependent(&read, io, opener, &out, .{ .window = 2, .chunks = &captured }),
    );
    try std.testing.expectEqual(6, out.pos);
    try std.testing.expectEqualSlices(hashing.Node, &.{nodes[2]}, captured.items);
    // Moving the short run of twos before the full run preserves the
    // file but splits a canonical chunk across two worker windows.
    std.mem.swap(recon.Term, &terms[1], &terms[2]);
    try std.testing.expectError(error.HashMismatch, writeIndependent(&read, io, opener, &out, .{ .window = 1 }));
    try std.testing.expectError(error.HashMismatch, writeIndependent(&read, io, opener, &out, .{ .window = 1, .chunks = &captured }));
    try std.testing.expectEqualSlices(hashing.Node, &.{nodes[2]}, captured.items);
    try std.testing.expectEqual(6, out.pos);
    const stored = [_]hashing.Node{ nodes[0], nodes[2], nodes[1] };
    read.plan.file_hash = try hashing.file(a, &stored);
    src.opens.store(0, .monotonic);
    try std.testing.expectEqual(bytes.len, (try writeIndependent(&read, io, opener, &out, .{ .window = 2, .chunks = &captured })).?);
    try std.testing.expectEqual(terms.len, src.opens.load(.monotonic));
    try std.testing.expectEqualSlices(hashing.Node, &stored, captured.items[1..]);
    captured.shrinkRetainingCapacity(1);
    try out.seekTo(6);

    // The same bytes can also come from a source that split a canonical chunk.
    read.plan.file_hash = try hashing.file(a, &nodes);
    src.opens.store(0, .monotonic);
    try std.testing.expectEqual(bytes.len, (try writeIndependent(&read, io, opener, &out, .{ .window = 1 })).?);
    try std.testing.expectEqual(terms.len, src.opens.load(.monotonic));
    try std.testing.expectEqual(6 + bytes.len, out.pos);
    try out.seekTo(6);
    try std.testing.expectEqual(bytes.len, (try writeIndependent(&read, io, opener, &out, .{ .window = 1, .chunks = &captured })).?);
    try std.testing.expectEqualSlices(hashing.Node, &nodes, captured.items[1..]);
    try std.testing.expectEqual(6 + bytes.len, out.pos);
    try std.testing.expectEqual(result.len, try file.readPositionalAll(io, result, 0));
    try std.testing.expectEqualSlices(u8, bytes, result[6..]);

    const wo = try tmp.dir.createFile(io, "write-only", .{});
    defer wo.close(io);
    var write_only = wo.writer(io, &.{});
    src.opens.store(0, .monotonic);
    try std.testing.expectEqual(null, try writeIndependent(&read, io, opener, &write_only, .{ .window = 1 }));
    try std.testing.expectEqual(null, try writeIndependent(&read, io, opener, &write_only, .{ .window = 1, .chunks = &captured }));
    try std.testing.expectEqual(0, src.opens.load(.monotonic));
    try std.testing.expectEqual(0, (try wo.stat(io)).size);
    try std.testing.expectEqualSlices(hashing.Node, &nodes, captured.items[1..]);
}

test "positional verification spans short terms and resynchronizes with worker chunks" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "output", .{ .read = true });
    defer file.close(io);

    const data = try a.alloc(u8, 8 * constants.max_chunk_size + 7);
    defer a.free(data);
    var random = std.Random.DefaultPrng.init(2827);
    random.random().bytes(data);
    const canonical = try chunker.chunkBuffer(a, data);
    defer a.free(canonical);
    var expected: hashing.Aggregator = .{};
    for (canonical) |chunk| try expected.add(.{ .hash = chunk.hash, .size = chunk.data.len });
    const id = try expected.fileHash();

    // The first worker cut after 8191 coincides with the first canonical cut.
    // Leave the rest unreadable so rereading any subsequent node fails.
    // The second layout splits the final chunk three bytes before EOF.
    const Case = struct { ends: []const usize, readable: usize };
    for ([_]Case{
        .{ .ends = &.{ 1, 7, 64, 8191, data.len }, .readable = canonical[0].data.len },
        .{ .ends = &.{ 1, 7, 64, 8191, data.len / 2, data.len - 3, data.len }, .readable = data.len },
    }) |case| {
        try file.writePositionalAll(io, data[0..case.readable], 5);
        var chunks: std.ArrayList(hashing.Node) = .empty;
        defer chunks.deinit(a);
        var c: FileHash = .{
            .out = .{ .io = io, .file = file, .pos = 5 },
            .verifier = .{ .allocator = a, .chunks = &chunks },
        };
        defer c.deinit();
        var start: usize = 0;
        for (case.ends) |end| {
            var nodes: std.ArrayList(hashing.Node) = .empty;
            defer nodes.deinit(a);
            var local: verify.Collector = .{ .allocator = a, .chunks = &nodes };
            defer local.deinit();
            try local.update(null, data[start..end]);
            if (end == data.len) try local.finish();
            try c.merge(@intCast(end - start), nodes.items);
            start = end;
        }
        try c.verifier.finish(id);
        try std.testing.expectEqual(canonical.len, chunks.items.len);
        for (chunks.items, canonical) |node, chunk| {
            try std.testing.expectEqual(chunk.hash, node.hash);
            try std.testing.expectEqual(chunk.data.len, node.size);
        }
    }
}

test "positional verification rejects inconsistent worker lengths before reading" {
    var c: FileHash = .{
        .out = .{ .io = .failing, .file = .stdout(), .pos = 0 },
        .verifier = .{ .allocator = std.testing.failing_allocator },
    };
    defer c.deinit();
    try std.testing.expectError(error.SizeMismatch, c.merge(constants.max_chunk_size + 1, &.{}));
    try std.testing.expectError(error.SizeMismatch, c.merge(1, &.{.{ .hash = hashing.zero, .size = 2 }}));
    try std.testing.expectEqual(0, c.pos);
    try std.testing.expectEqual(0, c.buf.len);
}

test "shared positional reads publish prefixes, propagate failures and pin live ranges" {
    const t = std.testing;
    const io = t.io;
    var file = std.Io.File.stdout().writer(io, &.{});
    const dest = Destination{ .out = &file, .pos = 9 };
    var f = Flights{ .io = io, .allocator = t.allocator };
    defer f.deinit();
    var base: ?verify.File = null;
    var term = recon.Term{ .hash = hashing.zero, .range = .{ .start = 0, .end = 2 }, .unpacked_length = 12 };
    var empty = term;
    empty.unpacked_length = 0;
    try t.expect(try f.claim(empty, dest, &base) == null);
    const first = (try f.claim(term, dest, &base)).?;
    try t.expect(base == null);
    const second = (try f.claim(term, dest, &base)).?;
    try t.expect(first == second);
    try t.expectEqual(9, base.?.pos);
    f.publish(first, 14, null, &.{});
    try f.wait(second, 5);
    f.publish(first, 21, error.InjectedFailure, &.{});
    f.release(first);
    try t.expectError(error.InjectedFailure, f.wait(second, 12));

    base = null;
    for (1..f.entries.len) |i| {
        term.range.start = @intCast(i);
        term.range.end = term.range.start + 2;
        _ = (try f.claim(term, dest, &base)).?;
        try t.expect(base == null);
    }
    term.unpacked_length += 1;
    try t.expect(try f.claim(term, dest, &base) == null);
    f.release(second);
    try t.expect((try f.claim(term, dest, &base)).? == first);
    try t.expect(first.result == null and first.written == 0);
}

test "late positional readers share only runs with room for their stored boundaries" {
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "run", .{ .read = true });
    defer file.close(io);
    var out = file.writer(io, &.{});
    const bytes = &@as([constants.max_chunk_size]u8, @splat(1));
    const nodes = [_]hashing.Node{
        .{ .hash = hashing.data(bytes[0..7]), .size = 7 },
        .{ .hash = hashing.data(bytes[7..]), .size = bytes.len - 7 },
    };
    const term = recon.Term{ .hash = hashing.zero, .range = .{ .start = 2, .end = 4 }, .unpacked_length = bytes.len };
    try file.writePositionalAll(io, bytes, 7);
    var remote = TestFetch{ .bytes = &.{}, .failure = .fetch };
    const opener = stream.Opener{ .context = &remote, .open_fn = TestFetch.open, .close_fn = TestFetch.close };
    for (1..3) |limit| {
        var f = Flights{ .io = io, .allocator = t.allocator, .remaining = limit };
        defer f.deinit();
        var slot = Part{ .index = 0, .size = bytes.len };
        defer slot.nodes.deinit(t.allocator);
        var base: ?verify.File = null;
        const claimed = try f.claim(term, .{ .out = &out, .pos = 7 }, &base);
        if (limit < nodes.len) {
            try t.expect(claimed == null);
            continue;
        }
        const first = claimed.?;
        f.publish(first, 7 + bytes.len, {}, &nodes);
        f.release(first);
        try t.expectEqual(limit, first.nodes.len);
        const dest = Destination{ .out = &out, .pos = 7 + (limit + 1) * bytes.len, .flights = &f };
        const loc: recon.Location = .{ .hash = term.hash, .range = term.range, .url = "unused", .byte_range = null };
        const source: RangeSource = .{ .remote = .{ .term = term, .loc = &loc } };
        _ = try writeRange(t.allocator, .{ .io = io }, opener, source, dest, &slot, false, 8192);
        try t.expect(slot.reused);
        try t.expectEqualSlices(hashing.Node, &nodes, slot.nodes.items);
        var copied: [8192]u8 = undefined;
        for (0..bytes.len / copied.len) |i| {
            try t.expectEqual(copied.len, try file.readPositionalAll(io, &copied, dest.pos + i * copied.len));
            try t.expectEqualSlices(u8, bytes[0..copied.len], &copied);
        }
    }
    try t.expectEqual(0, remote.opened.load(.monotonic));
}

test "positional fills publish gaps before verification and clear them on failure" {
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "fill", .{ .read = true });
    defer file.close(io);
    var f: fill.Fill = .{ .io = io, .file = file };
    var out = fill.Producer.init(&f, &.{}, true);
    var d = Destination{ .out = &out.writer, .pos = 3 };
    try d.writeAll("def");
    try t.expectEqual(1, f.regions.len);
    try t.expectEqual(3, f.regions[0].start);
    try f.wait(3, 3);
    try out.writer.interface.writeAll("abc");
    try t.expectEqual(1, f.regions.len);
    try t.expectEqual(0, f.regions[0].start);
    try t.expectEqual(6, f.regions[0].end);
    var bytes: [6]u8 = undefined;
    try t.expectEqual(6, try file.readPositionalAll(io, &bytes, 0));
    try t.expectEqualStrings("abcdef", &bytes);
    out.finish(error.HashMismatch);
    try t.expectError(error.HashMismatch, f.wait(3, 3));
}
