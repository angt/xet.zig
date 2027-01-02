//! Read exact intervals from an immutable namespace. A Download shares
//! active reads and bounds their combined size. The source owns retention.
//! Use File for chunk-level reconstruction and Fill to follow one producer.

const std = @import("std");
const Io = std.Io;
const hashing = @import("hash.zig");
const concurrent = @import("concurrent.zig");
const Download = @This();

/// Plans verified local copies and remote fetches for one file.
pub const File = @import("delta.zig").Cursor;
/// Shares one file download with readers of its destination.
pub const Fill = @import("fill.zig").Fill;
/// Inclusive byte offsets. Both endpoints refer to bytes in the file.
pub const ByteRange = @import("stream.zig").ByteRange;

/// Whole files per batch. A POST can combine two batches of small files.
pub const batch_limit = 48;

/// Look up a possible local file by Xet file ID and exact byte length.
/// Return null for a miss. Keep borrowed handles readable and stable until
/// the download returns. Different downloads may call find_fn concurrently.
pub const Files = struct {
    context: *anyopaque,
    find_fn: *const fn (*anyopaque, hashing.Hash, u64) anyerror!?Io.File,
};

/// A prior version of a file in the same store. Keep the handle open and its
/// bytes stable through the call. Reads are positional and the result is verified.
pub const Base = struct {
    /// Omit for a local-only file. Its ID is never sent to the store.
    id: ?hashing.Hash = null,
    file: Io.File,
    /// Optional canonical nodes from Scan. Also works for an unpublished base.
    nodes: []const hashing.Node = &.{},
};

/// Destination for one whole file. The caller owns and flushes the writer.
pub const Output = struct {
    id: hashing.Hash,
    writer: *std.Io.Writer,
    /// Optional slot for a verified whole file borrowed from the cache instead
    /// of writing it. Start each slot at null and release any view, even on
    /// batch failure. The writer remains the fallback.
    view: ?*?@import("cache.zig").View = null,
    /// Appends verified chunks in file order using the client allocator. Discard
    /// appended entries on failure.
    chunks: ?*std.ArrayList(hashing.Node) = null,
    /// Optional scheduling hint for concurrent downloads. The caller still checks any
    /// required output size.
    size: ?u64 = null,
    /// Optional local source for a whole-file update.
    base: ?Base = null,
    /// Optional whole-file scratch for local reuse with a streaming writer.
    /// Keep disjoint from the destination and other active outputs.
    reuse_buffer: []u8 = &.{},
    /// Custom verification boundaries. Use a separate detector per active file.
    /// Incompatible with base. Custom outputs are verified independently.
    strategy: ?@import("chunker.zig").Strategy = null,
};

/// Limits shared by all readers in one session. Both values must be positive.
pub const Options = struct {
    /// Maximum simultaneous source calls across all readers.
    max_requests: usize = 16,
    /// Maximum logical bytes in flight. Large reads are split. Buffers and runtime
    /// allocations are separate.
    max_bytes: u64 = 64 << 20,
};

/// An exact positional read. Calls may overlap. The source must write the full
/// inclusive interval or return an error. It may borrow the writer only during the
/// call.
pub const Source = struct {
    context: *anyopaque,
    read_fn: *const fn (*anyopaque, hashing.Hash, ByteRange, *Io.Writer) anyerror!void,

    /// Validate the interval before dispatch. The source must enforce the byte
    /// count. The caller owns the writer and flushes it after success.
    pub fn read(self: Source, id: hashing.Hash, range: ByteRange, writer: *Io.Writer) !void {
        _ = try @import("stream.zig").rangeLength(range);
        return self.read_fn(self.context, id, range, writer);
    }

    /// Reads one batch without a persistent session. One ordered run of nonempty
    /// destinations needs no scheduling allocation.
    pub fn readRanges(
        self: Source,
        allocator: std.mem.Allocator,
        io: Io,
        ranges: []const Range,
        concurrency: usize,
    ) !void {
        const batch: Batch = .{ .allocator = allocator, .io = io, .source = self };
        return batch.run(ranges, concurrency);
    }
};

/// Fill dest from start. File intervals may overlap. Keep output storage disjoint
/// and valid through completion. Automatic batches ignore empty destinations.
pub const Range = struct {
    id: hashing.Hash,
    start: u64,
    dest: []u8,

    fn less(_: void, a: Range, b: Range) bool {
        return switch (std.mem.order(u8, &a.id, &b.id)) {
            .lt => true,
            .eq => a.start < b.start,
            .gt => false,
        };
    }

    fn last(self: Range) u64 {
        return self.start + (self.dest.len - 1);
    }
};

allocator: std.mem.Allocator,
io: Io,
source: Source,
slots: []Slot,
max_bytes: u64,
in_flight: u64 = 0,
mutex: Io.Mutex = .init,
capacity: Io.Condition = .init,

/// Allocates scheduler slots. The caller owns the source and destination storage. Keep
/// the session at a stable address during use.
pub fn init(allocator: std.mem.Allocator, io: Io, source: Source, opts: Options) !Download {
    if (opts.max_requests == 0) return error.InvalidConcurrency;
    if (opts.max_bytes == 0) return error.InvalidOptions;
    const slots = try allocator.alloc(Slot, opts.max_requests);
    @memset(slots, .{});
    return .{ .allocator = allocator, .io = io, .source = source, .slots = slots, .max_bytes = opts.max_bytes };
}

/// Finish all callers and issued operations before releasing the session.
pub fn deinit(self: *Download) void {
    std.debug.assert(self.in_flight == 0);
    self.allocator.free(self.slots);
    self.* = undefined;
}

/// Fill dest exactly. Clip to the known file size before calling for pread semantics.
/// An empty destination succeeds without issuing a read.
pub fn read(self: *Download, id: hashing.Hash, start: u64, dest: []u8) anyerror!void {
    const ranges = [_]Range{.{ .id = id, .start = start, .dest = dest }};
    var req = try Request.init(&ranges);
    try self.execute(&req);
}

/// Merges adjacent and overlapping ranges in a batch and shares active reads across batches.
/// Partial results may be visible on error. Use a thread-safe allocator for concurrent calls.
pub fn readRanges(self: *Download, ranges: []const Range) !void {
    const batch: Batch = .{ .allocator = self.allocator, .io = self.io, .source = self.source, .session = self };
    return batch.run(ranges, self.slots.len);
}

fn execute(self: *Download, req: *Request) !void {
    while (try self.schedule(req, .automatic)) |work| {
        var op = work;
        try op.run();
    }
}

/// A contiguous run of ranges for one file. Keep the descriptors and buffers alive
/// until all issued operations have finished.
pub const Request = struct {
    pending: ?Span,
    /// Joining a middle interval leaves two holes. Drain the prefix first.
    tail: ?ByteRange = null,
    waiting: ?*Slot = null,
    node: std.SinglyLinkedList.Node = .{},
    active: usize = 0,
    failure: ?anyerror = null,

    // The producer has exclusive access to the pending span during the copy.
    fn deliver(req: *Request, src: Span) void {
        const dst = req.pending.?;
        const part = dst.slice(@max(src.bounds.start, dst.bounds.start), @min(src.bounds.end, dst.bounds.end));
        src.copyTo(part);
        req.remove(part.bounds);
    }

    fn fail(self: *Request, err: anyerror) void {
        if (self.failure == null) self.failure = err;
        if (self.waiting) |slot| {
            if (slot.state == .done) return;
            slot.waiters.remove(&self.node);
            self.waiting = null;
        }
    }

    /// Pass nonempty ranges sorted by start with no gaps. Overlaps are allowed. An
    /// empty list or a single empty destination needs no work.
    pub fn init(ranges: []const Range) !Request {
        if (ranges.len == 0 or (ranges.len == 1 and ranges[0].dest.len == 0)) return .{ .pending = null };
        for (ranges, 0..) |r, i| {
            if (r.dest.len == 0 or r.dest.len - 1 > std.math.maxInt(u64) - r.start) return error.InvalidRange;
            if (i != 0 and r.start < ranges[i - 1].start) return error.InvalidRange;
        }
        const group = Batch.rangeRun(ranges);
        if (group.len != ranges.len) return error.InvalidRange;
        return .{ .pending = Span.init(ranges, group.last) };
    }

    fn remove(self: *Request, part: ByteRange) void {
        var span = self.pending.?;
        if (part.start > span.bounds.start) {
            if (part.end != span.bounds.end) {
                std.debug.assert(self.tail == null);
                self.tail = .{ .start = part.end + 1, .end = span.bounds.end };
            }
            span.bounds.end = part.start - 1;
            self.pending = span;
        } else if (part.end != span.bounds.end) {
            self.pending = span.slice(part.end + 1, span.bounds.end);
        } else {
            self.pending = if (self.tail) |tail| span.slice(tail.start, tail.end) else null;
            self.tail = null;
        }
    }
};

/// One missing interval. Dispatch it before requesting more work. Every operation must
/// be consumed exactly once, including on cancellation.
pub const Operation = struct {
    id: hashing.Hash,
    range: ByteRange,
    writer: *Io.Writer,
    session: *Download,
    slot: *Slot,

    /// Fills the interval from the source and reports completion. Consumes the
    /// operation even on error.
    pub fn run(self: *Operation) !void {
        self.session.source.read(self.id, self.range, self.writer) catch |err| {
            self.fail(err);
            return err;
        };
        try self.complete();
    }

    /// Reports a manual fill. A short fill fails before any waiter can copy it.
    /// Consumes the operation on success or failure.
    pub fn complete(self: *Operation) !void {
        self.slot.output.finish() catch |err| {
            self.fail(err);
            return err;
        };
        self.release(null);
    }

    /// Consumes the operation. Waiting readers retry a canceled fill and receive any
    /// other error.
    pub fn fail(self: *Operation, err: anyerror) void {
        self.release(err);
    }

    /// Cancel only after the backend has stopped using the writer.
    pub fn cancel(self: *Operation) void {
        self.fail(error.Canceled);
    }

    /// Cancels an unconsumed operation. Do not call after run, complete or fail.
    pub const deinit = Operation.cancel;

    fn release(self: *Operation, failure: ?anyerror) void {
        const d = self.session;
        const slot = self.slot;
        d.mutex.lockUncancelable(d.io);
        defer d.mutex.unlock(d.io);
        if (slot.readers != 0 or slot.waiters.first != null) slot.notify(d, failure);
        if (slot.owner) |req| {
            slot.owner = null;
            req.active -= 1;
            if (failure) |err| req.fail(err);
        }
        const bounds = slot.span.bounds;
        d.in_flight -= bounds.end - bounds.start + 1;
        slot.state = .free;
        d.capacity.broadcast(d.io);
        self.* = undefined;
    }
};

const Slot = struct {
    state: enum { free, reading, done } = .free,
    span: Span = undefined,
    output: RangeOutput = undefined,
    ready: Io.Condition = .init,
    readers: usize = 0,
    failure: ?anyerror = null,
    owner: ?*Request = null,
    waiters: std.SinglyLinkedList = .{},

    fn notify(slot: *Slot, d: *Download, failure: ?anyerror) void {
        slot.state = .done;
        slot.failure = failure;
        if (slot.readers != 0) slot.ready.broadcast(d.io);
        if (slot.waiters.first != null) slot.deliver(d);
        while (slot.readers != 0) slot.ready.waitUncancelable(d.io, &d.mutex);
    }

    // A polled producer or follower cannot wait for the other to run.
    // Once done, the list is frozen and copying needs no scheduler lock.
    fn deliver(slot: *Slot, d: *Download) void {
        if (slot.failure == null) {
            d.mutex.unlock(d.io);
            var it = slot.waiters.first;
            while (it) |node| : (it = node.next) {
                const req: *Request = @alignCast(@fieldParentPtr("node", node));
                req.deliver(slot.span);
            }
            d.mutex.lockUncancelable(d.io);
        }
        while (slot.waiters.popFirst()) |node| {
            const req: *Request = @alignCast(@fieldParentPtr("node", node));
            req.waiting = null;
            if (slot.failure) |err| if (err != error.Canceled) req.fail(err);
        }
    }

    fn wait(slot: *Slot, d: *Download, req: *Request) !void {
        defer {
            slot.readers -= 1;
            if (slot.readers == 0 and slot.state == .done) slot.ready.signal(d.io);
        }
        while (slot.state == .reading) try slot.ready.wait(d.io, &d.mutex);
        if (slot.failure) |err| return if (err == error.Canceled) {} else err;
        d.mutex.unlock(d.io);
        defer d.mutex.lockUncancelable(d.io);
        req.deliver(slot.span);
    }
};

fn wait(d: *Download, req: *Request, shared: ?*Slot, extra: ?Operation) !void {
    var op = extra orelse return d.waitForCopy(req, shared);
    d.mutex.unlock(d.io);
    var task = d.io.concurrent(Operation.run, .{&op}) catch null;
    d.mutex.lockUncancelable(d.io);
    const result = d.waitForCopy(req, shared);
    d.mutex.unlock(d.io);
    defer d.mutex.lockUncancelable(d.io);
    result catch |err| {
        if (task) |*t| t.cancel(d.io) catch {} else op.cancel();
        return err;
    };
    if (task) |*t| try t.await(d.io) else try op.run();
}

fn waitForCopy(d: *Download, req: *Request, shared: ?*Slot) !void {
    if (shared) |slot| return slot.wait(d, req);
    while (req.waiting != null) d.capacity.wait(d.io, &d.mutex) catch |err| {
        req.fail(err);
        while (req.waiting != null) d.capacity.waitUncancelable(d.io, &d.mutex);
        return err;
    };
    if (req.failure) |err| return err;
}

/// May wait for capacity or an overlapping read. Null means no more work to issue.
/// Earlier operations can still be running. Discard the request on failure and join
/// all issued work before releasing buffers.
pub fn next(self: *Download, req: *Request) !?Operation {
    return self.schedule(req, .blocking);
}

/// Dispatch ready work once. Retry pending after progress. Done releases the request.
pub const Poll = union(enum) { ready: Operation, pending, done };

/// Issue work without waiting or starting tasks. Keep the request at a stable
/// address and poll again after progress. Only done or an error releases the
/// request and its destinations. Use either poll or next for a given request.
pub fn poll(self: *Download, req: *Request) !Poll {
    if (!self.mutex.tryLock()) return .pending;
    defer self.mutex.unlock(self.io);
    if (req.waiting != null) return .pending;
    if (req.failure) |err| {
        if (req.active != 0) return .pending;
        return err;
    }
    if (try self.issue(req, .poll)) |op| {
        op.slot.owner = req;
        req.active += 1;
        return .{ .ready = op };
    }
    return if (req.pending == null and req.active == 0) .done else .pending;
}

/// Stop issuing work for a polled request. Consume any issued operations
/// yourself, then poll until the cancellation or first failure is reported.
pub fn cancel(self: *Download, req: *Request) void {
    self.mutex.lockUncancelable(self.io);
    defer self.mutex.unlock(self.io);
    req.fail(error.Canceled);
}

const Mode = enum { automatic, blocking, poll };

inline fn schedule(self: *Download, req: *Request, comptime mode: Mode) !?Operation {
    if (req.pending == null) return null;
    try self.mutex.lock(self.io);
    defer self.mutex.unlock(self.io);
    return self.issue(req, mode);
}

fn issue(self: *Download, req: *Request, comptime mode: Mode) !?Operation {
    while (req.pending) |span| {
        const start = span.bounds.start;
        var last = span.bounds.end;
        if (self.in_flight == 0 and last - start < self.max_bytes)
            return self.claim(req, &self.slots[0], span);
        var free: ?*Slot = null;
        var overlap: ?*Slot = null;
        var multiple = false;
        for (self.slots) |*slot| {
            switch (slot.state) {
                .free => if (free == null) {
                    free = slot;
                },
                .done => {},
                .reading => {
                    const b = slot.span.bounds;
                    if (b.end < start or b.start > last or !hashing.eql(slot.span.id(), span.id())) continue;
                    if (overlap != null) multiple = true;
                    if (overlap == null or b.start < overlap.?.span.bounds.start) overlap = slot;
                    if (b.start <= start and (mode == .blocking or b.end >= last or multiple)) break;
                },
            }
        }
        if (overlap) |slot| {
            const b = slot.span.bounds;
            if (b.start <= start or b.end >= last or req.tail == null) {
                const extra = if (mode != .blocking and !multiple and free != null)
                    self.edge(req, free.?, b)
                else
                    null;
                if (mode == .poll or slot.owner != null) {
                    req.waiting = slot;
                    slot.waiters.prepend(&req.node);
                    if (mode == .poll) return extra;
                    try self.wait(req, null, extra);
                } else {
                    slot.readers += 1;
                    try self.wait(req, slot, extra);
                }
                continue;
            }
            last = b.start - 1;
        }
        last = @min(last, start +| (self.max_bytes - 1));
        const len = last - start + 1;
        if (free == null or len > self.max_bytes - self.in_flight) {
            if (mode == .poll) return null;
            try self.capacity.wait(self.io, &self.mutex);
            continue;
        }
        return self.claim(req, free.?, span.slice(start, last));
    }
    return null;
}

/// Start one uncovered edge only if the entire edge fits the remaining budget.
fn edge(self: *Download, req: *Request, slot: *Slot, shared: ByteRange) ?Operation {
    const span = req.pending.?;
    const b = span.bounds;
    const gap = if (b.start < shared.start)
        span.slice(b.start, shared.start - 1)
    else if (shared.end < b.end)
        span.slice(shared.end + 1, b.end)
    else
        return null;
    if (gap.bounds.end - gap.bounds.start + 1 > self.max_bytes - self.in_flight) return null;
    return self.claim(req, slot, gap);
}

inline fn claim(self: *Download, req: *Request, slot: *Slot, span: Span) Operation {
    slot.span = span;
    slot.output = .init(span);
    slot.state = .reading;
    self.in_flight += span.bounds.end - span.bounds.start + 1;
    req.remove(span.bounds);
    return .{ .id = span.id(), .range = span.bounds, .writer = &slot.output.writer, .session = self, .slot = slot };
}

/// A window into a sorted contiguous run. Bounds may clip either end of any destination.
const Span = struct {
    ranges: []const Range,
    bounds: ByteRange,

    fn init(ranges: []const Range, last: u64) Span {
        return .{ .ranges = ranges, .bounds = .{ .start = ranges[0].start, .end = last } };
    }

    fn id(self: Span) hashing.Hash {
        return self.ranges[0].id;
    }

    fn slice(self: Span, start: u64, end: u64) Span {
        var ranges = self.ranges;
        while (ranges[0].last() < start) ranges = ranges[1..];
        return .{ .ranges = ranges, .bounds = .{ .start = start, .end = end } };
    }

    fn pop(self: *Span) ?Range {
        while (self.ranges.len != 0) {
            var r = self.ranges[0];
            if (r.start > self.bounds.end) return null;
            self.ranges = self.ranges[1..];
            if (r.last() < self.bounds.start) continue;
            const start = @max(r.start, self.bounds.start);
            const end = @min(r.last(), self.bounds.end);
            r.dest = r.dest[@intCast(start - r.start)..][0..@intCast(end - start + 1)];
            r.start = start;
            return r;
        }
        return null;
    }

    fn copyTo(self: Span, dest: Span) void {
        var src = self.slice(dest.bounds.start, dest.bounds.end);
        var out = RangeOutput.init(dest);
        var pos = dest.bounds.start;
        while (src.pop()) |r| {
            if (r.last() < pos) continue;
            out.writer.writeAll(r.dest[@intCast(pos - r.start)..]) catch unreachable;
            if (r.last() == dest.bounds.end) break;
            pos = r.last() + 1;
        }
        out.finish() catch unreachable;
    }
};

const Batch = struct {
    allocator: std.mem.Allocator,
    io: Io,
    source: Source,
    session: ?*Download = null,

    fn run(self: Batch, ranges: []const Range, concurrency: usize) !void {
        if (concurrency == 0) return error.InvalidConcurrency;
        var count: usize = 0;
        var ordered = true;
        var prev: ?*const Range = null;
        for (ranges) |*r| {
            if (r.dest.len == 0) continue;
            if (r.dest.len - 1 > std.math.maxInt(u64) - r.start) return error.InvalidRange;
            if (prev) |p| ordered = ordered and !Range.less({}, r.*, p.*);
            prev = r;
            count += 1;
        }
        if (count == 0) return;
        const owned = if (ordered and count == ranges.len) null else try self.allocator.alloc(Range, count);
        defer if (owned) |items| self.allocator.free(items);
        if (owned) |items| {
            var n: usize = 0;
            for (ranges) |r| {
                if (r.dest.len == 0) continue;
                items[n] = r;
                n += 1;
            }
            if (!ordered) std.mem.sort(Range, items, {}, Range.less);
        }
        const sorted: []const Range = owned orelse ranges;
        const first = rangeRun(sorted);
        if (first.len == count) return self.readRun(sorted, first.last);
        var workers: usize = 1;
        var i = first.len;
        while (workers < concurrency and i < count) : (workers += 1)
            i += rangeRun(sorted[i..]).len;
        var index: std.atomic.Value(usize) = .init(0);
        try concurrent.runWorkers(self.allocator, self.io, workers, readRuns, .{ self, sorted, &index });
    }

    fn rangeRun(ranges: []const Range) struct { len: usize, last: u64 } {
        var last = ranges[0].last();
        for (ranges[1..], 1..) |r, i| {
            if (r.start > last +| 1 or !hashing.eql(ranges[0].id, r.id)) return .{ .len = i, .last = last };
            last = @max(last, r.last());
        }
        return .{ .len = ranges.len, .last = last };
    }

    fn readRuns(self: Batch, ranges: []const Range, index: *std.atomic.Value(usize)) !void {
        var start = index.load(.monotonic);
        while (start < ranges.len) {
            const group = rangeRun(ranges[start..]);
            const end = start + group.len;
            if (index.cmpxchgStrong(start, end, .monotonic, .monotonic)) |other| {
                start = other;
                continue;
            }
            try self.readRun(ranges[start..end], group.last);
            start = index.load(.monotonic);
        }
    }

    fn readRun(self: Batch, ranges: []const Range, last: u64) !void {
        const span = Span.init(ranges, last);
        if (self.session) |session| {
            var req: Request = .{ .pending = span };
            return session.execute(&req);
        }
        var out = RangeOutput.init(span);
        try self.source.read(span.id(), span.bounds, &out.writer);
        try out.finish();
    }
};

const RangeOutput = struct {
    writer: std.Io.Writer,
    start: u64,
    remaining: Span,

    fn init(span: Span) RangeOutput {
        var remaining = span;
        const first = remaining.pop().?;
        return .{
            .writer = .{
                .buffer = first.dest,
                .vtable = &.{ .drain = drain, .flush = Io.Writer.noopFlush, .rebase = rebase },
            },
            .start = first.start,
            .remaining = remaining,
        };
    }

    fn finish(self: *RangeOutput) !void {
        if (self.writer.end != self.writer.buffer.len or self.advance()) return error.SizeMismatch;
    }

    /// Copy the covered prefix from the last full destination and expose only the missing suffix.
    fn advance(self: *RangeOutput) bool {
        const w = &self.writer;
        while (self.remaining.pop()) |r| {
            const covered = w.buffer[@intCast(r.start - self.start)..];
            const n = @min(r.dest.len, covered.len);
            @memcpy(r.dest[0..n], covered[0..n]);
            if (n == r.dest.len) continue;
            self.start = r.start;
            w.buffer = r.dest;
            w.end = n;
            return true;
        }
        return false;
    }

    // Each destination is fixed. Only a full one can give way to the next.
    fn rebase(w: *Io.Writer, preserve: usize, capacity: usize) Io.Writer.Error!void {
        const self: *RangeOutput = @alignCast(@fieldParentPtr("writer", w));
        if (preserve != 0 or w.end != w.buffer.len or !self.advance() or w.unusedCapacityLen() < capacity)
            return error.WriteFailed;
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *RangeOutput = @alignCast(@fieldParentPtr("writer", w));
        for (data, 0..) |part, i| {
            if (part.len == 0 or (i == data.len - 1 and splat == 0)) continue;
            if (w.end == w.buffer.len and !self.advance()) return error.WriteFailed;
            const n = @min(w.buffer.len - w.end, part.len);
            @memcpy(w.buffer[w.end..][0..n], part[0..n]);
            w.end += n;
            return n;
        }
        return 0;
    }
};
