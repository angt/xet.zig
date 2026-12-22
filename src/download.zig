//! Shared range reads for one immutable, caller-authorized namespace.
//! The session coordinates active requests. Retention belongs to the source.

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

    /// Writes one inclusive interval. The caller owns and flushes the writer.
    pub fn read(self: Source, id: hashing.Hash, range: ByteRange, writer: *Io.Writer) !void {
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

/// Reads `dest.len` bytes from `start`. Batched reads skip empty destinations.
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

/// Fills exactly `dest.len` bytes. Clamp at EOF and use disjoint destinations for
/// concurrent calls. An error may leave partial data.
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
    while (try self.schedule(req, true)) |work| {
        var op = work;
        try op.run();
    }
}

/// A contiguous run of ranges for one file. Keep the descriptors and buffers alive
/// until all issued operations have finished.
pub const Request = struct {
    pending: ?Span,
    /// Joining a middle interval leaves two holes. Drain the prefix first.
    tail: ?Span = null,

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
                self.tail = span.slice(part.end + 1, span.bounds.end);
            }
            span.bounds.end = part.start - 1;
            self.pending = span;
        } else if (part.end != span.bounds.end) {
            self.pending = span.slice(part.end + 1, span.bounds.end);
        } else {
            self.pending = self.tail;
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

    /// Abandons an unstarted operation by reporting `error.Canceled`.
    pub fn deinit(self: *Operation) void {
        self.fail(error.Canceled);
    }

    fn release(self: *Operation, failure: ?anyerror) void {
        const d = self.session;
        const slot = self.slot;
        d.mutex.lockUncancelable(d.io);
        defer d.mutex.unlock(d.io);
        slot.state = .done;
        slot.failure = failure;
        if (slot.readers != 0) {
            slot.ready.broadcast(d.io);
            while (slot.readers != 0) slot.ready.waitUncancelable(d.io, &d.mutex);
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

    /// Pin before unlocking so the producer cannot release its buffers during dispatch.
    fn join(slot: *Slot, d: *Download, dest: Span, extra: ?Operation) !bool {
        slot.readers += 1;
        var op = extra orelse return slot.wait(d, dest);
        d.mutex.unlock(d.io);
        var task = d.io.concurrent(Operation.run, .{&op}) catch null;
        d.mutex.lockUncancelable(d.io);
        const result = slot.wait(d, dest);
        d.mutex.unlock(d.io);
        defer d.mutex.lockUncancelable(d.io);
        const joined = result catch |err| {
            if (task) |*t| t.cancel(d.io) catch {} else op.deinit();
            return err;
        };
        if (task) |*t| try t.await(d.io) else try op.run();
        return joined;
    }

    fn wait(slot: *Slot, d: *Download, dest: Span) !bool {
        defer {
            slot.readers -= 1;
            if (slot.readers == 0 and slot.state == .done) slot.ready.signal(d.io);
        }
        while (slot.state == .reading) try slot.ready.wait(d.io, &d.mutex);
        if (slot.failure) |err| {
            if (err == error.Canceled) return false;
            return err;
        }
        d.mutex.unlock(d.io);
        defer d.mutex.lockUncancelable(d.io);
        slot.span.copyTo(dest);
        return true;
    }
};

/// May wait for capacity or an overlapping read. Null means no more work to issue.
/// Earlier operations can still be running. Discard the request on failure and join
/// all issued work before releasing buffers.
pub fn next(self: *Download, req: *Request) !?Operation {
    return self.schedule(req, false);
}

fn schedule(self: *Download, req: *Request, comptime dispatch: bool) !?Operation {
    if (req.pending == null) return null;
    try self.mutex.lock(self.io);
    defer self.mutex.unlock(self.io);
    while (req.pending) |span| {
        const start = span.bounds.start;
        var last = span.bounds.end;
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
                    if (b.start <= start and (!dispatch or b.end >= last or multiple)) break;
                },
            }
        }
        if (overlap) |slot| {
            const b = slot.span.bounds;
            if (b.start <= start or b.end >= last or req.tail == null) {
                const shared = span.slice(@max(b.start, start), @min(b.end, last));
                const extra = if (dispatch and !multiple and free != null)
                    self.edge(req, free.?, shared.bounds)
                else
                    null;
                if (try slot.join(self, shared, extra)) req.remove(shared.bounds);
                continue;
            }
            last = b.start - 1;
        }
        last = @min(last, start +| (self.max_bytes - 1));
        const len = last - start + 1;
        if (free == null or len > self.max_bytes - self.in_flight) {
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

fn claim(self: *Download, req: *Request, slot: *Slot, span: Span) Operation {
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
