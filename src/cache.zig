//! Pin decoded Xorb runs for active readers. Only a verified file can be
//! looked up directly by ID. Scope entries to one store and permission set.

const std = @import("std");
const Compute = @import("compute.zig");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Cache = @This();
const hashing = @import("hash.zig");
const Hash = hashing.Hash;
const stream = @import("stream.zig");
const recon = @import("recon.zig");
const concurrent = @import("concurrent.zig");
const verify = @import("verify.zig");
const xorb = @import("xorb.zig");
const constants = @import("constants.zig");

/// Admission limits for decoded runs. Both limits must be positive.
pub const Options = struct {
    /// Budget for decoded bytes and frame offsets, including in-flight reservations.
    /// Metadata and worker scratch are separate.
    max_bytes: usize = constants.max_xorb_size + constants.max_xorb_chunks * @sizeOf(u64),
    /// Maximum resident runs. Also bounds the index and terms per admitted plan.
    max_entries: usize = 1024,
    /// When false, the last release drops the run. Overlapping readers can still share
    /// it.
    retain: bool = true,
};

/// Current reservations and cumulative lookup counters for this cache.
pub const Stats = struct {
    bytes: usize = 0,
    entries: usize = 0,
    /// Verified file slices found, counted per run.
    file_hits: u64 = 0,
    /// Plan terms served by existing runs, including pending fills.
    xorb_hits: u64 = 0,
    /// Pins acquired while a run was still being filled.
    joins: u64 = 0,
    evictions: u64 = 0,
    /// Reservations that could not evict enough idle data because other entries were pinned.
    bypasses: u64 = 0,
};

allocator: Allocator,
io: Io,
options: Options,
mutex: Io.Mutex = .init,
buckets: []Bucket,
idle: std.DoublyLinkedList = .{},
counters: Stats = .{},
extra_aliases: usize = 0,

const Bucket = struct {
    xorbs: ?*Entry = null,
    files: FileIndex = .{},

    fn find(b: *const Bucket, term: recon.Term) ?*Entry {
        var it = b.xorbs;
        while (it) |e| : (it = e.next_xorb) {
            if (!e.failed and recon.RangeSet(recon.Term).contains(&e.term, &term)) return e;
        }
        return null;
    }
};

const FileIndex = std.Treap(*const Alias, Alias.order);

const Alias = struct {
    id: Hash,
    offset: u64,
    size: u64,
    start: usize,
    len: usize,
    entry: *Entry,
    node: FileIndex.Node = undefined,
    next_entry: ?*Alias = null,

    fn order(a: *const Alias, b: *const Alias) std.math.Order {
        if (a.offset != b.offset) return std.math.order(a.offset, b.offset);
        if (a.entry != b.entry) return std.math.order(@intFromPtr(a.entry), @intFromPtr(b.entry));
        return std.mem.order(u8, &a.id, &b.id);
    }

    fn atOrBefore(index: *FileIndex, offset: u64) ?*FileIndex.Node {
        var it = index.root;
        var found: ?*FileIndex.Node = null;
        while (it) |n| {
            const fits_start = n.key.offset <= offset;
            if (fits_start) found = n;
            it = n.children[@intFromBool(fits_start)];
        }
        return found;
    }
};

const Entry = struct {
    term: recon.Term,
    first: Alias = undefined,
    aliases: ?*Alias = null,
    pending: ?*Part,
    ready: Io.Condition = .init,
    failed: bool = false,
    refs: usize = 1,
    inline_ends: [2]u64 = undefined,
    storage: []align(@alignOf(u64)) u8 = &.{},
    next_xorb: ?*Entry,
    node: std.DoublyLinkedList.Node = .{},

    fn attach(e: *Entry, c: *Cache, file: Alias) void {
        const files = &c.bucketAt(file.id, 0).files;
        var position = files.getEntryFor(&file);
        if (position.node != null) return;
        const node = if (e.aliases == null) &e.first else node: {
            if (!c.options.retain or c.extra_aliases == c.options.max_entries) return;
            const extra = c.allocator.create(Alias) catch return;
            c.extra_aliases += 1;
            break :node extra;
        };
        node.* = file;
        node.next_entry = e.aliases;
        e.aliases = node;
        position.key = node;
        position.set(&node.node);
    }

    fn allocate(e: *Entry, a: Allocator) !void {
        // Keep short runs inline so page-sized payloads stay page-sized.
        const size = if (e.term.range.end - e.term.range.start <= e.inline_ends.len) e.term.unpacked_length else charge(e.term);
        e.storage = try a.alignedAlloc(u8, .of(u64), size);
    }

    fn ends(e: *Entry) []u64 {
        const n = e.storage.len - e.term.unpacked_length;
        if (n == 0) return e.inline_ends[0 .. e.term.range.end - e.term.range.start];
        return std.mem.bytesAsSlice(u64, e.storage[0..n]);
    }

    fn data(e: *const Entry) []u8 {
        return e.storage[e.storage.len - e.term.unpacked_length ..];
    }

    fn offset(e: *Entry, index: u32) usize {
        const n = index - e.term.range.start;
        return if (n == 0) 0 else @intCast(e.ends()[n - 1]);
    }

    fn location(e: *Entry) *const recon.Location {
        return e.pending.?.location;
    }

    fn less(_: void, a: *Entry, b: *Entry) bool {
        if (a.location() != b.location()) return @intFromPtr(a.location()) < @intFromPtr(b.location());
        return a.term.range.start < b.term.range.start;
    }

    // Runs arrive in frame order. The furthest run still covers any overlap.
    fn decode(e: *Entry, decoder: *xorb.Decoder, base: u32, previous: ?*Entry) !void {
        const range = e.term.range;
        const cursor = if (previous) |p| p.term.range.end else base;
        var writer: Io.Writer = .fixed(e.data());
        var offsets = e.ends();
        if (range.start < cursor) {
            const p = previous.?;
            const end = @min(cursor, range.end);
            const start = p.offset(range.start);
            writer.writeAll(p.data()[start..p.offset(end)]) catch return error.SizeMismatch;
            const count = end - range.start;
            const first = range.start - p.term.range.start;
            for (offsets[0..count], p.ends()[first..][0..count]) |*dst, pos| dst.* = pos - start;
            offsets = offsets[count..];
        }
        if (range.end > cursor) {
            const prefix = writer.end;
            _ = decoder.decode(range.start -| cursor, range.end - cursor, &writer, .{ .ends = offsets }) catch |err|
                return if (err == error.WriteFailed) error.SizeMismatch else err;
            if (prefix != 0) for (offsets) |*pos| {
                pos.* += prefix;
            };
        }
        if (writer.end != writer.buffer.len) return error.SizeMismatch;
    }

    // A cached subrange can start at any frame. Rebase one group at a time.
    fn verifyRange(e: *Entry, v: *verify.Verifier, cpu: Compute, first: usize, last: usize) !void {
        const limits = e.ends();
        var pos = if (first == 0) 0 else limits[first - 1];
        var i = first;
        while (i < last) {
            var offsets: [verify.frame_group]u64 = undefined;
            const group = offsets[0..@min(offsets.len, last - i)];
            for (group, limits[i..][0..group.len]) |*dst, end| dst.* = end - pos;
            i += group.len;
            try v.updateFrames(cpu, e.data()[@intCast(pos)..@intCast(limits[i - 1])], group);
            pos = limits[i - 1];
        }
    }

    fn slice(e: *Entry, term: recon.Term) []const u8 {
        return e.data()[e.offset(term.range.start)..e.offset(term.range.end)];
    }
};

/// Creates an empty cache. Use the client's `std.Io` and keep the cache at a stable
/// address. Sharing a cache or using `window > 1` requires a thread-safe allocator.
pub fn init(allocator: Allocator, io: Io, opts: Options) !Cache {
    if (opts.max_entries == 0 or opts.max_bytes == 0) return error.InvalidOptions;
    const buckets = try allocator.alloc(Bucket, opts.max_entries);
    @memset(buckets, .{});
    return .{ .allocator = allocator, .io = io, .options = opts, .buckets = buckets };
}

/// Release all borrowers and finish all calls first.
pub fn deinit(c: *Cache) void {
    while (c.evict()) {}
    std.debug.assert(c.counters.entries == 0 and c.extra_aliases == 0);
    c.allocator.free(c.buckets);
    c.* = undefined;
}

/// Returns a consistent snapshot of usage and counters.
pub fn stats(c: *Cache) Stats {
    c.mutex.lockUncancelable(c.io);
    defer c.mutex.unlock(c.io);
    return c.counters;
}

/// A verified file slice. The backing run cannot be evicted until release.
pub const View = struct {
    bytes: []const u8,
    file_size: u64,
    cache: *Cache,
    entry: *Entry,

    /// Releases the pin and invalidates the borrowed bytes.
    pub fn release(v: *View) void {
        releaseAll(v[0..1]);
    }

    /// Releases a batch of live views from the same cache under one lock.
    pub fn releaseAll(views: []View) void {
        if (views.len == 0) return;
        const c = views[0].cache;
        c.mutex.lockUncancelable(c.io);
        defer c.mutex.unlock(c.io);
        for (views) |*v| {
            std.debug.assert(v.cache == c);
            c.unpin(v.entry);
            v.* = undefined;
        }
    }
};

/// Borrows a complete file or one inclusive range covered by a single checked run.
/// Joins a matching fill. A miss or a failed fill returns null.
pub fn get(c: *Cache, id: Hash, range: ?stream.ByteRange) !?View {
    return c.find(id, range, null);
}

/// Borrows whole files until the first miss or multi-run file. Provide at least one
/// view slot per ID. Release the returned prefix with `View.releaseAll`.
pub fn getPrefix(c: *Cache, ids: []const Hash, views: []View) ![]View {
    return c.borrowPrefix(ids, views, .join);
}

/// Like getPrefix, but stop before a pending fill so other work can start.
pub fn getReadyPrefix(c: *Cache, ids: []const Hash, views: []View) ![]View {
    return c.borrowPrefix(ids, views, .stop);
}

const Pending = enum { join, stop };

fn borrowPrefix(c: *Cache, ids: []const Hash, views: []View, pending: Pending) ![]View {
    std.debug.assert(ids.len <= views.len);
    if (ids.len == 0) return views[0..0];
    try c.mutex.lock(c.io);
    defer c.mutex.unlock(c.io);
    var n: usize = 0;
    errdefer for (views[0..n]) |v| c.unpin(v.entry);
    for (ids) |id| {
        views[n] = try c.findLocked(id, null, null, pending) orelse break;
        n += 1;
    }
    return views[0..n];
}

/// A pinned, nonempty interval in file order. Release once after the last I/O completes.
/// A single run needs no allocation for descriptors.
pub const Read = struct {
    cache: *Cache,
    len: u64 = 0,
    /// Bytes borrowed from runs already present or being filled.
    reused: u64 = 0,
    /// True when checked against the file ID, including hits on verified subranges.
    verified: bool,
    first: Segment = undefined,
    many: std.MultiArrayList(Segment) = .empty,

    const Segment = struct { bytes: []const u8, entry: *Entry };

    /// Returns a vector for `std.Io.Writer.writeVecAll`. Keep this value at a stable
    /// address until the last consumer finishes.
    pub fn buffers(r: *Read) [][]const u8 {
        if (r.many.len != 0) return r.many.items(.bytes);
        return (&r.first.bytes)[0..1];
    }

    /// Releases every pin and any vector storage. Invalidates all borrowed slices.
    pub fn release(r: *Read) void {
        const c = r.cache;
        c.mutex.lockUncancelable(c.io);
        if (r.many.len == 0) {
            c.unpin(r.first.entry);
        } else {
            for (r.many.items(.entry)) |e| c.unpin(e);
        }
        c.mutex.unlock(c.io);
        r.many.deinit(c.allocator);
        r.* = undefined;
    }

    fn append(r: *Read, entry: *Entry, bytes: []const u8) !void {
        const segment: Segment = .{ .entry = entry, .bytes = bytes };
        if (r.len == 0) {
            r.first = segment;
        } else {
            const a = r.cache.allocator;
            if (r.many.len == 0) {
                try r.many.ensureTotalCapacity(a, 2);
                r.many.appendAssumeCapacity(r.first);
            }
            try r.many.append(a, segment);
        }
        r.len += bytes.len;
    }

    /// Pass a null slot for ranges. For whole files an empty slot can take
    /// ownership of a single verified run. Consumes the read on all paths.
    pub fn writeOrLend(r: *Read, sink: *Io.Writer, view: ?*?View) !u64 {
        if (view) |slot| {
            if (r.verified and r.many.len == 0) {
                std.debug.assert(slot.* == null);
                slot.* = .{ .bytes = r.first.bytes, .entry = r.first.entry, .file_size = r.len, .cache = r.cache };
                defer r.* = undefined;
                return r.len;
            }
        }
        return r.write(sink);
    }

    /// Writes all buffers and releases this read, including on failure.
    pub fn write(r: *Read, sink: *Io.Writer) !u64 {
        defer r.release();
        if (r.many.len == 0) try sink.writeAll(r.first.bytes) else try sink.writeVecAll(r.buffers());
        return r.len;
    }
};

/// Borrows the entire verified interval, including across Xorb boundaries.
/// A miss releases any pins already acquired and returns null.
pub fn borrow(c: *Cache, id: Hash, range: ?stream.ByteRange) !?Read {
    var cursor: Cursor = .{};
    const first = try c.find(id, range, &cursor) orelse return null;
    var result: Read = .{
        .cache = c,
        .verified = true,
        .len = first.bytes.len,
        .first = .{ .entry = first.entry, .bytes = first.bytes },
    };
    const start = if (range) |r| r.start else 0;
    const end = if (range) |r| @min(r.end +| 1, first.file_size) else first.file_size;
    result.reused = end - start;
    if (start + result.len == end) return result;
    defer if (start + result.len < end) result.release();
    try c.mutex.lock(c.io);
    defer c.mutex.unlock(c.io);
    while (start + result.len < end) {
        const rest: stream.ByteRange = .{ .start = start + result.len, .end = end - 1 };
        const next = try c.findLocked(id, rest, &cursor, .join) orelse return null;
        errdefer c.unpin(next.entry);
        try result.append(next.entry, next.bytes);
    }
    return result;
}

/// Pins the entire interval before the first write, so a miss leaves the sink untouched.
pub fn write(c: *Cache, id: Hash, range: ?stream.ByteRange, sink: *Io.Writer) !?u64 {
    var result = try c.borrow(id, range) orelse return null;
    return try result.write(sink);
}

fn find(c: *Cache, id: Hash, range: ?stream.ByteRange, cursor: ?*Cursor) !?View {
    if (range) |r| _ = try stream.rangeLength(r);
    try c.mutex.lock(c.io);
    defer c.mutex.unlock(c.io);
    return c.findLocked(id, range, cursor, .join);
}

/// The previous run stays pinned while a vector is being assembled.
const Cursor = struct {
    last: ?*FileIndex.Node = null,

    fn next(cursor: Cursor, id: Hash, start: u64) ?*FileIndex.Node {
        const last = cursor.last orelse return null;
        const node = last.next() orelse return null;
        const f = node.key;
        if (f.offset != start or f.entry.failed or !hashing.eql(f.id, id)) return null;
        return node;
    }
};

/// A cursor accepts a prefix. A standalone view must cover the entire range.
fn findLocked(c: *Cache, id: Hash, range: ?stream.ByteRange, cursor: ?*Cursor, pending: Pending) !?View {
    const start = if (range) |r| r.start else 0;
    var it = if (cursor) |p| p.next(id, start) else null;
    if (it == null) it = Alias.atOrBefore(&c.bucketAt(id, 0).files, start);
    while (it) |node| : (it = node.prev()) {
        const f = node.key;
        const e = f.entry;
        if (e.failed or !hashing.eql(f.id, id)) continue;
        const end = if (range) |r| @min(r.end +| 1, f.size) else f.size;
        const limit = f.offset + f.len;
        if (start >= end or start >= limit or (cursor == null and end > limit)) continue;
        if (pending == .stop and e.pending != null) return null;
        c.pin(e);
        errdefer c.unpin(e);
        while (e.pending != null) try e.ready.wait(c.io, &c.mutex);
        if (e.failed) {
            c.unpin(e);
            return null;
        }
        if (cursor) |p| p.last = node;
        c.counters.file_hits += 1;
        const relative: usize = @intCast(start - f.offset);
        const n: usize = @intCast(@min(end, limit) - start);
        return .{ .bytes = e.data()[f.start + relative ..][0..n], .file_size = f.size, .cache = c, .entry = e };
    }
    return null;
}

fn bucketAt(c: *Cache, id: Hash, offset: usize) *Bucket {
    const key = std.mem.readInt(usize, id[0..@sizeOf(usize)], .little);
    return &c.buckets[(key +% offset) % c.buckets.len];
}

/// Spread single chunks from a packed Xorb across buckets. A longer run can
/// cover any of them, so it stays in the Xorb's home bucket.
fn runBucket(c: *Cache, term: recon.Term) *Bucket {
    return c.bucketAt(term.hash, if (term.range.end - term.range.start == 1) term.range.start else 0);
}

fn findRun(c: *Cache, term: recon.Term) ?*Entry {
    const home = c.bucketAt(term.hash, 0);
    const bucket = c.runBucket(term);
    return home.find(term) orelse if (bucket != home) bucket.find(term) else null;
}

// At the first eviction, put upcoming hits behind unrelated idle runs.
// Visit the nearest last so it survives even when only one run can stay.
fn prefer(c: *Cache, terms: []const recon.Term) void {
    var i = terms.len;
    while (i != 0) {
        i -= 1;
        const e = c.findRun(terms[i]) orelse continue;
        if (e.refs != 0 or c.idle.last == &e.node) continue;
        c.idle.remove(&e.node);
        c.idle.append(&e.node);
    }
}

fn pin(c: *Cache, e: *Entry) void {
    if (e.refs == 0) c.idle.remove(&e.node);
    if (e.pending != null) c.counters.joins += 1;
    e.refs += 1;
}

fn unpin(c: *Cache, e: *Entry) void {
    e.refs -= 1;
    if (e.refs != 0) return;
    if (e.failed or !c.options.retain) return c.destroy(e);
    c.idle.append(&e.node);
}

fn destroy(c: *Cache, e: *Entry) void {
    var link = &c.runBucket(e.term).xorbs;
    while (link.* != e) link = &link.*.?.next_xorb;
    link.* = e.next_xorb;
    while (e.aliases) |f| {
        e.aliases = f.next_entry;
        var position = c.bucketAt(f.id, 0).files.getEntryForExisting(&f.node);
        position.set(null);
        if (f != &e.first) {
            c.allocator.destroy(f);
            c.extra_aliases -= 1;
        }
    }
    c.counters.entries -= 1;
    c.counters.bytes -= charge(e.term);
    c.allocator.free(e.storage);
    c.allocator.destroy(e);
}

fn evict(c: *Cache) bool {
    const node = c.idle.popFirst() orelse return false;
    c.destroy(@alignCast(@fieldParentPtr("node", node)));
    c.counters.evictions += 1;
    return true;
}

fn charge(term: recon.Term) usize {
    return term.unpacked_length + @as(usize, term.range.end - term.range.start) * @sizeOf(u64);
}

const Part = struct {
    entry: *Entry,
    location: *const recon.Location = undefined,
    producer: ?*Batch = null,
    repeated: bool = false,
    nodes: []hashing.Node = &.{},
};

/// Reserve a plan in one critical section. Dependencies always point to older batches.
const Batch = struct {
    cache: *Cache,
    parts: []Part,
    count: usize = 0,
    verifier: ?*verify.Verifier = null,
    compute: ?Compute = null,
    joined: bool = false,
    next: std.atomic.Value(usize) = .init(0),

    fn reserve(b: *Batch, terms: []const recon.Term, root: ?Hash, length: u64) !bool {
        const c = b.cache;
        try c.mutex.lock(c.io);
        defer c.mutex.unlock(c.io);
        var offset: u64 = 0;
        var pressured = false;
        for (terms, b.parts) |term, *part| {
            if (c.findRun(term)) |e| {
                c.pin(e);
                c.counters.xorb_hits += 1;
                if (e.pending != null and e.pending.?.producer == b) {
                    if (root != null) e.pending.?.repeated = true;
                } else {
                    b.joined = true;
                }
                part.* = .{ .entry = e };
            } else {
                const size = charge(term);
                while (c.counters.entries == c.options.max_entries or size > c.options.max_bytes - c.counters.bytes) {
                    if (!pressured) {
                        c.prefer(terms[b.count + 1 ..]);
                        pressured = true;
                    }
                    if (!c.evict()) {
                        c.counters.bypasses += 1;
                        return false;
                    }
                }
                const bucket = c.runBucket(term);
                const e = try c.allocator.create(Entry);
                e.* = .{
                    .term = term,
                    .pending = part,
                    .next_xorb = bucket.xorbs,
                };
                bucket.xorbs = e;
                if (root) |id| e.attach(c, .{
                    .id = id,
                    .offset = offset,
                    .size = length,
                    .start = 0,
                    .len = term.unpacked_length,
                    .entry = e,
                });
                c.counters.entries += 1;
                c.counters.bytes += size;
                part.* = .{ .entry = e, .producer = b };
            }
            b.count += 1;
            offset += term.unpacked_length;
        }
        return true;
    }

    fn load(b: *Batch, opener: stream.Opener, misses: []const *Entry) !void {
        const a = b.cache.allocator;
        while (true) {
            const i = b.next.fetchAdd(1, .monotonic);
            if (i >= misses.len) return;
            const loc = misses[i].location();
            if (i != 0 and misses[i - 1].location() == loc) continue;
            const single = i + 1 == misses.len or misses[i + 1].location() != loc;
            const reader = try opener.open(.{ .hash = loc.hash, .url = loc.url, .byte_range = loc.byte_range });
            defer opener.close(reader);
            var decoder: xorb.Decoder = .{ .allocator = a, .source = reader };
            defer decoder.clearAndFree();
            const base = if (loc.byte_range == null) 0 else loc.range.start;
            var previous: ?*Entry = null;
            for (misses[i..]) |e| {
                if (e.location() != loc) break;
                const part = e.pending.?;
                const term = e.term;
                try e.allocate(a);
                const ends = e.ends();
                const pipeline = single and b.compute != null and term.unpacked_length >= verify.parallel_threshold and loc.byte_range != null;
                const prehash = b.compute != null and b.count > 1 and ends.len > 1;
                if (b.verifier == null and (pipeline or part.repeated or prehash))
                    part.nodes = try a.alloc(hashing.Node, ends.len);
                if (pipeline) {
                    var writer: Io.Writer = .fixed(e.data());
                    if (b.verifier) |verifier| {
                        try concurrent.streamFrames(a, b.compute.?, opener, term, loc.*, reader, &writer, verifier, .{ .ends = ends });
                    } else {
                        try concurrent.streamFrames(a, b.compute.?, opener, term, loc.*, reader, &writer, part.nodes, .{ .ends = ends });
                    }
                    break;
                }
                e.decode(&decoder, base, previous) catch |err|
                    return if (err == error.ReadFailed) opener.readError(reader, err) else err;
                if (previous == null or term.range.end > previous.?.term.range.end) previous = e;
                if (part.nodes.len != 0)
                    try verify.Verifier.prepareFrames(if (part.repeated or !single) b.compute else null, e.data(), ends, part.nodes);
            }
        }
    }

    fn wait(b: *Batch) !bool {
        const c = b.cache;
        try c.mutex.lock(c.io);
        defer c.mutex.unlock(c.io);
        for (b.parts) |part| {
            const e = part.entry;
            while (e.pending != null and e.pending.?.producer != b) try e.ready.wait(c.io, &c.mutex);
            if (e.failed) return false;
        }
        return true;
    }

    fn publish(b: *Batch, terms: []const recon.Term, root: ?Hash, length: u64) void {
        const c = b.cache;
        c.mutex.lockUncancelable(c.io);
        defer c.mutex.unlock(c.io);
        var offset: u64 = 0;
        for (b.parts, terms) |part, term| {
            const e = part.entry;
            if (part.producer != null) {
                e.pending = null;
                e.ready.broadcast(c.io);
            }
            if (root) |id| {
                if (part.producer == null) e.attach(c, .{
                    .id = id,
                    .offset = offset,
                    .size = length,
                    .start = e.offset(term.range.start),
                    .len = term.unpacked_length,
                    .entry = e,
                });
            }
            offset += term.unpacked_length;
        }
    }

    const Outcome = enum { release, invalidate, transfer };

    fn release(b: *Batch, outcome: Outcome) void {
        const c = b.cache;
        for (b.parts[0..b.count]) |part| c.allocator.free(part.nodes);
        if (outcome == .transfer) return;
        c.mutex.lockUncancelable(c.io);
        defer c.mutex.unlock(c.io);
        for (b.parts[0..b.count]) |part| {
            const e = part.entry;
            if (outcome == .invalidate and e.pending == null and e.aliases == null) e.failed = true;
            if (part.producer != null and e.pending != null) {
                e.failed = true;
                e.pending = null;
                e.ready.broadcast(c.io);
            }
            c.unpin(e);
        }
    }
};

/// Internal HTTP batch helper for one complete file in a shared response.
/// Release the returned view. On null the stream is untouched and the caller must consume the interval.
/// Custom backends should use `borrowPlan` or `tryConsume`.
pub fn borrowOpened(
    c: *Cache,
    id: Hash,
    term: recon.Term,
    base: u32,
    decoder: *xorb.Decoder,
    chunks: ?*std.ArrayList(hashing.Node),
) !?View {
    if (base > term.range.start or term.range.start >= term.range.end) return error.InvalidRange;
    if (!c.fits(term)) return null;
    var parts = [_]Part{.{ .entry = undefined }};
    var b: Batch = .{ .cache = c, .parts = &parts };
    var outcome: Batch.Outcome = .release;
    defer b.release(outcome);
    if (!try b.reserve(&.{term}, id, term.unpacked_length) or parts[0].producer == null) return null;
    const e = parts[0].entry;
    try e.allocate(c.allocator);
    try e.decode(decoder, base, null);
    const data = e.data();
    if (term.range.end - term.range.start == 1) {
        const node = hashing.Node{ .hash = hashing.data(data), .size = data.len };
        if (!hashing.eql(try hashing.file(decoder.allocator, &.{node}), id)) return error.HashMismatch;
        if (chunks) |list| try list.append(decoder.allocator, node);
    } else {
        var verifier: verify.Verifier = .{ .allocator = decoder.allocator, .chunks = chunks };
        defer verifier.deinit();
        try e.verifyRange(&verifier, .{ .io = c.io, .lanes = 1 }, 0, e.ends().len);
        verifier.finish(id) catch |err| switch (err) {
            error.HashMismatch => try verifier.checkBytes(data, id),
            else => return err,
        };
    }
    b.publish(&.{term}, id, data.len);
    outcome = .transfer;
    return .{ .bytes = data, .file_size = data.len, .entry = e, .cache = c };
}

fn fits(c: *Cache, term: recon.Term) bool {
    return term.unpacked_length != 0 and term.fits(constants.max_xorb_size) and charge(term) <= c.options.max_bytes;
}

/// Options for `borrowPlan` and `tryConsume` with a `Download.File.Plan` and
/// `Download.File.Opener`.
pub const ReadOptions = struct {
    /// Runtime for parallel verification. Defaults to the cache runtime.
    compute: ?Compute = null,
    /// Maximum concurrent fills. Above one, both the cache and transfer allocators
    /// must be thread-safe. Verification uses the compute runtime independently.
    window: usize = 1,
    /// For whole-file plans, append the verified chunk sequence with the transfer
    /// allocator.
    chunks: ?*std.ArrayList(hashing.Node) = null,
};

/// Writes a cached or freshly decoded plan. Null requests streaming fallback and
/// leaves the writer untouched. The caller flushes the writer.
pub fn tryConsume(
    c: *Cache,
    a: Allocator,
    plan: *const recon.Plan,
    opener: stream.Opener,
    sink: *Io.Writer,
    opts: ReadOptions,
) !?u64 {
    var result = try c.borrowPlan(a, plan, opener, opts) orelse return null;
    return try result.write(sink);
}

/// Borrows an authorized plan's bytes, filling missing runs. Null requests streaming
/// fallback. Only a whole-file check allows future hits by file ID. The returned read
/// can outlive the plan and must be released once.
pub fn borrowPlan(
    c: *Cache,
    a: Allocator,
    plan: *const recon.Plan,
    opener: stream.Opener,
    opts: ReadOptions,
) !?Read {
    if (opts.window == 0) return error.InvalidConcurrency;
    if (plan.terms.len == 0 or plan.terms.len > c.options.max_entries) return null;
    var read = try recon.Prepared.init(a, plan);
    defer read.deinit();
    return c.borrowPrepared(&read, opener, opts);
}

/// The caller retains the locator if cache admission fails.
pub fn borrowPrepared(c: *Cache, read: *recon.Prepared, opener: stream.Opener, opts: ReadOptions) !?Read {
    const plan = &read.plan;
    const a = read.locator.allocator;
    const length = read.length;
    if (length == 0 or plan.terms.len > c.options.max_entries) return null;
    const bounds = read.bounds(true);
    var skip = bounds.skip;
    const terms = plan.terms[bounds.first..bounds.end];
    var budget = c.options.max_bytes;
    var held: recon.RangeSet(recon.Term) = .{};
    var cursor: usize = 0;
    for (terms) |*term| {
        if (!c.fits(term.*)) return null;
        if (held.find(term) != null) continue;
        budget = std.math.sub(usize, budget, charge(term.*)) catch return null;
        held.put(cursor, term);
        cursor = (cursor + 1) % held.items.len;
    }

    var local: [8]Part = undefined;
    const parts = if (terms.len <= local.len) local[0..terms.len] else try a.alloc(Part, terms.len);
    defer if (terms.len > local.len) a.free(parts);
    // A single fill verifies the resident bytes after decoding. This keeps
    // both allocators exclusive without disabling parallel hashing.
    const compute = opts.compute orelse Compute{ .io = c.io };
    var batch: Batch = .{
        .cache = c,
        .parts = parts,
        .compute = if (plan.file_hash != null and opts.window > 1) compute else null,
    };
    var outcome: Batch.Outcome = .release;
    defer batch.release(outcome);
    if (!try batch.reserve(terms, plan.file_hash, length)) return null;
    // Use the result's entry vector as the fill queue. Pins stay in file order.
    var result: Read = .{ .cache = c, .verified = plan.file_hash != null };
    const start = if (opts.chunks) |list| list.items.len else 0;
    defer if (outcome != .transfer) {
        result.many.deinit(c.allocator);
        if (opts.chunks) |list| list.shrinkRetainingCapacity(start);
    };
    if (parts.len > 1) try result.many.resize(c.allocator, parts.len);
    const entries = if (parts.len > 1) result.many.items(.entry) else (&result.first.entry)[0..1];
    var misses: usize = 0;
    var exact = true;
    for (parts, terms) |*part, term| {
        if (part.producer == null) continue;
        part.location = try read.location(term);
        if (!std.meta.eql(term.range, part.location.range)) exact = false;
        entries[misses] = part.entry;
        misses += 1;
    }
    var check: ?verify.Verifier = if (plan.file_hash != null) .{ .allocator = a, .chunks = opts.chunks } else null;
    defer if (check) |*v| v.deinit();
    if (batch.compute != null and parts.len == 1 and misses == 1 and
        length >= verify.parallel_threshold and parts[0].location.byte_range != null)
        batch.verifier = &check.?;
    if (misses != 0) {
        const source = if (plan.file_hash != null) opener.verified() else opener;
        const queue = entries[0..misses];
        // Exact duplicates already share a pin. Only wider grants can cover multiple misses.
        var groups = misses;
        if (!exact and misses > 1) {
            std.sort.heap(*Entry, queue, {}, Entry.less);
            for (queue[1..], queue[0 .. misses - 1]) |e, prev| {
                if (e.location() == prev.location()) groups -= 1;
            }
        }
        try concurrent.runWorkers(a, c.io, @min(opts.window, groups), Batch.load, .{ &batch, source, queue });
    }
    if (batch.joined and !try batch.wait()) return null;

    for (parts, terms) |part, term| {
        if (part.entry.slice(term).len != term.unpacked_length) {
            outcome = .invalidate;
            return null;
        }
    }
    if (plan.file_hash) |root| {
        const verifier = &check.?;
        if (batch.verifier == null) for (parts, terms) |part, term| {
            const e = part.entry;
            const first = term.range.start - e.term.range.start;
            const last = term.range.end - e.term.range.start;
            if (e.pending != null and e.pending.?.nodes.len != 0) {
                for (e.pending.?.nodes[first..last]) |node| try verifier.addNode(node);
            } else try e.verifyRange(verifier, compute, first, last);
        };
        verifier.finish(root) catch |err| {
            if (err != error.HashMismatch) return err;
            verifier.restart();
            for (parts, terms) |part, term| try verifier.update(part.entry.slice(term));
            verifier.finish(root) catch |retry| {
                if (retry != error.HashMismatch or !batch.joined) return retry;
                outcome = .invalidate;
                return null;
            };
        };
    }
    for (parts, terms, entries, result.buffers()) |part, term, *entry, *buffer| {
        const bytes = part.entry.slice(term)[@intCast(skip)..];
        const n: usize = @intCast(@min(bytes.len, length - result.len));
        entry.* = part.entry;
        buffer.* = bytes[0..n];
        result.len += n;
        if (part.producer == null) result.reused += n;
        skip = 0;
    }
    batch.publish(terms, plan.file_hash, length);
    outcome = .transfer;
    return result;
}

test "inline frame offsets keep the payload allocation exact and count against the budget" {
    const a = std.testing.allocator;
    var e = Entry{
        .term = .{ .hash = hashing.zero, .unpacked_length = 4096, .range = .{ .start = 7, .end = 8 } },
        .pending = null,
        .next_xorb = null,
    };
    for (1..4) |n| {
        e.term.range.end = 7 + @as(u32, @intCast(n));
        try e.allocate(a);
        defer a.free(e.storage);
        try std.testing.expectEqual(4096 + n * @sizeOf(u64), charge(e.term));
        try std.testing.expectEqual(if (n <= 2) 4096 else charge(e.term), e.storage.len);
        try std.testing.expectEqual(n, e.ends().len);
        for (e.ends(), 1..) |*end, i| end.* = 4096 * i / n;
        @memset(e.data(), 0);
        try std.testing.expectEqual(4096, e.slice(e.term).len);
    }
}
