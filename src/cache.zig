//! Decoded Xorb runs for one authorized store. Only checked file ranges get a file ID.

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Cache = @This();
const hashing = @import("hash.zig");
const Hash = hashing.Hash;
const stream = @import("stream.zig");
const recon = @import("recon.zig");
const concurrent = @import("concurrent.zig");
const verify = @import("verify.zig");
const constants = @import("constants.zig");

pub const Options = struct {
    /// Includes decoded bytes and their frame offsets, including in-flight reservations.
    max_bytes: usize = constants.max_xorb_size + constants.max_xorb_chunks * @sizeOf(u64),
    /// Also bounds the index and the number of independently pinned runs.
    max_entries: usize = 1024,
    /// Set to false to share only overlapping lifetimes.
    retain: bool = true,
};

pub const Stats = struct {
    bytes: usize = 0,
    entries: usize = 0,
    file_hits: u64 = 0,
    xorb_hits: u64 = 0,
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
    files: ?*Alias = null,
};

const Alias = struct {
    id: Hash,
    offset: u64,
    size: u64,
    start: usize,
    len: usize,
    entry: *Entry,
    next_file: ?*Alias = null,
    next_entry: ?*Alias = null,
};

const Entry = struct {
    term: recon.Term,
    first: Alias = undefined,
    aliases: ?*Alias = null,
    pending: ?*const Batch,
    ready: Io.Condition = .init,
    failed: bool = false,
    refs: usize = 1,
    data: []u8 = &.{},
    ends: []u64 = &.{},
    next_xorb: ?*Entry,
    node: std.DoublyLinkedList.Node = .{},

    fn attach(e: *Entry, c: *Cache, file: Alias) void {
        const node = if (e.aliases == null) &e.first else node: {
            if (!c.options.retain or c.extra_aliases == c.options.max_entries) return;
            var it = e.aliases;
            while (it) |f| : (it = f.next_entry) {
                if (f.offset == file.offset and hashing.eql(f.id, file.id)) return;
            }
            const extra = c.allocator.create(Alias) catch return;
            c.extra_aliases += 1;
            break :node extra;
        };
        const files = &c.bucket(file.id).files;
        node.* = file;
        node.next_entry = e.aliases;
        node.next_file = files.*;
        e.aliases = node;
        files.* = node;
    }

    fn allocate(e: *Entry, a: Allocator) !void {
        e.data = try a.alloc(u8, e.term.unpacked_length);
        e.ends = try a.alloc(u64, e.term.range.end - e.term.range.start);
    }

    fn offset(e: *const Entry, index: u32) usize {
        const n = index - e.term.range.start;
        return if (n == 0) 0 else @intCast(e.ends[n - 1]);
    }

    fn slice(e: *const Entry, term: recon.Term) []const u8 {
        return e.data[e.offset(term.range.start)..e.offset(term.range.end)];
    }
};

/// The allocator and Io must support concurrent use. Keep the cache at a stable address during use.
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

    pub fn release(v: *View) void {
        const c = v.cache;
        c.mutex.lockUncancelable(c.io);
        defer c.mutex.unlock(c.io);
        c.unpin(v.entry);
        v.* = undefined;
    }
};

/// Borrows a complete file or one inclusive range covered by a single checked run.
/// Joins a matching fill. A miss or a failed fill returns null.
pub fn get(c: *Cache, id: Hash, range: ?stream.ByteRange) !?View {
    return c.find(id, range, false);
}

/// Pins the entire interval before the first write, so a miss leaves the sink untouched.
pub fn write(c: *Cache, id: Hash, range: ?stream.ByteRange, sink: *Io.Writer) !?u64 {
    var first = try c.find(id, range, true) orelse return null;
    defer first.release();
    const size = first.file_size;
    const start = if (range) |r| r.start else 0;
    const end = if (range) |r| @min(r.end +| 1, size) else size;
    var rest: std.ArrayList(View) = .empty;
    defer {
        for (rest.items) |*view| view.release();
        rest.deinit(c.allocator);
    }
    var offset = start + first.bytes.len;
    while (offset < end) {
        try rest.ensureUnusedCapacity(c.allocator, 1);
        const view = try c.find(id, .{ .start = offset, .end = end - 1 }, true) orelse return null;
        rest.appendAssumeCapacity(view);
        offset += view.bytes.len;
    }
    try sink.writeAll(first.bytes);
    for (rest.items) |view| try sink.writeAll(view.bytes);
    return end - start;
}

fn find(c: *Cache, id: Hash, range: ?stream.ByteRange, prefix: bool) !?View {
    if (range) |r| _ = try stream.rangeLength(r);
    try c.mutex.lock(c.io);
    defer c.mutex.unlock(c.io);
    var it = c.bucket(id).files;
    while (it) |f| : (it = f.next_file) {
        const e = f.entry;
        if (e.failed or !hashing.eql(f.id, id)) continue;
        const start = if (range) |r| r.start else 0;
        const end = if (range) |r| @min(r.end +| 1, f.size) else f.size;
        const limit = f.offset + f.len;
        if (start >= end or start < f.offset or start >= limit or (!prefix and end > limit)) continue;
        c.pin(e);
        errdefer c.unpin(e);
        while (e.pending != null) try e.ready.wait(c.io, &c.mutex);
        if (e.failed) {
            c.unpin(e);
            return null;
        }
        c.counters.file_hits += 1;
        const relative: usize = @intCast(start - f.offset);
        const n: usize = @intCast(@min(end, limit) - start);
        return .{ .bytes = e.data[f.start + relative ..][0..n], .file_size = f.size, .cache = c, .entry = e };
    }
    return null;
}

fn bucket(c: *Cache, id: Hash) *Bucket {
    return &c.buckets[std.mem.readInt(usize, id[0..@sizeOf(usize)], .little) % c.buckets.len];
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
    var link = &c.bucket(e.term.hash).xorbs;
    while (link.* != e) link = &link.*.?.next_xorb;
    link.* = e.next_xorb;
    while (e.aliases) |f| {
        e.aliases = f.next_entry;
        var file = &c.bucket(f.id).files;
        while (file.* != f) file = &file.*.?.next_file;
        file.* = f.next_file;
        if (f != &e.first) {
            c.allocator.destroy(f);
            c.extra_aliases -= 1;
        }
    }
    c.counters.entries -= 1;
    c.counters.bytes -= charge(e.term);
    c.allocator.free(e.data);
    c.allocator.free(e.ends);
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
    location: ?recon.Location = null,
    owner: bool = false,
};

/// Reserve a plan in one critical section. Dependencies always point to older batches.
const Batch = struct {
    cache: *Cache,
    parts: []Part,
    count: usize = 0,
    verifier: ?*verify.Verifier = null,
    next: std.atomic.Value(usize) = .init(0),

    fn reserve(b: *Batch, terms: []const recon.Term, root: ?Hash, length: u64) !bool {
        const c = b.cache;
        try c.mutex.lock(c.io);
        defer c.mutex.unlock(c.io);
        var offset: u64 = 0;
        for (terms, b.parts) |term, *part| {
            const bucket_ = c.bucket(term.hash);
            var it = bucket_.xorbs;
            while (it) |e| : (it = e.next_xorb) {
                if (e.failed or e.term.range.start > term.range.start or e.term.range.end < term.range.end or
                    !hashing.eql(e.term.hash, term.hash)) continue;
                c.pin(e);
                c.counters.xorb_hits += 1;
                part.* = .{ .entry = e };
                break;
            } else {
                const size = charge(term);
                while (c.counters.entries == c.options.max_entries or size > c.options.max_bytes - c.counters.bytes) {
                    if (!c.evict()) {
                        c.counters.bypasses += 1;
                        return false;
                    }
                }
                const e = try c.allocator.create(Entry);
                e.* = .{
                    .term = term,
                    .pending = b,
                    .next_xorb = bucket_.xorbs,
                };
                bucket_.xorbs = e;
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
                part.entry = e;
                part.owner = true;
            }
            b.count += 1;
            offset += term.unpacked_length;
        }
        return true;
    }

    fn load(b: *Batch, opener: stream.Opener) !void {
        const a = b.cache.allocator;
        while (true) {
            const i = b.next.fetchAdd(1, .monotonic);
            if (i >= b.count) return;
            const part = b.parts[i];
            const loc = part.location orelse continue;
            const e = part.entry;
            const term = e.term;
            try e.allocate(a);
            const reader = try opener.open(.{ .hash = term.hash, .url = loc.url, .byte_range = loc.byte_range });
            defer opener.close(reader);
            var writer: Io.Writer = .fixed(e.data);
            if (b.verifier) |verifier| {
                try concurrent.streamFrames(a, b.cache.io, opener, term, loc, reader, &writer, verifier, e.ends);
                continue;
            }
            const n = recon.decodeLocatedFrames(a, term, loc, reader, &writer, e.ends) catch |err| switch (err) {
                error.ReadFailed => return opener.readError(reader, err),
                error.WriteFailed => return error.SizeMismatch,
                else => return err,
            };
            if (n != e.data.len or writer.end != e.data.len) return error.SizeMismatch;
        }
    }

    fn wait(b: *Batch) !bool {
        const c = b.cache;
        try c.mutex.lock(c.io);
        defer c.mutex.unlock(c.io);
        for (b.parts) |part| {
            const e = part.entry;
            while (e.pending != null and e.pending != b) try e.ready.wait(c.io, &c.mutex);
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
            if (e.pending == b) {
                e.pending = null;
                e.ready.broadcast(c.io);
            }
            if (root) |id| {
                if (!part.owner) e.attach(c, .{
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

    fn release(b: *Batch, invalidate: bool) void {
        const c = b.cache;
        c.mutex.lockUncancelable(c.io);
        defer c.mutex.unlock(c.io);
        for (b.parts[0..b.count]) |part| {
            const e = part.entry;
            if (invalidate and e.pending == null and e.aliases == null) e.failed = true;
            if (e.pending == b) {
                e.failed = true;
                e.pending = null;
                e.ready.broadcast(c.io);
            }
            c.unpin(e);
        }
    }
};

/// One complete file in a shared response. Returning false leaves the stream untouched.
/// The caller still consumes that interval so the next file sees the correct frame.
pub fn tryConsumeOpened(
    c: *Cache,
    a: Allocator,
    id: Hash,
    term: recon.Term,
    base: u32,
    reader: *Io.Reader,
    sink: *Io.Writer,
    chunks: ?*std.ArrayList(hashing.Node),
) !bool {
    if (base > term.range.start or term.range.start >= term.range.end) return error.InvalidRange;
    if (!c.fits(term)) return false;
    var parts = [_]Part{.{ .entry = undefined }};
    var b: Batch = .{ .cache = c, .parts = &parts };
    defer b.release(false);
    if (!try b.reserve(&.{term}, id, term.unpacked_length) or !parts[0].owner) return false;
    const e = parts[0].entry;
    try e.allocate(c.allocator);
    var out: Io.Writer = .fixed(e.data);
    const n = @import("xorb.zig").decodeFrames(a, reader, term.range.start - base, term.range.end - base, null, &out, e.ends) catch |err|
        return if (err == error.WriteFailed) error.SizeMismatch else err;
    if (n != e.data.len or out.end != e.data.len) return error.SizeMismatch;
    var verifier = verify.Verifier.initWith(a, null, null);
    defer verifier.deinit();
    verifier.chunks = chunks;
    try verifier.update(e.data);
    try verifier.finish(id);
    b.publish(&.{term}, id, n);
    try sink.writeAll(e.data);
    return true;
}

fn fits(c: *Cache, term: recon.Term) bool {
    return term.unpacked_length != 0 and term.unpacked_length <= constants.max_xorb_size and
        term.range.end - term.range.start <= constants.max_xorb_chunks and charge(term) <= c.options.max_bytes;
}

pub const ReadOptions = struct {
    window: usize = 1,
    chunks: ?*std.ArrayList(hashing.Node) = null,
};

/// Returns null before writing anything when the normal streaming path should take over.
/// Only whole-file plans publish a verified file alias. A partial plan still needs a grant.
pub fn tryConsume(
    c: *Cache,
    a: Allocator,
    plan: *const recon.Plan,
    opener: stream.Opener,
    sink: *Io.Writer,
    opts: ReadOptions,
) !?u64 {
    if (opts.window == 0) return error.InvalidConcurrency;
    if (plan.terms.len == 0 or plan.terms.len > c.options.max_entries) return null;
    var locator = recon.Locator.init(a, plan.locations);
    defer locator.deinit();
    const length = try plan.indexedLength(&locator);
    if (length == 0 or length > c.options.max_bytes) return null;
    var terms = plan.terms;
    var budget = c.options.max_bytes;
    var wanted = plan.offset_into_first_range + length;
    for (terms, 0..) |term, i| {
        if (!c.fits(term) or charge(term) > budget) return null;
        budget -= charge(term);
        if (wanted <= term.unpacked_length) {
            terms = terms[0 .. i + 1];
            break;
        }
        wanted -= term.unpacked_length;
    }

    var local: [8]Part = undefined;
    const parts = if (terms.len <= local.len) local[0..terms.len] else try a.alloc(Part, terms.len);
    defer if (terms.len > local.len) a.free(parts);
    var batch: Batch = .{ .cache = c, .parts = parts };
    for (parts, terms) |*part, term| part.location = try locator.find(term) orelse return error.MissingLocation;
    var invalidate = false;
    defer batch.release(invalidate);
    if (!try batch.reserve(terms, plan.file_hash, length)) return null;
    var misses: usize = 0;
    for (parts) |part| misses += @intFromBool(part.location != null);
    var verifier = verify.Verifier.initWith(a, null, null);
    defer verifier.deinit();
    verifier.chunks = opts.chunks;
    const start = if (opts.chunks) |list| list.items.len else 0;
    if (plan.file_hash != null and parts.len == 1 and misses == 1 and opts.window > 1 and
        length >= verify.parallel_threshold and parts[0].location.?.byte_range != null)
        batch.verifier = &verifier;
    if (misses != 0) {
        const source = if (plan.file_hash != null) opener.verified() else opener;
        try concurrent.runWorkers(a, c.io, @min(opts.window, misses), Batch.load, .{ &batch, source });
    }
    if (misses != parts.len and !try batch.wait()) return null;

    for (parts, terms) |part, term| {
        if (part.entry.slice(term).len != term.unpacked_length) {
            invalidate = true;
            return null;
        }
    }
    if (plan.file_hash) |root| {
        if (batch.verifier == null) for (parts, terms) |part, term| {
            const e = part.entry;
            const first = term.range.start - e.term.range.start;
            const last = term.range.end - e.term.range.start;
            if (opts.window == 1 or first != 0) {
                try verifier.update(e.slice(term));
            } else {
                try verifier.updateFrames(c.io, e.slice(term), e.ends[0..last]);
            }
        };
        verifier.finish(root) catch |err| {
            if (err == error.HashMismatch and misses != parts.len) {
                invalidate = true;
                if (opts.chunks) |list| list.shrinkRetainingCapacity(start);
                return null;
            }
            return err;
        };
    }
    batch.publish(terms, plan.file_hash, length);
    var skip = plan.offset_into_first_range;
    var left = length;
    for (parts, terms) |part, term| {
        const bytes = part.entry.slice(term);
        const first = @min(bytes.len, skip);
        skip -= first;
        const n: usize = @intCast(@min(bytes.len - first, left));
        if (n != 0) try sink.writeAll(bytes[first..][0..n]);
        left -= n;
        if (left == 0) break;
    }
    return length;
}
