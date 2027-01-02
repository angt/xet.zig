//! Find a previously stored contiguous run at the start of a list of nodes.
//! Callers keep index data stable while a run borrows it.

const std = @import("std");
const hashing = @import("hash.zig");
const constants = @import("constants.zig");
const shard = @import("shard.zig");

/// A contiguous run in a stored Xorb. The nodes are borrowed.
pub const Run = struct {
    /// Xorb containing these chunks.
    xorb_hash: hashing.Hash,
    /// First chunk index in the Xorb.
    chunk_index_start: u32,
    /// Consecutive chunks in file order.
    nodes: []const hashing.Node,

    /// Validates the run and returns its decoded byte count.
    pub fn unpackedBytes(self: Run) !u32 {
        if (hashing.eql(self.xorb_hash, hashing.zero) or self.nodes.len == 0 or
            self.nodes.len > std.math.maxInt(u32) - self.chunk_index_start) return error.InvalidDedupMatch;
        var total: u64 = 0;
        for (self.nodes) |node| {
            if (node.size == 0 or node.size > constants.max_chunk_size) return error.InvalidDedupMatch;
            total += node.size;
        }
        return std.math.cast(u32, total) orelse error.InvalidDedupMatch;
    }
};

/// Looks up a stored prefix of the requested chunks. Prefer the longest run.
pub const Source = struct {
    /// Caller-owned index.
    context: *anyopaque,
    /// Return null or a run borrowing the matching prefix of `nodes` or stable
    /// index storage. Do not retain the input after the callback returns.
    query_fn: *const fn (context: *anyopaque, nodes: []const hashing.Node) anyerror!?Run,

    /// Optional cheap negative check. False guarantees that no stored run starts here.
    may_contain_fn: ?*const fn (context: *anyopaque, hash: hashing.Hash) bool = null,

    /// Borrow an index with a public find(nodes) method returning !?Run.
    /// Its optional mayContain(hash) can skip known misses.
    pub fn init(index: anytype) Source {
        const Ptr = @TypeOf(index);
        const Adapter = struct {
            fn find(raw: *anyopaque, nodes: []const hashing.Node) anyerror!?Run {
                const self: Ptr = @ptrCast(@alignCast(raw));
                return self.find(nodes);
            }

            fn contains(raw: *anyopaque, hash: hashing.Hash) bool {
                const self: Ptr = @ptrCast(@alignCast(raw));
                return self.mayContain(hash);
            }
        };
        return .{
            .context = @constCast(index),
            .query_fn = Adapter.find,
            .may_contain_fn = if (@hasDecl(@TypeOf(index.*), "mayContain")) Adapter.contains else null,
        };
    }

    /// Returns true for an unknown result so the caller still queries the source.
    pub fn mayContain(self: Source, hash: hashing.Hash) bool {
        const check = self.may_contain_fn orelse return true;
        return check(self.context, hash);
    }

    /// Checks the returned prefix. The result always borrows the caller's nodes,
    /// so the index can be updated or evicted after this call.
    pub fn query(self: Source, nodes: []const hashing.Node) !?Run {
        if (nodes.len == 0 or nodes.len > std.math.maxInt(u32)) return error.InvalidDedupQuery;
        var run = try self.query_fn(self.context, nodes) orelse return null;
        if (run.nodes.len > nodes.len) return error.InvalidDedupMatch;
        _ = try run.unpackedBytes();
        const prefix = nodes[0..run.nodes.len];
        if (run.nodes.ptr != prefix.ptr) {
            for (run.nodes, prefix) |stored, expected| {
                if (stored.size != expected.size or !hashing.eql(stored.hash, expected.hash)) return error.InvalidDedupMatch;
            }
            run.nodes = prefix;
        }
        return run;
    }
};

/// Chunk lookup over several MDB shards.
/// Each shard keeps its own HMAC key, and the index evicts the oldest shard first.
pub const ShardIndex = struct {
    /// Optional clock for rechecking expiry on lookup. Without it, only `addOwned` checks expiry.
    io: ?std.Io = null,
    /// Shards from oldest to newest
    shards: std.ArrayList(Shard) = .empty,
    /// Memory budget, or zero for no limit
    max_bytes: usize = 256 * 1024 * 1024,
    /// Memory the stored shards use
    total_bytes: usize = 0,

    const Shard = struct {
        bytes: []u8,
        reader: shard.Reader,
        lookup: []shard.ChunkLocation = &.{},

        fn size(self: Shard) usize {
            return self.bytes.len + self.lookup.len * @sizeOf(shard.ChunkLocation);
        }

        fn deinit(self: Shard, allocator: std.mem.Allocator) void {
            allocator.free(self.lookup);
            allocator.free(self.bytes);
        }
    };

    /// Creates an empty index with a memory budget
    pub fn init(max_bytes: usize) ShardIndex {
        return .{ .max_bytes = max_bytes };
    }

    /// Releases every shard
    pub fn deinit(self: *ShardIndex, allocator: std.mem.Allocator) void {
        for (self.shards.items) |item| item.deinit(allocator);
        self.shards.deinit(allocator);
        self.* = .{};
    }

    /// Consumes `bytes` even on failure. Returns false if the shard has expired or
    /// exceeds the budget. A zero budget is unlimited.
    pub fn addOwned(self: *ShardIndex, allocator: std.mem.Allocator, bytes: []u8, now: i64) !bool {
        var owned = true;
        defer if (owned) allocator.free(bytes);
        if (self.max_bytes != 0 and bytes.len > self.max_bytes) return false;
        const reader = try shard.Reader.init(bytes);
        if (reader.footer.expiry != 0 and reader.footer.expiry <= now) return false;
        var item = Shard{ .bytes = bytes, .reader = reader };
        const fits = self.max_bytes == 0 or
            reader.footer.chunk_count <= (self.max_bytes - bytes.len) / @sizeOf(shard.ChunkLocation);
        if (fits and reader.footer.chunk_count > 1 and reader.footer.chunk_lookup_offset == reader.footer.footer_offset)
            item.lookup = try reader.indexChunks(allocator);
        errdefer allocator.free(item.lookup);
        try self.shards.ensureUnusedCapacity(allocator, 1);
        if (self.max_bytes != 0) {
            while (item.size() > self.max_bytes - self.total_bytes) {
                const oldest = self.shards.orderedRemove(0);
                self.total_bytes -= oldest.size();
                oldest.deinit(allocator);
            }
        }
        self.shards.appendAssumeCapacity(item);
        self.total_bytes += item.size();
        owned = false;
        return true;
    }

    /// Returns the longest matching run over every shard, or null.
    pub fn find(self: *const ShardIndex, nodes: []const hashing.Node) !?Run {
        const found = self.longerThan(nodes, 0) orelse return null;
        return try found.run(nodes);
    }

    fn expired(self: *const ShardIndex, expiry: u64, now: *?i64) bool {
        if (expiry == 0 or expiry == std.math.maxInt(u64)) return false;
        const io = self.io orelse return false;
        if (now.* == null) now.* = std.Io.Clock.real.now(io).toSeconds();
        return expiry <= now.*.?;
    }

    /// Only skip a base request if the same indexed shard covers every segment.
    /// A file record alone can refer to Xorbs in other shards.
    pub fn coversFile(self: *const ShardIndex, hash: hashing.Hash) bool {
        var now: ?i64 = null;
        var it = std.mem.reverseIterator(self.shards.items);
        while (it.next()) |item| {
            const reader = item.reader;
            if (!reader.footer.has_file_lookup or reader.footer.chunk_count == 0) continue;
            const file = (reader.findFile(hash) catch continue) orelse continue;
            if (file.count == 0 or self.expired(reader.footer.expiry, &now)) continue;
            for (0..file.count) |i| {
                const segment = file.segment(@intCast(i)) catch break;
                const object = (reader.findXorb(segment.xorb_hash) catch break) orelse break;
                if (segment.chunk_index_start >= segment.chunk_index_end or segment.chunk_index_end > object.count) break;
            } else return true;
        }
        return false;
    }

    /// Reuse a single buffered chunk only when both the digest and size agree.
    pub fn findChunk(self: *const ShardIndex, chunk: hashing.Node) ?shard.Segment {
        const hit = self.longerThan(&.{chunk}, 0) orelse return null;
        const entry = hit.object.chunk(hit.chunk_index) catch return null;
        if (entry.unpacked_segment_bytes != chunk.size or
            hashing.eql(hit.object.hash, hashing.zero)) return null;
        return .{
            .xorb_hash = hit.object.hash,
            .chunk_index_start = hit.chunk_index,
            .chunk_index_end = hit.chunk_index + 1,
            .unpacked_segment_bytes = entry.unpacked_segment_bytes,
        };
    }

    fn longerThan(self: *const ShardIndex, nodes: []const hashing.Node, minimum: usize) ?Located {
        if (nodes.len <= minimum) return null;
        var best: ?Located = null;
        var count = minimum;
        var now: ?i64 = null;
        var last_key: hashing.Hash = hashing.zero;
        var last_target: hashing.Hash = nodes[0].hash;
        var it = std.mem.reverseIterator(self.shards.items);
        while (it.next()) |item| {
            const key = item.reader.footer.chunk_hash_key;
            if (!hashing.eql(key, last_key)) {
                last_key = key;
                last_target = keyed(key, nodes[0].hash);
            }
            const candidate = findInShard(item, nodes, last_target) orelse continue;
            if (candidate.count <= count) continue;
            if (self.expired(item.reader.footer.expiry, &now)) continue;
            best = candidate;
            count = candidate.count;
            if (count == nodes.len) break;
        }
        return best;
    }
};

/// Returns true when a chunk may appear in the global shard index
pub fn eligible(chunk_hash: hashing.Hash) bool {
    return std.mem.readInt(u64, chunk_hash[24..32], .little) % 1024 == 0;
}

/// Chunk lookup for one upload session.
/// Local metadata uses raw hashes while global shards keep their HMAC keys.
pub const SessionIndex = struct {
    /// Allocator for every owned list
    allocator: std.mem.Allocator,
    /// Head of the chain of placements for each chunk hash, newest first.
    entries: hashing.Map(*const Chunk) = .empty,
    /// Xorbs added to this session
    xorbs: std.ArrayList(Xorb) = .empty,
    /// Cached global shards
    global: ShardIndex = .{},

    const Xorb = struct {
        hash: hashing.Hash,
        chunks: []Chunk,
    };

    const Chunk = struct {
        hash: hashing.Hash,
        size: u32,
        xorb_index: usize,
        chunk_index: u32,
        previous: ?*const Chunk,
    };

    /// Creates an empty session index
    pub fn init(allocator: std.mem.Allocator) SessionIndex {
        return .{ .allocator = allocator };
    }

    /// Releases every Xorb and shard
    pub fn deinit(self: *SessionIndex) void {
        self.entries.deinit(self.allocator);
        for (self.xorbs.items) |object| self.allocator.free(object.chunks);
        self.xorbs.deinit(self.allocator);
        self.global.deinit(self.allocator);
        self.* = undefined;
    }

    /// Transfers `bytes` to the global index, including on error or rejection.
    pub fn addGlobalOwned(self: *SessionIndex, bytes: []u8, now: i64) !bool {
        return self.global.addOwned(self.allocator, bytes, now);
    }

    /// Adds the chunks of one Xorb.
    /// The metadata is copied so it outlives the store that produced it.
    pub fn addXorb(self: *SessionIndex, object: shard.Xorb) !void {
        const xorb_index = self.xorbs.items.len;
        const chunks = try self.allocator.alloc(Chunk, object.chunks.len);
        errdefer self.allocator.free(chunks);
        try self.xorbs.ensureUnusedCapacity(self.allocator, 1);
        try self.entries.ensureUnusedCapacity(self.allocator, @intCast(chunks.len));
        for (chunks, object.chunks, 0..) |*chunk, source_chunk, i| {
            const entry = self.entries.getOrPutAssumeCapacity(source_chunk.hash);
            chunk.* = .{
                .hash = source_chunk.hash,
                .size = @intCast(source_chunk.size),
                .xorb_index = xorb_index,
                .chunk_index = @intCast(i),
                .previous = if (entry.found_existing) entry.value_ptr.* else null,
            };
            entry.value_ptr.* = chunk;
        }
        self.xorbs.appendAssumeCapacity(.{ .hash = object.hash, .chunks = chunks });
    }

    /// Position the index can roll back to
    pub const Checkpoint = struct {
        /// Number of Xorbs when the checkpoint was taken
        xorb_count: usize,
    };

    /// Returns a checkpoint at the current position
    pub fn checkpoint(self: *const SessionIndex) Checkpoint {
        return .{ .xorb_count = self.xorbs.items.len };
    }

    /// Removes Xorbs added after the checkpoint and restores any older placements they
    /// shadowed.
    pub fn rollback(self: *SessionIndex, point: Checkpoint) void {
        while (self.xorbs.items.len > point.xorb_count) {
            const object = self.xorbs.pop().?;
            var it = std.mem.reverseIterator(object.chunks);
            while (it.next()) |chunk| {
                if (chunk.previous) |previous| {
                    self.entries.getPtr(chunk.hash).?.* = previous;
                } else {
                    _ = self.entries.remove(chunk.hash);
                }
            }
            self.allocator.free(object.chunks);
        }
    }

    /// Exact check for a single chunk without allocating a match.
    pub fn contains(self: *const SessionIndex, hash: hashing.Hash) bool {
        return self.entries.contains(hash) or self.global.longerThan(&.{.{ .hash = hash, .size = 0 }}, 0) != null;
    }

    /// Returns a `Source` that borrows this index
    pub fn source(self: *SessionIndex) Source {
        return .init(self);
    }

    pub fn mayContain(self: *const SessionIndex, hash: hashing.Hash) bool {
        return self.global.shards.items.len != 0 or self.entries.contains(hash);
    }

    pub fn find(self: *const SessionIndex, nodes: []const hashing.Node) !?Run {
        if (nodes.len == 0) return null;
        var candidate = self.entries.get(nodes[0].hash);
        var best: ?*const Chunk = null;
        var count: usize = 0;
        while (candidate) |first| : (candidate = first.previous) {
            const tail = self.xorbs.items[first.xorb_index].chunks[first.chunk_index..];
            const limit = @min(tail.len, nodes.len);
            if (limit <= count) continue;
            var run: usize = 1;
            while (run < limit and hashing.eql(tail[run].hash, nodes[run].hash)) run += 1;
            if (run <= count) continue;
            best = first;
            count = run;
            if (count == nodes.len) break;
        }
        if (self.global.longerThan(nodes, count)) |found| return try found.run(nodes);
        const first = best orelse return null;
        const object = self.xorbs.items[first.xorb_index];
        const prefix = nodes[0..count];
        for (prefix, object.chunks[first.chunk_index..][0..count]) |node, chunk| {
            if (node.size != chunk.size) return error.InvalidDedupMatch;
        }
        return .{ .nodes = prefix, .xorb_hash = object.hash, .chunk_index_start = first.chunk_index };
    }
};

const Located = struct {
    object: shard.XorbInfo,
    chunk_index: u32,
    count: u32,

    fn run(self: Located, nodes: []const hashing.Node) !Run {
        const prefix = nodes[0..self.count];
        for (prefix, self.chunk_index..) |node, i| {
            const entry = try self.object.chunk(@intCast(i));
            if (node.size != entry.unpacked_segment_bytes) return error.InvalidDedupMatch;
        }
        return .{ .nodes = prefix, .xorb_hash = self.object.hash, .chunk_index_start = self.chunk_index };
    }
};

fn findInShard(item: ShardIndex.Shard, nodes: []const hashing.Node, target: hashing.Hash) ?Located {
    const reader = item.reader;
    if (item.lookup.len != 0 or reader.footer.chunk_lookup_offset != reader.footer.footer_offset) {
        var best: ?Located = null;
        var lookup = if (item.lookup.len != 0)
            shard.ChunkLookup.init(reader, item.lookup, target)
        else
            reader.findChunks(target) catch return null;
        while (lookup.next() catch return null) |first| {
            const located = contiguousRun(
                reader,
                first.object,
                first.index,
                nodes,
            ) orelse return null;
            if (best == null or located.count > best.?.count) best = located;
            if (best.?.count == nodes.len) break;
        }
        return best;
    }

    var best: ?Located = null;
    var record: u32 = 0;
    for (0..reader.footer.xorb_count) |_| {
        const object = reader.xorbAt(record) catch return null;
        record += object.count + 1;
        for (0..object.count) |i| {
            const first = object.chunk(@intCast(i)) catch return null;
            if (!hashing.eql(target, first.hash)) continue;
            if (contiguousRun(reader, object, @intCast(i), nodes)) |located| {
                if (located.count == nodes.len) return located;
                if (best == null or located.count > best.?.count) best = located;
            }
        }
    }
    return best;
}

fn contiguousRun(
    reader: shard.Reader,
    object: shard.XorbInfo,
    start: u32,
    nodes: []const hashing.Node,
) ?Located {
    var count: u32 = 1;
    while (count < nodes.len and start + count < object.count) : (count += 1) {
        const next = object.chunk(start + count) catch return null;
        const next_hash = keyed(reader.footer.chunk_hash_key, nodes[count].hash);
        if (!hashing.eql(next_hash, next.hash)) break;
    }
    return .{ .object = object, .chunk_index = start, .count = count };
}

fn keyed(key: hashing.Hash, hash: hashing.Hash) hashing.Hash {
    if (hashing.eql(key, hashing.zero)) return hash;
    return hashing.keyed(key, &hash);
}

test "dedup validates stored nodes and returns the caller's prefix" {
    const Context = struct {
        fn query(raw: *anyopaque, _: []const hashing.Node) !?Run {
            const run: *const Run = @ptrCast(@alignCast(raw));
            return run.*;
        }
    };
    const input = [_]hashing.Node{ .{ .hash = hashing.data("a"), .size = 1 }, .{ .hash = hashing.data("b"), .size = 1 } };
    var stored = input;
    var run = Run{ .xorb_hash = hashing.data("object"), .chunk_index_start = 0, .nodes = stored[0..1] };
    const source: Source = .{ .context = &run, .query_fn = Context.query };
    const found = (try source.query(&input)).?;
    try std.testing.expect(found.nodes.ptr == input[0..].ptr);
    try std.testing.expectEqual(1, found.nodes.len);
    stored[0].hash = hashing.zero;
    try std.testing.expectError(error.InvalidDedupMatch, source.query(&input));
    stored[0] = input[0];
    run.nodes = &stored;
    try std.testing.expectError(error.InvalidDedupMatch, source.query(input[0..1]));
    try std.testing.expectError(error.InvalidDedupQuery, source.query(&.{}));
    run.chunk_index_start = std.math.maxInt(u32);
    try std.testing.expectError(error.InvalidDedupMatch, source.query(&input));
}

test "dedup rejects oversized chunks and overflowing runs" {
    const node: hashing.Node = .{ .hash = hashing.data("a"), .size = constants.max_chunk_size };
    const run: Run = .{ .xorb_hash = hashing.data("x"), .chunk_index_start = 0, .nodes = &.{.{ .hash = node.hash, .size = std.math.maxInt(u64) }} };
    try std.testing.expectError(error.InvalidDedupMatch, run.unpackedBytes());
    const full = try std.testing.allocator.alloc(hashing.Node, 1 << 15);
    defer std.testing.allocator.free(full);
    @memset(full, node);
    var large = run;
    large.nodes = full;
    try std.testing.expectError(error.InvalidDedupMatch, large.unpackedBytes());
}

test "session lookup owns Xorb metadata and returns contiguous runs" {
    const allocator = std.testing.allocator;
    const hashes = [_]hashing.Hash{
        hashing.data("A"),
        hashing.data("B"),
        hashing.data("C"),
    };
    var chunks: [3]hashing.Node = undefined;
    for (&chunks, hashes) |*chunk, hash| chunk.* = .{
        .hash = hash,
        .size = 1,
    };
    var session = SessionIndex.init(allocator);
    defer session.deinit();
    try session.addXorb(.{
        .hash = hashing.data("xorb"),
        .chunks = &chunks,
        .raw_size = 3,
        .serialized_size = 3,
    });
    const input = chunks;
    @memset(&chunks, std.mem.zeroes(hashing.Node));
    const view: *const SessionIndex = &session;
    const match = (try Source.init(view).query(&input)).?;
    try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
    try std.testing.expectEqual(@as(u32, 3), try match.unpackedBytes());
    var wrong = input;
    wrong[1].size += 1;
    try std.testing.expectError(error.InvalidDedupMatch, session.source().query(&wrong));
}

fn addSessionXorb(
    session: *SessionIndex,
    name: []const u8,
    chunks: []const hashing.Node,
) !void {
    try session.addXorb(.{
        .hash = hashing.data(name),
        .chunks = chunks,
        .raw_size = 1,
        .serialized_size = 1,
    });
}

fn expectSessionChunk(
    session: *SessionIndex,
    chunk_hash: hashing.Hash,
    xorb_name: []const u8,
    size: u32,
) !void {
    const match = (try session.source().query(&.{.{ .hash = chunk_hash, .size = size }})).?;
    try std.testing.expectEqual(hashing.data(xorb_name), match.xorb_hash);
    try std.testing.expectEqual(@as(usize, 1), match.nodes.len);
    try std.testing.expectEqual(size, match.nodes[0].size);
}

test "session index distinguishes chunks with the same hash prefix" {
    var session = SessionIndex.init(std.testing.allocator);
    defer session.deinit();
    const a = hashing.data("a");
    var b = a;
    b[31] ^= 1;
    try addSessionXorb(&session, "first", &.{.{ .hash = a, .size = 1 }});
    try addSessionXorb(&session, "second", &.{.{ .hash = b, .size = 1 }});
    try expectSessionChunk(&session, a, "first", 1);
    try expectSessionChunk(&session, b, "second", 1);
}

test "session picks the longest occurrence within and across Xorbs and cached shards" {
    const a = std.testing.allocator;
    const hashes = [_]hashing.Hash{
        hashing.data("A"),
        hashing.data("B"),
        hashing.data("C"),
        hashing.data("D"),
    };
    const sequence = [_]usize{ 0, 1, 2, 0, 3 };
    var chunks: [sequence.len]hashing.Node = undefined;
    for (&chunks, sequence) |*chunk, h| chunk.* = .{
        .hash = hashes[h],
        .size = 1,
    };
    const longer = shard.Xorb{
        .hash = hashing.data("ABCAD"),
        .chunks = &chunks,
        .raw_size = 5,
        .serialized_size = 45,
    };
    const shorter = shard.Xorb{
        .hash = hashing.data("A"),
        .chunks = chunks[0..1],
        .raw_size = 1,
        .serialized_size = 9,
    };
    var session = SessionIndex.init(a);
    defer session.deinit();
    try session.addXorb(longer);
    const point = session.checkpoint();
    try session.addXorb(shorter);
    {
        const match = (try session.source().query(chunks[0..3])).?;
        try std.testing.expectEqual(longer.hash, match.xorb_hash);
        try std.testing.expectEqual(@as(u32, 0), match.chunk_index_start);
        try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
    }
    try expectSessionChunk(&session, hashes[0], "A", 1);
    session.rollback(point);
    {
        const match = (try session.source().query(chunks[3..])).?;
        try std.testing.expectEqual(@as(u32, 3), match.chunk_index_start);
        try std.testing.expectEqual(@as(usize, 2), match.nodes.len);
    }
    var cached = SessionIndex.init(a);
    defer cached.deinit();
    try std.testing.expect(try cached.addGlobalOwned(try shard.serialize(a, &.{}, &.{longer}), 0));
    try std.testing.expect(try cached.addGlobalOwned(try shard.serialize(a, &.{}, &.{shorter}), 0));
    try cached.addXorb(shorter);
    const match = (try cached.source().query(chunks[0..3])).?;
    try std.testing.expectEqual(longer.hash, match.xorb_hash);
    try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
}

test "session rollback restores shadowed mappings and removes new chunks" {
    const allocator = std.testing.allocator;
    var session = SessionIndex.init(allocator);
    defer session.deinit();
    const shared = hashing.data("shared");
    const stable = hashing.data("stable");
    const added = hashing.data("added");
    try addSessionXorb(&session, "old", &.{
        .{ .hash = shared, .size = 1 },
        .{ .hash = stable, .size = 2 },
    });
    const point = session.checkpoint();
    try addSessionXorb(&session, "new", &.{
        .{ .hash = shared, .size = 3 },
        .{ .hash = added, .size = 4 },
    });
    try addSessionXorb(&session, "newest", &.{
        .{ .hash = shared, .size = 5 },
        .{ .hash = added, .size = 6 },
    });
    try expectSessionChunk(&session, shared, "newest", 5);
    try expectSessionChunk(&session, added, "newest", 6);

    session.rollback(point);
    try std.testing.expectEqual(@as(usize, 1), session.xorbs.items.len);
    try expectSessionChunk(&session, shared, "old", 1);
    try expectSessionChunk(&session, stable, "old", 2);
    try std.testing.expect((try session.source().query(&.{.{ .hash = added, .size = 4 }})) == null);
}

test "session rollback after insertion allocation failure restores prior mappings" {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer tracker.deinit();
    const allocator = tracker.allocator();
    {
        var session = SessionIndex.init(allocator);
        defer session.deinit();
        const shared = hashing.data("shared");
        const added = hashing.data("added");
        try addSessionXorb(&session, "old", &.{
            .{ .hash = shared, .size = 1 },
        });
        const point = session.checkpoint();
        try addSessionXorb(&session, "new", &.{
            .{ .hash = shared, .size = 2 },
            .{ .hash = added, .size = 3 },
        });
        tracker.fail_at = tracker.allocation_count;
        try std.testing.expectError(error.OutOfMemory, addSessionXorb(&session, "failed", &.{
            .{ .hash = shared, .size = 4 },
        }));
        tracker.fail_at = null;

        session.rollback(point);
        try expectSessionChunk(&session, shared, "old", 1);
        try std.testing.expect((try session.source().query(&.{.{ .hash = added, .size = 4 }})) == null);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "global shard lookup honors HMAC keys and contiguous runs" {
    const allocator = std.testing.allocator;
    const key = hashing.data("key");
    const chunk_hashes = [_]hashing.Hash{
        hashing.data("A"),
        hashing.data("B"),
        hashing.data("C"),
    };
    var metadata: [3]hashing.Node = undefined;
    var input: [3]hashing.Node = undefined;
    for (&input, chunk_hashes) |*node, hash| node.* = .{ .hash = hash, .size = 1 };
    for (&metadata, chunk_hashes) |*entry, hash| entry.* = .{ .hash = keyed(key, hash), .size = 1 };
    const object = shard.Xorb{
        .hash = hashing.data("xorb"),
        .chunks = &metadata,
        .raw_size = 3,
        .serialized_size = 3,
    };
    const bytes = try shard.serialize(allocator, &.{}, &.{object});
    const footer_start = bytes.len - shard.footer_size;
    @memcpy(bytes[footer_start + 72 ..][0..32], &key);
    var index: ShardIndex = .{};
    defer index.deinit(allocator);
    try std.testing.expect(try index.addOwned(allocator, bytes, 0));
    const other = try allocator.dupe(u8, bytes);
    @memcpy(other[footer_start + 72 ..][0..32], &hashing.data("other key"));
    try std.testing.expect(try index.addOwned(allocator, other, 0));
    const match = (try index.find(&input)).?;
    try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
    try std.testing.expectEqual(@as(u32, 3), try match.unpackedBytes());
    input[1].size += 1;
    try std.testing.expectError(error.InvalidDedupMatch, index.find(&input));
    input[1].size -= 1;
    const partial = [_]hashing.Node{ input[1], .{ .hash = hashing.data("unknown"), .size = 1 } };
    const partial_match = (try index.find(&partial)).?;
    try std.testing.expectEqual(@as(usize, 1), partial_match.nodes.len);
    try std.testing.expect((try index.find(partial[1..])) == null);
}

test "global shard lookup falls back to footerless chunk records" {
    const allocator = std.testing.allocator;
    const chunk_hash = hashing.data("chunk");
    const bytes = try shard.serialize(allocator, &.{}, &.{.{
        .hash = hashing.data("xorb"),
        .chunks = &.{.{
            .hash = chunk_hash,
            .size = 5,
        }},
        .raw_size = 5,
        .serialized_size = 5,
    }});
    defer allocator.free(bytes);
    const reader = try shard.Reader.init(bytes);
    const footerless = try allocator.dupe(u8, bytes[0..reader.footer.file_lookup_offset]);
    std.mem.writeInt(u64, footerless[40..48], 0, .little);

    var index: ShardIndex = .{};
    defer index.deinit(allocator);
    try std.testing.expect(try index.addOwned(allocator, footerless, 0));
    const match = (try index.find(&.{.{ .hash = chunk_hash, .size = 5 }})).?;
    try std.testing.expectEqual(@as(u64, 5), match.nodes[0].size);
}

test "ShardIndex evicts oldest shards within its byte limit" {
    const allocator = std.testing.allocator;
    const hashes = [_]hashing.Hash{ hashing.data("first"), hashing.data("second") };
    const bytes_0 = try shard.serialize(allocator, &.{}, &.{.{
        .hash = hashes[0],
        .chunks = &.{.{
            .hash = hashes[0],
            .size = 1,
        }},
        .raw_size = 1,
        .serialized_size = 1,
    }});
    const bytes_1 = try shard.serialize(allocator, &.{}, &.{.{
        .hash = hashes[1],
        .chunks = &.{.{
            .hash = hashes[1],
            .size = 1,
        }},
        .raw_size = 1,
        .serialized_size = 1,
    }});
    const sizes = [2]usize{ bytes_0.len, bytes_1.len };

    var index = ShardIndex.init(sizes[0] + sizes[1] - 1);
    defer index.deinit(allocator);
    try std.testing.expect(try index.addOwned(allocator, bytes_0, 0));
    try std.testing.expect(try index.addOwned(allocator, bytes_1, 0));
    try std.testing.expectEqual(@as(usize, 1), index.shards.items.len);
    try std.testing.expectEqual(sizes[1], index.total_bytes);
    try std.testing.expect((try index.find(&.{.{ .hash = hashes[0], .size = 1 }})) == null);
    const match = (try index.find(&.{.{ .hash = hashes[1], .size = 1 }})).?;
    try std.testing.expectEqual(hashes[1], match.xorb_hash);
}

test "ShardIndex rejects oversized input and consumes it on allocation failure" {
    const support = @import("test_support");
    const chunk = hashing.Node{
        .hash = hashing.data("chunk"),
        .size = 1,
    };
    const metadata = shard.Xorb{
        .hash = hashing.data("xorb"),
        .chunks = &.{chunk},
        .raw_size = 1,
        .serialized_size = 1,
    };

    var oversized_tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer oversized_tracker.deinit();
    const operation = oversized_tracker.allocator();
    const oversized = try shard.serialize(operation, &.{}, &.{metadata});
    var bounded = ShardIndex.init(1);
    defer bounded.deinit(operation);
    try std.testing.expect(!try bounded.addOwned(operation, oversized, 0));
    try std.testing.expectEqual(@as(usize, 0), bounded.shards.items.len);
    try std.testing.expectEqual(@as(usize, 0), oversized_tracker.outstanding());

    const baseline = try shard.serialize(std.testing.allocator, &.{}, &.{metadata});
    defer std.testing.allocator.free(baseline);
    const baseline_size = baseline.len;
    var fail_at: usize = 0;
    while (true) : (fail_at += 1) {
        var tracker = support.TrackingAllocator{
            .backing = std.testing.allocator,
            .fail_at = fail_at,
        };
        defer tracker.deinit();
        const alloc = tracker.allocator();
        const bytes = shard.serialize(alloc, &.{}, &.{metadata}) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            continue;
        };
        const added = blk: {
            var index = ShardIndex.init(2 * baseline_size);
            defer index.deinit(alloc);
            break :blk index.addOwned(alloc, bytes, 0);
        };
        if (added) |value| {
            try std.testing.expect(value);
            try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
            try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
            try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
            break;
        } else |err| try std.testing.expectEqual(error.OutOfMemory, err);
        try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
        try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
        try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    }
}

test "global dedup eligibility uses the last little-endian word" {
    var hash = hashing.zero;
    try std.testing.expect(eligible(hash));
    hash[24] = 1;
    try std.testing.expect(!eligible(hash));
}

test "footerless lookup resolves prefix collisions and respects the cache budget" {
    const a = std.testing.allocator;
    const first = hashing.data("first");
    var other = first;
    other[31] ^= 1;
    var chunks: [4]hashing.Node = undefined;
    for (&chunks, [_]hashing.Hash{ other, first, first, other }) |*chunk, hash| {
        chunk.* = .{ .hash = hash, .size = 1 };
    }
    const bytes = try shard.serialize(a, &.{}, &.{.{
        .hash = hashing.data("object"),
        .chunks = &chunks,
        .raw_size = 4,
        .serialized_size = 36,
    }});
    defer a.free(bytes);
    const reader = try shard.Reader.init(bytes);
    const wire_len = reader.footer.file_lookup_offset;
    const index_bytes = chunks.len * @sizeOf(shard.ChunkLocation);
    for ([_]usize{ 0, index_bytes }) |room| {
        var index = ShardIndex.init(wire_len + room);
        defer index.deinit(a);
        const wire = try a.dupe(u8, bytes[0..wire_len]);
        std.mem.writeInt(u64, wire[40..48], 0, .little);
        try std.testing.expect(try index.addOwned(a, wire, 0));
        try std.testing.expectEqual(wire_len + room, index.total_bytes);
        const match = (try index.find(chunks[2..])).?;
        try std.testing.expectEqual(@as(u32, 2), match.chunk_index_start);
        try std.testing.expectEqual(@as(usize, 2), match.nodes.len);
    }
}

test "dedup source rejects the open Xorb placeholder" {
    const Context = struct {
        fn query(_: *anyopaque, input: []const hashing.Node) !?Run {
            return .{ .nodes = input, .xorb_hash = hashing.zero, .chunk_index_start = 0 };
        }
    };
    var ctx: u8 = 0;
    const src: Source = .{ .context = &ctx, .query_fn = Context.query };
    try std.testing.expectError(error.InvalidDedupMatch, src.query(&.{.{ .hash = hashing.data("x"), .size = 1 }}));
}

test "only a live indexed shard covering the whole base can replace a plan request" {
    const a = std.testing.allocator;
    const stored: shard.Segment = .{
        .xorb_hash = hashing.data("stored"),
        .chunk_index_start = 0,
        .chunk_index_end = 1,
        .unpacked_segment_bytes = 1,
    };
    var missing = stored;
    missing.xorb_hash = hashing.data("other");
    const whole = hashing.data("whole");
    const partial = hashing.data("partial");
    const bytes = try shard.serialize(a, &.{
        .{ .hash = whole, .segments = &.{stored} },
        .{ .hash = partial, .segments = &.{ stored, missing } },
    }, &.{.{
        .hash = stored.xorb_hash,
        .chunks = &.{.{ .hash = hashing.data("a"), .size = 1 }},
        .raw_size = 1,
        .serialized_size = 9,
    }});
    std.mem.writeInt(u64, bytes[bytes.len - shard.footer_size + 112 ..][0..8], 1, .little);
    var index: ShardIndex = .{};
    defer index.deinit(a);
    try std.testing.expect(try index.addOwned(a, bytes, 0));
    try std.testing.expect(index.coversFile(whole));
    try std.testing.expect(!index.coversFile(partial));
    try std.testing.expect(!index.coversFile(hashing.data("absent")));
    index.io = std.testing.io;
    try std.testing.expect(!index.coversFile(whole));
}

test "long-lived lookups skip expired shards without penalizing misses" {
    const Clock = struct {
        seconds: i64 = 9,
        reads: usize = 0,
        fn now(raw: ?*anyopaque, which: std.Io.Clock) std.Io.Timestamp {
            std.debug.assert(which == .real);
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            return .fromNanoseconds(@as(i96, self.seconds) * std.time.ns_per_s);
        }
    };
    var clock = Clock{};
    var vtable = std.testing.io.vtable.*;
    vtable.now = Clock.now;
    const a = std.testing.allocator;
    var index = SessionIndex.init(a);
    defer index.deinit();
    const h = hashing.data("a");
    const bytes = try shard.serialize(a, &.{}, &.{.{
        .hash = hashing.data("stored"),
        .chunks = &.{.{ .hash = h, .size = 1 }},
        .raw_size = 1,
        .serialized_size = 9,
    }});
    std.mem.writeInt(u64, bytes[bytes.len - shard.footer_size + 112 ..][0..8], 10, .little);
    try std.testing.expect(!try index.addGlobalOwned(try a.dupe(u8, bytes), 10));
    try std.testing.expect(try index.addGlobalOwned(bytes, 9));
    const hit = (try index.source().query(&.{.{ .hash = h, .size = 1 }})) orelse return error.MissingMatch;
    try std.testing.expectEqual(hashing.data("stored"), hit.xorb_hash);

    index.global.io = .{ .userdata = &clock, .vtable = &vtable };
    try std.testing.expect(try index.global.find(&.{.{ .hash = hashing.data("missing"), .size = 1 }}) == null);
    try std.testing.expectEqual(0, clock.reads);
    _ = (try index.global.find(&.{.{ .hash = h, .size = 1 }})).?;
    clock.seconds = 10;
    try std.testing.expect(try index.source().query(&.{.{ .hash = h, .size = 1 }}) == null);
    try std.testing.expectEqual(2, clock.reads);
}
