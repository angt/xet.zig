//! Finds previously stored runs of chunks in an upload session or a shard index.

const std = @import("std");
const hashing = @import("hash.zig");
const shard = @import("shard.zig");

/// A stored run. The caller releases its owned nodes with the allocator passed to
/// `Source.query`.
pub const Match = struct {
    /// Hashes and sizes of the matching chunks
    nodes: []hashing.Node,
    /// Hash of the Xorb that holds them
    xorb_hash: hashing.Hash,
    /// First chunk index of the run inside that Xorb
    chunk_index_start: u32,

    /// Releases the node list
    pub fn deinit(self: *Match, allocator: std.mem.Allocator) void {
        allocator.free(self.nodes);
        self.* = undefined;
    }

    /// Returns the decoded size of the run
    pub fn unpackedBytes(self: *const Match) !u32 {
        var total: u64 = 0;
        for (self.nodes) |node| total = std.math.add(u64, total, node.size) catch
            return error.InvalidDedupMatch;
        return std.math.cast(u32, total) orelse error.InvalidDedupMatch;
    }
};

/// Looks up an existing prefix of the requested chunk hashes. Prefer the longest
/// matching run.
pub const Source = struct {
    /// Caller state passed to `query_fn`
    context: *anyopaque,
    /// Return null on a miss. Allocate the result nodes with the supplied allocator.
    /// Use it only for scratch and the returned nodes. The caller can discard it as
    /// soon as the match is consumed.
    query_fn: *const fn (
        context: *anyopaque,
        allocator: std.mem.Allocator,
        chunk_hashes: []const hashing.Hash,
    ) anyerror!?Match,

    /// Optional cheap negative check. False guarantees that no stored run starts here.
    may_contain_fn: ?*const fn (context: *anyopaque, hash: hashing.Hash) bool = null,

    /// Returns true for an unknown result so the caller still queries the source.
    pub fn mayContain(self: Source, hash: hashing.Hash) bool {
        const check = self.may_contain_fn orelse return true;
        return check(self.context, hash);
    }

    /// Checks that a match describes a prefix of `hashes`. A miss returns null.
    /// Inconsistent metadata returns `error.InvalidDedupMatch`.
    pub fn query(self: Source, allocator: std.mem.Allocator, hashes: []const hashing.Hash) !?Match {
        if (hashes.len == 0 or hashes.len > std.math.maxInt(u32)) return error.InvalidDedupQuery;
        if (try self.query_fn(self.context, allocator, hashes)) |found| {
            var match = found;
            errdefer match.deinit(allocator);
            const invalid = hashing.eql(match.xorb_hash, hashing.zero) or
                match.nodes.len == 0 or match.nodes.len > hashes.len or
                match.nodes.len > std.math.maxInt(u32) - match.chunk_index_start;
            if (invalid) return error.InvalidDedupMatch;
            _ = try match.unpackedBytes();
            for (match.nodes, hashes[0..match.nodes.len]) |node, expected| {
                if (node.size == 0 or !hashing.eql(node.hash, expected)) {
                    return error.InvalidDedupMatch;
                }
            }
            return match;
        }
        return null;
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

    /// Returns the longest matching run over every shard, or null
    pub fn find(
        self: *const ShardIndex,
        allocator: std.mem.Allocator,
        hashes: []const hashing.Hash,
    ) !?Match {
        const found = self.longerThan(hashes, 0) orelse return null;
        return try found.toMatch(allocator, hashes);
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
    pub fn findChunk(self: *const ShardIndex, chunk: shard.Chunk) ?shard.Segment {
        const hit = self.longerThan(&.{chunk.hash}, 0) orelse return null;
        const entry = hit.object.chunk(hit.chunk_index) catch return null;
        if (entry.unpacked_segment_bytes != chunk.unpacked_segment_bytes or
            hashing.eql(hit.object.hash, hashing.zero)) return null;
        return .{
            .xorb_hash = hit.object.hash,
            .chunk_index_start = hit.chunk_index,
            .chunk_index_end = hit.chunk_index + 1,
            .unpacked_segment_bytes = entry.unpacked_segment_bytes,
        };
    }

    fn longerThan(self: *const ShardIndex, hashes: []const hashing.Hash, minimum: usize) ?Located {
        if (hashes.len <= minimum) return null;
        var best: ?Located = null;
        var count = minimum;
        var now: ?i64 = null;
        var last_key: hashing.Hash = hashing.zero;
        var last_target: hashing.Hash = hashes[0];
        var it = std.mem.reverseIterator(self.shards.items);
        while (it.next()) |item| {
            const key = item.reader.footer.chunk_hash_key;
            if (!hashing.eql(key, last_key)) {
                last_key = key;
                last_target = keyed(key, hashes[0]);
            }
            const candidate = findInShard(item, hashes, last_target) orelse continue;
            if (candidate.count <= count) continue;
            if (self.expired(item.reader.footer.expiry, &now)) continue;
            best = candidate;
            count = candidate.count;
            if (count == hashes.len) break;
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
                .size = source_chunk.unpacked_segment_bytes,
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

        /// Releases the checkpoint, which owns nothing
        pub fn deinit(self: *Checkpoint, allocator: std.mem.Allocator) void {
            _ = allocator;
            self.* = undefined;
        }
    };

    /// Returns a checkpoint at the current position
    pub fn checkpoint(self: *const SessionIndex) Checkpoint {
        return .{ .xorb_count = self.xorbs.items.len };
    }

    /// Removes Xorbs added after the checkpoint and restores any older placements they
    /// shadowed.
    pub fn rollback(self: *SessionIndex, checkpoint_point: *?Checkpoint) void {
        const point = checkpoint_point.* orelse return;
        checkpoint_point.* = null;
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
        return self.entries.contains(hash) or self.global.longerThan(&.{hash}, 0) != null;
    }

    /// Returns a `Source` that borrows this index
    pub fn source(self: *SessionIndex) Source {
        return .{ .context = self, .query_fn = query, .may_contain_fn = mayContain };
    }

    fn mayContain(raw: *anyopaque, hash: hashing.Hash) bool {
        const self: *const SessionIndex = @ptrCast(@alignCast(raw));
        return self.global.shards.items.len != 0 or self.entries.contains(hash);
    }

    fn query(raw: *anyopaque, allocator: std.mem.Allocator, hashes: []const hashing.Hash) !?Match {
        const self: *SessionIndex = @ptrCast(@alignCast(raw));
        var candidate = self.entries.get(hashes[0]);
        var best: ?*const Chunk = null;
        var count: usize = 0;
        while (candidate) |first| : (candidate = first.previous) {
            const tail = self.xorbs.items[first.xorb_index].chunks[first.chunk_index..];
            const limit = @min(tail.len, hashes.len);
            if (limit <= count) continue;
            var run: usize = 1;
            while (run < limit and hashing.eql(tail[run].hash, hashes[run])) run += 1;
            if (run <= count) continue;
            best = first;
            count = run;
            if (count == hashes.len) break;
        }
        if (self.global.longerThan(hashes, count)) |found|
            return try found.toMatch(allocator, hashes);
        const first = best orelse return null;
        const object = self.xorbs.items[first.xorb_index];
        const nodes = try allocator.alloc(hashing.Node, count);
        for (nodes, object.chunks[first.chunk_index..][0..count]) |*node, chunk| {
            node.* = .{ .hash = chunk.hash, .size = chunk.size };
        }
        return .{
            .nodes = nodes,
            .xorb_hash = object.hash,
            .chunk_index_start = first.chunk_index,
        };
    }
};

const Located = struct {
    object: shard.XorbInfo,
    chunk_index: u32,
    count: u32,

    fn toMatch(self: Located, allocator: std.mem.Allocator, hashes: []const hashing.Hash) !Match {
        const nodes = try allocator.alloc(hashing.Node, self.count);
        errdefer allocator.free(nodes);
        for (nodes, 0..) |*node, i| {
            const entry = try self.object.chunk(@intCast(self.chunk_index + i));
            node.* = .{ .hash = hashes[i], .size = entry.unpacked_segment_bytes };
        }
        return .{
            .nodes = nodes,
            .xorb_hash = self.object.hash,
            .chunk_index_start = self.chunk_index,
        };
    }
};

fn findInShard(item: ShardIndex.Shard, hashes: []const hashing.Hash, target: hashing.Hash) ?Located {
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
                hashes,
            ) orelse return null;
            if (best == null or located.count > best.?.count) best = located;
            if (best.?.count == hashes.len) break;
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
            if (contiguousRun(reader, object, @intCast(i), hashes)) |located| {
                if (located.count == hashes.len) return located;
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
    hashes: []const hashing.Hash,
) ?Located {
    var count: u32 = 1;
    while (count < hashes.len and start + count < object.count) : (count += 1) {
        const next = object.chunk(start + count) catch return null;
        const next_hash = keyed(reader.footer.chunk_hash_key, hashes[count]);
        if (!hashing.eql(next_hash, next.hash)) break;
    }
    return .{ .object = object, .chunk_index = start, .count = count };
}

fn keyed(key: hashing.Hash, hash: hashing.Hash) hashing.Hash {
    if (hashing.eql(key, hashing.zero)) return hash;
    return hashing.keyed(key, &hash);
}

test "dedup source rejects invalid matches and releases their nodes" {
    const Context = struct {
        fn query(_: *anyopaque, allocator: std.mem.Allocator, _: []const hashing.Hash) !?Match {
            const nodes = try allocator.alloc(hashing.Node, 1);
            nodes[0] = .{ .hash = hashing.data("wrong"), .size = 3 };
            return .{ .nodes = nodes, .xorb_hash = hashing.data("object"), .chunk_index_start = 0 };
        }
    };
    var dummy: u8 = 0;
    const source = Source{ .context = &dummy, .query_fn = Context.query };
    try std.testing.expectError(
        error.InvalidDedupMatch,
        source.query(std.testing.allocator, &.{hashing.data("AAA")}),
    );
}

test "dedup source rejects overflowing node sizes and releases their nodes" {
    const Context = struct {
        fn query(
            _: *anyopaque,
            allocator: std.mem.Allocator,
            hashes: []const hashing.Hash,
        ) !?Match {
            const nodes = try allocator.alloc(hashing.Node, 2);
            nodes[0] = .{ .hash = hashes[0], .size = std.math.maxInt(u64) };
            nodes[1] = .{ .hash = hashes[1], .size = 1 };
            return .{ .nodes = nodes, .xorb_hash = hashing.data("object"), .chunk_index_start = 0 };
        }
    };
    var dummy: u8 = 0;
    const source = Source{ .context = &dummy, .query_fn = Context.query };
    try std.testing.expectError(error.InvalidDedupMatch, source.query(
        std.testing.allocator,
        &.{ hashing.data("AAA"), hashing.data("BBB") },
    ));
}

test "session lookup owns Xorb metadata and returns contiguous runs" {
    const allocator = std.testing.allocator;
    const hashes = [_]hashing.Hash{
        hashing.data("A"),
        hashing.data("B"),
        hashing.data("C"),
    };
    var chunks: [3]shard.Chunk = undefined;
    for (&chunks, hashes, 0..) |*chunk, hash, index| chunk.* = .{
        .hash = hash,
        .byte_range_start = @intCast(index),
        .unpacked_segment_bytes = 1,
    };
    var session = SessionIndex.init(allocator);
    defer session.deinit();
    try session.addXorb(.{
        .hash = hashing.data("xorb"),
        .chunks = &chunks,
        .raw_size = 3,
        .serialized_size = 3,
    });
    @memset(&chunks, std.mem.zeroes(shard.Chunk));
    var match = (try session.source().query(allocator, &hashes)).?;
    defer match.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
    try std.testing.expectEqual(@as(u32, 3), try match.unpackedBytes());
}

fn addSessionXorb(
    session: *SessionIndex,
    name: []const u8,
    chunks: []const shard.Chunk,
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
    var match = (try session.source().query(std.testing.allocator, &.{chunk_hash})).?;
    defer match.deinit(std.testing.allocator);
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
    try addSessionXorb(&session, "first", &.{.{ .hash = a, .byte_range_start = 0, .unpacked_segment_bytes = 1 }});
    try addSessionXorb(&session, "second", &.{.{ .hash = b, .byte_range_start = 0, .unpacked_segment_bytes = 1 }});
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
    var chunks: [sequence.len]shard.Chunk = undefined;
    for (&chunks, sequence, 0..) |*chunk, h, i| chunk.* = .{
        .hash = hashes[h],
        .byte_range_start = @intCast(i),
        .unpacked_segment_bytes = 1,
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
    var point: ?SessionIndex.Checkpoint = session.checkpoint();
    try session.addXorb(shorter);
    {
        var match = (try session.source().query(a, hashes[0..3])).?;
        defer match.deinit(a);
        try std.testing.expectEqual(longer.hash, match.xorb_hash);
        try std.testing.expectEqual(@as(u32, 0), match.chunk_index_start);
        try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
    }
    try expectSessionChunk(&session, hashes[0], "A", 1);
    session.rollback(&point);
    {
        var match = (try session.source().query(a, &.{ hashes[0], hashes[3] })).?;
        defer match.deinit(a);
        try std.testing.expectEqual(@as(u32, 3), match.chunk_index_start);
        try std.testing.expectEqual(@as(usize, 2), match.nodes.len);
    }
    var cached = SessionIndex.init(a);
    defer cached.deinit();
    try std.testing.expect(try cached.addGlobalOwned(try shard.serialize(a, &.{}, &.{longer}), 0));
    try std.testing.expect(try cached.addGlobalOwned(try shard.serialize(a, &.{}, &.{shorter}), 0));
    try cached.addXorb(shorter);
    var match = (try cached.source().query(a, hashes[0..3])).?;
    defer match.deinit(a);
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
        .{ .hash = shared, .byte_range_start = 0, .unpacked_segment_bytes = 1 },
        .{ .hash = stable, .byte_range_start = 1, .unpacked_segment_bytes = 2 },
    });
    var point: ?SessionIndex.Checkpoint = session.checkpoint();
    try addSessionXorb(&session, "new", &.{
        .{ .hash = shared, .byte_range_start = 0, .unpacked_segment_bytes = 3 },
        .{ .hash = added, .byte_range_start = 1, .unpacked_segment_bytes = 4 },
    });
    try addSessionXorb(&session, "newest", &.{
        .{ .hash = shared, .byte_range_start = 0, .unpacked_segment_bytes = 5 },
        .{ .hash = added, .byte_range_start = 1, .unpacked_segment_bytes = 6 },
    });
    try expectSessionChunk(&session, shared, "newest", 5);
    try expectSessionChunk(&session, added, "newest", 6);

    session.rollback(&point);
    try std.testing.expect(point == null);
    try std.testing.expectEqual(@as(usize, 1), session.xorbs.items.len);
    try expectSessionChunk(&session, shared, "old", 1);
    try expectSessionChunk(&session, stable, "old", 2);
    try std.testing.expect((try session.source().query(allocator, &.{added})) == null);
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
            .{ .hash = shared, .byte_range_start = 0, .unpacked_segment_bytes = 1 },
        });
        var point: ?SessionIndex.Checkpoint = session.checkpoint();
        try addSessionXorb(&session, "new", &.{
            .{ .hash = shared, .byte_range_start = 0, .unpacked_segment_bytes = 2 },
            .{ .hash = added, .byte_range_start = 1, .unpacked_segment_bytes = 3 },
        });
        tracker.fail_at = tracker.allocation_count;
        try std.testing.expectError(error.OutOfMemory, addSessionXorb(&session, "failed", &.{
            .{ .hash = shared, .byte_range_start = 0, .unpacked_segment_bytes = 4 },
        }));
        tracker.fail_at = null;

        session.rollback(&point);
        try expectSessionChunk(&session, shared, "old", 1);
        try std.testing.expect((try session.source().query(allocator, &.{added})) == null);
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
    var metadata: [3]shard.Chunk = undefined;
    var offset: u32 = 0;
    for (&metadata, chunk_hashes) |*entry, hash| {
        entry.* = .{
            .hash = keyed(key, hash),
            .byte_range_start = offset,
            .unpacked_segment_bytes = 1,
        };
        offset += 1;
    }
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
    var match = (try index.find(allocator, &chunk_hashes)).?;
    defer match.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 3), match.nodes.len);
    try std.testing.expectEqual(@as(u32, 3), try match.unpackedBytes());
    const partial = [_]hashing.Hash{ chunk_hashes[1], hashing.data("unknown") };
    var partial_match = (try index.find(allocator, &partial)).?;
    defer partial_match.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 1), partial_match.nodes.len);
    try std.testing.expect((try index.find(allocator, &.{hashing.data("unknown")})) == null);
}

test "global shard lookup falls back to footerless chunk records" {
    const allocator = std.testing.allocator;
    const chunk_hash = hashing.data("chunk");
    const bytes = try shard.serialize(allocator, &.{}, &.{.{
        .hash = hashing.data("xorb"),
        .chunks = &.{.{
            .hash = chunk_hash,
            .byte_range_start = 0,
            .unpacked_segment_bytes = 5,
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
    var match = (try index.find(allocator, &.{chunk_hash})).?;
    defer match.deinit(allocator);
    try std.testing.expectEqual(@as(u64, 5), match.nodes[0].size);
}

test "ShardIndex evicts oldest shards within its byte limit" {
    const allocator = std.testing.allocator;
    const hashes = [_]hashing.Hash{ hashing.data("first"), hashing.data("second") };
    const bytes_0 = try shard.serialize(allocator, &.{}, &.{.{
        .hash = hashes[0],
        .chunks = &.{.{
            .hash = hashes[0],
            .byte_range_start = 0,
            .unpacked_segment_bytes = 1,
        }},
        .raw_size = 1,
        .serialized_size = 1,
    }});
    const bytes_1 = try shard.serialize(allocator, &.{}, &.{.{
        .hash = hashes[1],
        .chunks = &.{.{
            .hash = hashes[1],
            .byte_range_start = 0,
            .unpacked_segment_bytes = 1,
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
    try std.testing.expect((try index.find(allocator, hashes[0..1])) == null);
    var match = (try index.find(allocator, hashes[1..2])).?;
    defer match.deinit(allocator);
    try std.testing.expectEqual(hashes[1], match.xorb_hash);
}

test "ShardIndex rejects oversized input and consumes it on allocation failure" {
    const support = @import("test_support");
    const chunk = shard.Chunk{
        .hash = hashing.data("chunk"),
        .byte_range_start = 0,
        .unpacked_segment_bytes = 1,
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
    var chunks: [4]shard.Chunk = undefined;
    for (&chunks, [_]hashing.Hash{ other, first, first, other }, 0..) |*chunk, hash, i| {
        chunk.* = .{ .hash = hash, .unpacked_segment_bytes = 1, .byte_range_start = @intCast(i) };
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
        var match = (try index.find(a, &.{ first, other })).?;
        defer match.deinit(a);
        try std.testing.expectEqual(@as(u32, 2), match.chunk_index_start);
        try std.testing.expectEqual(@as(usize, 2), match.nodes.len);
    }
}

test "dedup source rejects the open Xorb placeholder" {
    const Context = struct {
        fn query(_: *anyopaque, a: std.mem.Allocator, h: []const hashing.Hash) !?Match {
            return .{
                .nodes = try a.dupe(hashing.Node, &.{.{ .hash = h[0], .size = 1 }}),
                .xorb_hash = hashing.zero,
                .chunk_index_start = 0,
            };
        }
    };
    var ctx: u8 = 0;
    const src: Source = .{ .context = &ctx, .query_fn = Context.query };
    try std.testing.expectError(error.InvalidDedupMatch, src.query(
        std.testing.allocator,
        &.{hashing.data("x")},
    ));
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
        .chunks = &.{.{ .hash = hashing.data("a"), .unpacked_segment_bytes = 1, .byte_range_start = 0 }},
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
        .chunks = &.{.{ .hash = h, .unpacked_segment_bytes = 1, .byte_range_start = 0 }},
        .raw_size = 1,
        .serialized_size = 9,
    }});
    std.mem.writeInt(u64, bytes[bytes.len - shard.footer_size + 112 ..][0..8], 10, .little);
    try std.testing.expect(!try index.addGlobalOwned(try a.dupe(u8, bytes), 10));
    try std.testing.expect(try index.addGlobalOwned(bytes, 9));
    var hit = (try index.source().query(a, &.{h})) orelse return error.MissingMatch;
    defer hit.deinit(a);
    try std.testing.expectEqual(hashing.data("stored"), hit.xorb_hash);

    index.global.io = .{ .userdata = &clock, .vtable = &vtable };
    try std.testing.expect(try index.global.find(a, &.{hashing.data("missing")}) == null);
    try std.testing.expectEqual(0, clock.reads);
    var live = (try index.global.find(a, &.{h})).?;
    defer live.deinit(a);
    clock.seconds = 10;
    try std.testing.expect(try index.source().query(a, &.{h}) == null);
    try std.testing.expectEqual(2, clock.reads);
}
