//! Construct Xet IDs from chunks in file order. Use the Xet text conversion
//! functions at API boundaries. A chunk hash and a file ID have different roles.

const std = @import("std");
const constants = @import("constants.zig");

/// A 32-byte Xet hash stored as four little-endian 64-bit words.
pub const Hash = [32]u8;

/// ID of an empty file. Also used as a placeholder for an absent hash.
pub const zero: Hash = @splat(0);

/// Reverses the bytes within each 64-bit word to convert between digest order and
/// Xet's in-memory representation.
pub fn fromStandard(digest: [32]u8) Hash {
    const order_in_words = comptime std.simd.iota(i32, 32) ^ @as(@Vector(32, i32), @splat(7));
    return @shuffle(u8, @as(@Vector(32, u8), digest), undefined, order_in_words);
}

/// A hash together with the byte length of the data it covers
pub const Node = struct {
    /// Hash of the chunk or node contents
    hash: Hash,
    /// Number of bytes the node covers
    size: u64,
};

/// Hashes `message` with BLAKE3 using `key`
pub fn keyed(key: Hash, message: []const u8) Hash {
    var out: Hash = undefined;
    std.crypto.hash.Blake3.hash(message, &out, .{ .key = key });
    return out;
}

/// Hashes chunk data with the fixed data key
pub fn data(bytes: []const u8) Hash {
    return @import("blake3.zig").hash(bytes) orelse keyed(constants.data_key, bytes);
}

/// Hashes the printed children of a Merkle node with the internal node key
pub fn internal(bytes: []const u8) Hash {
    return keyed(constants.internal_node_key, bytes);
}

/// Hashes the concatenated chunk hashes with the verification key.
pub fn verification(hashes: []const Hash) Hash {
    return keyed(constants.verification_key, std.mem.sliceAsBytes(hashes));
}

/// Incremental verification hash for a segment, in chunk order.
pub const Verification = struct {
    hasher: std.crypto.hash.Blake3 = .init(.{ .key = constants.verification_key }),

    /// Adds one chunk hash.
    pub fn add(self: *Verification, hash: Hash) void {
        self.hasher.update(&hash);
    }

    /// Adds the hashes of a run of chunks.
    pub fn update(self: *Verification, nodes: []const Node) void {
        var rest = nodes;
        var batch: [64]Hash = undefined;
        while (rest.len >= batch.len) {
            for (rest[0..batch.len], &batch) |node, *h| h.* = node.hash;
            self.hasher.update(std.mem.asBytes(&batch));
            rest = rest[batch.len..];
        }
        for (rest) |node| self.add(node.hash);
    }

    /// Returns the verification hash without consuming the state.
    pub fn final(self: *const Verification) Hash {
        var out: Hash = undefined;
        self.hasher.final(&out);
        return out;
    }
};

/// Hashes the child hashes of `nodes` without their sizes.
pub fn verificationNodes(nodes: []const Node) Hash {
    var h: Verification = .{};
    h.update(nodes);
    return h.final();
}

/// Formats a Xet hash as 64 lowercase hex digits, most significant byte first within
/// each 64-bit word.
pub fn toHex(value: Hash) [64]u8 {
    const Bytes = @Vector(32, u8);
    const bytes: Bytes = fromStandard(value);
    const digits = std.simd.interlace(.{ bytes >> @splat(4), bytes & @as(Bytes, @splat(15)) });
    const Chars = @TypeOf(digits);
    return digits + @select(u8, digits > @as(Chars, @splat(9)), @as(Chars, @splat('a' - 10)), @as(Chars, @splat('0')));
}

/// Parses 64 Xet hex digits in either case. Other lengths or characters return
/// `error.InvalidHash`.
pub fn fromHex(text: []const u8) error{InvalidHash}!Hash {
    if (text.len != 64) return error.InvalidHash;
    const Bytes = @Vector(64, u8);
    const c: Bytes = text[0..64].*;
    const digit = c -% @as(Bytes, @splat('0'));
    const letter = (c | @as(Bytes, @splat(0x20))) -% @as(Bytes, @splat('a'));
    const decimal = digit < @as(Bytes, @splat(10));
    if (!@reduce(.And, decimal | (letter < @as(Bytes, @splat(6))))) return error.InvalidHash;
    const nibbles = @select(u8, decimal, digit, letter +% @as(Bytes, @splat(10)));
    const pair = std.simd.deinterlace(2, nibbles);
    return fromStandard((pair[0] << @splat(4)) | pair[1]);
}

/// Returns true when both hashes hold the same bytes
pub fn eql(a: Hash, b: Hash) bool {
    return std.mem.eql(u8, &a, &b);
}

/// Compares hashes by their little-endian u64 words
pub fn order(a: Hash, b: Hash) std.math.Order {
    for (0..4) |i| {
        const a_word = std.mem.readInt(u64, a[i * 8 ..][0..8], .little);
        const b_word = std.mem.readInt(u64, b[i * 8 ..][0..8], .little);
        const result = std.math.order(a_word, b_word);
        if (result != .eq) return result;
    }
    return .eq;
}

/// Reads the first word of the hash, used as a table key
pub fn truncated(value: Hash) u64 {
    return std.mem.readInt(u64, value[0..8], .little);
}

/// A table for Xet digests. The first word selects the bucket and all 32 bytes identify the key.
pub fn Map(comptime V: type) type {
    return std.HashMapUnmanaged(Hash, V, struct {
        pub fn hash(_: @This(), key: Hash) u64 {
            return truncated(key);
        }

        pub fn eql(_: @This(), a: Hash, b: Hash) bool {
            return std.mem.eql(u8, &a, &b);
        }
    }, std.hash_map.default_max_load_percentage);
}

fn naturalCut(value: Hash) bool {
    return std.mem.readInt(u64, value[24..32], .little) % 4 == 0;
}

const max_children = 9;

fn isCut(count: usize, last: Hash) bool {
    return count == max_children or (count >= 3 and naturalCut(last));
}

fn nextCut(nodes: []const Node) usize {
    for (nodes, 1..) |node, n| {
        if (isCut(n, node.hash)) return n;
    }
    return nodes.len;
}

// The last child may come from the level below instead of the slice.
fn merge(nodes: []const Node, last: ?Node) Node {
    std.debug.assert(nodes.len + @intFromBool(last != null) <= max_children);
    var buffer: [max_children * 88]u8 = undefined;
    // Write backwards so each decimal size lands directly in the hash input.
    var pos = buffer.len;
    var total: u64 = 0;
    var it = std.mem.reverseIterator(nodes);
    var next = last orelse it.next();
    while (next) |node| : (next = it.next()) {
        total += node.size;
        pos -= 1;
        buffer[pos] = '\n';
        var n = node.size;
        while (true) : (n /= 100) {
            pos -= 2;
            buffer[pos..][0..2].* = std.fmt.digits2(@intCast(n % 100));
            if (n < 100) break;
        }
        pos += @intFromBool(n < 10);

        pos -= 67;
        buffer[pos..][0..64].* = toHex(node.hash);
        buffer[pos + 64 ..][0..3].* = " : ".*;
    }
    return .{ .hash = internal(buffer[pos..]), .size = total };
}

fn totalSize(nodes: []const Node) !u64 {
    var size: u64 = 0;
    for (nodes) |node| size = std.math.add(u64, size, node.size) catch return error.SizeOverflow;
    return size;
}

// The destination can overlap the input when reducing a level in place.
fn promote(nodes: []const Node, work: []Node) []Node {
    var rest = nodes;
    var parents: usize = 0;
    while (rest.len > 0) {
        const n = nextCut(rest);
        work[parents] = merge(rest[0..n], null);
        rest = rest[n..];
        parents += 1;
    }
    return work[0..parents];
}

/// Aggregates chunk nodes with Xet's content-defined Merkle tree
pub fn aggregate(allocator: std.mem.Allocator, nodes: []const Node) !Hash {
    if (nodes.len == 0) return zero;
    if (nodes.len == 1) return nodes[0].hash;

    _ = try totalSize(nodes);
    const capacity = @divCeil(nodes.len, 3);
    var local: [16]Node = undefined;
    const work = if (capacity <= local.len) local[0..capacity] else try allocator.alloc(Node, capacity);
    defer if (capacity > local.len) allocator.free(work);
    var level = nodes;
    while (level.len > 1) level = promote(level, work);
    return work[0].hash;
}

/// Returns the root that names one Xorb
pub fn xorb(allocator: std.mem.Allocator, nodes: []const Node) !Hash {
    return aggregate(allocator, nodes);
}

/// Returns the file ID for ordered chunk nodes. An empty file has ID `zero`.
pub fn file(allocator: std.mem.Allocator, nodes: []const Node) !Hash {
    if (nodes.len == 0) return zero;
    return fileFromRoot(try aggregate(allocator, nodes));
}

/// File ID for the Merkle root of a nonempty file. Empty files use zero.
pub fn fileFromRoot(root: Hash) Hash {
    return keyed(zero, &root);
}

/// Builds a Merkle root incrementally with bounded storage. Use `fileHash` for a file
/// ID and `root` for a Xorb ID.
pub const Aggregator = struct {
    /// Complete groups are promoted as soon as their last child arrives.
    levels: [max_levels][max_children - 1]Node = undefined,
    /// Number of used slots in each level
    lengths: [max_levels]u4 = @splat(0),
    /// Number of chunks added so far
    leaves: u64 = 0,
    /// Total number of bytes covered by all leaves
    size: u64 = 0,

    const max_levels = 32;

    /// Starts an empty tree without clearing unused node storage.
    pub fn reset(self: *Aggregator) void {
        self.lengths = @splat(0);
        self.leaves = 0;
        self.size = 0;
    }

    /// Adds a chunk in file order. Returns `error.SizeOverflow` for a byte count
    /// overflow or `error.TooManyChunks` when the tree would exceed its limits.
    pub fn add(self: *Aggregator, node: Node) !void {
        const size = std.math.add(u64, self.size, node.size) catch return error.SizeOverflow;
        const leaves = std.math.add(u64, self.leaves, 1) catch return error.TooManyChunks;
        var child = node;
        for (&self.levels, 0..) |*nodes, level| {
            const len = self.lengths[level];
            const n = len + 1;
            if (isCut(n, child.hash)) {
                child = merge(nodes[0..len], child);
                continue;
            }

            // Leave all pending groups intact on overflow.
            nodes[len] = child;
            if (level != 0) @memset(self.lengths[0..level], 0);
            self.lengths[level] = n;
            self.leaves = leaves;
            self.size = size;
            return;
        }
        return error.TooManyChunks;
    }

    /// Returns the current Merkle root without consuming the accumulator.
    pub fn root(self: *const Aggregator) !Hash {
        if (self.leaves == 0) return zero;
        if (self.leaves == 1) return self.levels[0][0].hash;

        // Each level has at most eight pending children and one final
        // parent from below. Even a lone child must merge below the root.
        var parent: ?Node = null;
        const lengths = std.mem.trimEnd(u4, &self.lengths, &.{0});
        for (lengths, 0..) |len, i| {
            const nodes = self.levels[i][0..len];
            if (parent == null) {
                if (len == 0) continue;
                if (len == 1 and i + 1 == lengths.len) return nodes[0].hash;
            }
            if (i + 1 == max_levels) return error.TooManyChunks;
            parent = merge(nodes, parent);
        }
        return parent.?.hash;
    }

    /// Returns the file ID of everything added
    pub fn fileHash(self: *const Aggregator) !Hash {
        if (self.leaves == 0) return zero;
        const value = try self.root();
        return fileFromRoot(value);
    }
};

/// A contiguous run of complete chunks. Keep the edges of each Merkle level
/// until the adjacent chunks or the file boundaries are known. With no
/// stable cuts (e.g. repeated hashes), a partial range can retain every node.
pub const Subtree = struct {
    /// Left edges from leaves to root, then right edges from root to leaves.
    nodes: std.ArrayList(Node) = .empty,
    /// Number of left and right nodes at each level, starting at the leaves.
    levels: std.ArrayList([2]usize) = .empty,
    bounds: Bounds,
    size: u64,

    /// Mark real file edges only. Interior boundaries can change after concatenation.
    pub const Bounds = struct {
        at_start: bool = false,
        at_end: bool = false,
    };

    /// The caller can release the chunks after this call. Set the flags only
    /// for the first and last ranges of the entire file.
    pub fn init(a: std.mem.Allocator, chunks: []const Node, bounds: Bounds) !Subtree {
        return build(a, bounds, try totalSize(chunks), chunks, .{}, .{});
    }

    /// Free the summary using the allocator passed to init or concat.
    pub fn deinit(self: *Subtree, a: std.mem.Allocator) void {
        self.nodes.deinit(a);
        self.levels.deinit(a);
        self.* = undefined;
    }

    /// Join adjacent ranges in file order without consuming either summary.
    pub fn concat(self: *const Subtree, a: std.mem.Allocator, next: *const Subtree) !Subtree {
        if (self.bounds.at_end or next.bounds.at_start) return error.InvalidRange;
        const size = std.math.add(u64, self.size, next.size) catch return error.SizeOverflow;
        const bounds = Bounds{ .at_start = self.bounds.at_start, .at_end = next.bounds.at_end };
        return build(a, bounds, size, &.{}, self.cursor(), next.cursor());
    }

    /// Replace this range with the joined range. Both inputs survive an error.
    pub fn append(self: *Subtree, a: std.mem.Allocator, next: *const Subtree) !void {
        const joined = try self.concat(a, next);
        self.deinit(a);
        self.* = joined;
    }

    /// The unsalted Merkle root is available only for a complete range.
    pub fn root(self: *const Subtree) ?Hash {
        if (!self.bounds.at_start or !self.bounds.at_end) return null;
        if (self.nodes.items.len == 0) return zero;
        std.debug.assert(self.nodes.items.len == 1);
        return self.nodes.items[0].hash;
    }

    /// Return the file ID only when the summary includes both file edges.
    pub fn fileHash(self: *const Subtree) ?Hash {
        const value = self.root() orelse return null;
        return if (self.nodes.items.len == 0) zero else fileFromRoot(value);
    }

    fn cursor(self: *const Subtree) Cursor {
        return .{ .nodes = self.nodes.items, .levels = self.levels.items };
    }

    const Cursor = struct {
        nodes: []const Node = &.{},
        levels: []const [2]usize = &.{},

        fn take(c: *Cursor, a: std.mem.Allocator, work: *std.ArrayList(Node), index: usize) !void {
            if (c.levels.len == 0) return;
            const left, const right = c.levels[0];
            const dest = try work.addManyAt(a, index, left + right);
            const end = c.nodes.len - right;
            @memcpy(dest[0..left], c.nodes[0..left]);
            @memcpy(dest[left..], c.nodes[end..]);
            c.nodes = c.nodes[left..end];
            c.levels = c.levels[1..];
        }
    };

    fn build(
        a: std.mem.Allocator,
        bounds: Bounds,
        size: u64,
        chunks: []const Node,
        first: Cursor,
        second: Cursor,
    ) !Subtree {
        var tree: Subtree = .{ .bounds = bounds, .size = size };
        errdefer tree.deinit(a);
        var work: std.ArrayList(Node) = .empty;
        defer work.deinit(a);
        var left = first;
        var right = second;
        var level = chunks;
        var middle: usize = 0;
        while (true) {
            // At a join, the parents just computed lie between the two ranges.
            if (left.levels.len != 0 or right.levels.len != 0) {
                try left.take(a, &work, 0);
                try right.take(a, &work, work.items.len);
                level = work.items;
            }
            const start, const end = interior(level, .{
                .at_start = bounds.at_start and middle == 0,
                .at_end = bounds.at_end and middle == tree.nodes.items.len,
            });
            const tail = level.len - end;
            // A run with no stable cut has to keep all its leaves.
            if (start == level.len and tree.levels.items.len == 0)
                try tree.nodes.ensureTotalCapacityPrecise(a, start);
            const edges = try tree.nodes.addManyAt(a, middle, start + tail);
            @memcpy(edges[0..start], level[0..start]);
            @memcpy(edges[start..], level[end..]);
            middle += start;
            try tree.levels.append(a, .{ start, tail });

            // Only the first, borrowed level may need more space. Higher
            // levels collapse in place, always writing behind the read cursor.
            const stable = level[start..end];
            try work.ensureTotalCapacityPrecise(a, @divCeil(stable.len, 3));
            work.items = promote(stable, work.allocatedSlice());
            if (work.items.len == 0 and left.levels.len == 0 and right.levels.len == 0) break;
            level = work.items;
        }
        return tree;
    }

    fn interior(nodes: []const Node, bounds: Bounds) [2]usize {
        const none = [2]usize{ nodes.len, nodes.len };
        if (nodes.len <= 1) return none;
        const start = if (bounds.at_start) 0 else stableCut(nodes, false) orelse return none;
        const end = if (bounds.at_end) nodes.len else start + (stableCut(nodes[start..], true) orelse return none);
        return .{ start, end };
    }

    // Three consecutive natural cuts with both gaps in 3...7 make the
    // middle cut independent of the grouping beyond this edge.
    fn stableCut(nodes: []const Node, comptime reverse: bool) ?usize {
        var previous: ?usize = null;
        var good_gap = false;
        for (0..nodes.len) |i| {
            const pos = if (reverse) nodes.len - 1 - i else i;
            if (!naturalCut(nodes[pos].hash)) continue;
            if (previous) |prev| {
                const gap = if (reverse) prev - pos else pos - prev;
                const good = gap >= 3 and gap <= 7;
                if (good and good_gap) return prev + 1;
                good_gap = good;
            }
            previous = pos;
        }
        return null;
    }
};

test "data matches keyed BLAKE3 across block, chunk and subtree boundaries" {
    const buf = try std.testing.allocator.alloc(u8, constants.max_chunk_size + 65);
    defer std.testing.allocator.free(buf);
    var rng = std.Random.DefaultPrng.init(1903);
    rng.random().bytes(buf);

    // Include both sides of the 4-, 8- and 16-lane batch cutoffs.
    for ([_]usize{
        0,   7,  8,  9,  10, 11, 12, 13, 14, 15, 16, 17,
        20,  21, 22, 23, 24, 25, 28, 31, 32, 63, 64, 127,
        128,
    }) |n| {
        for ([_]usize{ 0, 1, 63, 64, 65, 1023 }) |extra| {
            const len = n * 1024 + extra;
            if (len > constants.max_chunk_size + 1) continue;
            const bytes = buf[(n + extra) % 32 ..][0..len];
            try std.testing.expectEqual(keyed(constants.data_key, bytes), data(bytes));
        }
    }
}

test "incremental aggregation matches every small tree" {
    const base = try fromHex("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6");
    for (1..150) |count| {
        const nodes = try std.testing.allocator.alloc(Node, count);
        defer std.testing.allocator.free(nodes);
        for (nodes, 0..) |*node, index| {
            var value = base;
            value[0] = @truncate(index * 37);
            value[24] = @truncate(index * 19);
            node.* = .{ .hash = value, .size = index + 1 };
        }
        var aggregator = Aggregator{};
        for (nodes) |node| try aggregator.add(node);
        const expected = try aggregate(std.testing.allocator, nodes);
        const actual = try aggregator.root();
        if (!eql(expected, actual)) {
            std.debug.print("incremental mismatch at {d}: levels", .{count});
            for (aggregator.lengths) |len| {
                if (len != 0) std.debug.print(" {d}", .{len});
            }
            std.debug.print(" expected {s} actual {s}\n", .{ toHex(expected), toHex(actual) });
            return error.TestExpectedEqual;
        }
    }
}

test "Merkle roots are repeatable and do not consume pending nodes" {
    const allocator = std.testing.allocator;
    for (1..150) |count| {
        var nodes = try allocator.alloc(Node, count + 1);
        defer allocator.free(nodes);
        for (nodes, 0..) |*node, index| {
            node.* = .{ .hash = data(&.{@truncate(index *% 37)}), .size = index + 1 };
        }
        var aggregator = Aggregator{};
        for (nodes[0..count]) |node| try aggregator.add(node);
        const expected = try aggregate(allocator, nodes[0..count]);
        try std.testing.expectEqual(expected, try aggregator.root());
        try std.testing.expectEqual(expected, try aggregator.root());
        try std.testing.expectEqual(keyed(zero, &expected), try aggregator.fileHash());
        try aggregator.add(nodes[count]);
        try std.testing.expectEqual(try aggregate(allocator, nodes), try aggregator.root());
    }
}

test "Merkle aggregation folds at the first natural cut or the ninth child" {
    const forced = Node{ .hash = @splat(1), .size = 1 };
    const natural = Node{ .hash = zero, .size = 1 };
    var tree: Aggregator = .{};
    for (3..10) |n| {
        tree.reset();
        var nodes: [10]Node = @splat(forced);
        if (n < 9) nodes[n - 1] = natural;
        for (nodes[0..n]) |node| try tree.add(node);
        try std.testing.expectEqual(0, tree.lengths[0]);
        try std.testing.expectEqual(1, tree.lengths[1]);
        try std.testing.expectEqual(try aggregate(std.testing.allocator, nodes[0..n]), try tree.root());
        try tree.add(nodes[n]);
        try std.testing.expectEqual(try aggregate(std.testing.allocator, nodes[0 .. n + 1]), try tree.root());
    }
}

test "verification hashes nodes without converting them" {
    const nodes = [_]Node{
        .{ .hash = data("first"), .size = 5 },
        .{ .hash = data("second"), .size = 6 },
    };
    const hashes = [_]Hash{ nodes[0].hash, nodes[1].hash };
    try std.testing.expectEqual(verification(&hashes), verificationNodes(&nodes));
}

test "segment verification supports mixed updates across batches" {
    var nodes: [130]Node = undefined;
    var hashes: [nodes.len]Hash = undefined;
    for (&nodes, &hashes, 0..) |*node, *h, i| {
        h.* = data(&.{@intCast(i)});
        node.* = .{ .hash = h.*, .size = i + 1 };
    }
    var v: Verification = .{};
    v.add(hashes[0]);
    v.update(nodes[1..65]);
    v.update(nodes[65..]);
    try std.testing.expectEqual(verification(&hashes), v.final());
}

test "Merkle nodes serialize zero and full-width sizes" {
    const sizes = [_]u64{ 0, 9, 10, 99, 100, 999, 1000, 65536, 131072, std.math.maxInt(u64) };
    for (sizes) |size| {
        const first = Node{ .hash = data("first"), .size = 0 };
        const last = Node{ .hash = data("last"), .size = size };
        var buf: [2 * 88]u8 = undefined;
        const text = try std.fmt.bufPrint(&buf, "{s} : 0\n{s} : {d}\n", .{ toHex(first.hash), toHex(last.hash), size });
        const expected = Node{ .hash = internal(text), .size = size };
        try std.testing.expectEqual(expected, merge(&.{ first, last }, null));
        try std.testing.expectEqual(expected, merge(&.{first}, last));
    }
}

test "Rust Merkle reference vectors" {
    const a = try fromHex("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6");
    const b = try fromHex("c3e67584b5c4fc2a89837ec39e40f2c8a6bb0b2987ac94cd4b31e5fbdd210a72");
    const c = try fromHex("0d2beb91b9196929a5ddec9f6e306924ddf4a24268e3e59fd8464738d525af37");
    const nodes = [_]Node{
        .{ .hash = a, .size = 100 },
        .{ .hash = b, .size = 200 },
        .{ .hash = c, .size = 300 },
    };
    const root = try aggregate(std.testing.allocator, &nodes);
    try std.testing.expectEqualStrings(
        "71ec1275fca074724e2dd666921b3277c7cee603e4d025bcab2d4050015be2bc",
        &toHex(root),
    );
    const file_hash = try file(std.testing.allocator, &nodes);
    try std.testing.expectEqualStrings(
        "54e55dccc6653c612bdb5576c5d3cb34bb31bc4e100248abccf4c908b3ef7715",
        &toHex(file_hash),
    );
}

test "32 identical nodes match the Rust reference" {
    const item = try fromHex("cfc5d07f6f03c29bbf424132963fe08d19a37d5757aaf520bf08119f05cd56d6");
    const nodes: [32]Node = @splat(.{ .hash = item, .size = 100 });
    const root = try aggregate(std.testing.allocator, &nodes);
    try std.testing.expectEqualStrings(
        "0a0123c1617921883b7e13902095fcb86676e77c49120c33b233003b0af0e0a6",
        &toHex(root),
    );
}

test "empty file hash is zero" {
    try std.testing.expectEqual(zero, try file(std.testing.allocator, &.{}));
}

test "hash hex uses Xet word order" {
    const raw = [32]u8{
        22,  175, 58, 132, 4,   75,  131, 214, 190, 153, 138, 66,  226, 3,   153, 242,
        204, 86,  80, 234, 249, 153, 80,  99,  159, 80,  65,  138, 236, 231, 149, 78,
    };
    const text = "d6834b04843aaf16f29903e2428a99be635099f9ea5056cc4e95e7ec8a41509f";
    try std.testing.expectEqualStrings(text, &toHex(raw));
    try std.testing.expectEqual(raw, try fromHex(text));
    try std.testing.expectEqual(raw, try fromHex("D6834B04843AAF16F29903E2428A99BE635099F9EA5056CC4E95E7EC8A41509F"));
    try std.testing.expectError(error.InvalidHash, fromHex("0000000_00000000000000000000000000000000000000000000000000000000"));
    try std.testing.expectError(error.InvalidHash, fromHex("+000000000000000000000000000000000000000000000000000000000000000"));
    try std.testing.expectError(error.InvalidHash, fromHex("abc"));
}

test "Merkle size overflow preserves the incremental root" {
    const first: Node = .{ .hash = data("a"), .size = std.math.maxInt(u64) };
    const next: Node = .{ .hash = data("b"), .size = 1 };
    try std.testing.expectError(error.SizeOverflow, aggregate(std.testing.allocator, &.{ first, next }));
    var tree: Aggregator = .{};
    try tree.add(first);
    try std.testing.expectError(error.SizeOverflow, tree.add(next));
    try std.testing.expectEqual(first.hash, try tree.root());
}

test "an overflowing Merkle carry leaves every pending group intact" {
    const node = Node{ .hash = @splat(1), .size = 1 };
    var tree: Aggregator = .{ .leaves = 2, .size = 2 };
    // Simulate a carry through every level without building the entire tree.
    for (&tree.levels, &tree.lengths) |*nodes, *len| {
        nodes.* = @splat(node);
        len.* = nodes.len;
    }
    const before = tree;
    try std.testing.expectError(error.TooManyChunks, tree.add(node));
    try std.testing.expectEqualDeep(before, tree);
    try std.testing.expectError(error.TooManyChunks, tree.root());
}

test "table entries sharing a digest prefix remain distinct" {
    const a = std.testing.allocator;
    var m: Map(u8) = .empty;
    defer m.deinit(a);
    var h = zero;
    try m.put(a, h, 1);
    h[8] = 1;
    try m.put(a, h, 2);
    try std.testing.expectEqual(1, m.get(zero).?);
    try std.testing.expectEqual(2, m.get(h).?);
}

test "hex decoder accepts exactly ASCII hex in either nibble of each word" {
    var text: [64]u8 = @splat('0');
    for (0..256) |byte| {
        for ([_]usize{ 0, 1, 15, 16, 31, 32, 47, 48, 62, 63 }) |i| {
            text[i] = @intCast(byte);
            defer text[i] = '0';
            var bytes: Hash = undefined;
            if (std.fmt.hexToBytes(&bytes, &text)) |_| {
                try std.testing.expectEqual(fromStandard(bytes), try fromHex(&text));
            } else |_| {
                try std.testing.expectError(error.InvalidHash, fromHex(&text));
            }
        }
    }
}

test "finalizing a partial Merkle tree preserves the next content-defined cuts" {
    var nodes: [2049]Node = undefined;
    for (&nodes, 0..) |*n, i| n.* = .{ .hash = data(std.mem.asBytes(&i)), .size = i };
    var tree: Aggregator = .{};
    for (nodes, 1..) |n, count| {
        try tree.add(n);
        if (count < 12 or count % 97 == 0 or count == nodes.len)
            try std.testing.expectEqual(try aggregate(std.testing.allocator, nodes[0..count]), try tree.root());
    }
}

test "subtree joins preserve the file hash at every split" {
    const a = std.testing.allocator;
    var nodes: [129]Node = undefined;
    for (&nodes, 0..) |*node, i| node.* = .{ .hash = data(&.{@intCast(i)}), .size = i + 1 };
    const expected = try file(a, &nodes);
    const raw = try aggregate(a, &nodes);
    for (0..nodes.len + 1) |i| {
        var l = try Subtree.init(a, nodes[0..i], .{ .at_start = true });
        defer l.deinit(a);
        var r = try Subtree.init(a, nodes[i..], .{ .at_end = true });
        defer r.deinit(a);
        try std.testing.expect(l.fileHash() == null and r.root() == null);
        try l.append(a, &r);
        try std.testing.expectEqual(raw, l.root().?);
        try std.testing.expectEqual(expected, l.fileHash().?);
    }
}

test "subtree composes interior ranges independently of the inputs" {
    const a = std.testing.allocator;
    const nodes = try a.alloc(Node, 4096);
    defer a.free(nodes);
    for (nodes, 0..) |*node, i| {
        var id: [8]u8 = undefined;
        std.mem.writeInt(u64, &id, i, .little);
        node.* = .{ .hash = data(&id), .size = 65536 };
    }
    const expected = try file(a, nodes);
    var head = try Subtree.init(a, nodes[0..17], .{ .at_start = true });
    defer head.deinit(a);
    {
        var middle = try Subtree.init(a, nodes[17..2048], .{});
        defer middle.deinit(a);
        var next = try Subtree.init(a, nodes[2048..4000], .{});
        defer next.deinit(a);
        var joined = try middle.concat(a, &next);
        defer joined.deinit(a);
        try std.testing.expect(joined.nodes.items.len < 512);
        try std.testing.expect(joined.root() == null);
        try std.testing.expectEqual(middle.size + next.size, joined.size);
        try head.append(a, &joined);
    }
    var end = try Subtree.init(a, nodes[4000..], .{ .at_end = true });
    defer end.deinit(a);
    @memset(nodes, undefined);
    try head.append(a, &end);
    try std.testing.expectEqual(expected, head.fileHash().?);
}

test "subtree distinguishes an empty file from an empty chunk and preserves invalid joins" {
    const a = std.testing.allocator;
    const both = Subtree.Bounds{ .at_start = true, .at_end = true };
    var empty = try Subtree.init(a, &.{}, both);
    defer empty.deinit(a);
    try std.testing.expectEqual(zero, empty.fileHash().?);
    var single = try Subtree.init(a, &.{.{ .hash = zero, .size = 0 }}, both);
    defer single.deinit(a);
    try std.testing.expectEqual(keyed(zero, &zero), single.fileHash().?);

    const big = Node{ .hash = zero, .size = std.math.maxInt(u64) };
    const one = Node{ .hash = zero, .size = 1 };
    try std.testing.expectError(error.SizeOverflow, Subtree.init(a, &.{ big, one }, .{}));
    var l = try Subtree.init(a, &.{big}, .{ .at_start = true });
    defer l.deinit(a);
    var r = try Subtree.init(a, &.{one}, .{ .at_end = true });
    defer r.deinit(a);
    try std.testing.expectError(error.InvalidRange, l.append(a, &empty));
    try std.testing.expectError(error.InvalidRange, empty.append(a, &r));
    try std.testing.expectError(error.SizeOverflow, l.append(a, &r));
    try std.testing.expectEqualSlices(Node, &.{big}, l.nodes.items);
    try std.testing.expectEqualSlices(Node, &.{one}, r.nodes.items);
}

test "subtree keeps both ranges on allocation failure" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const node = Node{ .hash = data("repeat"), .size = 6 };
            const input: [32]Node = @splat(node);
            var l = try Subtree.init(a, &input, .{ .at_start = true });
            defer l.deinit(a);
            var r = try Subtree.init(a, &input, .{ .at_end = true });
            defer r.deinit(a);
            l.append(a, &r) catch |err| {
                try std.testing.expectEqualSlices(Node, &input, l.nodes.items);
                try std.testing.expectEqualSlices(Node, &input, r.nodes.items);
                return err;
            };
            const full: [64]Node = @splat(node);
            try std.testing.expectEqual(try file(std.testing.allocator, &full), l.fileHash().?);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
