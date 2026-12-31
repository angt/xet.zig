//! A Xorb stores a sequence of independently encoded chunks. A complete object also
//! carries a v1 footer with hashes and frame boundaries.

const std = @import("std");
const chunker = @import("chunker.zig");
const constants = @import("constants.zig");
const hashing = @import("hash.zig");
const Compute = @import("compute.zig");
const parallel = @import("parallel.zig");
const lz4 = @import("lz4.zig");
const shard = @import("shard.zig");
const stream = @import("stream.zig");

/// Encoding policy for Xorb chunks. Only the three fixed codecs have wire tags.
pub const Compression = enum(u8) {
    /// Stored as is
    none = 0,
    /// An LZ4 frame
    lz4 = 1,
    /// An LZ4 frame over four interleaved byte groups
    bg4_lz4 = 2,
    /// Select LZ4 or BG4 per chunk. Encoder only.
    auto = 255,
};

/// One chunk of a file and its hash
pub const Chunk = chunker.Chunk;

/// Target chunk metadata a decoded stream must reproduce exactly
pub const ExpectedChunk = hashing.Node;

/// A finished Xorb object and the metadata that describes it
pub const Serialized = struct {
    /// The encoded object, including its footer
    bytes: []u8,
    /// Borrowed from a serializer until its next use.
    borrowed: bool = false,
    /// Length of the chunk stream before the footer
    body_length: usize,
    /// Object hash, also stored in the footer
    hash: hashing.Hash,
    /// Total decoded size of every chunk
    raw_size: u64,
    /// Per-chunk hash and size used for Merkle roots
    nodes: []const hashing.Node,

    /// Releases the object and its metadata
    pub fn deinit(self: *Serialized, allocator: std.mem.Allocator) void {
        if (!self.borrowed) allocator.free(self.bytes);
        allocator.free(self.nodes);
        self.* = undefined;
    }

    /// Returns a shard record borrowing this object's nodes.
    pub fn record(self: *const Serialized) shard.Xorb {
        return .{
            .hash = self.hash,
            .chunks = self.nodes,
            .raw_size = @intCast(self.raw_size),
            .serialized_size = @intCast(self.body_length),
        };
    }

    /// Returns the verification hash over this object's chunk list
    pub fn verificationHash(self: *const Serialized) hashing.Hash {
        return hashing.verificationNodes(self.nodes);
    }
};

/// Errors a Xorb can report
pub const Error = error{
    InvalidXorb,
    UnsupportedVersion,
    UnsupportedCompression,
    InvalidChunkSize,
    InvalidRange,
    HashMismatch,
    SizeMismatch,
};

fn getU24(input: []const u8) usize {
    return std.mem.readInt(u24, input[0..3], .little);
}

fn putU32(output: *std.ArrayList(u8), value: u32) void {
    std.mem.writeInt(u32, output.addManyAsSliceAssumeCapacity(4)[0..4], value, .little);
}

// Interleave two 128-bit lanes, one half at a time. Avoid building a
// 512-bit permutation across four sources just to store four vectors.
inline fn zip(comptime T: type, comptime high: bool, a: @Vector(16, u8), b: @Vector(16, u8)) @Vector(16, u8) {
    const n = 16 / @sizeOf(T);
    const mask = comptime blk: {
        var indices: [n]i32 = undefined;
        for (&indices, 0..) |*m, k| {
            const j: i32 = @intCast(k / 2 + if (high) n / 2 else 0);
            m.* = if (k % 2 == 0) j else ~j;
        }
        break :blk @as(@Vector(n, i32), indices);
    };
    return @bitCast(@shuffle(T, @as(@Vector(n, T), @bitCast(a)), @as(@Vector(n, T), @bitCast(b)), mask));
}

fn shuffle4(comptime pack: bool, noalias input: []const u8, noalias output: []u8) void {
    std.debug.assert(input.len == output.len);
    const n = input.len / 4;
    const extra = input.len % 4;
    const starts = [4]usize{ 0, n + @min(extra, 1), 2 * n + @min(extra, 2), 3 * n + extra };
    const V = @Vector(16, u8);
    var i: usize = 0;
    while (n - i >= 16) : (i += 16) {
        if (pack) {
            const v: @Vector(64, u8) = input[4 * i ..][0..64].*;
            inline for (0..4) |k| {
                const mask = comptime std.simd.iota(i32, 16) * @as(@Vector(16, i32), @splat(4)) +
                    @as(@Vector(16, i32), @splat(k));
                output[starts[k] + i ..][0..16].* = @shuffle(u8, v, undefined, mask);
            }
        } else {
            var v: [4]V = undefined;
            inline for (0..4) |k| v[k] = input[starts[k] + i ..][0..16].*;
            inline for (0..2) |half| {
                const ab = zip(u8, half != 0, v[0], v[1]);
                const cd = zip(u8, half != 0, v[2], v[3]);
                const dest = output[4 * i + half * 32 ..][0..32];
                dest[0..16].* = zip(u16, false, ab, cd);
                dest[16..32].* = zip(u16, true, ab, cd);
            }
        }
    }
    for (i..n) |j| {
        inline for (0..4) |k| {
            if (pack) output[starts[k] + j] = input[4 * j + k] else output[4 * j + k] = input[starts[k] + j];
        }
    }
    for (0..extra) |k| {
        if (pack) output[starts[k] + n] = input[4 * n + k] else output[4 * n + k] = input[starts[k] + n];
    }
}

// Count equal neighbors in four virtual byte groups before packing anything.
// Each sum is at most 64, so the four bytes cannot carry into each other.
inline fn neighbors(data: *const [260]u8) @Vector(4, u8) {
    const V = @Vector(64, u8);
    var counts: V = @splat(0);
    inline for (0..4) |j| {
        const a: V = data[j * 64 ..][0..64].*;
        const b: V = data[j * 64 + 4 ..][0..64].*;
        counts -%= @select(u8, a == b, @as(V, @splat(255)), @as(V, @splat(0)));
    }
    const words: @Vector(16, u32) = @bitCast(counts);
    return @bitCast(@reduce(.Add, words));
}

// A plane of random bytes averages 0.25 equal neighbors per window.
// Require contrast across the chunk. A change of alignment may rotate
// the four groups between windows, so compare the counts locally.
fn preferGroups(data: []const u8) bool {
    if (data.len < 1024) return false;
    const end = data.len - 260;
    var low: u8 = 0;
    var high: u8 = 0;
    for ([_]usize{ 0, end / 2, end }) |at| {
        const hits = neighbors(data[at..][0..260]);
        const most = @reduce(.Max, hits);
        low += @reduce(.Min, hits);
        if (most < 3 or low > 2) return false;
        high += most;
    }
    // Require at least one match per eight comparisons on average.
    return high >= 24;
}

fn footerLength(chunk_count: usize) u32 {
    return @intCast(92 + 40 * chunk_count);
}

fn encodedBound(bytes: u64, count: u32) usize {
    return @intCast(bytes + 8 * count + footerLength(count) + 4);
}

fn checkSize(total: u64, size: usize) !u64 {
    if (size == 0 or size > constants.max_chunk_size or total > constants.max_xorb_size - size)
        return error.InvalidChunkSize;
    return total + size;
}

/// A batch borrows data for one publisher write, only after deduplication.
/// Reserve worst-case slots in the Xorb itself. Positions survive reallocation.
pub const FrameBatch = struct {
    const Slot = struct { input: []const u8, start: usize, size: usize };
    slots: [4 * Compute.max_lanes]Slot = undefined,
    len: usize = 0,
    largest: usize = 0,
    compute: Compute,
    overlap: ?*Overlap = null,

    // Back off after an inline helper. A successful smaller team does not
    // tell us whether the full team would fit. Keep sharing until a block
    // has no parallel frame work or the next scan runs inline.
    pub const Overlap = struct {
        shared: bool = false,
        share_next: bool = false,

        pub fn next(o: *Overlap, pending: bool) ?*Overlap {
            o.* = .{ .shared = pending and o.share_next };
            return if (pending) o else null;
        }

        // Leave at least two lanes per stage when sharing. The caller
        // participates in encoding and keeps the odd lane.
        fn limit(o: Overlap, width: usize) usize {
            return if (o.shared and width >= 4) width - width / 2 else width;
        }
    };

    fn reserve(b: *FrameBatch, s: *Serializer, input: []const u8) void {
        const size = 8 + lz4.frameBound(input.len);
        b.slots[b.len] = .{ .input = input, .start = s.output.items.len, .size = size };
        b.len += 1;
        b.largest = @max(b.largest, input.len);
        _ = s.output.addManyAsSliceAssumeCapacity(size);
    }

    fn encode(slots: []Slot, output: []u8, groups: []u8, stride: usize, lane: usize, index: usize) void {
        const slot = &slots[index];
        var scratch: lz4.Scratch = undefined;
        var local: Serializer = .{
            .compression = .bg4_lz4,
            .output = .initBuffer(output[slot.start..][0..slot.size]),
            .scratch = &scratch,
            .transformed = .initBuffer(groups[lane * stride ..][0..stride]),
        };
        // Both buffers have the codec's full upper bound. Only the caller allocates.
        @call(.always_inline, Serializer.writeFrame, .{ &local, std.mem.Allocator.failing, slot.input, true }) catch unreachable;
        slot.size = local.output.items.len;
    }

    pub fn flush(b: *FrameBatch, s: *Serializer, a: std.mem.Allocator) !void {
        if (b.len == 0) return;
        const slots = b.slots[0..b.len];
        const ends = s.chunks.items(.end)[s.chunks.len - b.len ..];
        var pos = slots[0].start;
        const width = b.compute.width(s.output.items.len - pos);
        const lanes = @min(b.len, if (b.overlap) |o| o.limit(width) else width);
        const stride = std.mem.alignForward(usize, b.largest, 64);
        const spare = s.output.unusedCapacitySlice();
        defer {
            b.len = 0;
            b.largest = 0;
        }
        if (lanes > 1 and spare.len < lanes * stride and s.transformed.capacity < lanes * stride) {
            // Extra scratch is optional. A constrained allocator can still run
            // the normal encoder with a single reusable transform buffer.
            s.transformed.ensureTotalCapacityPrecise(a, lanes * constants.max_chunk_size) catch {};
        }
        const groups = if (spare.len >= lanes * stride) spare else s.transformed.allocatedSlice();
        if (lanes == 1 or groups.len < lanes * stride) {
            s.output.items.len = pos;
            for (slots, ends) |slot, *end| {
                try s.writeFrame(a, slot.input, true);
                end.* = @intCast(s.output.items.len);
            }
            return;
        }
        const ran_inline = parallel.forEachLane(b.compute.io, lanes, b.len, encode, .{ slots, s.output.items, groups, stride });
        if (b.overlap) |o| {
            if (o.shared or ran_inline) o.share_next = true;
        }
        // Completed frames never extend past the beginning of the next slot.
        for (slots, ends) |slot, *end| {
            if (pos != slot.start) @memmove(s.output.items[pos..][0..slot.size], s.output.items[slot.start..][0..slot.size]);
            pos += slot.size;
            end.* = @intCast(pos);
        }
        s.output.items.len = pos;
    }
};

/// Builds one Xorb incrementally. Each `add` borrows the input only for that call.
pub const Serializer = struct {
    /// Per-chunk compression policy
    compression: Compression,
    /// The encoded chunk stream
    output: std.ArrayList(u8) = .empty,
    /// One entry per encoded frame, with contiguous nodes for hashing.
    chunks: std.MultiArrayList(struct { node: hashing.Node, end: u32 }) = .empty,
    /// Total decoded size of the chunks added so far
    raw_size: u64 = 0,
    /// Reusable compression scratch, allocated on first use
    scratch: ?*lz4.Scratch = null,
    /// Scratch for the byte group transform of `bg4_lz4`
    transformed: std.ArrayList(u8) = .empty,

    /// Creates an empty serializer
    pub fn init(compression: Compression) Serializer {
        return .{ .compression = compression };
    }

    /// Releases every buffer and the compression scratch
    pub fn deinit(self: *Serializer, allocator: std.mem.Allocator) void {
        self.output.deinit(allocator);
        self.chunks.deinit(allocator);
        if (self.scratch) |scratch| allocator.destroy(scratch);
        self.transformed.deinit(allocator);
        self.* = undefined;
    }

    /// Avoid growing a nearly full recycled buffer past the largest
    /// possible object. Every frame falls back to raw bytes if larger.
    pub fn reserveFrame(
        self: *Serializer,
        allocator: std.mem.Allocator,
        size: usize,
        max_bytes: u64,
        max_chunks: u32,
        recycle: bool,
    ) !void {
        const frame = if (self.compression == .none or size <= lz4.overhead) size else lz4.frameBound(size);
        const needed = self.output.items.len + 8 + frame;
        if (needed <= self.output.capacity) return;
        // A compressed frame permanently reduces the upper bound. Reserve the
        // next header and payload together, leaving room for further frames.
        const raw: usize = @intCast(self.raw_size + 8 * self.chunks.len);
        // Reserved parallel slots include LZ4 framing until compaction.
        const saved = raw -| self.output.items.len;
        var grown = @max(std.ArrayList(u8).growCapacity(needed), needed + self.output.capacity);
        var limit = encodedBound(max_bytes, max_chunks) -| saved;
        if (recycle and max_bytes >= constants.max_chunk_size) {
            // Bound the payload by the remaining slots. For short chunks
            // allow the frame count to grow beyond the canonical estimate.
            const used: u32 = @intCast(self.chunks.len);
            const bytes = @min(max_bytes, self.raw_size + (max_chunks - used) * constants.max_chunk_size);
            const estimate = @max(2 * used, @divCeil(bytes, constants.min_chunk_size));
            const count: u32 = @intCast(@min(max_chunks, estimate));
            // The next Xorb may compress less. Only the original bound
            // on this Xorb can assume the savings already seen.
            limit = @min(limit, encodedBound(bytes, count));
            // Include the footer when this could be the last doubling.
            if (saved != 0 and grown >= limit / 2) grown += footerLength(count) + 4;
        }
        try self.output.ensureTotalCapacityPrecise(allocator, @max(needed, @min(limit, grown)));
    }

    // Borrow unused output beyond the largest possible frame. When that
    // fits, appending the frame cannot move the buffer or overwrite the groups.
    fn group(self: *Serializer, allocator: std.mem.Allocator, input: []const u8) ![]const u8 {
        const spare = self.output.unusedCapacitySlice();
        const bound = lz4.frameBound(input.len);
        const dst = if (spare.len >= bound + input.len)
            spare[bound..][0..input.len]
        else buf: {
            try self.transformed.resize(allocator, input.len);
            break :buf self.transformed.items;
        };
        shuffle4(true, input, dst);
        return dst;
    }

    inline fn compress(self: *Serializer, allocator: std.mem.Allocator, input: []const u8, dense: bool) !Compression {
        if (self.compression == .none or input.len <= lz4.overhead) return .none;
        if (self.scratch == null) self.scratch = try allocator.create(lz4.Scratch);

        // Only use the sparse search on weight-like planes. Forced BG4
        // still groups other data, then uses the ordinary LZ4 search.
        const grouped = dense or self.compression == .bg4_lz4;
        const source = if (grouped) try self.group(allocator, input) else input;
        const smaller = if (dense)
            try lz4.appendFrame(allocator, source, &self.output, self.scratch.?, .grouped)
        else
            try lz4.appendFrame(allocator, source, &self.output, self.scratch.?, .smaller);
        if (!smaller) return .none;
        return if (grouped) .bg4_lz4 else .lz4;
    }

    fn writeFrame(self: *Serializer, allocator: std.mem.Allocator, input: []const u8, dense: bool) !void {
        const start = self.output.items.len;
        errdefer self.output.shrinkRetainingCapacity(start);
        _ = try self.output.addManyAsSlice(allocator, 8);
        const codec = try self.compress(allocator, input, dense);
        if (codec == .none) try self.output.appendSlice(allocator, input);

        const header = self.output.items[start..][0..8];
        header[0] = 0;
        std.mem.writeInt(u24, header[1..4], @intCast(self.output.items.len - start - 8), .little);
        header[4] = @backingInt(codec);
        std.mem.writeInt(u24, header[5..8], @intCast(input.len), .little);
    }

    /// Encodes one nonempty chunk using the supplied hash. Returns
    /// `error.InvalidChunkSize` for a size violation or `error.InvalidRange` for too
    /// many chunks.
    pub fn add(self: *Serializer, allocator: std.mem.Allocator, chunk: Chunk) !void {
        return self.addFrame(allocator, chunk, null);
    }

    /// The publisher has already reserved the largest possible frame. Only
    /// chunks selected for grouped search are expensive enough to schedule.
    pub fn addFrame(self: *Serializer, allocator: std.mem.Allocator, chunk: Chunk, batch: ?*FrameBatch) !void {
        if (self.chunks.len == constants.max_xorb_chunks) return error.InvalidRange;
        const raw_size = try checkSize(self.raw_size, chunk.data.len);
        try self.chunks.ensureUnusedCapacity(allocator, 1);
        const dense = (self.compression == .auto or self.compression == .bg4_lz4) and preferGroups(chunk.data);
        if (batch) |b| {
            if (b.len == b.slots.len or !dense) try b.flush(self, allocator);
        }
        if (dense and batch != null) {
            batch.?.reserve(self, chunk.data);
        } else try self.writeFrame(allocator, chunk.data, dense);
        self.chunks.appendAssumeCapacity(.{
            .node = chunk.node(),
            .end = @intCast(self.output.items.len),
        });
        self.raw_size = raw_size;
    }

    /// Appends the footer and transfers the serialized object to the caller. The
    /// serializer can be reused.
    pub fn finish(self: *Serializer, allocator: std.mem.Allocator) !Serialized {
        return self.finishForStore(allocator, false);
    }

    /// Synchronous stores can borrow the bytes until the next call to add.
    /// The caller always owns the nodes.
    pub fn finishForStore(self: *Serializer, allocator: std.mem.Allocator, borrow: bool) !Serialized {
        const chunks = self.chunks.slice();
        if (chunks.len == 0) return error.InvalidRange;
        const nodes = chunks.items(.node);
        const body_length = self.output.items.len;
        errdefer self.output.shrinkRetainingCapacity(body_length);
        const info_length = footerLength(chunks.len);
        const out = &self.output;
        try out.ensureTotalCapacityPrecise(allocator, body_length + info_length + 4);
        // The footer reserves 40 bytes per chunk, more than the first parent level.
        var scratch = std.heap.FixedBufferAllocator.init(out.unusedCapacitySlice());
        const object_hash = try hashing.xorb(scratch.allocator(), nodes);
        out.appendSliceAssumeCapacity("XETBLOB\x01");
        out.appendSliceAssumeCapacity(&object_hash);
        out.appendSliceAssumeCapacity("XBLBHSH\x00");
        putU32(out, @intCast(chunks.len));
        for (nodes) |node| out.appendSliceAssumeCapacity(&node.hash);
        out.appendSliceAssumeCapacity("XBLBBND\x01");
        putU32(out, @intCast(chunks.len));
        for (chunks.items(.end)) |boundary| putU32(out, boundary);
        var end: u32 = 0;
        for (nodes) |node| {
            end += @intCast(node.size);
            putU32(out, end);
        }
        putU32(out, @intCast(chunks.len));
        putU32(out, @intCast(52 + 40 * chunks.len));
        putU32(out, @intCast(40 + 8 * chunks.len));
        @memset(out.addManyAsSliceAssumeCapacity(16), 0);
        std.debug.assert(out.items.len - body_length == info_length);
        putU32(out, info_length);

        const owned = try allocator.dupe(hashing.Node, nodes);
        errdefer allocator.free(owned);
        const bytes = if (borrow)
            out.items
        else if (out.capacity == out.items.len)
            out.toOwnedSliceAssert()
        else
            try out.toOwnedSlice(allocator);
        // clearRetainingCapacity would invalidate the store's borrowed bytes.
        if (borrow) out.items.len = 0;
        const raw_size = self.raw_size;
        self.chunks.clearRetainingCapacity();
        self.raw_size = 0;
        return .{
            .bytes = bytes,
            .borrowed = borrow,
            .body_length = body_length,
            .hash = object_hash,
            .raw_size = raw_size,
            .nodes = owned,
        };
    }
};

/// Encodes a complete list of chunks into one Xorb
pub fn serialize(
    allocator: std.mem.Allocator,
    chunks: []const Chunk,
    compression: Compression,
) !Serialized {
    var total: u64 = 0;
    for (chunks, 0..) |chunk, i| {
        if (i == constants.max_xorb_chunks) return error.InvalidRange;
        total = try checkSize(total, chunk.data.len);
    }
    const count: u32 = @intCast(chunks.len);
    if (count == 0) return error.InvalidRange;

    var serializer: Serializer = .init(compression);
    defer serializer.deinit(allocator);
    try serializer.chunks.setCapacity(allocator, count);
    if (compression == .none)
        try serializer.output.ensureTotalCapacityPrecise(allocator, encodedBound(total, count));
    for (chunks) |chunk| {
        try serializer.reserveFrame(allocator, chunk.data.len, total, count, false);
        try serializer.add(allocator, chunk);
    }
    return serializer.finish(allocator);
}

/// A frame table that borrows a v1 footer. Parsing the table alone does not verify the
/// payload.
pub const Frames = struct {
    /// Object hash from the footer
    hash: hashing.Hash,
    /// Length of the chunk stream before the footer
    body_length: usize,
    /// Number of chunks in the object
    chunk_count: usize,
    /// Encoded end offset of each chunk, borrowed from the footer
    ends: []const u8,

    /// Reads the frame table from a complete object
    pub fn init(object: []const u8) !Frames {
        return initTail(object, object.len);
    }

    /// Parses the tail of an object of known size. Include the whole footer and
    /// four-byte trailer. Keep the bytes immutable for the lifetime of the table.
    pub fn initTail(input: []const u8, object_size: u64) !Frames {
        if (input.len > object_size or input.len < 4 + 60) return error.InvalidXorb;
        const info_length = std.mem.readInt(u32, input[input.len - 4 ..][0..4], .little);
        if (info_length < 60 or info_length > input.len - 4) return error.InvalidXorb;
        const body_length = std.math.cast(usize, object_size - 4 - info_length) orelse return error.InvalidXorb;
        const info = input[input.len - 4 - info_length .. input.len - 4];
        if (!std.mem.eql(u8, info[0..7], "XETBLOB")) return error.InvalidXorb;
        if (info[7] != 1) return error.UnsupportedVersion;
        if (!std.mem.eql(u8, info[40..47], "XBLBHSH") or info[47] != 0)
            return error.InvalidXorb;
        const count = std.mem.readInt(u32, info[48..52], .little);
        if (info_length != 92 + 40 * @as(u64, count)) return error.InvalidXorb;
        const hash = info[8..40].*;
        const boundary_start = 52 + 32 * count;
        if (!std.mem.eql(u8, info[boundary_start..][0..7], "XBLBBND") or
            info[boundary_start + 7] != 1) return error.InvalidXorb;
        const boundary_count = std.mem.readInt(u32, info[boundary_start + 8 ..][0..4], .little);
        if (boundary_count != count) return error.InvalidXorb;
        const tail = info[info.len - 28 ..];
        if (std.mem.readInt(u32, tail[0..4], .little) != count or
            std.mem.readInt(u32, tail[4..8], .little) != info.len - 40 or
            std.mem.readInt(u32, tail[8..12], .little) != info.len - boundary_start)
            return error.InvalidXorb;
        const boundaries = info[boundary_start + 12 ..][0 .. 4 * count];
        var previous: u32 = 0;
        for (0..count) |i| {
            const end = std.mem.readInt(u32, boundaries[i * 4 ..][0..4], .little);
            if (end <= previous or end > body_length) return error.InvalidXorb;
            previous = end;
        }
        if (previous != body_length) return error.InvalidXorb;
        return .{ .body_length = body_length, .chunk_count = count, .hash = hash, .ends = boundaries };
    }

    /// Converts the half-open chunk range `[first, end)` to an inclusive byte range in
    /// the encoded Xorb.
    pub fn range(self: Frames, first: u32, end: u32) !stream.ByteRange {
        if (first >= end or end > self.chunk_count) return error.InvalidRange;
        return .{
            .start = if (first == 0) 0 else self.endOffset(first - 1),
            .end = self.endOffset(end - 1) - 1,
        };
    }

    fn endOffset(self: Frames, chunk: usize) u32 {
        return std.mem.readInt(u32, self.ends[chunk * 4 ..][0..4], .little);
    }
};

/// Reads the frame table from a complete object
pub const parseFooter = Frames.init;

/// A decoded range and the decoded size of each chunk
pub const Decoded = struct {
    /// Decoded bytes of every selected chunk
    bytes: []u8,
    /// Decoded size of each selected chunk
    chunk_lengths: []u32,

    /// Releases the bytes and the length list
    pub fn deinit(self: *Decoded, allocator: std.mem.Allocator) void {
        allocator.free(self.bytes);
        allocator.free(self.chunk_lengths);
        self.* = undefined;
    }
};

/// Decodes a complete object or a raw range of chunk records
pub fn decodeRange(
    allocator: std.mem.Allocator,
    input: []const u8,
    start: u32,
    end: u32,
) !Decoded {
    if (start >= end) return error.InvalidRange;
    const footer = parseFooter(input) catch null;
    if (footer) |value| {
        if (end > value.chunk_count) return error.InvalidRange;
    }
    const body_length = if (footer) |value| value.body_length else input.len;

    var lengths: std.ArrayList(u32) = .empty;
    errdefer lengths.deinit(allocator);
    var output: std.ArrayList(u8) = .empty;
    errdefer output.deinit(allocator);
    var source = std.Io.Reader.fixed(input[0..body_length]);
    var decoder: Decoder = .{ .allocator = allocator, .source = &source };
    defer decoder.clearAndFree();
    var index: u32 = 0;
    while (source.bufferedLen() != 0 and (footer == null or index < end)) : (index += 1) {
        const h = try decoder.header(true);
        if (index < start or index >= end) {
            source.toss(h.encoded);
            continue;
        }
        const dest = try output.addManyAsSlice(allocator, h.size);
        _ = try decoder.read(h, dest);
        try lengths.append(allocator, @intCast(h.size));
    }
    if (index < end) return error.InvalidRange;
    if ((footer == null or end == footer.?.chunk_count) and source.bufferedLen() != 0)
        return error.InvalidXorb;
    const bytes = try output.toOwnedSlice(allocator);
    errdefer allocator.free(bytes);
    const chunk_lengths = try lengths.toOwnedSlice(allocator);
    return .{
        .bytes = bytes,
        .chunk_lengths = chunk_lengths,
    };
}

/// Indexes encoded frames in a range with one offset per frame and a final end offset.
pub fn indexFrames(data: []const u8, offsets: []u32) !void {
    if (offsets.len == 0 or data.len > std.math.maxInt(u32)) return error.InvalidRange;
    var pos: usize = 0;
    offsets[0] = 0;
    for (offsets[1..]) |*end| {
        if (data.len - pos < 8) return error.InvalidXorb;
        const n = getU24(data[pos + 1 ..][0..3]);
        if (n > data.len - pos - 8) return error.InvalidXorb;
        pos += 8 + n;
        end.* = @intCast(pos);
    }
}

/// Borrows an entire uncompressed frame after validating its header and both sizes.
pub fn rawFrame(data: []const u8) ?[]const u8 {
    if (data.len <= 8 or data.len - 8 > constants.max_chunk_size) return null;
    const n = data.len - 8;
    if (data[0] != 0 or data[4] != 0 or getU24(data[1..4]) != n or
        getU24(data[5..8]) != n) return null;
    return data[8..];
}

fn readError(err: std.Io.Reader.Error) error{ InvalidXorb, ReadFailed } {
    return switch (err) {
        error.EndOfStream => error.InvalidXorb,
        error.ReadFailed => error.ReadFailed,
    };
}

/// A single range can be decoded in groups. Only the codec scratch survives a group.
pub const Decoder = struct {
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    encoded: []u8 = &.{},
    decoded: []u8 = &.{},

    pub fn clearAndFree(d: *Decoder) void {
        d.allocator.free(d.encoded);
        d.allocator.free(d.decoded);
        d.encoded = &.{};
        d.decoded = &.{};
    }

    fn scratch(d: *Decoder, buffer: *[]u8, n: usize) ![]u8 {
        if (n > buffer.len) {
            // Grow like ArrayList, capped at one frame. Only encoded data can exceed the chunk limit.
            const limit: usize = if (n <= constants.max_chunk_size) constants.max_chunk_size else 2 * constants.max_chunk_size;
            d.allocator.free(buffer.*);
            buffer.* = &.{};
            buffer.* = try d.allocator.alloc(u8, @min(limit, std.ArrayList(u8).growCapacity(n)));
        }
        return buffer.*[0..n];
    }

    const Header = struct { encoded: usize, size: usize, codec: u8 };

    fn header(d: *Decoder, comptime fixed: bool) !Header {
        var bytes: [8]u8 = undefined;
        d.source.readSliceAll(&bytes) catch |err| return readError(err);
        if (bytes[0] != 0) return error.UnsupportedVersion;
        const encoded = getU24(bytes[1..4]);
        const size = getU24(bytes[5..8]);
        if (encoded > 2 * constants.max_chunk_size or size == 0 or size > constants.max_chunk_size or
            (fixed and encoded > d.source.bufferedLen())) return error.InvalidChunkSize;
        return .{ .encoded = encoded, .size = size, .codec = bytes[4] };
    }

    fn payload(d: *Decoder, n: usize, spare: []u8) ![]const u8 {
        if (n <= d.source.buffer.len) return d.source.take(n) catch |err| return readError(err);
        const bytes = if (n <= spare.len) spare[0..n] else try d.scratch(&d.encoded, n);
        d.source.readSliceAll(bytes) catch |err| return readError(err);
        return bytes;
    }

    // Fill the start of buffer when supplied. Otherwise borrow the reader or scratch.
    fn read(d: *Decoder, h: Header, buffer: ?[]u8) ![]const u8 {
        const dest = if (buffer) |buf| buf[0..h.size] else null;
        const codec = std.enums.fromInt(Compression, h.codec) orelse return error.UnsupportedCompression;
        if (codec == .auto) return error.UnsupportedCompression;
        if (codec == .none) {
            if (h.encoded != h.size) return error.SizeMismatch;
            const bytes = dest orelse return d.payload(h.size, &.{});
            d.source.readSliceAll(bytes) catch |err| return readError(err);
            return bytes;
        }

        // The encoded and decoded slices must be disjoint. With BG4, the
        // final output can hold the input until we unshuffle the raw bytes.
        const tail: []u8 = if (buffer) |buf| buf[h.size..] else &.{};
        const input = try d.payload(h.encoded, if (codec == .lz4) tail else dest orelse &.{});
        const raw = if (codec == .lz4 and dest != null)
            dest.?
        else if (tail.len >= h.size)
            tail[0..h.size]
        else
            try d.scratch(&d.decoded, h.size);
        lz4.decompressInto(input, raw) catch return error.InvalidXorb;
        if (codec == .lz4) return raw;
        // The compressed payload is dead. Its storage can hold the unshuffled bytes.
        const bytes = dest orelse try d.scratch(&d.encoded, h.size);
        shuffle4(false, raw, bytes);
        return bytes;
    }

    pub const Options = struct {
        expected: ?[]const ExpectedChunk = null,
        ends: ?[]u64 = null,
        bounded: bool = false,
        verifier: ?*@import("verify.zig").Verifier = null,
    };
    pub const Result = struct { bytes: u64, count: u32 };

    /// In bounded mode, stop before a new header if a full frame might not fit.
    pub fn decode(d: *Decoder, start: u32, end: u32, sink: *std.Io.Writer, opts: Options) !Result {
        if (start >= end) return error.InvalidRange;
        if (opts.ends) |offsets| if (offsets.len != end - start) return error.SizeMismatch;
        if (opts.expected) |chunks| if (chunks.len != end - start) return error.SizeMismatch;
        var total: u64 = 0;
        var index: u32 = 0;
        while (index < end) : (index += 1) {
            if (opts.bounded and index > start and sink.unusedCapacityLen() < constants.max_chunk_size) break;
            const h = try d.header(false);
            if (index < start) {
                d.source.discardAll(h.encoded) catch |err| return readError(err);
                continue;
            }
            if (opts.expected) |chunks| if (chunks[index - start].size != h.size) return error.SizeMismatch;
            const direct = sink.unusedCapacityLen() >= h.size;
            const bytes = try d.read(h, if (direct) sink.unusedCapacitySlice() else null);
            if (opts.verifier) |v| try v.frame(bytes);
            if (direct) sink.advance(h.size) else try sink.writeAll(bytes);
            total += h.size;
            if (opts.ends) |offsets| offsets[index - start] = total;
        }
        return .{ .bytes = total, .count = index - start };
    }
};

/// Decodes `[start, end)` one frame at a time and returns the decoded byte count.
pub fn decodeStream(
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    start: u32,
    end: u32,
    sink: *std.Io.Writer,
) !u64 {
    return decodeStreamSized(allocator, source, start, end, null, sink);
}

/// Decodes `[start, end)` and checks chunk sizes when `expected` is present. Hash
/// checks belong to the caller.
pub fn decodeStreamSized(
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    start: u32,
    end: u32,
    expected: ?[]const ExpectedChunk,
    sink: *std.Io.Writer,
) !u64 {
    return (try decodeFrames(allocator, source, start, end, sink, .{ .expected = expected })).bytes;
}

/// Decode one range, optionally checking sizes and recording frame ends.
pub fn decodeFrames(
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    start: u32,
    end: u32,
    sink: *std.Io.Writer,
    opts: Decoder.Options,
) !Decoder.Result {
    var decoder: Decoder = .{ .allocator = allocator, .source = source };
    defer decoder.clearAndFree();
    return decoder.decode(start, end, sink, opts);
}

/// Checks that `input` is a complete Xorb with hash `expected`
pub fn verifyHash(allocator: std.mem.Allocator, input: []const u8, expected: hashing.Hash) !void {
    const footer = try parseFooter(input);
    if (!hashing.eql(expected, footer.hash)) return error.HashMismatch;
    return verifyChunks(allocator, input, footer);
}

/// Checks the chunks, the footer and the object hash of a complete Xorb
pub fn verify(allocator: std.mem.Allocator, input: []const u8) !void {
    return verifyChunks(allocator, input, try parseFooter(input));
}

fn verifyChunks(allocator: std.mem.Allocator, input: []const u8, footer: Frames) !void {
    const info = input[footer.body_length .. input.len - 4];
    const hashes = info[52..][0 .. 32 * footer.chunk_count];
    const unpacked_boundaries = info[64 + 36 * footer.chunk_count ..][0 .. 4 * footer.chunk_count];
    var source = std.Io.Reader.fixed(input[0..footer.body_length]);
    var decoder: Decoder = .{ .allocator = allocator, .source = &source };
    defer decoder.clearAndFree();
    var nodes: hashing.Aggregator = .{};
    for (0..footer.chunk_count) |index| {
        const h = try decoder.header(true);
        const chunk_hash = hashing.data(try decoder.read(h, null));
        if (!hashing.eql(chunk_hash, hashes[index * 32 ..][0..32].*)) return error.HashMismatch;
        try nodes.add(.{ .hash = chunk_hash, .size = h.size });
        if (source.seek != footer.endOffset(index)) return error.InvalidXorb;
        const unpacked_end = std.mem.readInt(u32, unpacked_boundaries[index * 4 ..][0..4], .little);
        if (unpacked_end != nodes.size) return error.InvalidXorb;
    }
    if (source.bufferedLen() != 0) return error.InvalidXorb;
    const actual = try nodes.root();
    if (!hashing.eql(actual, footer.hash)) return error.HashMismatch;
}

test "footer ranges select encoded frames after compression" {
    const a = std.testing.allocator;
    const repeated: [4096]u8 = @splat('z');
    const chunks = [_]Chunk{
        .{ .data = &repeated, .hash = hashing.data(&repeated) },
        .{ .data = "tail", .hash = hashing.data("tail") },
    };
    for ([_]Compression{ .lz4, .bg4_lz4 }) |codec| {
        var object = try serialize(a, &chunks, codec);
        defer object.deinit(a);
        const frames = try Frames.init(object.bytes);
        const first = try frames.range(0, 1);
        const last = try frames.range(1, 2);
        try std.testing.expect(first.end + 1 == last.start and last.start < repeated.len);
        try std.testing.expectEqual(@as(u64, object.body_length), last.end + 1);
        var decoded = try decodeRange(a, object.bytes[@intCast(last.start)..][0..@intCast(last.end + 1 - last.start)], 0, 1);
        defer decoded.deinit(a);
        try std.testing.expectEqualStrings("tail", decoded.bytes);
    }
}

test "raw serialization reserves the complete Xorb once" {
    const t = std.testing;
    const data: [4096]u8 = @splat(1);
    const chunks: [32]Chunk = @splat(.{ .data = &data, .hash = hashing.data(&data) });
    var tracked = t.FailingAllocator.init(t.allocator, .{});
    const a = tracked.allocator();
    var object = try serialize(a, &chunks, .none);
    defer object.deinit(a);
    // Chunk metadata, output and the returned nodes.
    try t.expect(tracked.allocations <= 3);
    try t.expectEqual(0, tracked.resize_index);
    try t.expectEqual(encodedBound(data.len * chunks.len, chunks.len), object.bytes.len);
    try verify(a, object.bytes);
}

test "serialization validates the entire input before reserving storage" {
    const t = std.testing;
    const full: [constants.max_chunk_size]u8 = @splat(0);
    const chunks: [constants.max_xorb_size / full.len + 1]Chunk = @splat(.{ .data = &full, .hash = hashing.zero });
    try t.expectError(error.InvalidChunkSize, serialize(t.failing_allocator, &chunks, .lz4));
    try t.expectError(error.InvalidRange, serialize(t.failing_allocator, &.{}, .none));
}

test "serialize releases direct compression scratch after allocation failures" {
    const support = @import("test_support");
    var first: [65_536]u8 = undefined;
    var second: [32_768]u8 = undefined;
    for (&first, 0..) |*byte, index| byte.* = @truncate(index *% 73 +% index / 131);
    for (&second, 0..) |*byte, index| byte.* = @truncate(index *% 37 +% index / 79);
    const chunks = [_]Chunk{
        .{ .data = &first, .hash = hashing.data(&first) },
        .{ .data = &second, .hash = hashing.data(&second) },
    };

    for ([_]Compression{ .lz4, .bg4_lz4, .auto }) |compression| {
        var baseline = support.TrackingAllocator{ .backing = std.testing.allocator };
        defer baseline.deinit();
        var object = try serialize(baseline.allocator(), &chunks, compression);
        object.deinit(baseline.allocator());
        try std.testing.expectEqual(@as(usize, 0), baseline.outstanding());

        for (0..baseline.allocation_count) |fail_at| {
            var tracker = support.TrackingAllocator{
                .backing = std.testing.allocator,
                .fail_at = fail_at,
            };
            defer tracker.deinit();
            if (serialize(tracker.allocator(), &chunks, compression)) |value| {
                var serialized = value;
                serialized.deinit(tracker.allocator());
            } else |err| {
                try std.testing.expectEqual(error.OutOfMemory, err);
            }
            try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
            try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
            try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
        }
    }
}

test "incremental serialization is identical and retryable after allocation failure" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(42);
    var input: [128 * 1024]u8 = undefined;
    prng.random().bytes(&input);
    const chunk = Chunk{ .data = &input, .hash = hashing.data(&input) };
    for ([_]Compression{ .lz4, .bg4_lz4, .auto }) |compression| {
        var expected = try serialize(allocator, &.{chunk}, compression);
        defer expected.deinit(allocator);

        var baseline: support.TrackingAllocator = .{ .backing = allocator };
        defer baseline.deinit();
        var baseline_serializer: Serializer = .init(compression);
        try baseline_serializer.add(baseline.allocator(), chunk);
        const add_allocations = baseline.allocation_count;
        var baseline_object = try baseline_serializer.finish(baseline.allocator());
        const finish_allocations = baseline.allocation_count - add_allocations;
        baseline_object.deinit(baseline.allocator());
        baseline_serializer.deinit(baseline.allocator());
        try std.testing.expectEqual(@as(usize, 0), baseline.outstanding());

        for (0..add_allocations + finish_allocations) |fail_at| {
            var tracker: support.TrackingAllocator = .{
                .backing = allocator,
                .fail_at = fail_at,
            };
            defer tracker.deinit();
            var serializer: Serializer = .init(compression);
            errdefer serializer.deinit(tracker.allocator());
            if (fail_at < add_allocations) {
                try std.testing.expectError(
                    error.OutOfMemory,
                    serializer.add(tracker.allocator(), chunk),
                );
                try std.testing.expectEqual(@as(usize, 0), serializer.output.items.len);
                try std.testing.expectEqual(@as(usize, 0), serializer.chunks.len);
                tracker.fail_at = null;
                try serializer.add(tracker.allocator(), chunk);
            } else {
                try serializer.add(tracker.allocator(), chunk);
                try std.testing.expectError(
                    error.OutOfMemory,
                    serializer.finish(tracker.allocator()),
                );
                try std.testing.expectEqualSlices(
                    u8,
                    expected.bytes[0..expected.body_length],
                    serializer.output.items,
                );
                try std.testing.expectEqual(@as(usize, 1), serializer.chunks.len);
                try std.testing.expectEqual(@as(u64, input.len), serializer.raw_size);
                tracker.fail_at = null;
            }
            var actual = try serializer.finish(tracker.allocator());
            try std.testing.expectEqualSlices(u8, expected.bytes, actual.bytes);
            try std.testing.expectEqualSlices(hashing.Node, expected.nodes, actual.nodes);
            actual.deinit(tracker.allocator());
            serializer.deinit(tracker.allocator());
            try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
        }
    }
}

test "Serializer is unmanaged and allocates scratch only for compression" {
    const allocator = std.testing.allocator;
    const bytes: [256]u8 = @splat(7);
    const chunk = Chunk{ .data = &bytes, .hash = hashing.data(&bytes) };
    var plain: Serializer = .init(.none);
    defer plain.deinit(allocator);
    try std.testing.expect(plain.scratch == null);
    try plain.add(allocator, chunk);
    try std.testing.expect(plain.scratch == null);
    var plain_object = try plain.finish(allocator);
    defer plain_object.deinit(allocator);

    var compressed: Serializer = .init(.lz4);
    defer compressed.deinit(allocator);
    try compressed.add(allocator, chunk);
    try std.testing.expect(compressed.scratch != null);
    var compressed_object = try compressed.finish(allocator);
    defer compressed_object.deinit(allocator);
    try std.testing.expect(compressed.scratch != null);
}

test "V1 Xorb round trip and footer verification" {
    const allocator = std.testing.allocator;
    const chunks = [_]Chunk{
        .{ .data = "first chunk", .hash = hashing.data("first chunk") },
        .{ .data = "second chunk", .hash = hashing.data("second chunk") },
        .{ .data = "third chunk", .hash = hashing.data("third chunk") },
    };
    for ([_]Compression{ .none, .lz4, .bg4_lz4 }) |compression| {
        var object = try serialize(allocator, &chunks, compression);
        defer object.deinit(allocator);
        try verify(allocator, object.bytes);
        var decoded = try decodeRange(allocator, object.bytes, 1, 3);
        defer decoded.deinit(allocator);
        try std.testing.expectEqualStrings("second chunkthird chunk", decoded.bytes);
        try std.testing.expectEqualSlices(u32, &.{ 12, 11 }, decoded.chunk_lengths);
    }
}

test "incremental decoding handles one-byte reads and skipped chunks" {
    const allocator = std.testing.allocator;
    const first = try allocator.alloc(u8, 100_000);
    defer allocator.free(first);
    @memset(first, 0x41);
    const chunks = [_]Chunk{
        .{ .data = first, .hash = hashing.data(first) },
        .{ .data = "second chunk", .hash = hashing.data("second chunk") },
        .{ .data = "third chunk", .hash = hashing.data("third chunk") },
    };
    for ([_]Compression{ .none, .lz4, .bg4_lz4 }) |compression| {
        var object = try serialize(allocator, &chunks, compression);
        defer object.deinit(allocator);
        const Context = struct {
            bytes: []const u8,
            position: usize = 0,
            reader: std.Io.Reader = .{
                .vtable = &.{ .stream = streamOne },
                .buffer = &.{},
                .seek = 0,
                .end = 0,
            },

            fn streamOne(
                reader: *std.Io.Reader,
                writer: *std.Io.Writer,
                limit: std.Io.Limit,
            ) std.Io.Reader.StreamError!usize {
                const self: *@This() = @fieldParentPtr("reader", reader);
                if (self.position == self.bytes.len or limit == .nothing) return error.EndOfStream;
                try writer.writeAll(self.bytes[self.position..][0..1]);
                self.position += 1;
                return 1;
            }
        };
        var context = Context{
            .bytes = object.bytes[0 .. object.bytes.len - footerLength(chunks.len) - 4],
        };
        var output: std.Io.Writer.Allocating = .init(allocator);
        defer output.deinit();
        const count = try decodeStream(allocator, &context.reader, 1, 3, &output.writer);
        try std.testing.expectEqual(@as(u64, 23), count);
        try std.testing.expectEqualStrings("second chunkthird chunk", output.written());
        try std.testing.expectEqual(context.bytes.len, context.position);
    }
}

test "compressed frames can borrow the unused end of the output buffer" {
    const t = std.testing;
    const data: [8192]u8 = @splat(7);
    const chunk: Chunk = .{ .data = &data, .hash = hashing.data(&data) };
    for ([_]Compression{ .lz4, .bg4_lz4 }) |codec| {
        var object = try serialize(t.allocator, &.{ chunk, chunk }, codec);
        defer object.deinit(t.allocator);
        try t.expectEqual(@backingInt(codec), object.bytes[4]);

        var input: std.Io.Reader = .fixed(object.bytes[0..object.body_length]);
        var header: [8]u8 = undefined;
        var limited: std.Io.Reader.Limited = .init(&input, .limited(object.body_length), &header);
        // Exactly one maximum frame remains after the first chunk.
        // Borrowing scratch must not shorten a bounded group.
        var storage: [data.len + constants.max_chunk_size]u8 = undefined;
        var output: std.Io.Writer = .fixed(&storage);
        var decoder: Decoder = .{ .source = &limited.interface, .allocator = t.failing_allocator };
        const result = try decoder.decode(0, 2, &output, .{ .bounded = true });
        try t.expectEqual(2, result.count);
        try t.expectEqual(2 * data.len, output.end);
        try t.expectEqualSlices(u8, &data, storage[0..data.len]);
        try t.expectEqualSlices(u8, &data, storage[data.len..][0..data.len]);
    }
}

test "compressed decoders reuse scratch across every chunk" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const chunks = [_]Chunk{
        .{ .data = "first", .hash = hashing.data("first") },
        .{ .data = "second", .hash = hashing.data("second") },
        .{ .data = "three", .hash = hashing.data("three") },
        .{ .data = "fifth", .hash = hashing.data("fifth") },
    };
    for ([_]Compression{ .lz4, .bg4_lz4, .auto }) |compression| {
        var object = try serialize(allocator, &chunks, compression);
        defer object.deinit(allocator);
        var pair = try serialize(allocator, chunks[0..2], compression);
        defer pair.deinit(allocator);
        const footer = try parseFooter(object.bytes);

        var stream_tracker: support.TrackingAllocator = .{ .backing = allocator };
        defer stream_tracker.deinit();
        var source: std.Io.Reader = .fixed(object.bytes[0..footer.body_length]);
        var output: std.Io.Writer.Allocating = .init(allocator);
        defer output.deinit();
        try std.testing.expectEqual(@as(u64, 21), try decodeStream(
            stream_tracker.allocator(),
            &source,
            0,
            chunks.len,
            &output.writer,
        ));
        try std.testing.expectEqualStrings("firstsecondthreefifth", output.written());
        try std.testing.expect(stream_tracker.allocation_count <= 2);
        try std.testing.expectEqual(@as(usize, 0), stream_tracker.outstanding());

        var pair_tracker: support.TrackingAllocator = .{ .backing = allocator };
        defer pair_tracker.deinit();
        var pair_decoded = try decodeRange(pair_tracker.allocator(), pair.bytes, 0, 2);
        pair_decoded.deinit(pair_tracker.allocator());
        try std.testing.expectEqual(@as(usize, 0), pair_tracker.outstanding());

        var range_tracker: support.TrackingAllocator = .{ .backing = allocator };
        defer range_tracker.deinit();
        var decoded = try decodeRange(range_tracker.allocator(), object.bytes, 0, chunks.len);
        try std.testing.expectEqualStrings("firstsecondthreefifth", decoded.bytes);
        decoded.deinit(range_tracker.allocator());
        try std.testing.expect(range_tracker.allocation_count - pair_tracker.allocation_count <= 1);
        try std.testing.expectEqual(@as(usize, 0), range_tracker.outstanding());
    }
}

test "verification decode allocations do not scale with chunk count" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const first: [256]u8 = @splat(1);
    const second: [256]u8 = @splat(2);
    const third: [256]u8 = @splat(3);
    const fourth: [256]u8 = @splat(4);
    const chunks = [_]Chunk{
        .{ .data = &first, .hash = hashing.data(&first) },
        .{ .data = &second, .hash = hashing.data(&second) },
        .{ .data = &third, .hash = hashing.data(&third) },
        .{ .data = &fourth, .hash = hashing.data(&fourth) },
    };
    for ([_]Compression{ .none, .lz4, .bg4_lz4 }) |compression| {
        var pair = try serialize(allocator, chunks[0..2], compression);
        defer pair.deinit(allocator);
        var object = try serialize(allocator, &chunks, compression);
        defer object.deinit(allocator);
        var position: usize = 0;
        for (chunks) |_| {
            const header = object.bytes[position..][0..8];
            try std.testing.expectEqual(compression, std.enums.fromInt(Compression, header[4]));
            position += 8 + getU24(header[1..4]);
        }

        var pair_tracker: support.TrackingAllocator = .{ .backing = allocator };
        defer pair_tracker.deinit();
        try verify(pair_tracker.allocator(), pair.bytes);
        try std.testing.expectEqual(@as(usize, 0), pair_tracker.outstanding());

        var object_tracker: support.TrackingAllocator = .{ .backing = allocator };
        defer object_tracker.deinit();
        try verify(object_tracker.allocator(), object.bytes);
        try std.testing.expectEqual(pair_tracker.allocation_count, object_tracker.allocation_count);
        if (compression == .none) {
            try std.testing.expectEqual(@as(usize, 0), object_tracker.allocation_count);
        }
        try std.testing.expectEqual(@as(usize, 0), object_tracker.outstanding());
    }
}

test "BG4 streaming ungroups multiple actually compressed chunks" {
    const allocator = std.testing.allocator;
    var first: [64 * 1024]u8 = undefined;
    var second: [64 * 1024]u8 = undefined;
    var third: [64 * 1024]u8 = undefined;
    for (&first, 0..) |*byte, index| byte.* = @truncate(index % 16);
    for (&second, 0..) |*byte, index| byte.* = @truncate(index % 16 + 1);
    for (&third, 0..) |*byte, index| byte.* = @truncate(index % 16 + 2);
    const inputs = [_][]const u8{ &first, &second, &third };
    const chunks = [_]Chunk{
        .{ .data = &first, .hash = hashing.data(&first) },
        .{ .data = &second, .hash = hashing.data(&second) },
        .{ .data = &third, .hash = hashing.data(&third) },
    };
    var object = try serialize(allocator, &chunks, .bg4_lz4);
    defer object.deinit(allocator);
    const footer = try parseFooter(object.bytes);

    var position: usize = 0;
    for (inputs) |input| {
        const header = object.bytes[position..][0..8];
        const compressed_size = getU24(header[1..4]);
        const raw_size = getU24(header[5..8]);
        try std.testing.expectEqual(Compression.bg4_lz4, std.enums.fromInt(Compression, header[4]));
        try std.testing.expectEqual(input.len, raw_size);
        try std.testing.expect(compressed_size < raw_size);
        position += 8 + compressed_size;
    }
    try std.testing.expectEqual(footer.body_length, position);

    var source: std.Io.Reader = .fixed(object.bytes[0..footer.body_length]);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectEqual(@as(u64, 3 * 64 * 1024), try decodeStream(
        allocator,
        &source,
        0,
        chunks.len,
        &output.writer,
    ));
    try std.testing.expectEqualSlices(u8, &first, output.written()[0..first.len]);
    try std.testing.expectEqualSlices(u8, &second, output.written()[first.len..][0..second.len]);
    try std.testing.expectEqualSlices(u8, &third, output.written()[first.len + second.len ..]);
    try std.testing.expectEqual(@as(usize, 3 * 64 * 1024), output.written().len);

    // Splitting the range across calls should still need just one shuffle buffer.
    source = .fixed(object.bytes[0..footer.body_length]);
    var tracker = @import("test_support").TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var decoder: Decoder = .{ .allocator = tracker.allocator(), .source = &source };
    defer decoder.clearAndFree();
    for (inputs) |input| {
        var sink = std.Io.Writer.fixed(output.written()[0..input.len]);
        _ = try decoder.decode(0, 1, &sink, .{});
        try std.testing.expectEqualSlices(u8, input, sink.buffered());
    }
    try std.testing.expectEqual(1, tracker.allocation_count);
}

test "incremental decoding composes with fixed standard readers and writers" {
    const allocator = std.testing.allocator;
    const chunks = [_]Chunk{
        .{ .data = "first", .hash = hashing.data("first") },
        .{ .data = "second", .hash = hashing.data("second") },
    };
    var object = try serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const footer = try parseFooter(object.bytes);
    var source: std.Io.Reader = .fixed(object.bytes[0..footer.body_length]);
    var bytes: [11]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&bytes);
    try std.testing.expectEqual(@as(u64, 11), try decodeStream(allocator, &source, 0, 2, &writer));
    try std.testing.expectEqualStrings("firstsecond", writer.buffered());
}

test "footerless raw xorb decodes prefixes suffixes and complete ranges" {
    const allocator = std.testing.allocator;
    const chunks = [_]Chunk{
        .{ .data = "zero", .hash = hashing.data("zero") },
        .{ .data = "one", .hash = hashing.data("one") },
    };
    var object = try serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const footer = try parseFooter(object.bytes);
    const body = object.bytes[0..footer.body_length];
    const cases = [_]struct { start: u32, end: u32, expected: []const u8 }{
        .{ .start = 0, .end = 1, .expected = "zero" },
        .{ .start = 1, .end = 2, .expected = "one" },
        .{ .start = 0, .end = 2, .expected = "zeroone" },
    };
    for (cases) |case| {
        var decoded = try decodeRange(allocator, body, case.start, case.end);
        defer decoded.deinit(allocator);
        try std.testing.expectEqualStrings(case.expected, decoded.bytes);
        try std.testing.expectEqual(case.end - case.start, decoded.chunk_lengths.len);
        for (decoded.chunk_lengths, chunks[case.start..case.end]) |actual, chunk|
            try std.testing.expectEqual(@as(u32, @intCast(chunk.data.len)), actual);
    }

    const trailing = try allocator.alloc(u8, body.len + 1);
    defer allocator.free(trailing);
    @memcpy(trailing[0..body.len], body);
    trailing[body.len] = 0;
    try std.testing.expectError(error.InvalidXorb, decodeRange(allocator, trailing, 0, 1));
    try std.testing.expectError(error.InvalidXorb, decodeRange(allocator, trailing, 1, 2));
    try std.testing.expectError(error.InvalidXorb, decodeRange(allocator, trailing, 0, 2));
}

test "xorb decoding rejects an empty requested range" {
    const chunks = [_]Chunk{.{ .data = "chunk", .hash = hashing.data("chunk") }};
    var object = try serialize(std.testing.allocator, &chunks, .none);
    defer object.deinit(std.testing.allocator);
    try std.testing.expectError(error.InvalidRange, decodeRange(
        std.testing.allocator,
        object.bytes,
        1,
        1,
    ));
}

test "xorb verification rejects a corrupted footer length" {
    const chunks = [_]Chunk{.{ .data = "chunk", .hash = hashing.data("chunk") }};
    var object = try serialize(std.testing.allocator, &chunks, .none);
    defer object.deinit(std.testing.allocator);
    object.bytes[object.bytes.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidXorb, verify(std.testing.allocator, object.bytes));
}

test "verification binds every footer hash and boundary to its chunk" {
    const allocator = std.testing.allocator;
    const chunks = [_]Chunk{
        .{ .data = "first", .hash = hashing.data("first") },
        .{ .data = "second", .hash = hashing.data("second") },
    };
    var object = try serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const footer = try parseFooter(object.bytes);
    const info = object.bytes[footer.body_length .. object.bytes.len - 4];
    const count = chunks.len;
    const hash_offset = footer.body_length + 52;
    const packed_offset = footer.body_length + 64 + 32 * count;
    const unpacked_offset = packed_offset + 4 * count;
    try std.testing.expectEqualStrings("XBLBBND", info[52 + 32 * count ..][0..7]);

    object.bytes[hash_offset] ^= 1;
    try std.testing.expectError(error.HashMismatch, verify(allocator, object.bytes));
    object.bytes[hash_offset] ^= 1;

    const original_packed = std.mem.readInt(u32, object.bytes[packed_offset..][0..4], .little);
    std.mem.writeInt(u32, object.bytes[packed_offset..][0..4], original_packed + 1, .little);
    try std.testing.expectError(error.InvalidXorb, verify(allocator, object.bytes));
    std.mem.writeInt(u32, object.bytes[packed_offset..][0..4], original_packed, .little);

    const original_unpacked = std.mem.readInt(u32, object.bytes[unpacked_offset..][0..4], .little);
    std.mem.writeInt(u32, object.bytes[unpacked_offset..][0..4], original_unpacked + 1, .little);
    try std.testing.expectError(error.InvalidXorb, verify(allocator, object.bytes));
    std.mem.writeInt(u32, object.bytes[unpacked_offset..][0..4], original_unpacked, .little);
    try verify(allocator, object.bytes);
}

test "decoders reject zero-length chunks" {
    const allocator = std.testing.allocator;
    const record: [8]u8 = @splat(0);
    try std.testing.expectError(error.InvalidChunkSize, decodeRange(allocator, &record, 0, 1));
    var source: std.Io.Reader = .fixed(&record);
    var output: [1]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&output);
    try std.testing.expectError(error.InvalidChunkSize, decodeStream(
        allocator,
        &source,
        0,
        1,
        &writer,
    ));
}

test "decodeRange allocation failures release every completed transfer" {
    const support = @import("test_support");
    const chunks = [_]Chunk{
        .{ .data = "zero", .hash = hashing.data("zero") },
        .{ .data = "one", .hash = hashing.data("one") },
    };
    var object = try serialize(std.testing.allocator, &chunks, .none);
    defer object.deinit(std.testing.allocator);

    var baseline = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer baseline.deinit();
    var decoded = try decodeRange(baseline.allocator(), object.bytes, 0, 1);
    decoded.deinit(baseline.allocator());
    try std.testing.expectEqual(@as(usize, 0), baseline.outstanding());

    for (0..baseline.allocation_count) |fail_at| {
        var tracker = support.TrackingAllocator{
            .backing = std.testing.allocator,
            .fail_at = fail_at,
        };
        defer tracker.deinit();
        if (decodeRange(tracker.allocator(), object.bytes, 0, 1)) |value| {
            var decoded_value = value;
            decoded_value.deinit(tracker.allocator());
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
        }
        try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
        try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
        try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    }
}

test "V1 footer trailer counts and section offsets agree with the headers" {
    const a = std.testing.allocator;
    var obj = try serialize(a, &.{.{ .data = "a", .hash = hashing.data("a") }}, .none);
    defer obj.deinit(a);
    for ([_]usize{ 32, 28, 24 }) |back| {
        const byte = &obj.bytes[obj.bytes.len - back];
        byte.* ^= 1;
        try std.testing.expectError(error.InvalidXorb, Frames.init(obj.bytes));
        byte.* ^= 1;
    }
    obj.bytes[obj.bytes.len - 20] = 1;
    try verifyHash(a, obj.bytes, obj.hash);
}

test "BG4 groups match byte-stride order across vector and tail lengths" {
    var src: [193]u8 = undefined;
    var packed_bytes: [src.len]u8 = undefined;
    var restored: [src.len]u8 = undefined;
    for (&src, 0..) |*b, i| b.* = @intCast(i);
    for (0..src.len + 1) |n| {
        shuffle4(true, src[0..n], packed_bytes[0..n]);
        var pos: usize = 0;
        for (0..4) |lane| {
            var i = lane;
            while (i < n) : (i += 4) {
                try std.testing.expectEqual(src[i], packed_bytes[pos]);
                pos += 1;
            }
        }
        shuffle4(false, packed_bytes[0..n], restored[0..n]);
        try std.testing.expectEqualSlices(u8, src[0..n], restored[0..n]);
    }
}

test "tiny chunks in either compressed format need no codec scratch" {
    const a = std.testing.allocator;
    const data: [lz4.overhead]u8 = @splat(1);
    for ([_]Compression{ .lz4, .bg4_lz4, .auto }) |codec| {
        var s = Serializer.init(codec);
        defer s.deinit(a);
        try s.add(a, .{ .data = &data, .hash = hashing.data(&data) });
        try std.testing.expect(s.scratch == null and s.transformed.capacity == 0);
        try std.testing.expectEqualSlices(u8, &data, rawFrame(s.output.items).?);
    }
}

test "BG4 borrows only spare output beyond the frame" {
    const t = std.testing;
    const a = t.allocator;
    var random = std.Random.DefaultPrng.init(5871);
    var data: [70_037]u8 = undefined;
    random.random().bytes(&data);
    for (&data, 0..) |*b, i| {
        if (i % 2 == 1) b.* &= 3;
    }
    const chunk: Chunk = .{ .data = &data, .hash = hashing.data(&data) };
    var normal = Serializer.init(.bg4_lz4);
    defer normal.deinit(a);
    try normal.add(a, chunk);
    try t.expect(normal.transformed.capacity >= data.len);
    const need = 8 + lz4.frameBound(data.len) + data.len;
    for ([_]usize{ need - 1, need }) |cap| {
        var s = Serializer.init(.bg4_lz4);
        defer s.deinit(a);
        try s.output.ensureTotalCapacityPrecise(a, cap);
        try s.add(a, chunk);
        try t.expectEqual(cap == need, s.transformed.capacity == 0);
        const body = s.output.items;
        try t.expectEqual(@as(u8, 2), body[4]);
        try t.expectEqualSlices(u8, normal.output.items, body);
        var buf: [data.len * 2]u8 = undefined;
        var source = std.Io.Reader.fixed(body);
        var sink = std.Io.Writer.fixed(&buf);
        try t.expectEqual(data.len, try decodeStream(t.failing_allocator, &source, 0, 1, &sink));
        try t.expectEqualSlices(u8, &data, buf[0..data.len]);
        body[8 + 6] ^= 1;
        source = .fixed(body);
        sink = .fixed(&buf);
        try t.expectError(error.InvalidXorb, decodeStream(t.failing_allocator, &source, 0, 1, &sink));
        try t.expectEqual(@as(usize, 0), sink.end);
    }
}

test "group estimates agree with deinterleaving at every byte alignment" {
    var rng = std.Random.DefaultPrng.init(43);
    var raw: [260 + 64]u8 = undefined;
    rng.random().bytes(&raw);
    for (&raw, 0..) |*x, i| if (i % 2 == 1) {
        x.* &= 7;
    };
    for (0..64) |j| {
        var want: [4]u8 = @splat(0);
        const part = raw[j..][0..260];
        for (0..256) |i| want[i % 4] += @intFromBool(part[i] == part[i + 4]);
        try std.testing.expectEqual(@as(@Vector(4, u8), want), neighbors(part));
    }
}

test "automatic chunk encoding uses existing tags and leaves fixed modes alone" {
    const t = std.testing;
    var rng = std.Random.DefaultPrng.init(4356);
    var data: [16384]u8 = undefined;
    @memset(&data, 0);
    try t.expect(!preferGroups(&data));
    rng.random().bytes(&data);
    try t.expect(!preferGroups(&data));
    for (&data, 0..) |*v, i| if (i % 2 == 1) {
        v.* = 0x40;
    };
    try t.expect(!preferGroups(data[0..1023]));
    try t.expect(preferGroups(&data));
    var encoder = Serializer.init(.auto);
    defer encoder.deinit(t.allocator);
    const chunk = Chunk{ .data = &data, .hash = hashing.data(&data) };
    try encoder.add(t.allocator, chunk);
    try t.expectEqual(@as(u8, 2), encoder.output.items[4]);
    const start = encoder.output.items.len;
    encoder.compression = .lz4;
    try encoder.add(t.allocator, chunk);
    try t.expect(encoder.output.items[start + 4] != 2);
    try t.expectEqual(Compression.lz4, encoder.compression);
}

test "BG4 reads legacy size and checksum fields before advancing the writer" {
    const t = std.testing;
    // Serialized by 82aadb9. The content checksum covers the grouped bytes.
    var body = [_]u8{
        0,  53, 0,  0,  2,  64, 0,  0, 4, 34, 77, 24,  108, 64, 64,  0,  0,  0, 0, 0,  0,  0,  218,
        26, 0,  0,  0,  42, 65, 69, 2, 0, 42, 66, 70,  2,   0,  42,  67, 71, 2, 0, 37, 68, 72, 2,
        0,  80, 72, 68, 72, 68, 72, 0, 0, 0,  0,  187, 122, 5,  198,
    };
    var buf: [128]u8 = undefined;
    var source = std.Io.Reader.fixed(&body);
    var sink = std.Io.Writer.fixed(&buf);
    try t.expectEqual(64, try decodeStream(t.failing_allocator, &source, 0, 1, &sink));
    try t.expectEqualStrings("ABCDEFGHABCDEFGHABCDEFGHABCDEFGHABCDEFGHABCDEFGHABCDEFGHABCDEFGH", sink.buffered());
    body[body.len - 1] ^= 1;
    source = .fixed(&body);
    sink = .fixed(&buf);
    try t.expectError(error.InvalidXorb, decodeStream(t.failing_allocator, &source, 0, 1, &sink));
    try t.expectEqual(0, sink.end);
    body[4] = @backingInt(Compression.auto);
    source = .fixed(&body);
    try t.expectError(error.UnsupportedCompression, decodeStream(t.failing_allocator, &source, 0, 1, &sink));
}

test "Xorb verification detects a changed literal in a minimal frame" {
    const t = std.testing;
    const data: [4096]u8 = @splat('z');
    const chunk: Chunk = .{ .data = &data, .hash = hashing.data(&data) };
    for ([_]Compression{ .lz4, .bg4_lz4, .auto }) |mode| {
        var obj = try serialize(t.allocator, &.{chunk}, mode);
        defer obj.deinit(t.allocator);
        try verifyHash(t.allocator, obj.bytes, obj.hash);
        try t.expectEqual(@as(u8, 0x60), obj.bytes[8 + 4]);
        const literal = 8 + 7 + 4 + 1;
        try t.expectEqual(@as(u8, 'z'), obj.bytes[literal]);
        obj.bytes[literal] ^= 1;
        try t.expectError(error.HashMismatch, verifyHash(t.allocator, obj.bytes, obj.hash));
    }
}

test "frame sharing ends across a gap in either stage" {
    const t = std.testing;
    var o: FrameBatch.Overlap = .{};
    try t.expectEqual(8, o.next(true).?.limit(8));
    o.share_next = true;
    const shared = o.next(true).?;
    for ([_]usize{ 1, 2, 3, 2, 3, 3, 4, 4 }, 1..) |want, width|
        try t.expectEqual(want, shared.limit(width));
    try t.expectEqual(8, o.next(true).?.limit(8));
    o.share_next = true;
    try t.expect(o.next(false) == null);
    try t.expectEqual(8, o.next(true).?.limit(8));
}

test "frame batch falls back to one transform when extra scratch cannot be allocated" {
    const t = std.testing;
    var storage: [96 << 10]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&storage);
    const a = fixed.allocator();
    var rng = std.Random.DefaultPrng.init(9001);
    var data: [16385]u8 = undefined;
    rng.random().bytes(&data);
    for (&data, 0..) |*v, i| if (i % 2 == 1) {
        v.* = 0x40;
    };
    const chunk: Chunk = .{ .data = &data, .hash = hashing.data(&data) };
    var s = Serializer.init(.auto);
    defer s.deinit(a);
    try s.output.ensureTotalCapacityPrecise(a, 2 * (8 + lz4.frameBound(data.len)));
    try s.transformed.ensureTotalCapacityPrecise(a, data.len);
    s.scratch = try a.create(lz4.Scratch);
    var batch: FrameBatch = .{ .compute = .{ .io = t.io, .lanes = 2, .min_bytes = 1 } };
    for (0..2) |_| try s.addFrame(a, chunk, &batch);
    try t.expectEqual(2, batch.len);
    try batch.flush(&s, a);
    try t.expectEqual(data.len, s.transformed.capacity);
    var serial = Serializer.init(.auto);
    defer serial.deinit(t.allocator);
    for (0..2) |_| try serial.add(t.allocator, chunk);
    try t.expectEqualSlices(u8, serial.output.items, s.output.items);
    try t.expectEqualSlices(u32, serial.chunks.items(.end), s.chunks.items(.end));
}
