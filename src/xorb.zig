//! Xorb objects: chunk streams with a V1 footer that describes every chunk
//! A Xorb packs many chunks, optionally compressed, into one uploaded object

const std = @import("std");
const chunker = @import("chunker.zig");
const constants = @import("constants.zig");
const hashing = @import("hash.zig");
const lz4 = @import("lz4.zig");
const shard = @import("shard.zig");
const stream = @import("stream.zig");

/// Compression applied to one chunk
pub const Compression = enum(u8) {
    /// Stored as is
    none = 0,
    /// An LZ4 frame
    lz4 = 1,
    /// An LZ4 frame over four interleaved byte groups
    bg4_lz4 = 2,
};

/// One chunk of a file and its hash
pub const Chunk = chunker.Chunk;

/// Target chunk metadata a decoded stream must reproduce exactly
pub const ExpectedChunk = struct {
    /// Expected hash of the chunk
    hash: hashing.Hash,
    /// Expected size of the chunk
    size: u32,
};

/// A finished Xorb object and the metadata that describes it
pub const Serialized = struct {
    /// The encoded object, including its footer
    bytes: []u8,
    /// Length of the chunk stream before the footer
    body_length: usize,
    /// Object hash, also stored in the footer
    hash: hashing.Hash,
    /// Total decoded size of every chunk
    raw_size: u64,
    /// Per-chunk byte ranges used by shard records
    chunks: []shard.Chunk,
    /// Per-chunk hash and size used for Merkle roots
    nodes: []hashing.Node,

    /// Releases the object and its metadata
    pub fn deinit(self: *Serialized, allocator: std.mem.Allocator) void {
        allocator.free(self.bytes);
        allocator.free(self.chunks);
        allocator.free(self.nodes);
        self.* = undefined;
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
    return input[0] | @as(usize, input[1]) << 8 | @as(usize, input[2]) << 16;
}

fn putU32(output: *std.ArrayList(u8), allocator: std.mem.Allocator, value: u32) !void {
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &bytes, value, .little);
    try output.appendSlice(allocator, &bytes);
}

fn shuffle4(comptime pack: bool, input: []const u8, output: []u8) void {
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
            output[4 * i ..][0..64].* = std.simd.interlace(v);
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

fn compressChunk(
    allocator: std.mem.Allocator,
    input: []const u8,
    compression: Compression,
    output: *std.ArrayList(u8),
    scratch: ?*lz4.Scratch,
    transformed: *std.ArrayList(u8),
) !void {
    const frame_start = output.items.len;
    errdefer output.shrinkRetainingCapacity(frame_start);
    try output.appendNTimes(allocator, 0, 8);
    const payload_start = output.items.len;
    const compressed = if (compression != .none) compressed: {
        const source = if (compression == .bg4_lz4) source: {
            try transformed.resize(allocator, input.len);
            shuffle4(true, input, transformed.items);
            break :source transformed.items;
        } else input;
        break :compressed try lz4.compressIfSmaller(
            allocator,
            source,
            output,
            scratch orelse unreachable,
        );
    } else false;
    const actual = if (compressed) compression else Compression.none;
    if (!compressed) {
        try output.appendSlice(allocator, input);
    }
    const payload_length = output.items.len - payload_start;
    const header = output.items[payload_start - 8 .. payload_start];
    header[0] = 0;
    std.mem.writeInt(u24, header[1..4], @intCast(payload_length), .little);
    header[4] = @backingInt(actual);
    std.mem.writeInt(u24, header[5..8], @intCast(input.len), .little);
}

fn footerLength(chunk_count: usize) u32 {
    return @intCast(92 + 40 * chunk_count);
}

/// Builds one Xorb from chunks that arrive one at a time
/// Borrows chunk data only during `add`
pub const Serializer = struct {
    /// Compression applied to every chunk
    compression: Compression,
    /// The encoded chunk stream
    output: std.ArrayList(u8) = .empty,
    /// Per-chunk byte ranges
    chunks: std.ArrayList(shard.Chunk) = .empty,
    /// Per-chunk hash and size
    nodes: std.ArrayList(hashing.Node) = .empty,
    /// End offset of each encoded chunk
    packed_boundaries: std.ArrayList(u32) = .empty,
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
        self.nodes.deinit(allocator);
        self.packed_boundaries.deinit(allocator);
        if (self.scratch) |scratch| allocator.destroy(scratch);
        self.transformed.deinit(allocator);
        self.* = undefined;
    }

    /// Encodes one chunk
    /// Returns `error.InvalidChunkSize` when the chunk or the whole object is too large
    pub fn add(self: *Serializer, allocator: std.mem.Allocator, chunk: Chunk) !void {
        if (self.chunks.items.len == constants.max_xorb_chunks) return error.InvalidRange;
        if (chunk.data.len == 0 or chunk.data.len > constants.max_chunk_size)
            return error.InvalidChunkSize;
        const raw_size = std.math.add(u64, self.raw_size, chunk.data.len) catch
            return error.InvalidChunkSize;
        if (raw_size > constants.max_xorb_size) return error.InvalidChunkSize;

        const output_length = self.output.items.len;
        const chunk_count = self.chunks.items.len;
        const node_count = self.nodes.items.len;
        errdefer self.output.shrinkRetainingCapacity(output_length);
        errdefer self.chunks.shrinkRetainingCapacity(chunk_count);
        errdefer self.nodes.shrinkRetainingCapacity(node_count);
        try self.chunks.append(allocator, .{
            .hash = chunk.hash,
            .byte_range_start = @intCast(self.raw_size),
            .unpacked_segment_bytes = @intCast(chunk.data.len),
        });
        try self.nodes.append(allocator, .{ .hash = chunk.hash, .size = chunk.data.len });
        const codec = if (chunk.data.len <= lz4.overhead) .none else self.compression;
        if (codec != .none and self.scratch == null) {
            self.scratch = try allocator.create(lz4.Scratch);
        }
        try compressChunk(
            allocator,
            chunk.data,
            codec,
            &self.output,
            self.scratch,
            &self.transformed,
        );
        try self.packed_boundaries.append(allocator, @intCast(self.output.items.len));
        self.raw_size = raw_size;
    }

    /// Writes the footer and returns the finished object
    /// Clears the builder so it can start another Xorb
    pub fn finish(self: *Serializer, allocator: std.mem.Allocator) !Serialized {
        const chunk_count = self.chunks.items.len;
        if (chunk_count == 0) return error.InvalidRange;
        const object_hash = try hashing.xorb(allocator, self.nodes.items);
        const body_length = self.output.items.len;
        errdefer self.output.shrinkRetainingCapacity(body_length);
        try self.output.appendSlice(allocator, "XETBLOB");
        try self.output.append(allocator, 1);
        try self.output.appendSlice(allocator, &object_hash);
        try self.output.appendSlice(allocator, "XBLBHSH");
        try self.output.append(allocator, 0);
        try putU32(&self.output, allocator, @intCast(chunk_count));
        for (self.nodes.items) |node| try self.output.appendSlice(allocator, &node.hash);
        try self.output.appendSlice(allocator, "XBLBBND");
        try self.output.append(allocator, 1);
        try putU32(&self.output, allocator, @intCast(chunk_count));
        for (self.packed_boundaries.items) |boundary| try putU32(&self.output, allocator, boundary);
        for (self.chunks.items) |entry| try putU32(
            &self.output,
            allocator,
            entry.byte_range_start + entry.unpacked_segment_bytes,
        );
        try putU32(&self.output, allocator, @intCast(chunk_count));
        try putU32(&self.output, allocator, @intCast(52 + 40 * chunk_count));
        try putU32(&self.output, allocator, @intCast(40 + 8 * chunk_count));
        try self.output.appendNTimes(allocator, 0, 16);
        const info_length = footerLength(chunk_count);
        if (self.output.items.len - body_length != info_length) return error.InvalidXorb;
        try putU32(&self.output, allocator, info_length);

        const chunks = try allocator.dupe(shard.Chunk, self.chunks.items);
        errdefer allocator.free(chunks);
        const nodes = try allocator.dupe(hashing.Node, self.nodes.items);
        errdefer allocator.free(nodes);
        const bytes = try self.output.toOwnedSlice(allocator);

        const raw_size = self.raw_size;
        self.chunks.clearRetainingCapacity();
        self.nodes.clearRetainingCapacity();
        self.packed_boundaries.clearRetainingCapacity();
        self.raw_size = 0;
        return .{
            .bytes = bytes,
            .body_length = body_length,
            .hash = object_hash,
            .raw_size = raw_size,
            .chunks = chunks,
            .nodes = nodes,
        };
    }
};

/// Encodes a complete list of chunks into one Xorb
pub fn serialize(
    allocator: std.mem.Allocator,
    chunks: []const Chunk,
    compression: Compression,
) !Serialized {
    var serializer: Serializer = .init(compression);
    defer serializer.deinit(allocator);
    for (chunks) |chunk| try serializer.add(allocator, chunk);
    return serializer.finish(allocator);
}

/// Frame table borrowed from a V1 footer
/// Chunk indices are half-open and `range` returns inclusive byte offsets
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

    /// Reads the frame table from the end of an object
    /// `input` must include the whole footer and its four-byte trailer
    /// Keep it alive and unchanged while the table is in use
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

    /// Returns the object bytes that hold chunks `first` to `end`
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
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(allocator);
    var position: usize = 0;
    var index: u32 = 0;
    while (position < body_length and (footer == null or index < end)) : (index += 1) {
        if (body_length - position < 8) return error.InvalidXorb;
        const header = input[position..][0..8];
        position += 8;
        if (header[0] != 0) return error.UnsupportedVersion;
        const compressed_size = getU24(header[1..4]);
        const raw_size = getU24(header[5..8]);
        if (compressed_size > body_length - position or
            compressed_size > 2 * constants.max_chunk_size or
            raw_size == 0 or raw_size > constants.max_chunk_size) return error.InvalidChunkSize;
        const payload = input[position..][0..compressed_size];
        position += compressed_size;
        if (index < start or index >= end) continue;
        const compression = std.enums.fromInt(Compression, header[4]) orelse
            return error.UnsupportedCompression;
        switch (compression) {
            .none => {
                if (payload.len != raw_size) return error.SizeMismatch;
                try output.appendSlice(allocator, payload);
            },
            .lz4, .bg4_lz4 => {
                const old_length = output.items.len;
                try output.resize(allocator, old_length + raw_size);
                const decoded = output.items[old_length..];
                if (compression == .lz4) {
                    lz4.decompressInto(payload, decoded) catch return error.InvalidXorb;
                } else {
                    try scratch.resize(allocator, raw_size);
                    lz4.decompressInto(payload, scratch.items) catch return error.InvalidXorb;
                    shuffle4(false, scratch.items, decoded);
                }
            },
        }
        try lengths.append(allocator, @intCast(raw_size));
    }
    if (index < end) return error.InvalidRange;
    if ((footer == null or end == footer.?.chunk_count) and position != body_length)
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

fn readExact(source: *std.Io.Reader, output: []u8) !void {
    source.readSliceAll(output) catch |err| switch (err) {
        error.EndOfStream => return error.InvalidXorb,
        error.ReadFailed => return error.ReadFailed,
    };
}

fn discardExact(source: *std.Io.Reader, count: usize) !void {
    source.discardAll(count) catch |err| switch (err) {
        error.EndOfStream => return error.InvalidXorb,
        error.ReadFailed => return error.ReadFailed,
    };
}

/// Decodes chunks `start` to `end` into `sink` and returns the bytes written
/// Keeps one compressed and one decoded chunk in memory at a time
pub fn decodeStream(
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    start: u32,
    end: u32,
    sink: *std.Io.Writer,
) !u64 {
    return decodeStreamSized(allocator, source, start, end, null, sink);
}

/// Decodes chunks `start` to `end`, checking each size against `expected`
pub fn decodeStreamSized(
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    start: u32,
    end: u32,
    expected: ?[]const ExpectedChunk,
    sink: *std.Io.Writer,
) !u64 {
    return decodeFrames(allocator, source, start, end, expected, sink, null);
}

/// Decodes chunks `start` to `end` into `sink` and returns the bytes written
/// Checks optional expected sizes and records optional cumulative decoded frame ends
pub fn decodeFrames(
    allocator: std.mem.Allocator,
    source: *std.Io.Reader,
    start: u32,
    end: u32,
    expected: ?[]const ExpectedChunk,
    sink: *std.Io.Writer,
    ends: ?[]u64,
) !u64 {
    if (start >= end) return error.InvalidRange;
    if (ends) |offsets| if (offsets.len != end - start) return error.SizeMismatch;
    if (expected) |chunks| {
        if (chunks.len != end - start) return error.SizeMismatch;
    }
    var compressed: std.ArrayList(u8) = .empty;
    defer compressed.deinit(allocator);
    var decoded: std.ArrayList(u8) = .empty;
    defer decoded.deinit(allocator);
    var total: u64 = 0;
    var index: u32 = 0;
    while (index < end) : (index += 1) {
        var header: [8]u8 = undefined;
        try readExact(source, &header);
        if (header[0] != 0) return error.UnsupportedVersion;
        const compressed_size = getU24(header[1..4]);
        const raw_size = getU24(header[5..8]);
        if (compressed_size > 2 * constants.max_chunk_size or
            raw_size == 0 or raw_size > constants.max_chunk_size) return error.InvalidChunkSize;
        if (index < start) {
            try discardExact(source, compressed_size);
            continue;
        }
        if (expected) |chunks| {
            if (raw_size != @as(usize, chunks[index - start].size)) return error.SizeMismatch;
        }

        const compression = std.enums.fromInt(Compression, header[4]) orelse
            return error.UnsupportedCompression;
        switch (compression) {
            .none => {
                if (compressed_size != raw_size) return error.SizeMismatch;
                if (source.bufferedLen() >= raw_size) {
                    try sink.writeAll(source.buffered()[0..raw_size]);
                    source.toss(raw_size);
                } else if (sink.buffer.len - sink.end >= raw_size) {
                    try readExact(source, sink.buffer[sink.end..][0..raw_size]);
                    sink.end += raw_size;
                } else {
                    try decoded.resize(allocator, raw_size);
                    try readExact(source, decoded.items);
                    try sink.writeAll(decoded.items);
                }
                total += raw_size;
            },
            .lz4, .bg4_lz4 => {
                const borrowed = source.bufferedLen() >= compressed_size;
                const payload = if (borrowed)
                    source.buffered()[0..compressed_size]
                else payload: {
                    try compressed.resize(allocator, compressed_size);
                    try readExact(source, compressed.items);
                    break :payload compressed.items;
                };
                if (compression == .lz4 and sink.buffer.len - sink.end >= raw_size) {
                    lz4.decompressInto(
                        payload,
                        sink.buffer[sink.end..][0..raw_size],
                    ) catch return error.InvalidXorb;
                    sink.end += raw_size;
                } else {
                    try decoded.resize(allocator, raw_size);
                    lz4.decompressInto(payload, decoded.items) catch return error.InvalidXorb;
                    if (compression == .lz4) {
                        try sink.writeAll(decoded.items);
                    } else {
                        if (sink.buffer.len - sink.end >= raw_size) {
                            shuffle4(false, decoded.items, sink.buffer[sink.end..][0..raw_size]);
                            sink.end += raw_size;
                        } else {
                            try compressed.resize(allocator, raw_size);
                            shuffle4(false, decoded.items, compressed.items);
                            try sink.writeAll(compressed.items);
                        }
                    }
                }
                if (borrowed) source.toss(compressed_size);
                total += raw_size;
            },
        }
        if (ends) |offsets| offsets[index - start] = total;
    }
    return total;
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
    const boundaries_start = 64 + 32 * footer.chunk_count;
    const packed_boundaries = info[boundaries_start..][0 .. 4 * footer.chunk_count];
    const unpacked_boundaries = info[boundaries_start + 4 * footer.chunk_count ..][0 .. 4 * footer.chunk_count];

    var nodes: hashing.Aggregator = .{};
    var decoded: std.ArrayList(u8) = .empty;
    defer decoded.deinit(allocator);
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(allocator);
    var position: usize = 0;
    var unpacked: u64 = 0;
    for (0..footer.chunk_count) |index| {
        if (position > footer.body_length or footer.body_length - position < 8) return error.InvalidXorb;
        const header = input[position..][0..8];
        position += 8;
        if (header[0] != 0) return error.UnsupportedVersion;
        const compressed_size = getU24(header[1..4]);
        const raw_size = getU24(header[5..8]);
        if (compressed_size > footer.body_length - position or
            compressed_size > 2 * constants.max_chunk_size or
            raw_size == 0 or raw_size > constants.max_chunk_size) return error.InvalidChunkSize;
        const payload = input[position..][0..compressed_size];
        const compression = std.enums.fromInt(Compression, header[4]) orelse
            return error.UnsupportedCompression;
        const chunk_bytes = switch (compression) {
            .none => blk: {
                if (payload.len != raw_size) return error.SizeMismatch;
                break :blk payload;
            },
            .lz4, .bg4_lz4 => blk: {
                try decoded.resize(allocator, raw_size);
                if (compression == .lz4) {
                    lz4.decompressInto(payload, decoded.items) catch return error.InvalidXorb;
                } else {
                    try scratch.resize(allocator, raw_size);
                    lz4.decompressInto(payload, scratch.items) catch return error.InvalidXorb;
                    shuffle4(false, scratch.items, decoded.items);
                }
                break :blk decoded.items;
            },
        };
        const chunk_hash = hashing.data(chunk_bytes);
        if (!hashing.eql(chunk_hash, hashes[index * 32 ..][0..32].*)) return error.HashMismatch;
        try nodes.add(.{ .hash = chunk_hash, .size = raw_size });

        position = std.math.add(usize, position, compressed_size) catch return error.InvalidXorb;
        if (position > footer.body_length) return error.InvalidXorb;
        const packed_end = std.mem.readInt(u32, packed_boundaries[index * 4 ..][0..4], .little);
        if (packed_end != position) return error.InvalidXorb;
        unpacked = std.math.add(u64, unpacked, raw_size) catch return error.InvalidChunkSize;
        const unpacked_end = std.mem.readInt(u32, unpacked_boundaries[index * 4 ..][0..4], .little);
        if (unpacked_end != unpacked) return error.InvalidXorb;
    }
    if (position != footer.body_length) return error.InvalidXorb;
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

    for ([_]Compression{ .lz4, .bg4_lz4 }) |compression| {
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
    for ([_]Compression{ .lz4, .bg4_lz4 }) |compression| {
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
                try std.testing.expectEqual(@as(usize, 0), serializer.chunks.items.len);
                try std.testing.expectEqual(@as(usize, 0), serializer.nodes.items.len);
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
                try std.testing.expectEqual(@as(usize, 1), serializer.chunks.items.len);
                try std.testing.expectEqual(@as(usize, 1), serializer.nodes.items.len);
                try std.testing.expectEqual(@as(usize, 1), serializer.packed_boundaries.items.len);
                try std.testing.expectEqual(@as(u64, input.len), serializer.raw_size);
                tracker.fail_at = null;
            }
            var actual = try serializer.finish(tracker.allocator());
            try std.testing.expectEqualSlices(u8, expected.bytes, actual.bytes);
            try std.testing.expectEqualSlices(shard.Chunk, expected.chunks, actual.chunks);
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

test "compressed decoders reuse scratch across every chunk" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const chunks = [_]Chunk{
        .{ .data = "first", .hash = hashing.data("first") },
        .{ .data = "second", .hash = hashing.data("second") },
        .{ .data = "three", .hash = hashing.data("three") },
        .{ .data = "fifth", .hash = hashing.data("fifth") },
    };
    for ([_]Compression{ .lz4, .bg4_lz4 }) |compression| {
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
    for ([_]Compression{ .lz4, .bg4_lz4 }) |codec| {
        var s = Serializer.init(codec);
        defer s.deinit(a);
        try s.add(a, .{ .data = &data, .hash = hashing.data(&data) });
        try std.testing.expect(s.scratch == null and s.transformed.capacity == 0);
        try std.testing.expectEqualSlices(u8, &data, rawFrame(s.output.items).?);
    }
}
