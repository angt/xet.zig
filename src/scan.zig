//! Hash a local file once, optionally copying it or retaining upload data.
//! Reuse a Scan between files. Results borrow its lists until the next scan.
const Scan = @This();
const std = @import("std");
const Compute = @import("compute.zig");
const metrics = @import("stats.zig");
const Io = std.Io;
const chunker = @import("chunker.zig");
const hash = @import("hash.zig");
const Verifier = @import("verify.zig").Verifier;

/// A prefix of this size always contains a complete canonical chunk.
pub const max_chunk_size = @import("constants.zig").max_chunk_size;

allocator: std.mem.Allocator,
chunks: std.ArrayList(chunker.Chunk) = .empty,
nodes: std.ArrayList(hash.Node) = .empty,

pub fn deinit(s: *Scan) void {
    s.chunks.deinit(s.allocator);
    s.nodes.deinit(s.allocator);
    s.* = undefined;
}

pub const Options = struct {
    /// Chunks borrow the whole input buffer. Nodes keep only hashes and sizes,
    /// up to the given count. On overflow the ID is still valid and data is none.
    retain: union(enum) { none, chunks, nodes: usize } = .none,
    /// Forward the same bytes to a disjoint writer, possibly from the read-ahead
    /// task. Keep the writer exclusive. The caller flushes it on success.
    writer: ?*Io.Writer = null,
    /// Optional cumulative count, updated after each block.
    progress: ?*std.atomic.Value(u64) = null,
    /// Use a separate runtime for parallel chunking. Defaults to the file runtime.
    compute: ?Compute = null,
    /// Custom boundaries must match the uploader and verifier.
    strategy: ?chunker.Strategy = null,
};

pub const Result = struct {
    id: hash.Hash,
    data: union(enum) { none, chunks: []const chunker.Chunk, nodes: []const hash.Node },
};

/// Scan exactly size bytes from offset zero without moving the file cursor.
/// Keep the source stable and the buffer exclusive. A short read fails the scan.
/// Use at least two bytes of scratch unless the whole file fits. For .chunks,
/// keep the buffer intact until the last use of the returned chunks.
/// Files larger than the buffer overlap hashing with one read into the other half.
pub fn file(s: *Scan, io: Io, source: Io.File, size: u64, buffer: []u8, opts: Options) !Result {
    s.chunks.clearRetainingCapacity();
    s.nodes.clearRetainingCapacity();
    if (size > buffer.len and (buffer.len < 2 or opts.retain == .chunks)) return error.BufferTooSmall;
    var verifier = Verifier.initWith(s.allocator, null, opts.strategy);
    defer verifier.deinit();
    if (opts.retain == .nodes) {
        verifier.chunks = &s.nodes;
        verifier.chunk_limit = opts.retain.nodes;
    }

    const block = if (size <= buffer.len) buffer.len else buffer.len / 2;
    var part = buffer[0..@min(size, block)];
    var spare = buffer[block..];
    if (part.len != 0 and try source.readPositionalAll(io, part, 0) != part.len) return error.UnexpectedEndOfFile;
    var offset: u64 = 0;
    while (part.len != 0) {
        offset += part.len;
        const next = spare[0..@min(size - offset, spare.len)];
        var work = if (next.len != 0)
            io.async(advance, .{ io, source, offset, next, opts.writer, part })
        else
            null;
        errdefer if (work) |*job| {
            job.cancel(io) catch {};
        };
        if (work == null) if (opts.writer) |writer| try writer.writeAll(part);

        var it: chunker.Iterator = .{ .compute = opts.compute orelse .{ .io = io }, .input = part, .final = offset == size };
        while (try it.next(&verifier.chunker, s.allocator)) |chunk| {
            try verifier.addNode(.{ .hash = chunk.hash, .size = chunk.data.len });
            if (opts.retain == .chunks) try s.chunks.append(s.allocator, chunk);
        }
        if (work) |*job| try job.await(io);
        if (opts.progress) |p| metrics.add(p, part.len);
        spare = part;
        part = next;
    }
    return .{
        .id = try verifier.nodes.fileHash(),
        .data = switch (opts.retain) {
            .none => .none,
            .chunks => .{ .chunks = s.chunks.items },
            .nodes => if (s.nodes.items.len == verifier.nodes.leaves) .{ .nodes = s.nodes.items } else .none,
        },
    };
}

// One task owns both I/O operations while the caller hashes the current block.
fn advance(io: Io, source: Io.File, offset: u64, next: []u8, writer: ?*Io.Writer, part: []const u8) !void {
    if (writer) |out| try out.writeAll(part);
    if (try source.readPositionalAll(io, next, offset) != next.len) return error.UnexpectedEndOfFile;
}

pub const Prefix = struct {
    chunks: []const chunker.Chunk,
    tail: []const u8,
    len: usize,
};

/// Prepare a canonical prefix for addPrefixed. Set final only at EOF.
/// Free the descriptor slice with allocator.free. All bytes borrow input.
/// Pass null for scalar chunking.
pub fn prefix(allocator: std.mem.Allocator, compute: ?Compute, input: []const u8, final: bool) std.mem.Allocator.Error!Prefix {
    var it: chunker.Iterator = .{ .compute = compute, .input = input, .final = final };
    var chunks: std.ArrayList(chunker.Chunk) = .empty;
    errdefer chunks.deinit(allocator);
    while (it.nextBorrowed()) |chunk| try chunks.append(allocator, chunk);
    return .{ .chunks = try chunks.toOwnedSlice(allocator), .tail = it.input, .len = input.len };
}

test "scans agree across read boundaries, bounded indexing and borrowed chunks" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source = try tmp.dir.createFile(io, "file", .{ .read = true });
    defer source.close(io);
    const bytes = try a.alloc(u8, (2 << 20) + 71);
    defer a.free(bytes);
    var random = std.Random.DefaultPrng.init(42);
    random.random().bytes(bytes);
    try source.writePositionalAll(io, bytes, 0);
    const chunks = try chunker.chunkBuffer(a, bytes);
    defer a.free(chunks);
    const expected = try a.alloc(hash.Node, chunks.len);
    defer a.free(expected);
    for (chunks, expected) |chunk, *node| node.* = .{ .hash = chunk.hash, .size = chunk.data.len };
    const id = try hash.file(a, expected);

    var scan: Scan = .{ .allocator = a };
    defer scan.deinit();
    const buf = try a.alloc(u8, bytes.len);
    defer a.free(buf);
    const copy = try a.alloc(u8, bytes.len);
    defer a.free(copy);
    var writer = Io.Writer.fixed(copy);
    var count = std.atomic.Value(u64).init(13);
    const result = try scan.file(io, source, bytes.len, buf[0 .. (1 << 20) + 3], .{
        .retain = .{ .nodes = chunks.len },
        .writer = &writer,
        .progress = &count,
    });
    try std.testing.expectEqual(id, result.id);
    try std.testing.expectEqualSlices(hash.Node, expected, result.data.nodes);
    try std.testing.expectEqualSlices(u8, bytes, writer.buffered());
    try std.testing.expectEqual(bytes.len + 13, count.load(.monotonic));

    for ([_]u8{ 0, 1, 2, 3, 5, 7, 8, 255 }) |lanes| {
        const opts: Compute = .{ .io = io, .lanes = lanes, .min_bytes = 0 };
        const indexed = try scan.file(io, source, bytes.len, buf, .{
            .compute = opts,
            .retain = .{ .nodes = chunks.len },
        });
        try std.testing.expectEqual(id, indexed.id);
        try std.testing.expectEqualSlices(hash.Node, expected, indexed.data.nodes);
    }
    const short = try scan.file(io, source, bytes.len, buf[0..31003], .{ .retain = .{ .nodes = chunks.len - 1 } });
    try std.testing.expectEqual(id, short.id);
    try std.testing.expect(short.data == .none);
    const full = try scan.file(io, source, bytes.len, buf, .{ .retain = .chunks });
    try std.testing.expectEqual(id, full.id);
    try std.testing.expectEqual(chunks.len, full.data.chunks.len);
    var pos: usize = 0;
    for (chunks, full.data.chunks) |want, got| {
        try std.testing.expectEqual(want.hash, got.hash);
        try std.testing.expectEqual(want.data.len, got.data.len);
        try std.testing.expect(got.data.ptr == buf.ptr + pos);
        pos += got.data.len;
    }
}

test "short reads and failed writes leave a reusable scanner" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source = try tmp.dir.createFile(io, "file", .{ .read = true });
    defer source.close(io);
    try source.writePositionalAll(io, "abcdefg", 0);
    var scan: Scan = .{ .allocator = std.testing.allocator };
    defer scan.deinit();
    var buf: [5]u8 = undefined;
    try std.testing.expectError(error.BufferTooSmall, scan.file(io, source, 7, &buf, .{ .retain = .chunks }));
    try std.testing.expectError(error.BufferTooSmall, scan.file(io, source, 7, buf[0..1], .{}));
    try std.testing.expectError(error.UnexpectedEndOfFile, scan.file(io, source, 8, &buf, .{}));
    var writer = Io.Writer.fixed(&.{});
    try std.testing.expectError(error.WriteFailed, scan.file(io, source, 7, &buf, .{ .writer = &writer }));
    var fixed = try chunker.Fixed.init(3);
    const custom = try scan.file(io, source, 7, &buf, .{ .strategy = fixed.strategy(), .retain = .{ .nodes = 3 } });
    try std.testing.expectEqual(hash.data("abc"), custom.data.nodes[0].hash);
    try std.testing.expectEqual(hash.data("def"), custom.data.nodes[1].hash);
    try std.testing.expectEqual(hash.data("g"), custom.data.nodes[2].hash);
    const empty = try scan.file(io, source, 0, &.{}, .{ .retain = .chunks });
    try std.testing.expectEqual(hash.zero, empty.id);
    try std.testing.expectEqual(0, empty.data.chunks.len);
}

test "canonical prefix borrows its unfinished tail and flushes only at EOF" {
    const a = std.testing.allocator;
    const bytes = try a.alloc(u8, (1 << 20) + 7);
    defer a.free(bytes);
    @memset(bytes, 0x77);
    const expected = try chunker.chunkBuffer(a, bytes);
    defer a.free(expected);
    const cut = bytes.len - expected[expected.len - 1].data.len;
    for ([_]usize{ 0, 7, cut, bytes.len }) |len| {
        const part = try prefix(a, .{ .io = std.testing.io }, bytes[0..len], false);
        defer a.free(part.chunks);
        const used = if (len < cut) 0 else cut;
        try std.testing.expectEqual(len, part.len);
        try std.testing.expectEqual(len - used, part.tail.len);
        try std.testing.expect(part.tail.ptr == bytes.ptr + used);
    }
    const full = try prefix(a, .{ .io = std.testing.io }, bytes, true);
    defer a.free(full.chunks);
    try std.testing.expectEqual(0, full.tail.len);
    try std.testing.expectEqual(expected.len, full.chunks.len);
    for (expected, full.chunks) |want, got| {
        try std.testing.expect(want.data.ptr == got.data.ptr);
        try std.testing.expectEqual(want.hash, got.hash);
    }
}

test "unretained input and an unfinished prefix need no allocations" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source = try tmp.dir.createFile(io, "file", .{ .read = true });
    defer source.close(io);
    try source.writePositionalAll(io, "scan", 0);
    var buf: [4]u8 = undefined;
    var scan: Scan = .{ .allocator = std.testing.failing_allocator };
    defer scan.deinit();
    const part = try prefix(scan.allocator, .{ .io = io }, "scan", false);
    try std.testing.expectEqualStrings("scan", part.tail);
    try std.testing.expectError(error.OutOfMemory, scan.file(io, source, 4, &buf, .{ .retain = .chunks }));
    const result = try scan.file(io, source, 4, &buf, .{ .retain = .{ .nodes = 0 } });
    try std.testing.expect(result.data == .none);
    try std.testing.expectEqual(result.id, (try scan.file(io, source, 4, &buf, .{})).id);
}
