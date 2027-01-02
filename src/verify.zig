//! Check decoded content against a file ID. A caller-selected strategy
//! recomputes boundaries across input fragments.

const std = @import("std");
const Io = std.Io;
const metrics = @import("stats.zig");
const parallel = @import("parallel.zig");
const Compute = @import("compute.zig");
const hashing = @import("hash.zig");
const chunker = @import("chunker.zig");

/// Minimum size for the parallel verification path when enabled.
pub const parallel_threshold = 4 * 1024 * 1024;

/// Number of decoded frames verified in one group
pub const frame_group = 16;

/// A worker records complete chunks. Only the file verifier builds the tree.
pub const Collector = struct {
    allocator: std.mem.Allocator,
    chunks: *std.ArrayList(hashing.Node),
    chunker: chunker.Chunker = .init(),

    pub fn deinit(self: *Collector) void {
        self.chunker.deinit(self.allocator);
    }

    fn addNode(self: *Collector, node: hashing.Node) !void {
        try self.chunks.append(self.allocator, node);
    }

    pub fn update(self: *Collector, compute: ?Compute, input: []const u8) !void {
        if (compute) |c| return feedBatch(self, c, input);
        try feed(self, input, false);
    }

    pub fn finish(self: *Collector) !void {
        try feed(self, &.{}, true);
    }
};

/// Hash decoded frames at their stored boundaries. Raw bytes from scans and
/// explicit strategies go through the chunker instead.
pub const Verifier = struct {
    /// Allocator used for buffered chunk tails
    allocator: std.mem.Allocator,
    /// Chunker that walks the input in canonical or caller boundaries
    chunker: chunker.Chunker = .init(),
    /// Merkle root of the chunks seen so far
    nodes: hashing.Aggregator = .{},
    chunks: ?*std.ArrayList(hashing.Node) = null,
    chunk_limit: usize = std.math.maxInt(usize),
    /// Optional writer that receives every forwarded byte
    output: ?*std.Io.Writer = null,
    direct: std.Io.Writer = .fixed(&.{}),

    pub fn initWith(
        allocator: std.mem.Allocator,
        output: ?*std.Io.Writer,
        strategy: ?chunker.Strategy,
    ) Verifier {
        return .{
            .allocator = allocator,
            .chunker = if (strategy) |value|
                chunker.Chunker.initWith(value)
            else
                chunker.Chunker.init(),
            .output = output,
        };
    }

    /// Releases the chunker buffers
    pub fn deinit(self: *Verifier) void {
        self.chunker.deinit(self.allocator);
    }

    /// Keep a small file in the writer's spare capacity until its ID matches.
    pub fn wholeWriter(self: *Verifier, size: usize) *Io.Writer {
        const out = self.output.?;
        if (size > out.unusedCapacityLen()) return out;
        self.direct = .fixed(out.unusedCapacitySlice()[0..size]);
        return &self.direct;
    }

    pub fn failure(self: *const Verifier, err: anyerror) anyerror {
        return if (err == error.WriteFailed and self.direct.buffer.len != 0) error.SizeMismatch else err;
    }

    /// Adds `input` to the running identity without forwarding it
    pub fn update(self: *Verifier, input: []const u8) anyerror!void {
        try feed(self, input, false);
    }

    /// Append one complete chunk in file order.
    pub fn addNode(self: *Verifier, node: hashing.Node) !void {
        std.debug.assert(self.chunker.pending.items.len == 0 or self.chunker.returned_pending);
        try self.nodes.add(node);
        if (self.chunks) |list| {
            if (list.items.len < self.chunk_limit) try list.append(self.allocator, node);
        }
    }

    fn hashFrame(input: []const u8, ends: []const u64, frames: []hashing.Node, i: usize) void {
        const begin: usize = if (i == 0) 0 else @intCast(ends[i - 1]);
        const bytes = input[begin..@intCast(ends[i])];
        frames[i] = .{ .hash = hashing.data(bytes), .size = bytes.len };
    }

    /// The decoder has already delimited every original chunk, including short ones.
    pub fn prepareFrames(compute: ?Compute, input: []const u8, ends: []const u64, frames: []hashing.Node) anyerror!void {
        if (frames.len != ends.len) return error.SizeMismatch;
        try validateFrames(input, ends);
        if (compute) |c| {
            const lanes = @min(4, c.width(input.len));
            if (lanes > 1 and frames.len >= lanes)
                return parallel.forEach(c.io, lanes, frames.len, hashFrame, .{ input, ends, frames });
        }
        for (0..frames.len) |i| hashFrame(input, ends, frames, i);
    }

    fn validateFrames(input: []const u8, ends: []const u64) !void {
        var prev: u64 = 0;
        for (ends) |end| {
            if (end <= prev or end > input.len) return error.SizeMismatch;
            prev = end;
        }
        if (prev != input.len) return error.SizeMismatch;
    }

    /// Hashes a group of decoded chunks in parallel.
    pub fn updateFrames(self: *Verifier, compute: Compute, input: []const u8, ends: []const u64) anyerror!void {
        if (ends.len > frame_group) return error.SizeMismatch;
        if (self.chunker.strategy != null or self.partial()) {
            try Verifier.validateFrames(input, ends);
            return feedBatch(self, compute, input);
        }
        var nodes: [frame_group]hashing.Node = undefined;
        const frames = nodes[0..ends.len];
        try Verifier.prepareFrames(compute, input, ends, frames);
        for (frames) |node| try self.addNode(node);
    }

    pub fn frame(self: *Verifier, input: []const u8) !void {
        var cached: ?hashing.Hash = null;
        try self.updateFrame(input, &cached);
    }

    /// Cache only the hash of an immutable decoded frame.
    pub fn updateFrame(self: *Verifier, input: []const u8, cached: *?hashing.Hash) !void {
        if (self.chunker.strategy != null or self.partial()) return self.update(input);
        if (cached.* == null) cached.* = hashing.data(input);
        try self.addNode(.{ .hash = cached.*.?, .size = input.len });
    }

    fn partial(self: *const Verifier) bool {
        return self.chunker.pending.items.len != 0 and !self.chunker.returned_pending;
    }

    /// Adds `count` copies of a term and forwards their bytes. When the term starts on
    /// a canonical boundary, `nodes` describes its precomputed prefix.
    pub fn writeTerm(self: *Verifier, input: []const u8, nodes: []const hashing.Node, count: usize) !void {
        for (0..count) |_| try self.updateTerm(input, nodes);
        if (self.output) |sink| {
            if (count == 1) return sink.writeAll(input);
            var buffers = [_][]const u8{input};
            try sink.writeSplatAll(&buffers, count);
        }
    }

    /// Checks a decoded term without forwarding it to the output.
    pub fn updateTerm(self: *Verifier, input: []const u8, nodes: []const hashing.Node) !void {
        if (self.chunker.strategy != null or self.partial()) return self.update(input);
        var covered: usize = 0;
        for (nodes) |node| {
            try self.addNode(node);
            covered += @intCast(node.size);
        }
        if (covered != input.len) try self.update(input[covered..]);
    }

    /// Discard just this file's nodes before checking a re-framed source.
    pub fn restart(self: *Verifier) void {
        if (self.chunks) |list| list.shrinkRetainingCapacity(list.items.len - @as(usize, @intCast(self.nodes.leaves)));
        self.nodes.reset();
        self.chunker.reset();
    }

    /// Adds the last chunk and checks the identity against `expected`.
    /// Returns `error.HashMismatch` when the bytes do not match.
    pub fn finish(self: *Verifier, expected: hashing.Hash) !void {
        if (self.partial()) try feed(self, &.{}, true);
        if (!hashing.eql(expected, try self.nodes.fileHash())) {
            // A source can split canonical chunks across frames. Retry only
            // from retained bytes, never by opening the source twice.
            if (self.output == null or self.chunker.strategy != null) return error.HashMismatch;
            const data = if (self.direct.end != 0) self.direct.buffered() else self.output.?.buffered();
            if (self.nodes.size > data.len) return error.HashMismatch;
            try self.checkBytes(data[data.len - @as(usize, @intCast(self.nodes.size)) ..], expected);
        }
        if (self.direct.end != 0) self.output.?.advance(self.direct.end);
    }

    pub fn checkBytes(self: *Verifier, data: []const u8, expected: hashing.Hash) !void {
        self.restart();
        try feed(self, data, true);
        if (!hashing.eql(expected, try self.nodes.fileHash())) return error.HashMismatch;
    }
};

pub const File = struct {
    io: Io,
    file: Io.File,
    pos: u64 = 0,
    whole: bool = false,

    pub fn read(src: File, bytes: []u8, offset: u64) !void {
        const n = src.file.readPositionalAll(src.io, bytes, src.pos + offset) catch |err| switch (err) {
            error.Canceled, error.SystemResources => return err,
            else => return if (src.whole) err else error.InvalidBase,
        };
        if (n != bytes.len) return if (src.whole) error.UnexpectedEndOfFile else error.InvalidBase;
    }

    fn advance(src: File, offset: u64, next: []u8, writer: ?*Io.Writer, part: []const u8) !void {
        if (writer) |out| try out.writeAll(part);
        try src.read(next, offset);
    }

    // Only a whole-file scan ends the last chunk. A local range leaves it open.
    pub fn scan(src: File, dest: *Verifier, size: u64, buffer: []u8, writer: ?*Io.Writer, opts: struct {
        compute: Compute,
        chunks: ?*std.ArrayList(chunker.Chunk) = null,
        progress: ?*std.atomic.Value(u64) = null,
    }) !void {
        const block = if (size > buffer.len) buffer.len / 2 else buffer.len;
        var part = buffer[0..@min(size, block)];
        var spare = buffer[block..];
        try src.read(part, 0);
        var offset: u64 = 0;
        while (part.len != 0) {
            offset += part.len;
            const next = spare[0..@min(size - offset, spare.len)];
            const overlap = next.len != 0 or (!src.whole and opts.compute.width(part.len) > 1);
            var job = if (overlap) src.io.async(advance, .{ src, offset, next, writer, part }) else null;
            errdefer if (job) |*work| work.cancel(src.io) catch {};
            try collect(dest, opts.compute, part, src.whole and offset == size, opts.chunks);
            if (job) |*work| try work.await(src.io) else if (writer) |out| try out.writeAll(part);
            if (opts.progress) |p| metrics.add(p, part.len);
            spare = part;
            part = next;
        }
    }
};

// Both destinations use the same chunk boundaries and differ only in addNode.
fn feed(dest: anytype, input: []const u8, final: bool) !void {
    var bytes = input;
    while (bytes.len != 0 or final) {
        const result = try dest.chunker.next(dest.allocator, bytes, final);
        const chunk = result.chunk orelse break;
        try dest.addNode(chunk.node());
        if (result.consumed == bytes.len) break;
        bytes = bytes[result.consumed..];
    }
}

fn feedBatch(dest: anytype, compute: Compute, input: []const u8) !void {
    if (compute.width(input.len) == 1) return feed(dest, input, false);
    return collect(dest, compute, input, false, null);
}

fn collect(dest: anytype, compute: ?Compute, input: []const u8, final: bool, chunks: ?*std.ArrayList(chunker.Chunk)) !void {
    var it = chunker.Iterator{ .input = input, .compute = compute, .final = final };
    while (try it.next(&dest.chunker, dest.allocator)) |chunk| {
        try dest.addNode(chunk.node());
        if (chunks) |list| try list.append(dest.allocator, chunk);
    }
}

test "verifier preserves allocation failures and releases pending input" {
    var verifier = Verifier.initWith(std.testing.failing_allocator, null, null);
    defer verifier.deinit();
    try std.testing.expectError(error.OutOfMemory, verifier.update("pending"));
}

test "a term beginning mid-chunk is verified with the preceding bytes" {
    const allocator = std.testing.allocator;
    const data = try allocator.alloc(u8, 3 * @import("constants.zig").max_chunk_size);
    defer allocator.free(data);
    @memset(data, 0x77);
    var scalar = Verifier.initWith(allocator, null, null);
    defer scalar.deinit();
    try scalar.update(data);
    const expected = try scalar.nodes.fileHash();
    var checked = Verifier.initWith(allocator, null, null);
    defer checked.deinit();
    const size = data.len / 3;
    const node = hashing.Node{ .hash = hashing.data(data[0..size]), .size = size };
    try checked.writeTerm(data[0 .. size + 1], &.{node}, 1);
    try checked.writeTerm(data[size + 1 ..], &.{node}, 1);
    try checked.finish(expected);
}

test "invalid frame offsets leave the verifier unchanged" {
    var v = Verifier.initWith(std.testing.allocator, null, null);
    defer v.deinit();
    for ([_][]const u64{ &.{0}, &.{1}, &.{ 2, 1 }, &.{3} }) |ends|
        try std.testing.expectError(error.SizeMismatch, v.updateFrames(.{ .io = std.testing.io }, "ab", ends));
    try v.finish(hashing.zero);
}

test "a worker hashes every stored frame including short interior chunks" {
    const a = std.testing.allocator;
    const size = @import("constants.zig").max_chunk_size;
    const input = try a.alloc(u8, 4 * size + 1);
    defer a.free(input);
    @memset(input, 0x77);
    const ends = [_]u64{ size, 2 * size, 2 * size + 1, 3 * size, 4 * size, input.len };
    var nodes: [ends.len]hashing.Node = undefined;
    try Verifier.prepareFrames(.{ .io = std.testing.io }, input, &ends, &nodes);
    var start: usize = 0;
    for (ends, nodes) |end, node| {
        try std.testing.expectEqual(hashing.Node{ .hash = hashing.data(input[start..end]), .size = end - start }, node);
        start = end;
    }
}

test "cached frames preserve the stored chunk sequence" {
    const a = std.testing.allocator;
    const size = @import("constants.zig").max_chunk_size;
    const frame = try a.alloc(u8, size);
    defer a.free(frame);
    @memset(frame, 0x77);
    const parts = [_][]const u8{ frame, frame, "prefix", frame, "tail" };
    var nodes: std.ArrayList(hashing.Node) = .empty;
    defer nodes.deinit(a);
    for (parts) |bytes| try nodes.append(a, .{ .hash = hashing.data(bytes), .size = bytes.len });
    var v = Verifier.initWith(a, null, null);
    defer v.deinit();
    var seen: std.ArrayList(hashing.Node) = .empty;
    defer seen.deinit(a);
    v.chunks = &seen;
    var hash: ?hashing.Hash = null;
    var short: ?hashing.Hash = null;
    for (parts) |part| {
        short = null;
        try v.updateFrame(part, if (part.len == size) &hash else &short);
    }
    try std.testing.expect(hash != null and short != null);
    try v.finish(try hashing.file(a, nodes.items));
    try std.testing.expectEqualSlices(hashing.Node, nodes.items, seen.items);
}

test "failed whole-file verification leaves the output cursor alone" {
    var buf: [4]u8 = undefined;
    var out: std.Io.Writer = .fixed(&buf);
    try out.writeAll("!");
    var v = Verifier.initWith(std.testing.allocator, &out, null);
    defer v.deinit();
    try v.wholeWriter(3).writeAll("abc");
    try v.frame("abc");
    try std.testing.expectError(error.HashMismatch, v.finish(hashing.zero));
    try std.testing.expectEqualStrings("!", out.buffered());
}

test "a custom strategy ignores canonical term hashes" {
    const a = std.testing.allocator;
    const input = &@as([@import("constants.zig").max_chunk_size]u8, @splat(1));
    try std.testing.expect(chunker.isCompleteChunk(input));
    var fixed = try chunker.Fixed.init(input.len / 2);
    var v = Verifier.initWith(a, null, fixed.strategy());
    defer v.deinit();
    try v.updateTerm(input, &.{.{ .hash = hashing.data(input), .size = input.len }});
    const half = hashing.Node{ .hash = hashing.data(input[0 .. input.len / 2]), .size = input.len / 2 };
    try v.finish(try hashing.file(a, &.{ half, half }));
}

test "a streamed final frame needs no pending storage" {
    const t = std.testing;
    const id = try hashing.file(t.allocator, &.{.{ .hash = hashing.data("abcdef"), .size = 6 }});
    var out: Io.Writer.Discarding = .init(&.{});
    var v = Verifier.initWith(t.failing_allocator, &out.writer, null);
    defer v.deinit();
    try v.frame("abcdef");
    try v.finish(id);
}
