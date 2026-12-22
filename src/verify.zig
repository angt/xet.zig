//! Recomputes the Xet file ID while streaming bytes, optionally forwarding them to a
//! writer.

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

/// Maximum number of chunk boundaries to check in a coalesced local read.
pub const local_frames = 64;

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

    pub fn updateFrames(self: *Collector, compute: Compute, input: []const u8, ends: []const u64) anyerror!void {
        return feedFrames(frame_group, self, compute, input, ends);
    }

    pub fn finish(self: *Collector) !void {
        try feed(self, &.{}, true);
    }
};

/// Feed bytes through `update` to hash them, or through the writer to forward them as
/// well. Call `finish` to compare the resulting ID.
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
    interface: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
    remaining: ?usize = null,
    /// First error raised inside the writer interface
    error_value: ?anyerror = null,

    /// Creates a verifier that forwards to `output`.
    /// A null `strategy` verifies the canonical Xet file identity.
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

    /// For one complete file, let the decoder fill the output before hashing it.
    pub fn wholeWriter(self: *Verifier, size: usize) *std.Io.Writer {
        const out = self.output.?;
        if (self.chunker.strategy == null and size != 0) {
            if (size <= out.unusedCapacityLen())
                self.interface = .fixed(out.unusedCapacitySlice()[0..size])
            else
                self.remaining = size;
        }
        return &self.interface;
    }

    /// Returns the first recorded error, or `err`
    pub fn failure(self: *const Verifier, err: anyerror) anyerror {
        if (err == error.WriteFailed and self.interface.buffer.len != 0) return error.SizeMismatch;
        return self.error_value orelse err;
    }

    fn drain(
        interface: *std.Io.Writer,
        data: []const []const u8,
        splat: usize,
    ) std.Io.Writer.Error!usize {
        const self: *Verifier = @alignCast(@fieldParentPtr("interface", interface));
        for (data[0 .. data.len - 1]) |bytes| {
            self.write(bytes) catch |err| {
                self.error_value = err;
                return error.WriteFailed;
            };
        }
        for (0..splat) |_| {
            self.write(data[data.len - 1]) catch |err| {
                self.error_value = err;
                return error.WriteFailed;
            };
        }
        return std.Io.Writer.countSplat(data, splat);
    }

    /// Adds `input` to the running identity without forwarding it
    pub fn update(self: *Verifier, input: []const u8) anyerror!void {
        try feed(self, input, false);
    }

    /// Accept a verified chunk at a known canonical boundary.
    pub fn addNode(self: *Verifier, node: hashing.Node) !void {
        std.debug.assert(self.chunker.pending.items.len == 0 or self.chunker.returned_pending);
        try self.nodes.add(node);
        if (self.chunks) |list| {
            if (list.items.len < self.chunk_limit) try list.append(self.allocator, node);
        }
    }

    fn hashFrame(input: []const u8, ends: []const u64, frames: []hashing.Node, i: usize) void {
        const begin: usize = if (i == 0) 0 else @intCast(ends[i - 1]);
        const frame = input[begin..@intCast(ends[i])];
        frames[i] = if (chunker.isCompleteChunk(frame))
            .{ .hash = hashing.data(frame), .size = frame.len }
        else
            .{ .hash = undefined, .size = 0 };
    }

    /// One slot per decoded frame. A zero size requires normal streaming verification.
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

    /// Uses offsets produced by the frame decoder to check canonical cuts and hash in parallel.
    pub fn updateFrames(self: *Verifier, compute: Compute, input: []const u8, ends: []const u64) anyerror!void {
        return feedFrames(frame_group, self, compute, input, ends);
    }

    fn write(self: *Verifier, input: []const u8) !void {
        // The last frame can be hashed directly, including its short final chunk.
        if (self.remaining) |*left| {
            if (input.len > left.*) return error.SizeMismatch;
            left.* -= input.len;
        }
        try feed(self, input, self.remaining == 0);
        if (self.output) |output| try output.writeAll(input);
    }

    /// Reuses a hash only for the same immutable frame at a canonical chunk boundary.
    pub fn updateFrame(self: *Verifier, input: []const u8, cached: *?hashing.Hash) !void {
        if (self.chunker.strategy == null and
            (self.chunker.pending.items.len == 0 or self.chunker.returned_pending))
        {
            if (cached.* == null and chunker.isCompleteChunk(input)) cached.* = hashing.data(input);
            if (cached.*) |hash| {
                try self.addNode(.{ .hash = hash, .size = input.len });
                return;
            }
        }
        try self.update(input);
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
        if (self.chunker.strategy != null or
            (self.chunker.pending.items.len != 0 and !self.chunker.returned_pending))
            return self.update(input);
        var covered: usize = 0;
        for (nodes) |node| {
            try self.addNode(node);
            covered += @intCast(node.size);
        }
        try self.update(input[covered..]);
    }

    /// Adds the last chunk and checks the identity against `expected`.
    /// Returns `error.HashMismatch` when the bytes do not match.
    pub fn finish(self: *Verifier, expected: hashing.Hash) !void {
        const bytes = self.interface.buffered();
        try self.finishWith(bytes, expected);
        if (bytes.len != 0) self.output.?.advance(bytes.len);
    }

    /// The final buffer stays valid through verification, including its last short chunk.
    pub fn finishWith(self: *Verifier, bytes: []const u8, expected: hashing.Hash) !void {
        try feed(self, bytes, true);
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
        ends: ?[]const u64 = null,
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
            if (opts.ends) |ends| {
                std.debug.assert(!src.whole and size == part.len);
                try feedFrames(local_frames, dest, opts.compute, part, ends);
            } else try collect(dest, opts.compute, part, src.whole and offset == size, opts.chunks);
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

fn feedFrames(comptime capacity: usize, dest: anytype, compute: Compute, input: []const u8, ends: []const u64) !void {
    if (ends.len > capacity or dest.chunker.strategy != null or compute.width(input.len) == 1 or
        (dest.chunker.pending.items.len != 0 and !dest.chunker.returned_pending))
    {
        try Verifier.validateFrames(input, ends);
        return feedBatch(dest, compute, input);
    }
    var nodes: [capacity]hashing.Node = undefined;
    const frames = nodes[0..ends.len];
    try Verifier.prepareFrames(compute, input, ends, frames);
    var pos: usize = 0;
    for (frames, ends) |node, end| {
        if (node.size == 0) continue;
        // Rechunk the gap. A prepared hash is usable only at a canonical cut.
        const start: usize = @intCast(end - node.size);
        while (pos < start) {
            const result = try dest.chunker.next(dest.allocator, input[pos..], false);
            const chunk = result.chunk orelse return;
            try dest.addNode(chunk.node());
            pos += result.consumed;
        }
        if (pos != start) continue;
        try dest.addNode(node);
        pos = @intCast(end);
    }
    if (pos < input.len) try feedBatch(dest, compute, input[pos..]);
}

test "verifier writer preserves allocation failures and releases pending input" {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator, .fail_at = 0 };
    defer tracker.deinit();
    var verifier = Verifier.initWith(tracker.allocator(), null, null);
    defer verifier.deinit();
    try std.testing.expectError(error.WriteFailed, verifier.interface.writeAll("pending"));
    try std.testing.expectEqual(error.OutOfMemory, verifier.failure(error.WriteFailed));
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "verifier writer consumes every splat repetition once" {
    const allocator = std.testing.allocator;
    var bytes: [9]u8 = undefined;
    var output: std.Io.Writer = .fixed(&bytes);
    var verifier = Verifier.initWith(allocator, &output, null);
    defer verifier.deinit();
    var parts = [_][]const u8{"abc"};
    try verifier.interface.writeSplatAll(&parts, 3);
    try verifier.finish(try hashing.file(allocator, &.{.{
        .hash = hashing.data("abcabcabc"),
        .size = 9,
    }}));
    try std.testing.expectEqualStrings("abcabcabc", output.buffered());
}

test "a term beginning mid-chunk is verified with the preceding bytes" {
    const allocator = std.testing.allocator;
    const data = try allocator.alloc(u8, 3 * @import("constants.zig").max_chunk_size);
    defer allocator.free(data);
    @memset(data, 0x77);
    var scalar = Verifier.initWith(allocator, null, null);
    defer scalar.deinit();
    try scalar.write(data);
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

test "worker keeps a split chunk pending until file EOF" {
    const a = std.testing.allocator;
    const size = @import("constants.zig").max_chunk_size;
    const input = try a.alloc(u8, 4 * size + 1);
    defer a.free(input);
    @memset(input, 0x77);
    var nodes: std.ArrayList(hashing.Node) = .empty;
    defer nodes.deinit(a);
    var worker: Collector = .{ .allocator = a, .chunks = &nodes };
    defer worker.deinit();

    const ends = [_]u64{ size, 2 * size, 2 * size + 1, 3 * size, 4 * size, input.len };
    try worker.updateFrames(.{ .io = std.testing.io }, input, &ends);
    try std.testing.expectEqual(4, nodes.items.len);
    try worker.finish();
    const expected = try chunker.chunkBuffer(a, input);
    defer a.free(expected);
    try std.testing.expectEqual(expected.len, nodes.items.len);
    for (expected, nodes.items) |chunk, node|
        try std.testing.expectEqual(hashing.Node{ .hash = chunk.hash, .size = chunk.data.len }, node);
}

test "cached frames preserve canonical cuts and manifest across a partial chunk" {
    const a = std.testing.allocator;
    const size = @import("constants.zig").max_chunk_size;
    const frame = try a.alloc(u8, size);
    defer a.free(frame);
    @memset(frame, 0x77);
    const parts = [_][]const u8{ frame, frame, "prefix", frame, "tail" };
    const input = try std.mem.concat(a, u8, &parts);
    defer a.free(input);
    const chunks = try chunker.chunkBuffer(a, input);
    defer a.free(chunks);
    var nodes: std.ArrayList(hashing.Node) = .empty;
    defer nodes.deinit(a);
    for (chunks) |c| try nodes.append(a, .{ .hash = c.hash, .size = c.data.len });
    var v = Verifier.initWith(a, null, null);
    defer v.deinit();
    var seen: std.ArrayList(hashing.Node) = .empty;
    defer seen.deinit(a);
    v.chunks = &seen;
    var hash: ?hashing.Hash = null;
    var short: ?hashing.Hash = null;
    for (parts) |part| try v.updateFrame(part, if (part.len == size) &hash else &short);
    try std.testing.expect(hash != null and short == null);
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
    const writer = v.wholeWriter(6);
    try writer.writeAll("abcdef");
    try v.finish(id);
    try t.expectEqual(6, out.count);
    try t.expectError(error.WriteFailed, writer.writeByte('!'));
    try t.expectEqual(error.SizeMismatch, v.failure(error.WriteFailed));

    var split = Verifier.initWith(t.allocator, &out.writer, null);
    defer split.deinit();
    const parts = split.wholeWriter(6);
    try parts.writeAll("ab");
    try parts.writeAll("cdef");
    try split.finish(id);
    try t.expectEqual(12, out.count);
}
