//! Fixed seed, canonical chunk boundaries and independent reference digests.
const std = @import("std");
const xet = @import("xet");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const heap = std.heap.smp_allocator;

pub const MiB = 1 << 20;
pub const seed = 1903;
pub const size = 8 * MiB;

pub const Input = struct {
    bytes: []const u8,
    chunks: []const xet.chunker.Chunk,
    id: xet.Hash,

    pub fn init(a: Allocator, n: usize, compressible: bool) !Input {
        const bytes = try a.alloc(u8, n);
        var rng = std.Random.DefaultPrng.init(seed);
        rng.random().bytes(bytes);
        if (compressible) {
            for (0..n / 4096) |i| {
                const block = bytes[i * 4096 ..][0..4096];
                @memcpy(block[2048..], block[0..2048]);
            }
        }
        return fromBytes(a, bytes);
    }

    pub fn fromBytes(a: Allocator, bytes: []const u8) !Input {
        const chunks = try xet.chunker.chunkBuffer(heap, bytes);
        defer heap.free(chunks);
        var root: xet.hash.Aggregator = .{};
        var pos: usize = 0;
        for (chunks) |chunk| {
            const ref = xet.hash.keyed(xet.data_key, chunk.data);
            if (!xet.hash.eql(ref, chunk.hash) or chunk.data.ptr != bytes.ptr + pos)
                return error.BadChunk;
            try root.add(chunk.node());
            pos += chunk.data.len;
        }
        if (pos != bytes.len) return error.ShortInput;
        return .{ .bytes = bytes, .chunks = try a.dupe(xet.chunker.Chunk, chunks), .id = try root.fileHash() };
    }
};

pub const Image = struct {
    plan: xet.recon.Plan,
    bodies: []const []const u8,
    encoded: usize,

    pub fn init(a: Allocator, input: Input) !Image {
        var terms: std.ArrayList(xet.recon.Term) = .empty;
        var locations: std.ArrayList(xet.recon.Location) = .empty;
        var bodies: std.ArrayList([]const u8) = .empty;
        var start: usize = 0;
        var encoded: usize = 0;
        while (start < input.chunks.len) {
            var end = start;
            var raw: usize = 0;
            while (end < input.chunks.len and raw < size) : (end += 1)
                raw += input.chunks[end].data.len;
            var object = try xet.xorb.serialize(heap, input.chunks[start..end], .none);
            defer object.deinit(heap);
            const range: xet.recon.Range = .{ .start = 0, .end = @intCast(end - start) };
            const body = try a.dupe(u8, object.bytes[0..object.body_length]);
            try terms.append(a, .{ .hash = object.hash, .range = range, .unpacked_length = @intCast(raw) });
            try locations.append(a, .{
                .hash = object.hash,
                .range = range,
                .byte_range = .{ .start = 0, .end = body.len - 1 },
                .url = try std.fmt.allocPrint(a, "{d}", .{bodies.items.len}),
            });
            try bodies.append(a, body);
            encoded += body.len;
            start = end;
        }
        return .{
            .plan = .{ .file_hash = input.id, .terms = terms.items, .locations = locations.items },
            .bodies = bodies.items,
            .encoded = encoded,
        };
    }

    pub fn opener(self: *Image) xet.stream.Opener {
        return .{ .context = self, .open_fn = open, .close_fn = close };
    }

    fn open(ctx: *anyopaque, req: xet.stream.Request) !*Io.Reader {
        const self: *Image = @ptrCast(@alignCast(ctx));
        const i = try std.fmt.parseInt(usize, req.url, 10);
        if (i >= self.bodies.len or !xet.hash.eql(self.plan.terms[i].hash, req.hash))
            return error.MissingObject;
        const range = req.byte_range orelse return error.MissingRange;
        const bytes = self.bodies[i];
        if (range.start > range.end or range.end >= bytes.len) return error.InvalidRange;
        const reader = try heap.create(Io.Reader);
        reader.* = .fixed(bytes[@intCast(range.start)..@intCast(range.end + 1)]);
        return reader;
    }

    fn close(_: *anyopaque, reader: *Io.Reader) void {
        heap.destroy(reader);
    }
};
