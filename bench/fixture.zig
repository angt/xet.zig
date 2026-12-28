//! Fixed seed, canonical chunk boundaries and independent reference digests.
const std = @import("std");
const xet = @import("xet");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const heap = std.heap.smp_allocator;

pub const MiB = 1 << 20;
pub const seed = 1903;
pub const size = 8 * MiB;

pub const Pattern = enum { random, mixed, head, tail, short, repeat };

pub const Input = struct {
    bytes: []const u8,
    chunks: []const xet.chunker.Chunk,
    id: xet.Hash,

    pub fn init(a: Allocator, n: usize, pattern: Pattern) !Input {
        const bytes = try a.alloc(u8, n);
        var rng = std.Random.DefaultPrng.init(seed);
        rng.random().bytes(bytes);
        switch (pattern) {
            .random => {},
            .head => @memset(bytes[128 * 1024 ..], 0),
            .tail => @memset(bytes[0 .. n - 128 * 1024], 0),
            .repeat => @memset(bytes, 0),
            .mixed, .short => {
                const step: usize = if (pattern == .mixed) 4096 else 32;
                var pos: usize = 0;
                while (pos < n) : (pos += step) {
                    const block = bytes[pos..][0..step];
                    @memcpy(block[step / 2 ..], block[0 .. step / 2]);
                }
            },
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
    fetches: std.atomic.Value(u64) = .init(0),
    fetched: std.atomic.Value(u64) = .init(0),

    pub fn init(a: Allocator, input: Input) !Image {
        return build(a, input, size, .none);
    }

    pub fn build(a: Allocator, input: Input, target: usize, codec: xet.xorb.Compression) !Image {
        var terms: std.ArrayList(xet.recon.Term) = .empty;
        var locations: std.ArrayList(xet.recon.Location) = .empty;
        var bodies: std.ArrayList([]const u8) = .empty;
        var start: usize = 0;
        var encoded: usize = 0;
        while (start < input.chunks.len) {
            var end = start;
            var raw: usize = 0;
            while (end < input.chunks.len and raw < target) : (end += 1)
                raw += input.chunks[end].data.len;
            var object = try xet.xorb.serialize(heap, input.chunks[start..end], codec);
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

    pub fn reset(self: *Image) void {
        self.fetches.store(0, .monotonic);
        self.fetched.store(0, .monotonic);
    }

    pub fn opener(self: *Image) xet.stream.Opener {
        return .{ .context = self, .open_fn = open, .close_fn = close };
    }

    fn open(ctx: *anyopaque, req: xet.stream.Request) !*Io.Reader {
        const self: *Image = @ptrCast(@alignCast(ctx));
        const i = try std.fmt.parseInt(usize, req.url, 10);
        if (i >= self.bodies.len or !xet.hash.eql(self.plan.locations[i].hash, req.hash))
            return error.MissingObject;
        const range = req.byte_range orelse return error.MissingRange;
        const bytes = self.bodies[i];
        if (range.start > range.end or range.end >= bytes.len) return error.InvalidRange;
        _ = self.fetches.fetchAdd(1, .monotonic);
        _ = self.fetched.fetchAdd(range.end - range.start + 1, .monotonic);
        const reader = try heap.create(Io.Reader);
        reader.* = .fixed(bytes[@intCast(range.start)..@intCast(range.end + 1)]);
        return reader;
    }

    fn close(_: *anyopaque, reader: *Io.Reader) void {
        heap.destroy(reader);
    }
};

// A, B, A, C all select frames in one compressed grant. Insert A at a
// canonical boundary and trim C to keep the logical input exactly 8 MiB.
pub const Shared = struct {
    image: Image,
    bytes: []const u8,

    pub fn init(a: Allocator, input: Input) !Shared {
        const i = input.chunks.len / 4;
        const j = input.chunks.len / 2;
        const n = @intFromPtr(input.chunks[i].data.ptr) - @intFromPtr(input.bytes.ptr);
        const mid = @intFromPtr(input.chunks[j].data.ptr) - @intFromPtr(input.bytes.ptr);
        const unique = try Input.fromBytes(a, input.bytes[0 .. size - n]);
        var image = try Image.build(a, unique, size, .lz4);
        const bytes = try a.alloc(u8, size);
        @memcpy(bytes[0..mid], input.bytes[0..mid]);
        @memcpy(bytes[mid..][0..n], input.bytes[0..n]);
        @memcpy(bytes[mid + n ..], unique.bytes[mid..]);
        const actual = try Input.fromBytes(a, bytes);
        image.plan.file_hash = actual.id;
        const terms = try a.alloc(xet.recon.Term, 4);
        const loc = image.plan.locations[0];
        const starts = [_]usize{ 0, i, 0, j };
        const ends = [_]usize{ i, j, i, unique.chunks.len };
        const lengths = [_]usize{ n, mid - n, n, unique.bytes.len - mid };
        for (terms, starts, ends, lengths) |*term, start, end, len| {
            term.* = .{
                .hash = loc.hash,
                .range = .{ .start = @intCast(start), .end = @intCast(end) },
                .unpacked_length = @intCast(len),
            };
        }
        image.plan.terms = terms;
        return .{ .image = image, .bytes = bytes };
    }
};

// One signed range for a batch of small, independently addressed files.
pub const Batch = struct {
    pub const count = 32;
    pub const page = 4096;
    pub const bytes = count * page;
    pub const repeats = MiB / bytes;

    pub fn fileId(chunk: xet.chunker.Chunk) !xet.Hash {
        return xet.hash.file(heap, &.{chunk.node()});
    }
};
