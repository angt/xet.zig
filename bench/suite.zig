//! Cases share a seed and an immutable input. Setup, readback and comparisons
//! are outside the timer. Every timed call goes through the library under test.
const std = @import("std");
const Io = std.Io;
const xet = @import("xet");
const fixture = @import("fixture.zig");
const compression = @import("codec.zig");
const Server = @import("server.zig");
const measure = @import("measure.zig");
const Trial = measure.Trial;
const heap = std.heap.smp_allocator;
const MiB = fixture.MiB;
const Suite = @This();

pub const Case = enum {
    @"hash.std",
    @"hash.repeat",
    @"hash.xet",
    @"hash.batch",
    @"scan.reuse",
    @"scan.serial",
    @"scan.parallel",
    @"scan.file",
    @"codec.raw",
    @"codec.head",
    @"codec.tail",
    @"codec.unbg4",
    @"codec.short",
    @"codec.encode",
    @"codec.decode",
    @"codec.random",
    @"codec.bg4",
    @"codec.floats",
    @"codec.source",
    @"codec.token4",
    @"codec.token5",
    @"codec.mixed",
    @"codec.zero",
    @"lz4.random",
    @"lz4.dense",
    @"lz4.bg4",
    @"lz4.floats",
    @"lz4.source",
    @"lz4.token",
    @"lz4.token4",
    @"lz4.token5",
    @"lz4.token6",
    @"lz4.token8",
    @"lz4.token12",
    @"lz4.token16",
    @"lz4.token20",
    @"lz4.token28",
    @"lz4.token32",
    @"lz4.varied",
    @"lz4.periodic",
    @"lz4.zero",
    @"lz4.tiny",
    @"push.sync",
    @"push.queued",
    @"push.lz4",
    @"push.prepared",
    @"push.relocated",
    @"push.unique",
    @"push.repeat",
    @"push.tiny",
    @"pull.wide",
    @"pull.tight",
    @"pull.tiny",
    @"pull.local",
    @"pull.mixed",
    @"pull.shared",
    @"pull.memory",
    @"pull.write",
    @"pull.file",
    @"pull.overwrite",
    @"cache.borrow",
    @"cache.evict",
    @"cache.fill",
    @"cache.linear",
    @"cache.scatter",
    @"pack.ranges",
    @"pack.create",
    @"pack.scatter",
    @"http.upload",
    @"http.batch",
    @"http.views",
    @"http.fast",
    @"http.paced",

    pub fn group(c: Case) []const u8 {
        const name = @tagName(c);
        return name[0..std.mem.indexOfScalar(u8, name, '.').?];
    }

    pub fn bytes(c: Case, n: usize) usize {
        if (std.mem.eql(u8, c.group(), "codec")) return fixture.size;
        if (std.mem.eql(u8, c.group(), "lz4")) return compression.size;
        return switch (c) {
            .@"hash.repeat",
            .@"push.lz4",
            .@"pull.tiny",
            .@"pull.local",
            .@"pull.mixed",
            .@"pull.shared",
            .@"cache.evict",
            .@"http.upload",
            => fixture.size,
            .@"http.batch", .@"http.views" => MiB,
            .@"pull.wide" => @min(n, 64 * MiB),
            .@"push.relocated" => 2 * fixture.size,
            .@"push.tiny", .@"pack.create", .@"pack.scatter", .@"pack.ranges" => Small.count * Small.page,
            .@"push.repeat" => 2 * n,
            else => n,
        };
    }

    pub fn description(c: Case) []const u8 {
        return switch (c) {
            .@"hash.repeat" => "Serial hash reuse on consecutive equal chunks",
            .@"codec.raw" => "Fresh raw Xorb with its complete footer",
            .@"codec.head" => "LZ4 with 128 KiB random data at the start",
            .@"codec.tail" => "LZ4 with 128 KiB random data at the end",
            .@"codec.unbg4" => "Decode BG4 frames into caller storage",
            .@"codec.short" => "Decode adjacent short LZ4 matches",
            .@"push.sync" => "Synchronous upload with zero staging",
            .@"push.queued" => "Bounded background upload of the same input",
            .@"push.lz4" => "Synchronous upload of compressible data",
            .@"push.prepared" => "Upload already hashed chunks",
            .@"push.relocated" => "Republish reordered runs after flushing a batch",
            .@"pull.wide" => "One signed Xorb up to 64 MiB",
            .@"pull.tight" => "File download with a 16 MiB staging budget",
            .@"pull.tiny" => "One independent range per canonical chunk",
            .@"pull.local" => "Coalesce a complete local base",
            .@"pull.mixed" => "Reuse a local base with scattered remote misses",
            .@"pull.shared" => "Interleaved terms in one compressed grant",
            .@"cache.borrow" => "Borrow the verified file as a vector",
            .@"cache.evict" => "Fill and recycle a cache limited to eight entries",
            .@"hash.std" => "Zig keyed BLAKE3 on one thread",
            .@"hash.xet" => "Xet data hash, same chunk boundaries",
            .@"hash.batch" => "Parallel chunk hashing",
            .@"scan.reuse" => "Scan again with retained node and chunk capacity",
            .@"scan.serial" => "Canonical chunking and hashing",
            .@"scan.parallel" => "Parallel scan of the same buffer",
            .@"scan.file" => "Scan a warm file with an 8 MiB buffer",
            .@"codec.encode" => "Xorb serialization with LZ4",
            .@"codec.decode" => "LZ4 frame decode into a fixed buffer",
            .@"codec.random" => "Encode Xorb with random bytes",
            .@"codec.bg4" => "Encode Xorb with byte-grouped repeated halves",
            .@"codec.floats" => "Encode Xorb with byte-grouped float-like data",
            .@"codec.source" => "Encode Xorb with Zig source",
            .@"codec.token4" => "Encode Xorb with 4-byte tokens",
            .@"codec.token5" => "Encode Xorb with 5-byte tokens",
            .@"codec.mixed" => "Encode Xorb with variable-length runs",
            .@"codec.zero" => "Encode Xorb with zeros",
            .@"lz4.random" => "Encode LZ4 with random bytes",
            .@"lz4.dense" => "Encode LZ4 with repeated halves",
            .@"lz4.bg4" => "Encode LZ4 with byte-shuffled repeated halves",
            .@"lz4.floats" => "Encode LZ4 with float-like data",
            .@"lz4.source" => "Encode LZ4 with Zig source",
            .@"lz4.token" => "Encode LZ4 with repeated word token",
            .@"lz4.token4" => "Encode LZ4 with 4-byte tokens",
            .@"lz4.token5" => "Encode LZ4 with 5-byte tokens",
            .@"lz4.token6" => "Encode LZ4 with 6-byte tokens",
            .@"lz4.token8" => "Encode LZ4 with 8-byte tokens",
            .@"lz4.token12" => "Encode LZ4 with 12-byte tokens",
            .@"lz4.token16" => "Encode LZ4 with 16-byte tokens",
            .@"lz4.token20" => "Encode LZ4 with 20-byte tokens",
            .@"lz4.token28" => "Encode LZ4 with 28-byte tokens",
            .@"lz4.token32" => "Encode LZ4 with 32-byte tokens",
            .@"lz4.varied" => "Encode LZ4 with variable-length runs",
            .@"lz4.periodic" => "Encode LZ4 with 49-byte period",
            .@"lz4.zero" => "Encode LZ4 with zeros",
            .@"lz4.tiny" => "Encode LZ4 with 4 KiB random frames",
            .@"push.unique" => "Pack and publish a random file",
            .@"push.repeat" => "Publish the same file twice in one session",
            .@"push.tiny" => "Publish 1,024 distinct 4 KiB files",
            .@"pull.memory" => "Verified reconstruction into memory",
            .@"pull.write" => "Sequential 1 MiB positional writes only",
            .@"pull.file" => "Verified reconstruction into a new file",
            .@"pull.overwrite" => "Replace existing bytes at the same offsets",
            .@"cache.fill" => "Populate and verify a fresh decoded cache",
            .@"cache.linear" => "Warm 1 MiB reads in order",
            .@"cache.scatter" => "Warm 4 KiB reads in permuted order",
            .@"pack.ranges" => "Batch adjacent reads from one open pack",
            .@"pack.create" => "Build an indexed pack of 1,024 files",
            .@"pack.scatter" => "Read 1,024 files by ID from an open pack",
            .@"http.upload" => "Serial HTTP upload with reusable Xorb storage",
            .@"http.batch" => "Small files sharing a single HTTP range per batch",
            .@"http.views" => "Warm verified views with no HTTP requests",
            .@"http.fast" => "Loopback HTTP to file, unrestricted",
            .@"http.paced" => "Loopback HTTP to file, 400 MiB/s shared",
        };
    }
};

arena: std.mem.Allocator,
io: Io,
dir: Io.Dir,
jobs: usize,
input: fixture.Input,
output: []u8,
image: ?fixture.Image = null,
inputs: std.EnumArray(fixture.Pattern, ?fixture.Input) = .initFill(null),
compressed: std.EnumArray(xet.xorb.Compression, ?xet.xorb.Serialized) = .initFill(null),
short: ?xet.xorb.Serialized = null,
fragmented: ?fixture.Image = null,
wide: ?fixture.Image = null,
shared: ?fixture.Shared = null,
small: ?Small = null,
child: ?std.process.Child = null,
port: u16 = 0,
pack_ready: bool = false,
scan_ready: bool = false,

pub fn init(a: std.mem.Allocator, io: Io, dir: Io.Dir, jobs: usize, mib: usize) !Suite {
    const input = try fixture.Input.init(a, mib * MiB, .random);
    return .{
        .arena = a,
        .io = io,
        .dir = dir,
        .jobs = jobs,
        .input = input,
        .output = try a.alloc(u8, input.bytes.len),
    };
}

pub fn deinit(s: *Suite) void {
    if (s.child) |*child| child.kill(s.io);
    for (&s.compressed.values) |*slot| if (slot.*) |*object| object.deinit(heap);
    if (s.short) |*obj| obj.deinit(heap);
}

pub fn run(s: *Suite, c: Case) !measure.Sample {
    var t: Trial = .{};
    defer t.detach();
    switch (c) {
        .@"hash.std", .@"hash.xet", .@"hash.batch", .@"hash.repeat" => try s.hash(c, &t),
        .@"scan.serial", .@"scan.parallel" => try s.scan(c, &t),
        .@"scan.file", .@"scan.reuse" => try s.scanFile(c, &t),
        .@"pull.write" => try s.writeOnly(&t),
        .@"codec.raw",
        .@"codec.head",
        .@"codec.tail",
        .@"codec.unbg4",
        .@"codec.short",
        .@"codec.encode",
        .@"codec.decode",
        .@"codec.random",
        .@"codec.bg4",
        .@"codec.floats",
        .@"codec.source",
        .@"codec.token4",
        .@"codec.token5",
        .@"codec.mixed",
        .@"codec.zero",
        => try s.code(c, &t),
        .@"lz4.random",
        .@"lz4.dense",
        .@"lz4.bg4",
        .@"lz4.floats",
        .@"lz4.source",
        .@"lz4.token",
        .@"lz4.token4",
        .@"lz4.token5",
        .@"lz4.token6",
        .@"lz4.token8",
        .@"lz4.token12",
        .@"lz4.token16",
        .@"lz4.token20",
        .@"lz4.token28",
        .@"lz4.token32",
        .@"lz4.varied",
        .@"lz4.periodic",
        .@"lz4.zero",
        .@"lz4.tiny",
        => try compression.frames(c, s.output, &t),
        .@"push.unique",
        .@"push.repeat",
        .@"push.tiny",
        .@"push.sync",
        .@"push.queued",
        .@"push.lz4",
        .@"push.prepared",
        .@"push.relocated",
        => try s.push(c, &t),
        .@"pull.memory",
        .@"pull.file",
        .@"pull.overwrite",
        .@"pull.tight",
        .@"pull.wide",
        .@"pull.tiny",
        .@"pull.local",
        .@"pull.mixed",
        .@"pull.shared",
        => try s.pull(c, &t),
        .@"cache.fill", .@"cache.linear", .@"cache.scatter", .@"cache.borrow" => try s.cached(c, &t),
        .@"cache.evict" => try s.evict(&t),
        .@"pack.create", .@"pack.scatter", .@"pack.ranges" => try s.packFiles(c, &t),
        .@"http.fast", .@"http.paced", .@"http.upload", .@"http.batch", .@"http.views" => return s.http(c),
    }
    return t.finish();
}

fn compute(s: *Suite) xet.Compute {
    return .{ .io = s.io, .lanes = @intCast(s.jobs) };
}

fn pattern(s: *Suite, kind: fixture.Pattern) !fixture.Input {
    const slot = s.inputs.getPtr(kind);
    if (slot.* == null) slot.* = if (kind == .random)
        try fixture.Input.fromBytes(s.arena, s.input.bytes[0..fixture.size])
    else
        try fixture.Input.init(s.arena, fixture.size, kind);
    return slot.*.?;
}

fn hash(s: *Suite, c: Case, t: *Trial) !void {
    const input = if (c == .@"hash.repeat") try s.pattern(.repeat) else s.input;
    const work = try heap.dupe(xet.chunker.Chunk, input.chunks);
    defer heap.free(work);
    for (work) |*chunk| chunk.hash = xet.hash.zero;
    t.start();
    switch (c) {
        .@"hash.std" => for (work) |*chunk| {
            chunk.hash = xet.hash.keyed(xet.data_key, chunk.data);
        },
        .@"hash.xet" => for (work) |*chunk| {
            chunk.hash = xet.hash.data(chunk.data);
        },
        .@"hash.repeat" => xet.chunker.hashBatch(s.io, work, 1),
        else => xet.chunker.hashBatch(s.io, work, s.jobs),
    }
    t.stop();
    try checkChunks(input, work);
}

fn scan(s: *Suite, c: Case, t: *Trial) !void {
    const a = t.allocator();
    t.start();
    const chunks = if (c == .@"scan.serial")
        try xet.chunker.chunkBuffer(a, s.input.bytes)
    else
        (try xet.Scan.prefix(a, s.compute(), s.input.bytes, true)).chunks;
    t.stop();
    defer a.free(chunks);
    try checkChunks(s.input, chunks);
}

fn scanFile(s: *Suite, c: Case, t: *Trial) !void {
    if (!s.scan_ready) {
        try s.dir.writeFile(s.io, .{ .sub_path = "input", .data = s.input.bytes });
        s.scan_ready = true;
    }
    const file = try s.dir.openFile(s.io, "input", .{});
    defer file.close(s.io);
    var scanner = xet.Scan{ .allocator = t.allocator() };
    defer scanner.deinit();
    const buf = s.output[0..fixture.size];
    const reuse = c == .@"scan.reuse";
    var opts: xet.Scan.Options = .{ .compute = s.compute() };
    if (reuse) {
        opts.retain = .{ .nodes = s.input.chunks.len };
        _ = try scanner.file(s.io, file, s.input.bytes.len, buf, opts);
        t.prime();
    }
    t.start();
    const result = try scanner.file(s.io, file, s.input.bytes.len, buf, opts);
    t.stop();
    if (!xet.hash.eql(result.id, s.input.id)) return error.BadFileId;
    if (reuse) {
        if (result.data != .nodes or result.data.nodes.len != s.input.chunks.len) return error.BadManifest;
        for (result.data.nodes, s.input.chunks) |node, chunk| {
            if (node.size != chunk.data.len or !xet.hash.eql(node.hash, chunk.hash)) return error.BadManifest;
        }
    }
}

fn writeOnly(s: *Suite, t: *Trial) !void {
    const file = try s.dir.createFile(s.io, "out", .{ .read = true });
    defer file.close(s.io);
    t.start();
    for (0..s.input.bytes.len / MiB) |i| {
        try file.writePositionalAll(s.io, s.input.bytes[i * MiB ..][0..MiB], i * MiB);
    }
    t.stop();
    try s.checkFile(file, s.input.bytes.len, t);
}

fn checkChunks(input: fixture.Input, chunks: []const xet.chunker.Chunk) !void {
    if (chunks.len != input.chunks.len) return error.BadChunkCount;
    for (chunks, input.chunks) |got, want| {
        if (got.data.len != want.data.len or !xet.hash.eql(got.hash, want.hash)) return error.BadChunk;
    }
}

fn code(s: *Suite, c: Case, t: *Trial) !void {
    var tmp = std.heap.ArenaAllocator.init(heap);
    defer tmp.deinit();
    const input = switch (c) {
        .@"codec.raw", .@"codec.random" => try s.pattern(.random),
        .@"codec.head" => try s.pattern(.head),
        .@"codec.tail" => try s.pattern(.tail),
        .@"codec.short" => try s.pattern(.short),
        .@"codec.zero" => try s.pattern(.repeat),
        .@"codec.bg4", .@"codec.unbg4", .@"codec.encode", .@"codec.decode" => try s.pattern(.mixed),
        else => generated: {
            const bytes = try tmp.allocator().alloc(u8, fixture.size);
            compression.fill(c, bytes, s.output);
            break :generated try fixture.Input.fromBytes(tmp.allocator(), bytes);
        },
    };
    const codec: xet.xorb.Compression = switch (c) {
        .@"codec.raw" => .none,
        .@"codec.bg4", .@"codec.unbg4", .@"codec.floats" => .bg4_lz4,
        else => .lz4,
    };
    const a = t.allocator();
    switch (c) {
        .@"codec.decode", .@"codec.unbg4", .@"codec.short" => {
            const slot = if (c == .@"codec.short") &s.short else s.compressed.getPtr(codec);
            if (slot.* == null) slot.* = try xet.xorb.serialize(heap, input.chunks, codec);
            const object = slot.*.?;
            if (object.body_length >= input.bytes.len) return error.MissingCompression;
            t.result.encoded_bytes = object.body_length;
            try s.checkDecode(input, object, t);
        },
        else => {
            t.start();
            var object = try xet.xorb.serialize(a, input.chunks, codec);
            t.stop();
            defer object.deinit(a);
            t.result.encoded_bytes = object.body_length;
            try s.checkDecode(input, object, null);
        },
    }
}

fn checkDecode(s: *Suite, input: fixture.Input, object: xet.xorb.Serialized, timer: ?*Trial) !void {
    var in = Io.Reader.fixed(object.bytes[0..object.body_length]);
    var out = Io.Writer.fixed(s.output[0..input.bytes.len]);
    @memset(out.buffer, 0);
    const a = if (timer) |t| t.allocator() else heap;
    if (timer) |t| t.start();
    const n = try xet.xorb.decodeStream(a, &in, 0, @intCast(input.chunks.len), &out);
    if (timer) |t| t.stop();
    if (n != input.bytes.len or !std.mem.eql(u8, input.bytes, out.buffered())) return error.BadDecode;
}

const Store = struct {
    bytes: std.atomic.Value(u64) = .init(0),
    xorbs: std.atomic.Value(u64) = .init(0),
    shards: std.atomic.Value(u64) = .init(0),

    fn put(ctx: *anyopaque, item: xet.store.Object) !void {
        const self: *Store = @ptrCast(@alignCast(ctx));
        if (item.data.len == 0) return error.EmptyObject;
        switch (item.kind) {
            .shard => {
                _ = try xet.shard.Reader.init(item.data);
                _ = self.shards.fetchAdd(1, .monotonic);
            },
            .xorb => {
                const frames = try xet.xorb.Frames.init(item.data);
                if (!xet.hash.eql(item.hash, frames.hash)) return error.BadXorb;
                _ = self.xorbs.fetchAdd(1, .monotonic);
            },
        }
        _ = self.bytes.fetchAdd(item.data.len, .monotonic);
    }
};

fn push(s: *Suite, c: Case, t: *Trial) !void {
    const tiny = c == .@"push.tiny";
    const relocated = c == .@"push.relocated";
    const count: usize = if (tiny) Small.count else if (relocated or c == .@"push.repeat") 2 else 1;
    if (tiny) try s.prepareSmall();
    const input = switch (c) {
        .@"push.lz4" => try s.pattern(.mixed),
        .@"push.relocated" => try s.pattern(.random),
        else => s.input,
    };
    var sink: Store = .{};
    const dest: xet.store.Store = .{ .context = &sink, .put_fn = Store.put };
    var stats: xet.Stats = .{};
    var results: [Small.count]xet.Upload.Result = undefined;
    const queued = c == .@"push.queued";
    const managed = queued or c == .@"push.sync" or c == .@"push.lz4" or relocated;
    const opts: xet.Upload.FileOptions = .{
        .sha256 = false,
        .compression = if (c == .@"push.lz4") .lz4 else .none,
        .max_xorb_size = if (managed) MiB else fixture.size,
    };
    // Move two interior runs across a publication boundary, keeping the
    // potentially short final chunk last. No new payload should be needed.
    const moved: []xet.chunker.Chunk = if (relocated) try heap.dupe(xet.chunker.Chunk, input.chunks) else &.{};
    defer heap.free(moved);
    var moved_id = input.id;
    if (relocated) {
        std.mem.rotate(xet.chunker.Chunk, moved[0 .. moved.len - 1], moved.len / 2);
        var h: xet.hash.Aggregator = .{};
        for (moved) |chunk| try h.add(chunk.node());
        moved_id = try h.fileHash();
    }

    t.start();
    var session = if (managed)
        try xet.Upload.initConcurrent(t.allocator(), s.io, dest, .{
            .max_requests = s.jobs,
            .max_bytes = if (queued) 4 * MiB else 0,
        })
    else
        xet.Upload.init(t.allocator(), dest, .{ .report_references = false });
    defer session.deinit();
    session.stats = &stats;
    session.compute = s.compute();
    for (0..count) |i| {
        if (relocated and i == 1) try session.flushBatch();
        results[i] = if (relocated or c == .@"push.prepared")
            try session.add(i, .{ .chunks = if (i == 0) input.chunks else moved }, opts)
        else
            try session.add(i, .{ .bytes = if (tiny) s.small.?.slice(i) else input.bytes }, opts);
        try drain(&session);
    }
    try session.close();
    try drain(&session);
    try session.finish();
    t.stop();
    for (results[0..count], 0..) |result, i| {
        const id = if (tiny) s.small.?.entries[i].id else if (i == 1) moved_id else input.id;
        if (result.size != (if (tiny) Small.page else input.bytes.len) or
            !xet.hash.eql(result.file_hash, id)) return error.BadUpload;
    }
    const counters = stats.snapshot();
    if (sink.shards.load(.monotonic) == 0 or sink.xorbs.load(.monotonic) == 0 or
        counters.logical != c.bytes(s.input.bytes.len)) return error.InvalidPublish;
    if (count == 2 and counters.deduplicated < input.bytes.len) return error.MissingDedup;
    t.result.encoded_bytes = sink.bytes.load(.monotonic);
    t.result.reused_bytes = counters.deduplicated;
}

fn drain(session: *xet.Upload) !void {
    while (session.next()) |op| {
        var pending = op;
        try pending.run();
    }
}

fn source(s: *Suite) !*fixture.Image {
    if (s.image == null) s.image = try fixture.Image.init(s.arena, s.input);
    return &s.image.?;
}

fn fragments(s: *Suite) !*fixture.Image {
    if (s.fragmented == null)
        s.fragmented = try fixture.Image.build(s.arena, try s.pattern(.random), 1, .none);
    return &s.fragmented.?;
}

fn pull(s: *Suite, c: Case, t: *Trial) !void {
    const n = c.bytes(s.input.bytes.len);
    const image = switch (c) {
        .@"pull.shared" => blk: {
            if (s.shared == null) s.shared = try fixture.Shared.init(s.arena, try s.pattern(.mixed));
            break :blk &s.shared.?.image;
        },
        .@"pull.wide" => blk: {
            if (s.wide == null) {
                const input = try fixture.Input.fromBytes(s.arena, s.input.bytes[0..n]);
                s.wide = try fixture.Image.build(s.arena, input, n, .none);
            }
            break :blk &s.wide.?;
        },
        .@"pull.local", .@"pull.mixed", .@"pull.tiny" => try s.fragments(),
        else => try s.source(),
    };
    image.reset();
    var budget: xet.Budget = .{
        .requests = s.jobs,
        .staging_bytes = if (c == .@"pull.tight") 16 * MiB else 128 * MiB,
    };
    var opts: xet.concurrent.ConsumeOptions = .{ .window = s.jobs, .budget = &budget };
    if (c == .@"pull.memory" or c == .@"pull.shared") {
        const expected = if (c == .@"pull.shared") s.shared.?.bytes else s.input.bytes;
        @memset(s.output[0..n], 0);
        var out = Io.Writer.fixed(s.output[0..n]);
        t.start();
        const len = try xet.concurrent.consumeFile(t.allocator(), s.io, &image.plan, image.opener(), &out, opts);
        t.stop();
        if (len != n or !std.mem.eql(u8, out.buffered(), expected)) return error.BadOutput;
    } else {
        const local = c == .@"pull.local" or c == .@"pull.mixed";
        var base: ?Io.File = null;
        defer if (base) |f| f.close(s.io);
        const offsets = try heap.alloc(?u64, if (local) image.plan.terms.len else 0);
        defer heap.free(offsets);
        if (local) {
            if (!s.scan_ready) {
                try s.dir.writeFile(s.io, .{ .sub_path = "input", .data = s.input.bytes });
                s.scan_ready = true;
            }
            base = try s.dir.openFile(s.io, "input", .{});
            var pos: u64 = 0;
            for (image.plan.terms, offsets, 0..) |term, *off, i| {
                off.* = if (c == .@"pull.mixed" and i % 8 == 3) null else pos;
                if (off.* != null) t.result.reused_bytes += term.unpacked_length;
                pos += term.unpacked_length;
            }
            opts.local = .{ .file = base, .offsets = offsets };
        }
        const file = try s.dir.createFile(s.io, "out", .{ .read = true });
        defer file.close(s.io);
        if (c == .@"pull.overwrite") {
            @memset(s.output, 0);
            try file.writePositionalAll(s.io, s.output, 0);
            try file.sync(s.io);
        }
        var buf: [8192]u8 = undefined;
        var out = file.writer(s.io, &buf);
        t.start();
        const len = try xet.concurrent.consumeFile(
            t.allocator(),
            s.io,
            &image.plan,
            image.opener(),
            &out.interface,
            opts,
        );
        try out.interface.flush();
        t.stop();
        if (len != n) return error.BadOutput;
        try s.checkFile(file, n, t);
    }
    t.result.encoded_bytes = image.fetched.load(.monotonic);
    t.result.fetches = image.fetches.load(.monotonic);
    const want = switch (c) {
        .@"pull.local" => 0,
        .@"pull.mixed" => (image.plan.terms.len + 4) / 8,
        else => image.bodies.len,
    };
    if (t.result.fetches != want) return error.UnexpectedFetchCount;
    if (budget.staged != 0 or budget.active != 0) return error.BudgetLeak;
}

fn checkFile(s: *Suite, file: Io.File, n: usize, t: *Trial) !void {
    const sync = Io.Timestamp.now(s.io, .awake);
    try file.sync(s.io);
    t.result.sync_ns = measure.elapsed(sync, .awake);
    try s.checkBytes(file, n);
}

fn checkBytes(s: *Suite, file: Io.File, n: usize) !void {
    if (try file.length(s.io) != n or try file.readPositionalAll(s.io, s.output[0..n], 0) != n or
        !std.mem.eql(u8, s.input.bytes[0..n], s.output[0..n])) return error.BadOutput;
}

fn http(s: *Suite, c: Case) !measure.Sample {
    if (s.child == null) {
        const proc = try Server.start(s.io, s.arena, s.input.bytes.len / MiB);
        s.child = proc.child;
        s.port = proc.port;
    }
    const input = if (c == .@"http.upload") try s.pattern(.random) else s.input;
    if (c == .@"http.upload") try s.dir.writeFile(s.io, .{ .sub_path = "upload", .data = input.bytes });
    const client: @import("client.zig") = .{
        .port = s.port,
        .mode = switch (c) {
            .@"http.upload" => .upload,
            .@"http.batch" => .batch,
            .@"http.views" => .views,
            .@"http.fast" => .fast,
            .@"http.paced" => .paced,
            else => unreachable,
        },
        .jobs = s.jobs,
        .id = input.id,
        .bytes = c.bytes(s.input.bytes.len),
        .chunks = input.chunks.len,
    };
    var sample = try client.run(s.io, s.dir);
    const fetches = try Server.countFetches(s.io, &s.child.?);
    // Warm views perform one untimed cache fill. The client also checks
    // that the measured batch made no socket reads.
    if (c == .@"http.views") {
        if (fetches != 1) return error.UnexpectedRefetch;
    } else sample.fetches = fetches;
    if (c != .@"http.fast" and c != .@"http.paced") return sample;
    {
        const file = try s.dir.openFile(s.io, "download", .{});
        defer file.close(s.io);
        try s.checkBytes(file, s.input.bytes.len);
    }
    try s.dir.deleteFile(s.io, "download");
    return sample;
}

fn fill(s: *Suite, cache: *xet.Cache, a: std.mem.Allocator) !void {
    const image = &s.image.?;
    var read = try cache.borrowPlan(a, &image.plan, image.opener(), .{ .window = s.jobs }) orelse
        return error.CacheBypass;
    defer read.release();
    if (!read.verified or read.len != s.input.bytes.len) return error.InvalidCache;
}

fn cached(s: *Suite, c: Case, t: *Trial) !void {
    const image = try s.source();
    image.reset();
    const opts: xet.Cache.Options = .{ .max_bytes = s.input.bytes.len + MiB };
    const cold = c == .@"cache.fill";
    if (cold) t.start();
    var cache = try xet.Cache.init(t.allocator(), s.io, opts);
    defer cache.deinit();
    try s.fill(&cache, t.allocator());
    if (cold) {
        t.stop();
        t.result.encoded_bytes = image.fetched.load(.monotonic);
        t.result.fetches = image.fetches.load(.monotonic);
        return s.readCache(&cache, false, null);
    }
    t.prime();
    t.result.reused_bytes = s.input.bytes.len;
    if (c == .@"cache.borrow") {
        t.start();
        var read = try cache.borrow(s.input.id, null) orelse return error.CacheMiss;
        defer read.release();
        const buffers = read.buffers();
        t.stop();
        var pos: usize = 0;
        for (buffers) |buf| {
            if (buf.len > s.output.len - pos or
                !std.mem.eql(u8, buf, s.input.bytes[pos..][0..buf.len])) return error.BadView;
            pos += buf.len;
        }
        if (!read.verified or pos != s.output.len or read.reused != pos) return error.BadView;
    } else try s.readCache(&cache, c == .@"cache.scatter", t);
}

fn evict(s: *Suite, t: *Trial) !void {
    const image = try s.fragments();
    const input = try s.pattern(.random);
    const ids = try heap.alloc(xet.Hash, input.chunks.len);
    defer heap.free(ids);
    for (input.chunks, ids) |chunk, *id| id.* = try xet.hash.file(heap, &.{chunk.node()});
    image.reset();
    @memset(s.output[0..fixture.size], 0);
    t.start();
    var cache = try xet.Cache.init(t.allocator(), s.io, .{ .max_bytes = MiB, .max_entries = 8 });
    defer cache.deinit();
    var pos: usize = 0;
    for (ids, 0..) |id, i| {
        const plan: xet.recon.Plan = .{
            .file_hash = id,
            .terms = image.plan.terms[i..][0..1],
            .locations = image.plan.locations[i..][0..1],
        };
        var read = try cache.borrowPlan(t.allocator(), &plan, image.opener(), .{}) orelse return error.CacheBypass;
        defer read.release();
        if (!read.verified) return error.BadView;
        for (read.buffers()) |buf| {
            @memcpy(s.output[pos..][0..buf.len], buf);
            pos += buf.len;
        }
    }
    t.stop();
    const stats = cache.stats();
    if (pos != fixture.size or !std.mem.eql(u8, input.bytes, s.output[0..pos]) or
        stats.bytes > MiB or stats.entries > 8 or stats.evictions < ids.len - 8 or
        stats.bypasses != 0) return error.InvalidEviction;
    t.result.encoded_bytes = image.fetched.load(.monotonic);
    t.result.fetches = image.fetches.load(.monotonic);
}

fn readCache(s: *Suite, cache: *xet.Cache, scatter: bool, timer: ?*Trial) !void {
    const block: usize = if (scatter) 4096 else MiB;
    const count = s.output.len / block;
    @memset(s.output, 0);
    if (timer) |t| t.start();
    for (0..count) |index| {
        const i = if (scatter) (index * 1543) % count else index;
        const pos = i * block;
        var out = Io.Writer.fixed(s.output[pos..][0..block]);
        const n = try cache.write(s.input.id, .{ .start = pos, .end = pos + block - 1 }, &out);
        if (n != block or out.end != block) return error.CacheMiss;
    }
    if (timer) |t| t.stop();
    if (!std.mem.eql(u8, s.input.bytes, s.output)) return error.InvalidCache;
}

const Small = struct {
    const count = 1024;
    const page = 4096;
    bytes: []const u8,
    entries: []xet.Pack.Entry,
    by_id: xet.hash.Map(usize) = .empty,

    fn slice(s: Small, i: usize) []const u8 {
        return s.bytes[i * page ..][0..page];
    }

    pub fn downloadMany(s: *Small, outputs: []const xet.Download.Output) !void {
        for (outputs) |out| {
            const i = s.by_id.get(out.id) orelse return error.MissingFile;
            try out.writer.writeAll(s.slice(i));
        }
    }
};

fn prepareSmall(s: *Suite) !void {
    if (s.small != null) return;
    var small: Small = .{ .bytes = s.input.bytes, .entries = try s.arena.alloc(xet.Pack.Entry, Small.count) };
    for (small.entries, 0..) |*entry, i| {
        const hash_id = xet.hash.keyed(xet.data_key, small.slice(i));
        const id = try xet.hash.file(heap, &.{.{ .hash = hash_id, .size = Small.page }});
        entry.* = .{ .id = id, .size = Small.page };
        try small.by_id.putNoClobber(s.arena, id, i);
    }
    s.small = small;
}

fn packFiles(s: *Suite, c: Case, t: *Trial) !void {
    try s.prepareSmall();
    const small = &s.small.?;
    const create = c == .@"pack.create";
    if (create or !s.pack_ready) {
        if (create) t.start();
        try xet.Pack.create(if (create) t.allocator() else heap, s.io, s.dir, "pack", small.entries, small, s.jobs);
        if (create) t.stop();
        s.pack_ready = true;
    }
    const file = try s.dir.openFile(s.io, "pack", .{});
    defer file.close(s.io);
    var pack_file = try xet.Pack.File.init(heap, s.io, file, .limited(MiB));
    defer pack_file.deinit(heap);
    const reader = pack_file.source();
    const bytes = s.output[0 .. Small.page * Small.count];
    @memset(bytes, 0);
    if (c == .@"pack.ranges") {
        const ranges = try heap.alloc(xet.Download.Range, 4 * Small.count);
        defer heap.free(ranges);
        for (ranges, 0..) |*range, idx| {
            const i = idx % Small.count;
            const start = idx / Small.count * 1024;
            range.* = .{
                .id = small.entries[i].id,
                .start = start,
                .dest = bytes[i * Small.page + start ..][0..1024],
            };
        }
        t.start();
        try reader.readRanges(t.allocator(), s.io, ranges, s.jobs);
        t.stop();
        if (!std.mem.eql(u8, bytes, s.input.bytes[0..bytes.len])) return error.BadPack;
        return;
    }
    if (!create) t.start();
    for (0..Small.count) |idx| {
        const i = idx * 613 % Small.count;
        var out = Io.Writer.fixed(bytes[i * Small.page ..][0..Small.page]);
        try reader.read(small.entries[i].id, .{ .start = 0, .end = Small.page - 1 }, &out);
        if (out.end != Small.page) return error.ShortRead;
    }
    if (!create) t.stop();
    if (!std.mem.eql(u8, bytes, s.input.bytes[0..bytes.len])) return error.BadPack;
}
