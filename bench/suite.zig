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
    @"hash.xet",
    @"hash.batch",
    @"scan.serial",
    @"scan.parallel",
    @"scan.file",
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
    @"push.unique",
    @"push.repeat",
    @"push.tiny",
    @"pull.memory",
    @"pull.write",
    @"pull.file",
    @"pull.overwrite",
    @"cache.fill",
    @"cache.linear",
    @"cache.scatter",
    @"pack.create",
    @"pack.scatter",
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
            .@"push.tiny", .@"pack.create", .@"pack.scatter" => Small.count * Small.page,
            .@"push.repeat" => 2 * n,
            else => n,
        };
    }

    pub fn description(c: Case) []const u8 {
        return switch (c) {
            .@"hash.std" => "Zig keyed BLAKE3 on one thread",
            .@"hash.xet" => "Xet data hash, same chunk boundaries",
            .@"hash.batch" => "Parallel chunk hashing",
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
            .@"pack.create" => "Build an indexed pack of 1,024 files",
            .@"pack.scatter" => "Read 1,024 files by ID from an open pack",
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
cache: ?xet.Cache = null,
codec: ?fixture.Input = null,
compressed: ?xet.xorb.Serialized = null,
small: ?Small = null,
child: ?std.process.Child = null,
port: u16 = 0,
pack_ready: bool = false,
scan_ready: bool = false,

pub fn init(a: std.mem.Allocator, io: Io, dir: Io.Dir, jobs: usize, mib: usize) !Suite {
    const input = try fixture.Input.init(a, mib * MiB, false);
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
    if (s.cache) |*cache| cache.deinit();
    if (s.compressed) |*object| object.deinit(heap);
}

pub fn run(s: *Suite, c: Case) !measure.Sample {
    var t: Trial = .{};
    defer t.detach();
    switch (c) {
        .@"hash.std", .@"hash.xet", .@"hash.batch" => try s.hash(c, &t),
        .@"scan.serial", .@"scan.parallel" => try s.scan(c, &t),
        .@"scan.file" => try s.scanFile(&t),
        .@"pull.write" => try s.writeOnly(&t),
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
        .@"push.unique", .@"push.repeat", .@"push.tiny" => try s.push(c, &t),
        .@"pull.memory", .@"pull.file", .@"pull.overwrite" => try s.pull(c, &t),
        .@"cache.fill", .@"cache.linear", .@"cache.scatter" => try s.cached(c, &t),
        .@"pack.create", .@"pack.scatter" => try s.packFiles(c, &t),
        .@"http.fast", .@"http.paced" => try s.http(c, &t),
    }
    return t.finish();
}

fn compute(s: *Suite) xet.Compute {
    return .{ .io = s.io, .lanes = @intCast(s.jobs) };
}

fn hash(s: *Suite, c: Case, t: *Trial) !void {
    const work = try heap.dupe(xet.chunker.Chunk, s.input.chunks);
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
        else => xet.chunker.hashBatch(s.io, work, s.jobs),
    }
    t.stop();
    try s.checkChunks(work);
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
    try s.checkChunks(chunks);
}

fn scanFile(s: *Suite, t: *Trial) !void {
    if (!s.scan_ready) {
        try s.dir.writeFile(s.io, .{ .sub_path = "input", .data = s.input.bytes });
        s.scan_ready = true;
    }
    const file = try s.dir.openFile(s.io, "input", .{});
    defer file.close(s.io);
    var scanner = xet.Scan{ .allocator = t.allocator() };
    defer scanner.deinit();
    const buf = s.output[0..fixture.size];
    t.start();
    const result = try scanner.file(s.io, file, s.input.bytes.len, buf, .{ .compute = s.compute() });
    t.stop();
    if (!xet.hash.eql(result.id, s.input.id)) return error.BadFileId;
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

fn checkChunks(s: *Suite, chunks: []const xet.chunker.Chunk) !void {
    if (chunks.len != s.input.chunks.len) return error.BadChunkCount;
    for (chunks, s.input.chunks) |got, want| {
        if (got.data.len != want.data.len or !xet.hash.eql(got.hash, want.hash)) return error.BadChunk;
    }
}

fn code(s: *Suite, c: Case, t: *Trial) !void {
    var tmp = std.heap.ArenaAllocator.init(heap);
    defer tmp.deinit();
    const input = if (c == .@"codec.encode" or c == .@"codec.decode") dense: {
        if (s.codec == null) s.codec = try fixture.Input.init(s.arena, fixture.size, true);
        break :dense s.codec.?;
    } else generated: {
        const bytes = try tmp.allocator().alloc(u8, fixture.size);
        compression.fill(c, bytes, s.output);
        break :generated try fixture.Input.fromBytes(tmp.allocator(), bytes);
    };
    const a = t.allocator();
    if (c != .@"codec.decode") {
        const mode: xet.xorb.Compression = switch (c) {
            .@"codec.bg4", .@"codec.floats" => .bg4_lz4,
            else => .lz4,
        };
        t.start();
        var object = try xet.xorb.serialize(a, input.chunks, mode);
        t.stop();
        defer object.deinit(a);
        t.result.encoded_bytes = object.body_length;
        try s.checkDecode(input, object, null);
    } else {
        if (s.compressed == null) s.compressed = try xet.xorb.serialize(heap, input.chunks, .lz4);
        t.result.encoded_bytes = s.compressed.?.body_length;
        try s.checkDecode(input, s.compressed.?, t);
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
    bytes: u64 = 0,
    shards: usize = 0,

    fn put(ctx: *anyopaque, item: xet.store.Object) !void {
        const self: *Store = @ptrCast(@alignCast(ctx));
        if (item.data.len == 0) return error.EmptyObject;
        switch (item.kind) {
            .shard => {
                _ = try xet.shard.Reader.init(item.data);
                self.shards += 1;
            },
            .xorb => {
                const frames = try xet.xorb.Frames.init(item.data);
                if (!xet.hash.eql(item.hash, frames.hash)) return error.BadXorb;
            },
        }
        self.bytes += item.data.len;
    }
};

fn push(s: *Suite, c: Case, t: *Trial) !void {
    const tiny = c == .@"push.tiny";
    const count: usize = if (tiny) Small.count else if (c == .@"push.repeat") 2 else 1;
    if (tiny) try s.prepareSmall();
    var sink: Store = .{};
    var stats: xet.Stats = .{};
    var results: [Small.count]xet.Upload.Result = undefined;
    t.start();
    var session = xet.Upload.init(t.allocator(), .{ .context = &sink, .put_fn = Store.put }, .{
        .compute = s.compute(),
        .report_references = false,
    });
    defer session.deinit();
    session.stats = &stats;
    for (0..count) |i| {
        const input = if (tiny) s.small.?.slice(i) else s.input.bytes;
        results[i] = try session.addBytes(i, input, .{ .sha256 = false, .compression = .none });
        while (session.next()) |op| {
            var pending = op;
            try pending.run();
        }
    }
    try session.close();
    while (session.next()) |op| {
        var pending = op;
        try pending.run();
    }
    try session.finish();
    t.stop();
    for (results[0..count], 0..) |result, i| {
        const id = if (tiny) s.small.?.entries[i].id else s.input.id;
        if (result.size != (if (tiny) Small.page else s.input.bytes.len) or
            !xet.hash.eql(result.file_hash, id)) return error.BadUpload;
    }
    const counters = stats.snapshot();
    if (sink.shards == 0 or counters.logical != c.bytes(s.input.bytes.len)) return error.InvalidPublish;
    if (count == 2 and counters.deduplicated < s.input.bytes.len) return error.MissingDedup;
    t.result.encoded_bytes = sink.bytes;
}

fn source(s: *Suite) !*fixture.Image {
    if (s.image == null) s.image = try fixture.Image.init(s.arena, s.input);
    return &s.image.?;
}

fn pull(s: *Suite, c: Case, t: *Trial) !void {
    const image = try s.source();
    t.result.encoded_bytes = image.encoded;
    const opts: xet.concurrent.ConsumeOptions = .{ .window = s.jobs, .prefetch_bytes = 128 * MiB };
    if (c == .@"pull.memory") {
        @memset(s.output, 0);
        var out = Io.Writer.fixed(s.output);
        t.start();
        const n = try xet.concurrent.consumeFile(t.allocator(), s.io, &image.plan, image.opener(), &out, opts);
        t.stop();
        if (n != s.output.len or !std.mem.eql(u8, out.buffered(), s.input.bytes)) return error.BadOutput;
        return;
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
    const n = try xet.concurrent.consumeFile(t.allocator(), s.io, &image.plan, image.opener(), &out.interface, opts);
    try out.interface.flush();
    t.stop();
    try s.checkFile(file, n, t);
}

fn checkFile(s: *Suite, file: Io.File, n: u64, t: *Trial) !void {
    const sync = Io.Timestamp.now(s.io, .awake);
    try file.sync(s.io);
    t.result.sync_ns = measure.elapsed(sync, .awake);
    if (n != s.output.len or try file.length(s.io) != n or
        try file.readPositionalAll(s.io, s.output, 0) != n or
        !std.mem.eql(u8, s.input.bytes, s.output)) return error.BadOutput;
}

fn http(s: *Suite, c: Case, t: *Trial) !void {
    if (s.child == null) {
        const proc = try Server.start(s.io, s.arena, s.input.bytes.len / MiB);
        s.child = proc.child;
        s.port = proc.port;
    }
    var endpoint: [96]u8 = undefined;
    const mode = if (c == .@"http.fast") "fast" else "paced";
    const url = try std.fmt.bufPrint(&endpoint, "http://127.0.0.1:{d}/{s}", .{ s.port, mode });
    var client = try xet.Client.init(t.allocator(), s.io, url, "fixture");
    defer client.deinit();
    var budget: xet.Budget = .{ .requests = s.jobs };
    var stats: xet.Stats = .{};
    client.budget = &budget;
    client.stats = &stats;
    const file = try s.dir.createFile(s.io, "out", .{ .read = true });
    defer file.close(s.io);
    var buf: [8192]u8 = undefined;
    var out = file.writer(s.io, &buf);
    t.start();
    const n = try client.download(s.input.id, &out, .{ .window = s.jobs });
    try out.interface.flush();
    t.stop();
    try s.checkFile(file, n, t);
    const totals = stats.snapshot();
    const expected = s.input.bytes.len + 8 * s.input.chunks.len;
    if (totals.verified != n or totals.logical != n or
        totals.received != expected or totals.active_requests != 0) return error.InvalidTransfer;
    t.result.encoded_bytes = totals.received;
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
    const opts: xet.Cache.Options = .{ .max_bytes = s.input.bytes.len + MiB };
    if (c == .@"cache.fill") {
        t.start();
        var cache = try xet.Cache.init(t.allocator(), s.io, opts);
        defer cache.deinit();
        try s.fill(&cache, t.allocator());
        t.stop();
        t.result.encoded_bytes = image.encoded;
        return s.readCache(&cache, false, null);
    }
    if (s.cache == null) {
        s.cache = try xet.Cache.init(heap, s.io, opts);
        try s.fill(&s.cache.?, heap);
    }
    try s.readCache(&s.cache.?, c == .@"cache.scatter", t);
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
