//! Reconstruct real Xorb frames and write identical replies to a temporary file.

const std = @import("std");
const xet = @import("xet");
const Io = std.Io;
const gpa = std.heap.smp_allocator;
const MiB = 1024 * 1024;
const page = 4096;
const output = 32 * MiB;
const Mode = enum { threaded, evented };
const Path = enum { stream, direct, copy, writer, borrow };
const Case = enum { cold, whole, sequential, scatter, tiny };

const Source = struct {
    io: Io,
    file: Io.File,

    const Reader = struct {
        file: Io.File.Reader,
        buffer: [16384]u8,
    };

    fn opener(s: *Source) xet.stream.Opener {
        return .{ .context = s, .open_fn = open, .close_fn = close };
    }

    fn open(ctx: *anyopaque, req: xet.stream.Request) !*Io.Reader {
        const s: *Source = @ptrCast(@alignCast(ctx));
        const r = try gpa.create(Reader);
        errdefer gpa.destroy(r);
        r.file = s.file.reader(s.io, &r.buffer);
        try r.file.seekTo(req.byte_range.?.start);
        return &r.file.interface;
    }

    fn close(_: *anyopaque, reader: *Io.Reader) void {
        const file: *Io.File.Reader = @alignCast(@fieldParentPtr("interface", reader));
        const r: *Reader = @fieldParentPtr("file", file);
        gpa.destroy(r);
    }
};

const Trial = struct {
    source: *Source,
    plan: *const xet.recon.Plan,
    cache: *xet.Cache,
    ids: []const xet.Hash,
    stage: []u8,
    window: usize,
    case: Case,
    path: Path,
    next: std.atomic.Value(usize) = .init(0),

    fn worker(t: *Trial) !void {
        const io = t.source.io;
        const block = switch (t.case) {
            .cold, .whole => t.stage.len,
            .sequential => MiB,
            .scatter, .tiny => page,
        };
        const count = t.stage.len / block;
        while (true) {
            const index = t.next.fetchAdd(1, .monotonic);
            if (index >= count) return;
            const i = if (t.case == .scatter or t.case == .tiny) (index * 1543) % count else index;
            const offset = i * block;
            var dest = t.source.file.writer(io, &.{});
            try dest.seekTo(output + offset);
            const id = if (t.case == .tiny) t.ids[i] else t.plan.file_hash.?;
            const range: ?xet.stream.ByteRange = switch (t.case) {
                .scatter, .sequential => .{ .start = offset, .end = offset + block - 1 },
                else => null,
            };
            const opts: xet.Cache.ReadOptions = .{ .window = t.window };
            switch (t.path) {
                .stream, .direct => {
                    var stage: Io.Writer = .fixed(t.stage[offset..][0..block]);
                    const w = if (t.path == .direct) &stage else &dest.interface;
                    const n = try xet.concurrent.consumeFile(gpa, io, t.plan, t.source.opener(), w, .{ .window = t.window });
                    if (n != block) return error.ShortRead;
                    if (t.path == .direct) try dest.interface.writeAll(stage.buffered());
                },
                .copy, .writer => {
                    var stage: Io.Writer = .fixed(t.stage[offset..][0..block]);
                    const w = if (t.path == .copy) &stage else &dest.interface;
                    const n = if (t.case == .cold)
                        try t.cache.tryConsume(gpa, t.plan, t.source.opener(), w, opts)
                    else
                        try t.cache.write(id, range, w);
                    if (n != block) return error.ShortRead;
                    if (t.path == .copy) try dest.interface.writeAll(stage.buffered());
                },
                .borrow => {
                    const result = if (t.case == .cold)
                        try t.cache.borrowPlan(gpa, t.plan, t.source.opener(), opts)
                    else
                        try t.cache.borrow(id, range);
                    var read = result orelse return error.CacheMiss;
                    defer read.release();
                    if (!read.verified or read.len != block) return error.ShortRead;
                    try dest.interface.writeVecAll(read.buffers());
                },
            }
        }
    }

    fn run(t: *Trial, expected: []const u8) !i96 {
        const io = t.source.io;
        @memset(t.stage, 0);
        try t.source.file.writePositionalAll(io, t.stage, output);
        const workers = switch (t.case) {
            .cold, .whole => 1,
            else => t.window,
        };
        const start = Io.Clock.awake.now(io);
        try xet.concurrent.runWorkers(gpa, io, workers, worker, .{t});
        const ns = start.durationTo(Io.Clock.awake.now(io)).nanoseconds;
        if (try t.source.file.readPositionalAll(io, t.stage, output) != expected.len or
            !std.mem.eql(u8, expected, t.stage)) return error.InvalidOutput;
        return ns;
    }
};

fn prepare(source: *Source, chunks: []const xet.xorb.Chunk, terms: []xet.recon.Term, locations: []xet.recon.Location) !xet.Hash {
    var object = try xet.xorb.serialize(gpa, chunks, .none);
    defer object.deinit(gpa);
    if (object.bytes.len > output) return error.InputTooLarge;
    try source.file.writePositionalAll(source.io, object.bytes, 0);
    const frames = try xet.xorb.Frames.init(object.bytes);
    for (terms, locations, 0..) |*term, *loc, i| {
        const start: u32 = @intCast(i * chunks.len / terms.len);
        const end: u32 = @intCast((i + 1) * chunks.len / terms.len);
        term.* = .{ .hash = object.hash, .range = .{ .start = start, .end = end }, .unpacked_length = 0 };
        for (chunks[start..end]) |chunk| term.unpacked_length += @intCast(chunk.data.len);
        loc.* = .{ .hash = object.hash, .range = term.range, .byte_range = try frames.range(start, end), .url = "local" };
    }
    return xet.hash.file(gpa, object.nodes);
}

fn seedTiny(source: *Source, cache: *xet.Cache, data: []const u8, ids: []xet.Hash) !void {
    const chunks = try gpa.alloc(xet.xorb.Chunk, ids.len);
    defer gpa.free(chunks);
    const terms = try gpa.alloc(xet.recon.Term, ids.len);
    defer gpa.free(terms);
    const locations = try gpa.alloc(xet.recon.Location, ids.len);
    defer gpa.free(locations);
    for (chunks, 0..) |*chunk, i| {
        const bytes = data[i * page ..][0..page];
        chunk.* = .{ .data = bytes, .hash = xet.hash.data(bytes) };
    }
    _ = try prepare(source, chunks, terms, locations);
    for (ids, chunks, 0..) |*id, chunk, i| {
        id.* = try xet.hash.file(gpa, &.{.{ .hash = chunk.hash, .size = page }});
        const plan: xet.recon.Plan = .{ .terms = terms[i..][0..1], .locations = locations[i..][0..1], .file_hash = id.* };
        var read = try cache.borrowPlan(gpa, &plan, source.opener(), .{}) orelse return error.CacheMiss;
        read.release();
    }
}

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    const mode: Mode = if (args.len > 1) std.meta.stringToEnum(Mode, args[1]) orelse return error.UnknownBackend else .threaded;
    const window = if (args.len > 2) try std.fmt.parseInt(usize, args[2], 10) else 8;
    if (window == 0 or window > 64 or args.len > 3) return error.InvalidArguments;
    var backend: @import("backend.zig") = .{};
    const io = try backend.init(init, mode == .evented);
    defer backend.deinit();
    var random: u64 = undefined;
    io.random(@ptrCast(&random));
    const name = std.fmt.hex(random);
    const cwd = Io.Dir.cwd();
    const file = try cwd.createFile(io, &name, .{ .read = true, .exclusive = true });
    defer cwd.deleteFile(io, &name) catch {};
    defer file.close(io);
    var source: Source = .{ .io = io, .file = file };
    const data = try gpa.alloc(u8, 16 * MiB);
    defer gpa.free(data);
    var prng = std.Random.DefaultPrng.init(42);
    prng.random().bytes(data);
    const stage = try gpa.alloc(u8, data.len);
    defer gpa.free(stage);
    const chunks = try xet.chunker.chunkBuffer(gpa, data);
    defer gpa.free(chunks);
    var terms: [8]xet.recon.Term = undefined;
    var locations: [8]xet.recon.Location = undefined;
    const id = try prepare(&source, chunks, &terms, &locations);
    const plan: xet.recon.Plan = .{ .terms = &terms, .locations = &locations, .file_hash = id };
    var cache = try xet.Cache.init(gpa, io, .{ .max_entries = 2048 });
    defer cache.deinit();
    var cold = try xet.Cache.init(gpa, io, .{ .retain = false });
    defer cold.deinit();
    var ids: [1024]xet.Hash = undefined;
    var buf: [4096]u8 = undefined;
    var stdout = Io.File.stdout().writerStreaming(io, &buf);
    const w = &stdout.interface;
    try w.writeAll("backend,window,case,path,round,bytes,ns,MiB_s\n");
    for (std.enums.values(Case)) |case| {
        const size = if (case == .tiny) ids.len * page else data.len;
        if (case == .tiny) try seedTiny(&source, &cache, data, &ids);
        const paths: []const Path = if (case == .cold) std.enums.values(Path) else &.{ .copy, .writer, .borrow };
        for (0..13) |round| {
            for (0..paths.len) |i| {
                const path = paths[(i + round) % paths.len];
                var trial: Trial = .{
                    .source = &source,
                    .plan = &plan,
                    .cache = if (case == .cold) &cold else &cache,
                    .ids = &ids,
                    .stage = stage[0..size],
                    .window = window,
                    .case = case,
                    .path = path,
                };
                const ns = try trial.run(data[0..size]);
                if (case == .cold and cold.stats().entries != 0) return error.LeakedPin;
                if (round == 0) continue;
                const rate = @as(f64, @floatFromInt(size)) * 1e9 / MiB / @as(f64, @floatFromInt(ns));
                try w.print("{s},{d},{s},{s},{d},{d},{d},{d:.1}\n", .{ @tagName(mode), window, @tagName(case), @tagName(path), round, size, ns, rate });
            }
        }
        try w.flush();
        if (case == .cold) {
            var warm = try cache.borrowPlan(gpa, &plan, source.opener(), .{ .window = window }) orelse return error.CacheMiss;
            warm.release();
        }
    }
}
