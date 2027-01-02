//! Each HTTP case runs in a fresh process. Bulk download fixtures and
//! readback stay in the parent and server, outside the client's RSS.
const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const xet = @import("xet");
const measure = @import("measure.zig");
const Client = @This();
const fixture = @import("fixture.zig");
const Batch = fixture.Batch;

port: u16,
mode: enum { fast, paced, upload, batch, views },
jobs: usize,
id: xet.Hash,
bytes: usize,
chunks: usize,

pub fn run(c: Client, io: Io, dir: Io.Dir) !measure.Sample {
    var arena = std.heap.ArenaAllocator.init(std.heap.smp_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const exe = try std.process.executablePathAlloc(io, a);
    const arg = try std.json.Stringify.valueAlloc(a, c, .{});
    const result = try std.process.run(a, io, .{
        .argv = &.{ exe, "--client", arg },
        .cwd = .{ .dir = dir },
    });
    if (!result.term.success()) {
        std.debug.print("{s}", .{result.stderr});
        return error.ClientFailed;
    }
    return std.json.parseFromSliceLeaky(measure.Sample, a, result.stdout, .{});
}

pub fn child(a: std.mem.Allocator, base: Io, arg: []const u8) !void {
    const c = try std.json.parseFromSliceLeaky(Client, a, arg, .{});
    const io = measure.instrument(base);
    var t: measure.Trial = .{};
    defer t.detach();
    try c.transfer(io, &t);
    var sample = try t.finish();
    sample.rss_bytes = peakRss(base);
    try Io.File.stdout().writeStreamingAll(base, try std.json.Stringify.valueAlloc(a, sample, .{}));
}

fn transfer(c: Client, io: Io, t: *measure.Trial) !void {
    var endpoint: [96]u8 = undefined;
    const url = try std.fmt.bufPrint(&endpoint, "http://127.0.0.1:{d}/{s}", .{
        c.port, if (c.mode == .views) "batch" else @tagName(c.mode),
    });
    var client = try xet.Client.init(t.allocator(), io, url, "fixture");
    defer client.deinit();
    var budget: xet.Budget = .{ .requests = c.jobs };
    var stats: xet.Stats = .{};
    client.budget = &budget;
    client.stats = &stats;
    switch (c.mode) {
        .upload => return c.upload(io, &client, &stats, t),
        .batch, .views => return batch(io, &client, &stats, t, c.mode == .views),
        .fast, .paced => {},
    }
    const file = try Io.Dir.cwd().createFile(io, "download", .{ .read = true, .exclusive = true });
    defer file.close(io);
    var buf: [8192]u8 = undefined;
    var out = file.writer(io, &buf);
    const start = faults();
    t.start();
    const n = try client.download(c.id, &out.interface, .{ .window = c.jobs });
    try out.interface.flush();
    t.stop();
    t.result.minor_faults = faults() -| start;
    const sync = Io.Timestamp.now(io, .awake);
    try file.sync(io);
    t.result.sync_ns = measure.elapsed(sync, .awake);
    const totals = stats.snapshot();
    if (n != c.bytes or totals.verified != n or totals.logical != n or
        totals.received != c.bytes + 8 * c.chunks or totals.active_requests != 0 or
        budget.active != 0 or budget.staged != 0) return error.InvalidTransfer;
    t.result.encoded_bytes = totals.received;
}

fn upload(c: Client, io: Io, client: *xet.Client, stats: *xet.Stats, t: *measure.Trial) !void {
    const file = try Io.Dir.cwd().openFile(io, "upload", .{});
    defer file.close(io);
    var buf: [64 * 1024]u8 = undefined;
    var reader = file.reader(io, &buf);
    const start = faults();
    t.start();
    const result = try client.upload(.{ .reader = &reader.interface }, .{
        .limits = .{ .max_requests = 1 },
        .pack = .{ .max_xorb_chunks = 16, .sha256 = false, .compression = .none },
        .probes = .none,
    });
    t.stop();
    t.result.minor_faults = faults() -| start;
    const totals = stats.snapshot();
    if (result.size != c.bytes or !xet.hash.eql(result.file_hash, c.id) or
        totals.sent <= c.bytes + 8 * c.chunks or totals.active_requests != 0) return error.BadUpload;
    t.result.encoded_bytes = totals.sent;
}

fn batch(io: Io, client: *xet.Client, stats: *xet.Stats, t: *measure.Trial, cached: bool) !void {
    const heap = std.heap.smp_allocator;
    const reference = try heap.alloc(u8, Batch.bytes);
    defer heap.free(reference);
    var rng = std.Random.DefaultPrng.init(fixture.seed);
    rng.random().bytes(reference);
    const storage = try heap.alloc(u8, fixture.MiB);
    defer heap.free(storage);
    @memset(storage, 0);
    var writers: [Batch.count]Io.Writer = undefined;
    var outputs: [Batch.count]xet.Download.Output = undefined;
    var views: [Batch.count]?xet.Cache.View = @splat(null);
    var cache: ?xet.Cache = null;
    defer if (cache) |*v| v.deinit();
    defer for (&views) |*slot| if (slot.*) |*v| v.release();
    for (&outputs, &writers, 0..) |*out, *w, i| {
        const bytes = reference[i * Batch.page ..][0..Batch.page];
        w.* = .fixed(storage[i * Batch.page ..][0..Batch.page]);
        out.* = .{
            .id = try Batch.fileId(.{ .data = bytes, .hash = xet.hash.keyed(xet.data_key, bytes) }),
            .writer = w,
        };
    }
    if (cached) {
        cache = try xet.Cache.init(t.allocator(), io, .{ .max_bytes = fixture.MiB });
        client.cache = &cache.?;
        try client.downloadMany(&outputs);
        for (&outputs, &views) |*out, *slot| out.view = slot;
        stats.* = .{};
        t.prime();
    }

    const start = faults();
    t.start();
    for (0..Batch.repeats) |round| {
        for (&writers, 0..) |*w, i| {
            const offset = round * Batch.bytes + i * Batch.page;
            w.* = .fixed(storage[offset..][0..Batch.page]);
        }
        try client.downloadMany(&outputs);
        if (cached) for (&views, 0..) |*slot, i| {
            const v = slot.* orelse return error.ExpectedView;
            if (!std.mem.eql(u8, v.bytes, reference[i * Batch.page ..][0..Batch.page])) return error.BadView;
            slot.*.?.release();
            slot.* = null;
        };
    }
    t.stop();
    t.result.minor_faults = faults() -| start;
    const totals = stats.snapshot();
    const expected = if (cached) @as(usize, 0) else fixture.MiB + 8 * Batch.count * Batch.repeats;
    if (totals.verified != fixture.MiB or totals.received != expected or totals.active_requests != 0)
        return error.InvalidBatch;
    if (cached) {
        if (totals.reused != fixture.MiB or t.reads.load(.monotonic) != 0) return error.UnexpectedRefetch;
    } else for (0..Batch.repeats) |i| {
        if (!std.mem.eql(u8, storage[i * Batch.bytes ..][0..Batch.bytes], reference)) return error.BadOutput;
    }
    t.result.encoded_bytes = totals.received;
    t.result.reused_bytes = totals.reused;
}

fn faults() u64 {
    return switch (builtin.os.tag) {
        .macos, .linux => @intCast(std.posix.getrusage(std.posix.rusage.SELF).minflt),
        else => 0,
    };
}

fn peakRss(io: Io) u64 {
    switch (builtin.os.tag) {
        .macos => return @intCast(std.posix.getrusage(std.posix.rusage.SELF).maxrss),
        // The lifetime maximum from getrusage can include the parent's
        // mappings before exec. VmHWM describes the new address space.
        .linux => {
            const file = Io.Dir.openFileAbsolute(io, "/proc/self/status", .{}) catch return 0;
            defer file.close(io);
            var buf: [4096]u8 = undefined;
            const n = file.readStreaming(io, &.{&buf}) catch return 0;
            var lines = std.mem.tokenizeScalar(u8, buf[0..n], '\n');
            while (lines.next()) |line| {
                if (!std.mem.startsWith(u8, line, "VmHWM:")) continue;
                var fields = std.mem.tokenizeAny(u8, line[6..], " \t");
                const kib = std.fmt.parseInt(u64, fields.next() orelse return 0, 10) catch return 0;
                return kib * 1024;
            }
            return 0;
        },
        else => return 0,
    }
}
