const std = @import("std");
const xet = @import("xet");

pub const Context = struct {
    io: std.Io.Threaded,
    client: xet.Client,
    reads: xet.Download,
    cache: xet.Cache,
};

const allocator = std.heap.smp_allocator;

export fn checkpoint_open(endpoint: [*:0]const u8) ?*Context {
    const ctx = allocator.create(Context) catch return null;
    ctx.io = .init(allocator, .{});
    ctx.client = xet.Client.init(allocator, ctx.io.io(), std.mem.span(endpoint), "fixture") catch {
        ctx.io.deinit();
        allocator.destroy(ctx);
        return null;
    };
    ctx.reads = ctx.client.downloadSession(allocator, .{}) catch {
        ctx.client.deinit();
        ctx.io.deinit();
        allocator.destroy(ctx);
        return null;
    };
    return ctx;
}

export fn checkpoint_cache(ctx: *Context, bytes: usize, retain: bool) ?[*:0]const u8 {
    if (ctx.client.cache != null) return "AlreadyInitialized";
    ctx.cache = xet.Cache.init(allocator, ctx.io.io(), .{ .max_bytes = bytes, .retain = retain }) catch |err|
        return @errorName(err).ptr;
    ctx.client.cache = &ctx.cache;
    return null;
}

export fn checkpoint_close(ctx: *Context) void {
    if (ctx.client.cache) |cache| cache.deinit();
    ctx.reads.deinit();
    ctx.client.deinit();
    ctx.io.deinit();
    allocator.destroy(ctx);
}

export fn checkpoint_read(
    ctx: *Context,
    hex: [*:0]const u8,
    size: u64,
    start: u64,
    dest: [*]u8,
    len: usize,
) ?[*:0]const u8 {
    if (start > size or len > size - start) return "InvalidRange";
    if (len == 0) return null;
    const id = xet.hash.fromHex(std.mem.span(hex)) catch |err| return @errorName(err).ptr;
    if (len != size) {
        ctx.reads.read(id, start, dest[0..len]) catch |err| return @errorName(err).ptr;
        return null;
    }
    var sink = std.Io.Writer.fixed(dest[0..len]);
    const count = ctx.client.download(id, &sink, .{}) catch |err| return @errorName(err).ptr;
    return if (count == len and sink.end == len) null else "ShortRead";
}

export fn checkpoint_save(
    ctx: *Context,
    hex: [*:0]const u8,
    size: u64,
    path: [*:0]const u8,
) ?[*:0]const u8 {
    const id = xet.hash.fromHex(std.mem.span(hex)) catch |err| return @errorName(err).ptr;
    const io = ctx.io.io();
    const file = std.Io.Dir.cwd().createFile(io, std.mem.span(path), .{}) catch |err| return @errorName(err).ptr;
    defer file.close(io);
    var buf: [64 * 1024]u8 = undefined;
    var out = file.writer(io, &buf);
    const count = ctx.client.download(id, &out.interface, .{}) catch |err| return @errorName(err).ptr;
    out.interface.flush() catch |err| return @errorName(err).ptr;
    return if (count == size) null else "ShortRead";
}

const Range = extern struct {
    id: [*:0]const u8,
    start: u64,
    dest: ?[*]u8,
    len: usize,
};

export fn checkpoint_read_ranges(ctx: *Context, requests: [*]const Range, n: usize, jobs: usize) ?[*:0]const u8 {
    const ranges = allocator.alloc(xet.Client.ReadRange, n) catch |err| return @errorName(err).ptr;
    defer allocator.free(ranges);
    for (requests[0..n], ranges) |r, *out| out.* = .{
        .id = xet.hash.fromHex(std.mem.span(r.id)) catch |err| return @errorName(err).ptr,
        .start = r.start,
        .dest = if (r.len == 0) &.{} else (r.dest orelse return "InvalidDestination")[0..r.len],
    };
    ctx.client.readRanges(ranges, jobs) catch |err| return @errorName(err).ptr;
    return null;
}
