const std = @import("std");
const xet = @import("xet");
const base = @import("client.zig");
const Pack = xet.Pack;
const a = std.heap.smp_allocator;

fn populate(ctx: *base.Context, path: []const u8, packed_file: bool, entries: []const Pack.Entry) !void {
    const io = ctx.io.io();
    if (packed_file) return Pack.create(&ctx.client, .cwd(), path, entries);
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{});
    defer dir.close(io);
    var buf: [64 * 1024]u8 = undefined;
    for (entries) |e| {
        const name = xet.hash.toHex(e.id);
        var tmp = try dir.createFileAtomic(io, &name, .{ .replace = true, .permissions = .fromMode(0o600) });
        defer tmp.deinit(io);
        var file = tmp.file.writer(io, &buf);
        if (try ctx.client.download(e.id, &file.interface, .{}) != e.size) return error.SizeMismatch;
        try file.interface.flush();
        try tmp.replace(io);
    }
}

export fn checkpoint_populate(ctx: *base.Context, path: [*:0]const u8, packed_file: bool, entries: [*]const Pack.Entry, n: usize) ?[*:0]const u8 {
    populate(ctx, std.mem.span(path), packed_file, entries[0..n]) catch |err| return @errorName(err).ptr;
    return null;
}

export fn checkpoint_parse_id(text: [*:0]const u8, id: *xet.Hash) ?[*:0]const u8 {
    id.* = xet.hash.fromHex(std.mem.span(text)) catch |err| return @errorName(err).ptr;
    return null;
}

const Span = extern struct { ptr: ?[*]const u8, len: usize };

const Mapping = []align(std.heap.page_size_min) u8;

fn unmap(memory: Mapping) void {
    const rc = std.c.munmap(memory.ptr, memory.len);
    std.debug.assert(rc == 0);
}

const Mappings = struct {
    maps: []Mapping,
    used: usize = 0,

    fn map(self: *Mappings, io: std.Io, dir: std.Io.Dir, name: []const u8, targeted: bool) ![]const u8 {
        const file = try dir.openFile(io, name, .{});
        defer file.close(io);
        const size = std.math.cast(usize, try file.length(io)) orelse return error.FileTooLarge;
        if (size == 0) return &.{};
        const ptr = std.c.mmap(null, size, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0);
        if (ptr == std.c.MAP_FAILED) return error.MappingUnavailable;
        const memory: Mapping = @as([*]align(std.heap.page_size_min) u8, @ptrCast(@alignCast(ptr)))[0..size];
        errdefer unmap(memory);
        if (targeted) try std.posix.madvise(memory.ptr, memory.len, std.posix.MADV.RANDOM);
        self.maps[self.used] = memory;
        self.used += 1;
        return memory;
    }

    fn release(self: *Mappings) void {
        for (self.maps[0..self.used]) |mm| unmap(mm);
        a.free(self.maps);
        a.destroy(self);
    }
};

fn pin(io: std.Io, path: []const u8, packed_file: bool, targeted: bool, entries: []const Pack.Entry, out: []Span) !*Mappings {
    const result = try a.create(Mappings);
    result.* = .{ .maps = &.{} };
    errdefer result.release();
    result.maps = try a.alloc(Mapping, if (packed_file) 1 else entries.len);
    const pack = if (packed_file) blk: {
        const image = try result.map(io, .cwd(), path, targeted);
        if (targeted) {
            // The first page carries the index size. The payload can stay on disk.
            try prefetch(image[0..@min(image.len, std.heap.pageSize())]);
            const index = try Pack.indexBytes(image);
            if (index.len > std.heap.pageSize()) try prefetch(index[std.heap.pageSize()..]);
        }
        break :blk try Pack.open(image);
    } else null;
    const dir = if (pack == null) try std.Io.Dir.cwd().openDir(io, path, .{}) else std.Io.Dir.cwd();
    defer if (pack == null) dir.close(io);
    for (entries, out) |e, *span| {
        const data = if (pack) |p| (try p.get(e.id) orelse return error.CacheMiss) else try result.map(io, dir, &xet.hash.toHex(e.id), targeted);
        if (data.len != e.size) return error.SizeMismatch;
        span.* = .{ .ptr = data.ptr, .len = data.len };
    }
    return result;
}

export fn checkpoint_pin(ctx: *base.Context, path: [*:0]const u8, packed_file: bool, targeted: bool, entries: [*]const Pack.Entry, n: usize, spans: [*]Span, handle: *?*Mappings) ?[*:0]const u8 {
    handle.* = pin(ctx.io.io(), std.mem.span(path), packed_file, targeted, entries[0..n], spans[0..n]) catch |err| {
        handle.* = null;
        @memset(spans[0..n], .{ .ptr = null, .len = 0 });
        return @errorName(err).ptr;
    };
    return null;
}

export fn checkpoint_unpin(_: *base.Context, handle: *Mappings) void {
    handle.release();
}

fn prefetch(bytes: []const u8) !void {
    if (bytes.len == 0) return;
    const pos = @intFromPtr(bytes.ptr);
    const page = std.mem.alignBackward(usize, pos, std.heap.pageSize());
    try std.posix.madvise(@ptrFromInt(page), try std.math.add(usize, bytes.len, pos - page), std.posix.MADV.WILLNEED);
}

export fn checkpoint_prefetch(ptr: [*]const u8, size: usize) ?[*:0]const u8 {
    prefetch(ptr[0..size]) catch |err| return @errorName(err).ptr;
    return null;
}
