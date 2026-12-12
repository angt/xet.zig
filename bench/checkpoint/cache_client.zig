const std = @import("std");
const xet = @import("xet");
const base = @import("client.zig");
const is_windows = @import("builtin").os.tag == .windows;
const Pack = xet.Pack;
const a = std.heap.smp_allocator;

fn populate(ctx: *base.Context, path: []const u8, packed_file: bool, entries: []const Pack.Entry) !void {
    const io = ctx.io.io();
    if (packed_file) return ctx.client.createPack(.cwd(), path, entries, 1);
    const dir = try std.Io.Dir.cwd().openDir(io, path, .{});
    defer dir.close(io);
    var buf: [64 * 1024]u8 = undefined;
    for (entries) |e| {
        const name = xet.hash.toHex(e.id);
        var tmp = try dir.createFileAtomic(io, &name, .{ .replace = true, .permissions = if (is_windows) .default_file else .fromMode(0o600) });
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

export fn checkpoint_populate_pack(ctx: *base.Context, path: [*:0]const u8, entries: [*]const Pack.Entry, n: usize, jobs: usize) ?[*:0]const u8 {
    ctx.client.createPack(.cwd(), std.mem.span(path), entries[0..n], jobs) catch |err| return @errorName(err).ptr;
    return null;
}

export fn checkpoint_parse_id(text: [*:0]const u8, id: *xet.Hash) ?[*:0]const u8 {
    id.* = xet.hash.fromHex(std.mem.span(text)) catch |err| return @errorName(err).ptr;
    return null;
}

const Span = extern struct { ptr: ?[*]const u8, len: usize };

const Mappings = struct {
    io: std.Io,
    maps: []std.Io.File.MemoryMap,
    used: usize = 0,

    fn map(self: *Mappings, dir: std.Io.Dir, name: []const u8, targeted: bool) ![]const u8 {
        const io = self.io;
        const file = try dir.openFile(io, name, .{});
        defer file.close(io);
        const size = std.math.cast(usize, try file.length(io)) orelse return error.FileTooLarge;
        if (size == 0) return &.{};
        var mm = try file.createMemoryMap(io, .{
            .len = size,
            .protection = .{ .read = true },
            .populate = false,
            .undefined_contents = true, // Skip the eager read if std.Io falls back to heap storage.
        });
        errdefer mm.destroy(io);
        if (mm.section == null) return error.MappingUnavailable;
        if (targeted) {
            if (is_windows) return error.UnsupportedAdvice;
            try std.posix.madvise(mm.memory.ptr, size, std.posix.MADV.RANDOM);
        }
        self.maps[self.used] = mm;
        self.used += 1;
        return mm.memory;
    }

    fn release(self: *Mappings) void {
        for (self.maps[0..self.used]) |*mm| mm.destroy(self.io);
        a.free(self.maps);
        a.destroy(self);
    }
};

fn pin(io: std.Io, path: []const u8, packed_file: bool, targeted: bool, entries: []const Pack.Entry, out: []Span) !*Mappings {
    const result = try a.create(Mappings);
    result.* = .{ .io = io, .maps = &.{} };
    errdefer result.release();
    result.maps = try a.alloc(std.Io.File.MemoryMap, if (packed_file) 1 else entries.len);
    const pack = if (packed_file) blk: {
        const image = try result.map(.cwd(), path, targeted);
        if (targeted) {
            // The first page carries the index size. The payload can stay on disk.
            try prefetch(image[0..@min(image.len, std.heap.pageSize())]);
            const index = image[0..try Pack.Index.byteLen(image, image.len)];
            if (index.len > std.heap.pageSize()) try prefetch(index[std.heap.pageSize()..]);
        }
        break :blk try Pack.open(image);
    } else null;
    if (pack) |p| {
        var i: usize = 0;
        while (i < entries.len) {
            var ids: [32]xet.Hash = undefined;
            var found: [32]?[]const u8 = undefined;
            const n = @min(ids.len, entries.len - i);
            for (entries[i..][0..n], ids[0..n]) |entry, *id| id.* = entry.id;
            try p.getMany(ids[0..n], found[0..n]);
            for (entries[i..][0..n], found[0..n], out[i..][0..n]) |entry, value, *span| {
                const data = value orelse return error.CacheMiss;
                if (data.len != entry.size) return error.SizeMismatch;
                span.* = .{ .ptr = data.ptr, .len = data.len };
            }
            i += n;
        }
    } else {
        const dir = try std.Io.Dir.cwd().openDir(io, path, .{});
        defer dir.close(io);
        for (entries, out) |e, *span| {
            const data = try result.map(dir, &xet.hash.toHex(e.id), targeted);
            if (data.len != e.size) return error.SizeMismatch;
            span.* = .{ .ptr = data.ptr, .len = data.len };
        }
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
    if (is_windows) return error.UnsupportedAdvice;
    const pos = @intFromPtr(bytes.ptr);
    const page = std.mem.alignBackward(usize, pos, std.heap.pageSize());
    try std.posix.madvise(@ptrFromInt(page), try std.math.add(usize, bytes.len, pos - page), std.posix.MADV.WILLNEED);
}

export fn checkpoint_prefetch(ptr: [*]const u8, size: usize) ?[*:0]const u8 {
    prefetch(ptr[0..size]) catch |err| return @errorName(err).ptr;
    return null;
}
