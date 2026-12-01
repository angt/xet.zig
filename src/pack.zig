//! An immutable checkpoint image. All integers on disk are little-endian.
const std = @import("std");
const hashing = @import("hash.zig");
const Client = @import("http.zig").Client;
const Pack = @This();

image: []const u8,
layout: Layout,

pub const Entry = extern struct { id: hashing.Hash, size: u64 };

const Header = extern struct {
    magic: [8]u8 = "XETCPK01".*,
    count_le: u64,
    length_le: u64,
    reserved: u64 = 0,
    checksum: [32]u8 = @splat(0),
};

const Record = extern struct { id: hashing.Hash, start_le: u64, size_le: u64 };

comptime {
    std.debug.assert(@sizeOf(Header) == 64 and @offsetOf(Header, "checksum") == 32);
    std.debug.assert(@sizeOf(Record) == 48 and @offsetOf(Record, "start_le") == 32);
}

const Layout = struct {
    count: usize,
    slots: usize,
    records: usize,
    end: usize,
    data: usize,

    fn init(count: u64) !Layout {
        if (count > std.math.maxInt(u32)) return error.InvalidIndex;
        const slots = std.math.ceilPowerOfTwoAssert(u64, count + count / 3 + 1);
        const records = @sizeOf(Header) + slots * @sizeOf(u32);
        const end = records + count * @sizeOf(Record);
        const data = std.math.cast(usize, std.mem.alignForward(u64, end, 4096)) orelse return error.InvalidIndex;
        return .{ .count = @intCast(count), .slots = @intCast(slots), .records = @intCast(records), .end = @intCast(end), .data = data };
    }

    fn read(bytes: []const u8) !Layout {
        if (bytes.len < @sizeOf(Header)) return error.InvalidIndex;
        const h = std.mem.bytesAsValue(Header, bytes[0..@sizeOf(Header)]);
        if (!std.mem.eql(u8, &h.magic, "XETCPK01") or h.reserved != 0 or
            std.mem.littleToNative(u64, h.length_le) != bytes.len) return error.InvalidIndex;
        const l = try init(std.mem.littleToNative(u64, h.count_le));
        if (l.data > bytes.len) return error.InvalidIndex;
        return l;
    }
};

fn digest(index: []const u8) [32]u8 {
    var h = std.crypto.hash.Blake3.init(.{});
    h.update(index[0..@offsetOf(Header, "checksum")]);
    h.update(index[@sizeOf(Header)..]);
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}

const Probe = struct { slot: usize, tag: u32, record: ?*align(1) const Record };

// The ordinal occupies the low bits. The remaining bits reject unrelated probes before touching a record.
fn probe(index: []const u8, l: Layout, id: hashing.Hash) !Probe {
    const mask = l.slots - 1;
    const low: u32 = @truncate(mask);
    const tag = std.mem.readInt(u32, id[8..12], .little) & ~low;
    var slot = @as(usize, @truncate(hashing.truncated(id))) & mask;
    for (0..l.slots) |_| {
        const pos = @sizeOf(Header) + slot * @sizeOf(u32);
        const value = std.mem.readInt(u32, index[pos..][0..4], .little);
        if (value == 0) return .{ .slot = slot, .tag = tag, .record = null };
        if (value & ~low == tag) {
            const i = (value & low) -% 1;
            if (i >= l.count) return error.InvalidIndex;
            const offset = l.records + @as(usize, i) * @sizeOf(Record);
            const r = std.mem.bytesAsValue(Record, index[offset..][0..@sizeOf(Record)]);
            if (hashing.eql(r.id, id)) return .{ .slot = slot, .tag = tag, .record = r };
        }
        slot = (slot + 1) & mask;
    }
    return error.InvalidIndex;
}

/// Returns the metadata prefix for callers that prefetch a sparse mapping.
pub fn indexBytes(image: []const u8) ![]const u8 {
    return image[0..(try Layout.read(image)).end];
}

/// Validates the index checksum. The caller keeps the immutable image alive.
pub fn open(image: []const u8) !Pack {
    const l = try Layout.read(image);
    const h = std.mem.bytesAsValue(Header, image[0..@sizeOf(Header)]);
    if (!std.mem.eql(u8, &h.checksum, &digest(image[0..l.end]))) return error.InvalidIndex;
    return .{ .image = image, .layout = l };
}

/// Borrows the original shard bytes, or returns null for an absent ID.
pub fn get(p: Pack, id: hashing.Hash) !?[]const u8 {
    const r = (try probe(p.image, p.layout, id)).record orelse return null;
    const start = std.mem.littleToNative(u64, r.start_le);
    const size = std.mem.littleToNative(u64, r.size_le);
    const end, const overflow = @addWithOverflow(start, size);
    if (overflow != 0 or start < p.layout.data or start % 64 != 0 or end > p.image.len) return error.InvalidIndex;
    return p.image[@intCast(start)..@intCast(end)];
}

fn makeIndex(a: std.mem.Allocator, entries: []const Entry) ![]u8 {
    const l = try Layout.init(entries.len);
    const index = try a.alloc(u8, l.data);
    errdefer a.free(index);
    @memset(index, 0);
    const slots = std.mem.bytesAsSlice(u32, index[@sizeOf(Header)..l.records]);
    const records = std.mem.bytesAsSlice(Record, index[l.records..l.end]);
    var end: u64 = l.data;
    for (entries, records, 0..) |e, *r, i| {
        const pos = try probe(index, l, e.id);
        if (pos.record != null) return error.DuplicateId;
        slots[pos.slot] = std.mem.nativeToLittle(u32, pos.tag | @as(u32, @intCast(i + 1)));
        const start = try std.math.add(u64, end, (0 -% end) & 63);
        r.* = .{ .id = e.id, .start_le = std.mem.nativeToLittle(u64, start), .size_le = std.mem.nativeToLittle(u64, e.size) };
        end = try std.math.add(u64, start, e.size);
    }
    const h = std.mem.bytesAsValue(Header, index[0..@sizeOf(Header)]);
    h.* = .{ .count_le = std.mem.nativeToLittle(u64, entries.len), .length_le = std.mem.nativeToLittle(u64, end) };
    h.checksum = digest(index[0..l.end]);
    return index;
}

/// Downloads verified files and atomically publishes the pack. Duplicate IDs return error.DuplicateId.
pub fn create(client: *Client, dir: std.Io.Dir, name: []const u8, entries: []const Entry) !void {
    try publish(client.allocator, client.http_client.io, dir, name, entries, client);
}

fn publish(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8, entries: []const Entry, source: anytype) !void {
    const index = try makeIndex(a, entries);
    defer a.free(index);
    const mode: std.Io.File.Permissions = if (@hasDecl(std.Io.File.Permissions, "fromMode")) .fromMode(0o600) else .default_file;
    var tmp = try dir.createFileAtomic(io, name, .{ .replace = true, .permissions = mode });
    defer tmp.deinit(io);
    var buf: [64 * 1024]u8 = undefined;
    var file = tmp.file.writer(io, &buf);
    const w = &file.interface;
    try w.writeAll(index);
    for (entries) |e| {
        try w.splatByteAll(0, @intCast((0 -% file.logicalPos()) & 63));
        const start = file.logicalPos();
        _ = try source.download(e.id, w, .{});
        if (file.logicalPos() - start != e.size) return error.SizeMismatch;
    }
    try w.flush();
    try tmp.replace(io);
}

test "full IDs distinguish collisions, including the empty file" {
    const a = std.testing.allocator;
    var other = hashing.zero;
    other[31] = 1;
    const records = [_]Entry{ .{ .id = other, .size = 3 }, .{ .id = hashing.zero, .size = 0 } };
    const index = try makeIndex(a, &records);
    defer a.free(index);
    const image = try a.alloc(u8, index.len + 64);
    defer a.free(image);
    @memset(image, 0);
    @memcpy(image[0..index.len], index);
    @memcpy(image[index.len..][0..3], "abc");
    const p = try Pack.open(image);
    try std.testing.expectEqualStrings("abc", (try p.get(other)).?);
    try std.testing.expectEqual(0, (try p.get(hashing.zero)).?.len);
    other[30] = 1;
    try std.testing.expect((try p.get(other)) == null);
    try std.testing.expectError(error.DuplicateId, makeIndex(a, &.{ records[0], records[0] }));
    try std.testing.expectError(error.InvalidIndex, Pack.open(image[0 .. image.len - 1]));
    image[@sizeOf(Header)] ^= 1;
    try std.testing.expectError(error.InvalidIndex, Pack.open(image));
}

test "failed fill preserves the old generation and pinned readers survive replacement" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Source = struct {
        data: []const u8,
        fn download(self: @This(), _: hashing.Hash, w: *std.Io.Writer, _: Client.DownloadOptions) !u64 {
            try w.writeAll(self.data);
            return self.data.len;
        }
    };
    const first = Entry{ .id = hashing.data("first"), .size = 5 };
    const second = Entry{ .id = hashing.data("second"), .size = 6 };
    try publish(a, io, tmp.dir, "cache", &.{first}, Source{ .data = "first" });
    try std.testing.expectError(error.SizeMismatch, publish(a, io, tmp.dir, "cache", &.{second}, Source{ .data = "short" }));
    const old = try tmp.dir.openFile(io, "cache", .{});
    defer old.close(io);
    var map = try old.createMemoryMap(io, .{ .len = @intCast(try old.length(io)), .protection = .{ .read = true }, .populate = false });
    defer map.destroy(io);
    const snapshot = try Pack.open(map.memory);
    try publish(a, io, tmp.dir, "cache", &.{second}, Source{ .data = "second" });
    try std.testing.expectEqualStrings("first", (try snapshot.get(first.id)).?);
    const new = try tmp.dir.openFile(io, "cache", .{});
    defer new.close(io);
    var fresh = try new.createMemoryMap(io, .{ .len = @intCast(try new.length(io)), .protection = .{ .read = true }, .populate = false });
    defer fresh.destroy(io);
    const next = try Pack.open(fresh.memory);
    try std.testing.expect((try next.get(first.id)) == null);
    try std.testing.expectEqualStrings("second", (try next.get(second.id)).?);
}

test "tagged probes distinguish different tags in the same bucket and reject invalid extents" {
    const a = std.testing.allocator;
    var id = hashing.zero;
    id[11] = 0xff;
    const records = [_]Entry{ .{ .id = id, .size = 0 }, .{ .id = hashing.zero, .size = 0 } };
    const index = try makeIndex(a, &records);
    defer a.free(index);
    const p = try Pack.open(index);
    try std.testing.expect((try p.get(id)) != null);
    try std.testing.expect((try p.get(hashing.zero)) != null);
    var miss = id;
    miss[11] = 3;
    try std.testing.expect((try p.get(miss)) == null);
    const l = try Layout.read(index);
    std.mem.bytesAsSlice(Record, index[l.records..l.end])[0].start_le = 0;
    index[32..64].* = digest(index[0..l.end]);
    const bad = try Pack.open(index);
    try std.testing.expectError(error.InvalidIndex, bad.get(id));
}

test "empty pack, unaligned image and overflowing layout" {
    const a = std.testing.allocator;
    const empty = try makeIndex(a, &.{});
    defer a.free(empty);
    const bytes = try a.alloc(u8, 1 + empty.len);
    defer a.free(bytes);
    @memcpy(bytes[1..], empty);
    try std.testing.expect((try (try open(bytes[1..])).get(hashing.zero)) == null);
    try std.testing.expectError(error.InvalidIndex, open(empty[0..63]));
    try std.testing.expectError(error.InvalidIndex, Layout.init(@as(u64, 1) << 32));
    try std.testing.expectError(error.Overflow, makeIndex(a, &.{.{ .id = hashing.zero, .size = std.math.maxInt(u64) }}));
}

test "checksummed out-of-range ordinals and unterminated probes are errors" {
    const a = std.testing.allocator;
    const entries = [_]Entry{.{ .id = hashing.zero, .size = 0 }};
    const image = try makeIndex(a, &entries);
    defer a.free(image);
    const l = try Layout.read(image);
    const slots = std.mem.bytesAsSlice(u32, image[@sizeOf(Header)..l.records]);
    @memset(slots, std.mem.nativeToLittle(u32, 1));
    var other = hashing.zero;
    other[31] = 4;
    image[32..64].* = digest(image[0..l.end]);
    try std.testing.expectError(error.InvalidIndex, (try open(image)).get(other));
    // Same tag with zero ordinal is never a valid occupied slot.
    other[11] = 1;
    slots[0] = std.mem.nativeToLittle(u32, 1 << 24);
    image[32..64].* = digest(image[0..l.end]);
    try std.testing.expectError(error.InvalidIndex, (try open(image)).get(other));
}

test "late verification error discards a partially written replacement" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Source = struct {
        fn download(_: @This(), id: hashing.Hash, w: *std.Io.Writer, _: Client.DownloadOptions) !u64 {
            try w.writeByte(id[0]);
            if (id[0] == 2) return error.HashMismatch;
            return 1;
        }
    };
    var files: [2]Entry = @splat(.{ .id = hashing.zero, .size = 1 });
    files[0].id[0] = 1;
    files[1].id[0] = 2;
    const a = std.testing.allocator;
    try publish(a, io, tmp.dir, "cache", files[0..1], Source{});
    try std.testing.expectError(error.HashMismatch, publish(a, io, tmp.dir, "cache", &files, Source{}));
    const data = try tmp.dir.readFileAlloc(io, "cache", a, .limited(8192));
    defer a.free(data);
    const p = try open(data);
    try std.testing.expectEqualSlices(u8, &.{1}, (try p.get(files[0].id)).?);
    try std.testing.expect((try p.get(files[1].id)) == null);
}

test "v1 directory bytes remain compatible" {
    const a = std.testing.allocator;
    var id = hashing.zero;
    std.mem.writeInt(u32, id[8..12], 0x12345678, .little);
    const index = try makeIndex(a, &.{ .{ .id = id, .size = 1 }, .{ .id = hashing.zero, .size = 1 } });
    defer a.free(index);
    const hex = std.fmt.bytesToHex(index[32..64].*, .lower);
    try std.testing.expectEqualStrings("2eaf33d6f6cd3518f1f427317570168c63299ffb464f57e6a0b28b7f70b93de2", &hex);
}
