//! An immutable checkpoint image. All integers on disk are little-endian.
const std = @import("std");
const hashing = @import("hash.zig");
const Client = @import("http.zig").Client;
const Pack = @This();
const DownloadBatch = @import("http.zig").DownloadBatch;

image: []const u8,
slots: []align(1) const u32,
records: []align(1) const Record,
data_start: usize,

pub const Entry = extern struct { id: hashing.Hash, size: u64 };

const Header = extern struct {
    magic: [8]u8 = "XETCPK01".*,
    count_le: u64,
    length_le: u64,
    reserved: u64 = 0,
    checksum: [32]u8 = @splat(0),
};

const Record = extern struct {
    id: hashing.Hash,
    start_le: u64,
    size_le: u64,

    fn offset(r: Record) u64 {
        return std.mem.littleToNative(u64, r.start_le);
    }

    fn len(r: Record) u64 {
        return std.mem.littleToNative(u64, r.size_le);
    }
};

comptime {
    std.debug.assert(@sizeOf(Header) == 64 and @offsetOf(Header, "checksum") == 32);
    std.debug.assert(@sizeOf(Record) == 48 and @offsetOf(Record, "start_le") == 32);
}

const Layout = struct {
    records: usize,
    end: usize,
    data: usize,

    fn init(count: u64) !Layout {
        if (count > std.math.maxInt(u32)) return error.InvalidIndex;
        const slots = std.math.ceilPowerOfTwoAssert(u64, count + count / 3 + 1);
        const records = @sizeOf(Header) + slots * @sizeOf(u32);
        const end = records + count * @sizeOf(Record);
        const data = std.math.cast(usize, std.mem.alignForward(u64, end, 4096)) orelse return error.InvalidIndex;
        return .{ .records = @intCast(records), .end = @intCast(end), .data = data };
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
fn firstSlot(slots: usize, id: hashing.Hash) usize {
    return @as(usize, @truncate(hashing.truncated(id))) & (slots - 1);
}

fn probe(slots: []align(1) const u32, records: []align(1) const Record, id: hashing.Hash, comptime full_id: bool) !Probe {
    const mask = slots.len - 1;
    const low: u32 = @truncate(mask);
    const tag = std.mem.readInt(u32, id[8..12], .little) & ~low;
    var slot = firstSlot(slots.len, id);
    for (0..slots.len) |_| {
        const value = std.mem.littleToNative(u32, slots[slot]);
        if (value == 0) return .{ .slot = slot, .tag = tag, .record = null };
        if (value & ~low == tag) {
            const i = (value & low) -% 1;
            if (i >= records.len) return error.InvalidIndex;
            const r = &records[i];
            if (!full_id or hashing.eql(r.id, id)) return .{ .slot = slot, .tag = tag, .record = r };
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
    return .{
        .image = image,
        .slots = std.mem.bytesAsSlice(u32, image[@sizeOf(Header)..l.records]),
        .records = std.mem.bytesAsSlice(Record, image[l.records..l.end]),
        .data_start = l.data,
    };
}

/// Borrows the original shard bytes, or returns null for an absent ID.
pub fn get(p: Pack, id: hashing.Hash) !?[]const u8 {
    const r = (try probe(p.slots, p.records, id, true)).record orelse return null;
    return try p.payload(r);
}

fn payload(p: Pack, r: *align(1) const Record) ![]const u8 {
    const start = r.offset();
    const size = r.len();
    const end, const overflow = @addWithOverflow(start, size);
    if (overflow != 0 or start < p.data_start or start % 64 != 0 or end > p.image.len) return error.InvalidIndex;
    return p.image[@intCast(start)..@intCast(end)];
}

/// Resolves a batch of IDs in input order. Missing IDs produce null slices.
pub fn getMany(p: Pack, ids: []const hashing.Hash, out: []?[]const u8) !void {
    if (ids.len != out.len) return error.SizeMismatch;
    if (p.slots.len < 4096 or ids.len < 16) {
        for (ids, out) |id, *result| result.* = try p.get(id);
        return;
    }
    var i: usize = 0;
    while (i < ids.len) {
        const batch = ids[i..][0..@min(32, ids.len - i)];
        for (batch) |id| @prefetch(&p.slots[firstSlot(p.slots.len, id)], .{ .locality = 1 });
        var candidates: [32]?*align(1) const Record = undefined;
        for (batch, candidates[0..batch.len]) |id, *candidate| {
            candidate.* = (try probe(p.slots, p.records, id, false)).record;
            if (candidate.*) |r| @prefetch(r, .{ .locality = 1 });
        }
        for (batch, candidates[0..batch.len], out[i..][0..batch.len]) |id, candidate, *result| {
            const r = candidate orelse {
                result.* = null;
                continue;
            };
            result.* = if (hashing.eql(r.id, id)) try p.payload(r) else try p.get(id);
        }
        i += batch.len;
    }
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
        const pos = try probe(slots, records, e.id, true);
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
    try createConcurrent(client, dir, name, entries, 1);
}

/// Builds one pack using up to max_jobs workers. Small files share a reconstruction request.
/// Concurrent downloads require a thread-safe client allocator.
pub fn createConcurrent(client: *Client, dir: std.Io.Dir, name: []const u8, entries: []const Entry, max_jobs: usize) !void {
    try publish(client.allocator, client.http_client.io, dir, name, entries, DownloadBatch{ .client = client }, max_jobs);
}

fn publish(a: std.mem.Allocator, io: std.Io, dir: std.Io.Dir, name: []const u8, entries: []const Entry, source: anytype, max_jobs: usize) !void {
    if (max_jobs == 0) return error.InvalidConcurrency;
    const index = try makeIndex(a, entries);
    defer a.free(index);
    const mode: std.Io.File.Permissions = if (@hasDecl(std.Io.File.Permissions, "fromMode")) .fromMode(0o600) else .default_file;
    var tmp = try dir.createFileAtomic(io, name, .{ .replace = true, .permissions = mode });
    defer tmp.deinit(io);
    try tmp.file.writePositionalAll(io, index, 0);
    if (entries.len != 0) {
        const l = try Layout.init(entries.len);
        const records = std.mem.bytesAsSlice(Record, index[l.records..l.end]);
        var next = std.atomic.Value(usize).init(0);
        const jobs = @min(max_jobs, entries.len);
        const limit = @min(DownloadBatch.limit, 1 + (entries.len - 1) / jobs);
        try @import("concurrent.zig").runWorkers(a, io, jobs, fill, .{ source, tmp.file, io, records, &next, limit });
    }
    try tmp.replace(io);
}

fn fill(source: anytype, file: std.Io.File, io: std.Io, records: []align(1) const Record, next: *std.atomic.Value(usize), limit: usize) anyerror!void {
    var buf: [64 * 1024]u8 = undefined;
    var writer = file.writer(io, &buf);
    var i = next.load(.monotonic);
    while (i < records.len) {
        const start = records[i].offset();
        var end = i + 1;
        while (end < records.len and end - i < limit) : (end += 1) {
            const r = records[end];
            if (r.offset() + r.len() - start > buf.len) break;
        }
        if (next.cmpxchgStrong(i, end, .monotonic, .monotonic)) |other| {
            i = other;
            continue;
        }
        if (writer.logicalPos() != start) try writer.seekTo(start);
        const last = records[end - 1];
        const stop = last.offset() + last.len();
        if (end == i + 1) {
            try source.download(&.{.{ .id = last.id, .writer = &writer.interface }});
            if (writer.logicalPos() != stop) return error.SizeMismatch;
        } else {
            const bytes = try writer.interface.writableSlice(@intCast(stop - start));
            try fillBatch(source, records[i..end], bytes);
        }
        if (end < records.len) try writer.interface.splatByteAll(0, @intCast((0 -% stop) & 63));
        i = next.load(.monotonic);
    }
    try writer.interface.flush();
    if (writer.mode != .positional) return error.Unseekable;
}

fn fillBatch(source: anytype, batch: []align(1) const Record, bytes: []u8) !void {
    var writers: [DownloadBatch.limit]std.Io.Writer = undefined;
    var outputs: [DownloadBatch.limit]Client.Output = undefined;
    var end: usize = 0;
    for (batch, 0..) |r, i| {
        const start: usize = @intCast(r.offset() - batch[0].offset());
        @memset(bytes[end..start], 0);
        end = start + @as(usize, @intCast(r.len()));
        writers[i] = .fixed(bytes[start..end]);
        outputs[i] = .{ .id = r.id, .writer = &writers[i] };
    }
    try source.download(outputs[0..batch.len]);
    for (writers[0..batch.len]) |w| if (w.end != w.buffer.len) return error.SizeMismatch;
}

test "full IDs distinguish collisions, including the empty file" {
    const a = std.testing.allocator;
    var other = hashing.zero;
    other[31] = 1;
    const records = [_]Entry{ .{ .id = other, .size = 3 }, .{ .id = hashing.zero, .size = 0 } };
    const index = try makeIndex(a, &records);
    defer a.free(index);
    const backing = try a.alloc(u8, 1 + index.len + 64);
    defer a.free(backing);
    const image = backing[1..];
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
        fn download(self: @This(), outputs: []const Client.Output) !void {
            for (outputs) |out| try out.writer.writeAll(self.data);
        }
    };
    const first = Entry{ .id = hashing.data("first"), .size = 5 };
    const second = Entry{ .id = hashing.data("second"), .size = 6 };
    try publish(a, io, tmp.dir, "cache", &.{first}, Source{ .data = "first" }, 1);
    try std.testing.expectError(error.SizeMismatch, publish(a, io, tmp.dir, "cache", &.{second}, Source{ .data = "short" }, 1));
    const old = try tmp.dir.openFile(io, "cache", .{});
    defer old.close(io);
    var map = try old.createMemoryMap(io, .{ .len = @intCast(try old.length(io)), .protection = .{ .read = true }, .populate = false });
    defer map.destroy(io);
    const snapshot = try Pack.open(map.memory);
    try publish(a, io, tmp.dir, "cache", &.{second}, Source{ .data = "second" }, 1);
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
        fn download(_: @This(), outputs: []const Client.Output) !void {
            for (outputs) |out| {
                try out.writer.writeByte(out.id[0]);
                if (out.id[0] == 2) return error.HashMismatch;
            }
        }
    };
    var files: [2]Entry = @splat(.{ .id = hashing.zero, .size = 1 });
    files[0].id[0] = 1;
    files[1].id[0] = 2;
    const a = std.testing.allocator;
    try publish(a, io, tmp.dir, "cache", files[0..1], Source{}, 1);
    try std.testing.expectError(error.HashMismatch, publish(a, io, tmp.dir, "cache", &files, Source{}, 1));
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

test "batched lookups resolve colliding fingerprints, misses and a short last batch" {
    const a = std.testing.allocator;
    const entries = try a.alloc(Entry, 4096);
    defer a.free(entries);
    for (entries, 0..) |*e, i| {
        e.* = .{ .id = hashing.zero, .size = 0 };
        std.mem.writeInt(u64, e.id[0..8], i / 2, .little);
        e.id[31] = @intCast(i % 2);
    }
    const index = try makeIndex(a, entries);
    defer a.free(index);
    const p = try open(index);
    var ids: [69]hashing.Hash = undefined;
    for (&ids, 0..) |*id, i| {
        id.* = entries[i * 51].id;
        if (i % 3 == 0) id[31] = 9;
    }
    var out: [ids.len]?[]const u8 = undefined;
    try p.getMany(&ids, &out);
    for (ids, out) |id, actual| try std.testing.expectEqual(try p.get(id), actual);
    try std.testing.expectError(error.SizeMismatch, p.getMany(ids[0..1], &out));
}

test "parallel fills preserve padding, a trailing empty shard and the old image on error" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const Source = struct {
        bad: bool = false,
        fn download(self: @This(), outputs: []const Client.Output) !void {
            for (outputs) |out| {
                const n = std.mem.readInt(u32, out.id[0..4], .little);
                try out.writer.splatByteAll(out.id[0], n);
                if (self.bad and n == 65537) return error.HashMismatch;
            }
        }
    };
    var entries: [5]Entry = undefined;
    for (&entries, [_]u32{ 65537, 19, 129, 128000, 0 }) |*e, n| {
        e.* = .{ .id = hashing.zero, .size = n };
        std.mem.writeInt(u32, e.id[0..4], n, .little);
    }
    try publish(a, io, dir.dir, "seq", &entries, Source{}, 1);
    const expected = try dir.dir.readFileAlloc(io, "seq", a, .limited(1 << 20));
    defer a.free(expected);
    try publish(a, io, dir.dir, "par", &entries, Source{}, 3);
    const image = try dir.dir.readFileAlloc(io, "par", a, .limited(1 << 20));
    defer a.free(image);
    try std.testing.expectEqualSlices(u8, expected, image);
    try std.testing.expectError(error.HashMismatch, publish(a, io, dir.dir, "par", &entries, Source{ .bad = true }, 3));
    try std.testing.expectError(error.InvalidConcurrency, publish(a, io, dir.dir, "par", &entries, Source{}, 0));
    const preserved = try dir.dir.readFileAlloc(io, "par", a, .limited(1 << 20));
    defer a.free(preserved);
    try std.testing.expectEqualSlices(u8, expected, preserved);
}
