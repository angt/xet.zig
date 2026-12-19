//! MDB v2 shards map file IDs to ordered Xorb ranges and their chunk metadata.

const std = @import("std");
const hashing = @import("hash.zig");

/// Size of one file or Xorb record entry
pub const entry_size = 48;
/// Size of the shard header
pub const header_size = 48;
/// Size of the footer written at the end of a shard
pub const footer_size = 200;
/// File flag that marks a stored per-segment verification hash
pub const verification_flag: u32 = 1 << 31;
/// File flag that marks a stored whole-file SHA-256
pub const metadata_extension_flag: u32 = 1 << 30;

const magic = [32]u8{
    'H', 'F', 'R', 'e', 'p', 'o', 'M', 'e', 't', 'a', 'D', 'a', 't', 'a', 0,  85,
    105, 103, 69,  106, 123, 129, 87,  131, 165, 189, 217, 92,  205, 209, 74, 169,
};
const bookend = @as([32]u8, @splat(0xff)) ++ @as([16]u8, @splat(0));

/// One Xorb range that contributes bytes to a file
pub const Segment = struct {
    /// Hash of the Xorb that holds the chunks
    xorb_hash: hashing.Hash,
    /// Flags the Xorb was written with
    xorb_flags: u32 = 0,
    /// Decoded size of the selected chunks
    unpacked_segment_bytes: u32,
    /// First chunk index of the range
    chunk_index_start: u32,
    /// Chunk index after the last selected chunk
    chunk_index_end: u32,
};

/// A file ID and the segments needed to reconstruct it.
pub const File = struct {
    /// File ID
    hash: hashing.Hash,
    /// Segments in file order
    segments: []const Segment,
    /// Optional verification hash per segment
    verification: []const hashing.Hash = &.{},
    /// Optional whole-file SHA-256
    sha256: ?hashing.Hash = null,

    /// Returns how many entry slots this record occupies
    pub fn entryCount(self: File) usize {
        return 1 + self.segments.len + self.verification.len + @intFromBool(self.sha256 != null);
    }

    /// Releases the segments and verification hashes of an owned record.
    pub fn deinit(self: File, allocator: std.mem.Allocator) void {
        allocator.free(self.segments);
        allocator.free(self.verification);
    }

    fn validate(self: File) !void {
        if (hashing.eql(self.hash, @splat(0xff))) return error.InvalidRange;
        if (self.segments.len > std.math.maxInt(u32) or
            (self.verification.len != 0 and self.verification.len != self.segments.len))
            return error.InvalidCounts;
        for (self.segments) |segment| {
            if (segment.chunk_index_start >= segment.chunk_index_end) return error.InvalidRange;
        }
    }
};

/// A Xorb ID, size and chunk list.
pub const Xorb = struct {
    /// Object hash
    hash: hashing.Hash,
    /// Flags the object was written with
    flags: u32 = 0,
    /// Chunks in object order
    chunks: []const hashing.Node,
    /// Omitted for ordinary Xorbs whose chunk flags are all zero.
    chunk_flags: []const u32 = &.{},
    /// Total decoded size of every chunk
    raw_size: u32,
    /// Encoded size of the object, or zero when unknown
    serialized_size: u32,

    /// Returns how many entry slots this record occupies
    pub fn entryCount(self: *const Xorb) usize {
        return 1 + self.chunks.len;
    }

    fn chunkFlags(self: *const Xorb, i: usize) u32 {
        return if (self.chunk_flags.len == 0) 0 else self.chunk_flags[i];
    }

    fn validate(self: *const Xorb) !void {
        if (hashing.eql(self.hash, @splat(0xff))) return error.InvalidRange;
        if (self.chunks.len > std.math.maxInt(u32) or
            (self.chunk_flags.len != 0 and self.chunk_flags.len != self.chunks.len)) return error.InvalidCounts;
        var remaining = self.raw_size;
        for (self.chunks) |chunk| {
            if (chunk.size == 0 or chunk.size > remaining) return error.InvalidRange;
            remaining -= @intCast(chunk.size);
        }
        if (remaining != 0) return error.InvalidCounts;
    }

    /// Releases the chunk list and any decoded flags of an owned record.
    pub fn deinit(self: Xorb, allocator: std.mem.Allocator) void {
        allocator.free(self.chunks);
        allocator.free(self.chunk_flags);
    }
};

/// One chunk record inside a Xorb
pub const Chunk = struct {
    /// Chunk hash
    hash: hashing.Hash,
    /// Decoded offset of the chunk in the object
    byte_range_start: u32,
    /// Decoded size of the chunk
    unpacked_segment_bytes: u32,
    /// Chunk flags
    flags: u32 = 0,
};

/// Errors a shard can report
pub const Error = error{
    InvalidShard,
    UnsupportedVersion,
    InvalidCounts,
    InvalidOffset,
    InvalidRange,
    NotFound,
};

fn putU32(output: *std.ArrayList(u8), allocator: std.mem.Allocator, value: u32) !void {
    var bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &bytes, value, .little);
    try output.appendSlice(allocator, &bytes);
}

fn putU64(output: *std.ArrayList(u8), allocator: std.mem.Allocator, value: u64) !void {
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, value, .little);
    try output.appendSlice(allocator, &bytes);
}

fn readU32(input: []const u8, offset: usize) !u32 {
    if (offset > input.len or input.len - offset < 4) return error.InvalidOffset;
    return std.mem.readInt(u32, input[offset..][0..4], .little);
}

fn readU64(input: []const u8, offset: usize) !u64 {
    if (offset > input.len or input.len - offset < 8) return error.InvalidOffset;
    return std.mem.readInt(u64, input[offset..][0..8], .little);
}

fn readHash(input: []const u8, offset: usize) !hashing.Hash {
    if (offset > input.len or input.len - offset < 32) return error.InvalidOffset;
    return input[offset..][0..32].*;
}

fn appendFile(output: *std.ArrayList(u8), allocator: std.mem.Allocator, file: File, verified: bool) !void {
    const count: u32 = @intCast(file.segments.len);
    var flags: u32 = 0;
    if (verified) flags |= verification_flag;
    if (file.sha256 != null) flags |= metadata_extension_flag;
    try output.appendSlice(allocator, &file.hash);
    try putU32(output, allocator, flags);
    try putU32(output, allocator, count);
    try putU64(output, allocator, 0);
    for (file.segments) |segment| {
        try output.appendSlice(allocator, &segment.xorb_hash);
        try putU32(output, allocator, segment.xorb_flags);
        try putU32(output, allocator, segment.unpacked_segment_bytes);
        try putU32(output, allocator, segment.chunk_index_start);
        try putU32(output, allocator, segment.chunk_index_end);
    }
    for (file.verification) |item| {
        try output.appendSlice(allocator, &item);
        try output.appendNTimes(allocator, 0, 16);
    }
    if (file.sha256) |item| {
        try output.appendSlice(allocator, &item);
        try output.appendNTimes(allocator, 0, 16);
    }
}

fn appendXorb(output: *std.ArrayList(u8), allocator: std.mem.Allocator, object: *const Xorb) !void {
    try output.appendSlice(allocator, &object.hash);
    try putU32(output, allocator, object.flags);
    try putU32(output, allocator, @intCast(object.chunks.len));
    try putU32(output, allocator, object.raw_size);
    try putU32(output, allocator, object.serialized_size);
    var offset: u32 = 0;
    for (object.chunks, 0..) |chunk, i| {
        try output.appendSlice(allocator, &chunk.hash);
        try putU32(output, allocator, offset);
        try putU32(output, allocator, @intCast(chunk.size));
        try putU32(output, allocator, object.chunkFlags(i));
        try putU32(output, allocator, 0);
        offset += @intCast(chunk.size);
    }
}

/// A chunk lookup entry that keeps the same 16 bytes in memory and on disk
pub const ChunkLocation = extern struct {
    /// First hash word that keys the entry
    prefix_le: u64 align(1),
    /// Entry index of the Xorb record
    xorb_index_le: u32 align(1),
    /// Chunk index inside that Xorb
    chunk_index_le: u32 align(1),

    fn init(hash: hashing.Hash, xorb_index: u32, chunk_index: u32) ChunkLocation {
        return .{
            .prefix_le = @bitCast(hash[0..8].*),
            .xorb_index_le = std.mem.nativeToLittle(u32, xorb_index),
            .chunk_index_le = std.mem.nativeToLittle(u32, chunk_index),
        };
    }

    fn prefix(self: ChunkLocation) u64 {
        return std.mem.littleToNative(u64, self.prefix_le);
    }

    fn compare(needle: u64, entry: ChunkLocation) std.math.Order {
        return std.math.order(needle, entry.prefix());
    }
};

fn fileLess(_: void, a: File, b: File) bool {
    return hashing.order(a.hash, b.hash) == .lt;
}

fn xorbLess(_: void, a: *const Xorb, b: *const Xorb) bool {
    return hashing.order(a.hash, b.hash) == .lt;
}

fn sameXorb(a: *const Xorb, b: *const Xorb) bool {
    if (a.flags != b.flags or a.raw_size != b.raw_size or a.serialized_size != b.serialized_size or
        a.chunks.len != b.chunks.len) return false;
    for (a.chunks, b.chunks, 0..) |left, right, i| {
        if (!std.meta.eql(left, right) or a.chunkFlags(i) != b.chunkFlags(i)) return false;
    }
    return true;
}

fn chunkLess(_: void, a: ChunkLocation, b: ChunkLocation) bool {
    return a.prefix() < b.prefix();
}

/// Encodes a shard in deterministic order without reordering either input.
/// The caller owns the returned bytes.
pub fn serialize(
    allocator: std.mem.Allocator,
    files_input: []const File,
    xorbs_input: []const Xorb,
) ![]u8 {
    const files = try allocator.dupe(File, files_input);
    defer allocator.free(files);
    const refs = try allocator.alloc(*const Xorb, xorbs_input.len);
    defer allocator.free(refs);
    for (refs, xorbs_input) |*ref, *object| ref.* = object;
    const xorbs = try prepareRecords(files, refs);
    return serializePrepared(allocator, files, xorbs);
}

/// Validates records, sorts both slices in place and returns the distinct prefix of
/// `xorbs`.
pub fn prepareRecords(files: []File, xorbs: []*const Xorb) ![]*const Xorb {
    for (files) |file| try file.validate();
    std.mem.sort(File, files, {}, fileLess);
    std.mem.sort(*const Xorb, xorbs, {}, xorbLess);
    if (files.len > 1) for (files[1..], files[0 .. files.len - 1]) |current, previous| {
        if (hashing.eql(current.hash, previous.hash)) return error.InvalidCounts;
    };
    var unique: usize = 0;
    for (xorbs) |current| {
        try current.validate();
        if (unique != 0 and hashing.eql(current.hash, xorbs[unique - 1].hash)) {
            if (!sameXorb(current, xorbs[unique - 1])) return error.InvalidCounts;
            continue;
        }
        xorbs[unique] = current;
        unique += 1;
    }
    return xorbs[0..unique];
}

/// Encodes whole records or the subslices returned by `prepareRecords`
pub fn serializePrepared(allocator: std.mem.Allocator, files: []const File, xorbs: []const *const Xorb) ![]u8 {
    var file_entries: usize = 1;
    // Verification is shard-wide. Empty files have zero checks in either mode.
    // An empty-only upload still needs the verification flag.
    const verified = for (files) |file| {
        if (file.segments.len != 0) break file.verification.len != 0;
    } else true;
    for (files) |file| {
        if (file.verification.len != (if (verified) file.segments.len else 0)) return error.InvalidCounts;
        file_entries = try offsetAfter(file_entries, file.entryCount(), 1);
    }
    var chunk_count: usize = 0;
    for (xorbs) |object| chunk_count = try offsetAfter(chunk_count, object.chunks.len, 1);
    const xorb_entries = try offsetAfter(chunk_count, xorbs.len + 1, 1);
    if (file_entries - 1 > std.math.maxInt(u32) or xorb_entries - 1 > std.math.maxInt(u32))
        return error.InvalidCounts;
    const xorb_info_offset = try offsetAfter(header_size, file_entries, entry_size);
    const file_lookup_offset = try offsetAfter(xorb_info_offset, xorb_entries, entry_size);
    const xorb_lookup_offset = try offsetAfter(file_lookup_offset, files.len, 12);
    const chunk_lookup_offset = try offsetAfter(xorb_lookup_offset, xorbs.len, 12);
    const footer_offset = try offsetAfter(chunk_lookup_offset, chunk_count, 16);

    var output = try std.ArrayList(u8).initCapacity(allocator, try offsetAfter(footer_offset, footer_size, 1));
    errdefer output.deinit(allocator);
    try output.appendSlice(allocator, &magic);
    try putU64(&output, allocator, 2);
    try putU64(&output, allocator, footer_size);
    for (files) |file| try appendFile(&output, allocator, file, verified);
    try output.appendSlice(allocator, &bookend);
    for (xorbs) |object| try appendXorb(&output, allocator, object);
    try output.appendSlice(allocator, &bookend);

    var file_index: u32 = 0;
    for (files) |file| {
        try putU64(&output, allocator, hashing.truncated(file.hash));
        try putU32(&output, allocator, file_index);
        file_index += @intCast(file.entryCount());
    }
    var xorb_index: u32 = 0;
    for (xorbs) |object| {
        try putU64(&output, allocator, hashing.truncated(object.hash));
        try putU32(&output, allocator, xorb_index);
        xorb_index += @intCast(1 + object.chunks.len);
    }
    const table = output.addManyAsSliceAssumeCapacity(footer_offset - chunk_lookup_offset);
    const locations = std.mem.bytesAsSlice(ChunkLocation, table);
    var pos: usize = 0;
    xorb_index = 0;
    for (xorbs) |object| {
        for (object.chunks, 0..) |chunk, i| {
            locations[pos] = .init(chunk.hash, xorb_index, @intCast(i));
            pos += 1;
        }
        xorb_index += @intCast(1 + object.chunks.len);
    }
    std.mem.sort(ChunkLocation, locations, {}, chunkLess);

    var stored_on_disk: u64 = 0;
    var stored: u64 = 0;
    var materialized: u64 = 0;
    for (xorbs) |object| {
        stored_on_disk += object.serialized_size;
        stored += object.raw_size;
    }
    for (files) |file| {
        for (file.segments) |segment| materialized += segment.unpacked_segment_bytes;
    }

    try putU64(&output, allocator, 1);
    try putU64(&output, allocator, header_size);
    try putU64(&output, allocator, xorb_info_offset);
    try putU64(&output, allocator, file_lookup_offset);
    try putU64(&output, allocator, files.len);
    try putU64(&output, allocator, xorb_lookup_offset);
    try putU64(&output, allocator, xorbs.len);
    try putU64(&output, allocator, chunk_lookup_offset);
    try putU64(&output, allocator, chunk_count);
    try output.appendNTimes(allocator, 0, 32);
    try putU64(&output, allocator, 0);
    try putU64(&output, allocator, std.math.maxInt(u64));
    try output.appendNTimes(allocator, 0, 48);
    try putU64(&output, allocator, stored_on_disk);
    try putU64(&output, allocator, materialized);
    try putU64(&output, allocator, stored);
    try putU64(&output, allocator, footer_offset);
    if (output.items.len != footer_offset + footer_size) return error.InvalidOffset;
    return output.toOwnedSlice(allocator);
}

/// Total file bytes already computed by `serialize` or `serializePrepared`.
pub fn materializedSize(serialized: []const u8) u64 {
    const footer = serialized[serialized.len - footer_size ..];
    return std.mem.readInt(u64, footer[176..184], .little);
}

/// The fixed layout at the end of a shard
pub const Footer = struct {
    /// True when the shard has a sorted file lookup table
    has_file_lookup: bool = true,
    /// True when the shard has a sorted Xorb lookup table
    has_xorb_lookup: bool = true,
    /// Start of the file records
    file_info_offset: usize,
    /// Start of the Xorb records
    xorb_info_offset: usize,
    /// Start of the file lookup table
    file_lookup_offset: usize,
    /// Number of file records
    file_count: usize,
    /// Start of the Xorb lookup table
    xorb_lookup_offset: usize,
    /// Number of Xorb records
    xorb_count: usize,
    /// Start of the chunk lookup table
    chunk_lookup_offset: usize,
    /// Number of chunk lookup entries
    chunk_count: usize,
    /// Key the chunk hashes were written with
    chunk_hash_key: hashing.Hash,
    /// Creation time in seconds
    creation_timestamp: u64,
    /// Expiry time in seconds
    expiry: u64,
    /// Start of the footer
    footer_offset: usize,
};

/// Borrows immutable shard bytes. Keep them alive for the reader, its iterators and
/// any record views. Use `decode` to make an owned copy.
pub const Reader = struct {
    /// The complete shard
    data: []const u8,
    /// Parsed footer
    footer: Footer,

    /// Checks the header and footer and prepares the lookups
    pub fn init(data: []const u8) !Reader {
        if (data.len < header_size + 2 * entry_size) return error.InvalidShard;
        if (!std.mem.eql(u8, data[0..32], &magic)) return error.InvalidShard;
        if (try readU64(data, 32) != 2) return error.UnsupportedVersion;
        const stored_footer_size = try readU64(data, 40);
        if (stored_footer_size == 0) return initSequential(data, .{
            .has_file_lookup = false,
            .has_xorb_lookup = false,
            .file_info_offset = header_size,
            .xorb_info_offset = data.len,
            .file_lookup_offset = data.len,
            .file_count = 0,
            .xorb_lookup_offset = data.len,
            .xorb_count = 0,
            .chunk_lookup_offset = data.len,
            .chunk_count = 0,
            .chunk_hash_key = @splat(0),
            .creation_timestamp = 0,
            .expiry = 0,
            .footer_offset = data.len,
        });
        if (stored_footer_size != footer_size) return error.UnsupportedVersion;
        if (data.len < header_size + footer_size) return error.InvalidShard;
        const start = data.len - footer_size;
        if (try readU64(data, start) != 1) return error.UnsupportedVersion;
        const footer = Footer{
            .file_info_offset = try castUsize(try readU64(data, start + 8)),
            .xorb_info_offset = try castUsize(try readU64(data, start + 16)),
            .file_lookup_offset = try castUsize(try readU64(data, start + 24)),
            .file_count = try castUsize(try readU64(data, start + 32)),
            .xorb_lookup_offset = try castUsize(try readU64(data, start + 40)),
            .xorb_count = try castUsize(try readU64(data, start + 48)),
            .chunk_lookup_offset = try castUsize(try readU64(data, start + 56)),
            .chunk_count = try castUsize(try readU64(data, start + 64)),
            .chunk_hash_key = try readHash(data, start + 72),
            .creation_timestamp = try readU64(data, start + 104),
            .expiry = try readU64(data, start + 112),
            .footer_offset = try castUsize(try readU64(data, start + 192)),
        };
        if (footer.file_info_offset != header_size or footer.footer_offset != start or
            footer.xorb_info_offset < footer.file_info_offset or
            footer.file_lookup_offset < footer.xorb_info_offset or
            footer.xorb_lookup_offset < footer.file_lookup_offset or
            footer.chunk_lookup_offset < footer.xorb_lookup_offset or
            footer.footer_offset < footer.chunk_lookup_offset) return error.InvalidOffset;
        if (!validRecordSection(footer.xorb_info_offset - footer.file_info_offset) or
            !validRecordSection(footer.file_lookup_offset - footer.xorb_info_offset) or
            (footer.xorb_lookup_offset - footer.file_lookup_offset) !=
                (offsetAfter(0, footer.file_count, 12) catch return error.InvalidCounts) or
            (footer.chunk_lookup_offset - footer.xorb_lookup_offset) !=
                (offsetAfter(0, footer.xorb_count, 12) catch return error.InvalidCounts) or
            (footer.footer_offset - footer.chunk_lookup_offset) !=
                (offsetAfter(0, footer.chunk_count, 16) catch return error.InvalidCounts))
            return error.InvalidCounts;
        for ([_]usize{ footer.xorb_info_offset, footer.file_lookup_offset }) |end| {
            if (!std.mem.eql(u8, data[end - entry_size .. end], &bookend))
                return error.InvalidShard;
        }
        if (footer.file_count == 0 and footer.xorb_count == 0 and footer.chunk_count == 0) {
            var sequential = footer;
            sequential.has_file_lookup = false;
            sequential.has_xorb_lookup = false;
            return initSequential(data, sequential);
        }
        try validateLookupOrder(data, footer.file_lookup_offset, footer.file_count, 12);
        try validateLookupOrder(data, footer.xorb_lookup_offset, footer.xorb_count, 12);
        try validateLookupOrder(data, footer.chunk_lookup_offset, footer.chunk_count, 16);
        return .{ .data = data, .footer = footer };
    }

    /// Returns the record for one file ID, or null when the shard has none
    pub fn findFile(self: Reader, hash: hashing.Hash) !?FileInfo {
        if (!self.footer.has_file_lookup) {
            var file_index: u32 = 0;
            for (0..self.footer.file_count) |_| {
                const info = try self.fileAt(file_index);
                file_index = @intCast((info.end - header_size) / entry_size);
                if (hashing.eql(info.hash, hash)) return info;
            }
            return null;
        }
        const needle = hashing.truncated(hash);
        var index = try self.lowerBound(
            self.footer.file_lookup_offset,
            self.footer.file_count,
            12,
            needle,
        );
        while (index < self.footer.file_count) : (index += 1) {
            const offset = self.footer.file_lookup_offset + 12 * index;
            if (try readU64(self.data, offset) != needle) break;
            const file_index = try readU32(self.data, offset + 8);
            const info = try self.fileAt(file_index);
            if (hashing.eql(info.hash, hash)) return info;
        }
        return null;
    }

    /// Returns the record for one Xorb, or null when the shard has none
    pub fn findXorb(self: Reader, hash: hashing.Hash) !?XorbInfo {
        if (!self.footer.has_xorb_lookup) {
            var xorb_index: u32 = 0;
            for (0..self.footer.xorb_count) |_| {
                const info = try self.xorbAt(xorb_index);
                xorb_index += info.count + 1;
                if (hashing.eql(info.hash, hash)) return info;
            }
            return null;
        }
        const needle = hashing.truncated(hash);
        var index = try self.lowerBound(
            self.footer.xorb_lookup_offset,
            self.footer.xorb_count,
            12,
            needle,
        );
        while (index < self.footer.xorb_count) : (index += 1) {
            const offset = self.footer.xorb_lookup_offset + 12 * index;
            if (try readU64(self.data, offset) != needle) break;
            const record_index = try readU32(self.data, offset + 8);
            const info = try self.xorbAt(record_index);
            if (hashing.eql(info.hash, hash)) return info;
        }
        return null;
    }

    /// Returns an iterator over every placement of one chunk hash
    pub fn findChunks(self: Reader, hash: hashing.Hash) !ChunkLookup {
        const table = self.data[self.footer.chunk_lookup_offset..self.footer.footer_offset];
        if (table.len / @sizeOf(ChunkLocation) != self.footer.chunk_count) return error.InvalidOffset;
        return ChunkLookup.init(self, std.mem.bytesAsSlice(ChunkLocation, table), hash);
    }

    /// Builds the chunk lookup for a shard that was written without one
    pub fn indexChunks(self: Reader, allocator: std.mem.Allocator) ![]ChunkLocation {
        const table = try allocator.alloc(ChunkLocation, self.footer.chunk_count);
        errdefer allocator.free(table);
        var index: u32 = 0;
        var pos: usize = 0;
        for (0..self.footer.xorb_count) |_| {
            const object = try self.xorbAt(index);
            if (object.count > table.len - pos) return error.InvalidCounts;
            for (0..object.count) |i| {
                const chunk = try object.chunk(@intCast(i));
                table[pos] = .init(chunk.hash, index, @intCast(i));
                pos += 1;
            }
            index = std.math.cast(u32, @as(u64, index) + object.count + 1) orelse return error.InvalidCounts;
        }
        if (pos != table.len) return error.InvalidCounts;
        std.mem.sort(ChunkLocation, table, {}, chunkLess);
        return table;
    }

    /// First lookup index whose truncated hash reaches `needle`
    fn lowerBound(self: Reader, start: usize, count: usize, stride: usize, needle: u64) !usize {
        var low: usize = 0;
        var high = count;
        while (low < high) {
            const middle = low + (high - low) / 2;
            if (try readU64(
                self.data,
                start + stride * middle,
            ) < needle) low = middle + 1 else high = middle;
        }
        return low;
    }

    /// Returns the file record at entry `index`
    pub fn fileAt(self: Reader, index: u32) !FileInfo {
        const offset = try offsetAfter(self.footer.file_info_offset, index, entry_size);
        if (offset >= self.footer.xorb_info_offset) return error.InvalidOffset;
        const hash = try readHash(self.data, offset);
        if (hashing.eql(hash, @splat(0xff))) return error.InvalidRange;
        const flags = try readU32(self.data, offset + 32);
        const count = try readU32(self.data, offset + 36);
        const has_verification: u64 = @intFromBool(flags & verification_flag != 0);
        const has_metadata: u64 = @intFromBool(flags & metadata_extension_flag != 0);
        const entry_count = @as(u64, count) * (1 + has_verification) + has_metadata;
        const end = try offsetAfter(offset + entry_size, try castUsize(entry_count), entry_size);
        if (end > self.footer.xorb_info_offset - entry_size) return error.InvalidCounts;
        return .{
            .reader = self,
            .offset = offset,
            .end = end,
            .hash = hash,
            .flags = flags,
            .count = count,
        };
    }

    /// Returns the Xorb record at entry `index`
    pub fn xorbAt(self: Reader, index: u32) !XorbInfo {
        const offset = try offsetAfter(self.footer.xorb_info_offset, index, entry_size);
        if (offset >= self.footer.file_lookup_offset) return error.InvalidOffset;
        const hash = try readHash(self.data, offset);
        if (hashing.eql(hash, @splat(0xff))) return error.InvalidRange;
        const count = try readU32(self.data, offset + 36);
        const end = try offsetAfter(offset, try castUsize(@as(u64, count) + 1), entry_size);
        if (end > self.footer.file_lookup_offset - entry_size) return error.InvalidCounts;
        return .{
            .reader = self,
            .offset = offset,
            .hash = hash,
            .count = count,
            .raw_size = try readU32(self.data, offset + 40),
            .serialized_size = try readU32(self.data, offset + 44),
        };
    }
};

fn validRecordSection(bytes: usize) bool {
    // The final bookend does not count towards the u32 record index.
    const max_bytes = (std.math.maxInt(u32) + 1) * entry_size;
    return bytes >= entry_size and bytes <= max_bytes and bytes % entry_size == 0;
}

fn initSequential(data: []const u8, initial_footer: Footer) !Reader {
    var footer = initial_footer;
    var file_entries: u64 = 0;
    var offset: usize = header_size;
    while (true) {
        const header_end = try offsetAfter(offset, 1, entry_size);
        if (header_end > footer.xorb_info_offset) return error.InvalidOffset;
        const hash = try readHash(data, offset);
        if (hashing.eql(hash, @splat(0xff))) {
            if (!std.mem.eql(u8, data[offset..header_end], &bookend)) return error.InvalidShard;
            footer.xorb_info_offset = header_end;
            break;
        }
        const flags = try readU32(data, offset + 32);
        const count = try readU32(data, offset + 36);
        const has_verification: u64 = @intFromBool(flags & verification_flag != 0);
        const has_metadata: u64 = @intFromBool(flags & metadata_extension_flag != 0);
        const following = @as(u64, count) * (1 + has_verification) + has_metadata;
        const end = try offsetAfter(header_end, try castUsize(following), entry_size);
        if (end > footer.xorb_info_offset) return error.InvalidCounts;
        file_entries += following + 1;
        footer.file_count += 1;
        offset = end;
    }

    var xorb_entries: u64 = 0;
    offset = footer.xorb_info_offset;
    while (true) {
        const header_end = try offsetAfter(offset, 1, entry_size);
        if (header_end > footer.file_lookup_offset) return error.InvalidOffset;
        const hash = try readHash(data, offset);
        if (hashing.eql(hash, @splat(0xff))) {
            if (!std.mem.eql(u8, data[offset..header_end], &bookend) or
                header_end != footer.file_lookup_offset) return error.InvalidShard;
            break;
        }
        const count = try readU32(data, offset + 36);
        const end = try offsetAfter(header_end, count, entry_size);
        if (end > footer.file_lookup_offset) return error.InvalidCounts;
        xorb_entries += @as(u64, count) + 1;
        footer.xorb_count += 1;
        footer.chunk_count += count;
        offset = end;
    }
    if (file_entries > std.math.maxInt(u32) or xorb_entries > std.math.maxInt(u32))
        return error.InvalidCounts;
    return .{ .data = data, .footer = footer };
}

fn castUsize(value: u64) !usize {
    return std.math.cast(usize, value) orelse error.InvalidOffset;
}

fn offsetAfter(start: usize, count: usize, stride: usize) !usize {
    const length = std.math.mul(usize, count, stride) catch return error.InvalidOffset;
    return std.math.add(usize, start, length) catch return error.InvalidOffset;
}

fn validateLookupOrder(data: []const u8, start: usize, count: usize, stride: usize) !void {
    if (count < 2) return;
    var previous = try readU64(data, start);
    for (1..count) |index| {
        const current = try readU64(data, start + index * stride);
        if (current < previous) return error.InvalidShard;
        previous = current;
    }
}

/// A file record read through a `Reader`
pub const FileInfo = struct {
    /// Reader the record lives in
    reader: Reader,
    /// Start of the record
    offset: usize,
    /// End of the record
    end: usize,
    /// File ID
    hash: hashing.Hash,
    /// File flags
    flags: u32,
    /// Number of segments
    count: u32,

    /// Returns segment `index`
    pub fn segment(self: FileInfo, index: u32) !Segment {
        if (index >= self.count) return error.InvalidRange;
        const offset = self.offset + entry_size * (@as(usize, index) + 1);
        return .{
            .xorb_hash = try readHash(self.reader.data, offset),
            .xorb_flags = try readU32(self.reader.data, offset + 32),
            .unpacked_segment_bytes = try readU32(self.reader.data, offset + 36),
            .chunk_index_start = try readU32(self.reader.data, offset + 40),
            .chunk_index_end = try readU32(self.reader.data, offset + 44),
        };
    }

    /// Returns the stored verification hash of segment `index`
    pub fn verification(self: FileInfo, index: u32) !hashing.Hash {
        if (self.flags & verification_flag == 0 or index >= self.count) return error.InvalidRange;
        return readHash(
            self.reader.data,
            self.offset + entry_size * ((@as(usize, self.count) + index) + 1),
        );
    }

    /// Returns the stored whole-file SHA-256, or null
    pub fn sha256(self: FileInfo) !?hashing.Hash {
        if (self.flags & metadata_extension_flag == 0) return null;
        return try readHash(self.reader.data, self.end - entry_size);
    }

    /// Copies the record into storage owned by the caller
    pub fn decode(self: FileInfo, allocator: std.mem.Allocator) !File {
        const segments = try allocator.alloc(Segment, self.count);
        errdefer allocator.free(segments);
        for (segments, 0..) |*item, index| item.* = try self.segment(@intCast(index));
        const checks = try allocator.alloc(hashing.Hash, if (self.flags & verification_flag != 0) self.count else 0);
        errdefer allocator.free(checks);
        for (checks, 0..) |*value, index| value.* = try self.verification(@intCast(index));
        return .{
            .hash = self.hash,
            .segments = segments,
            .verification = checks,
            .sha256 = try self.sha256(),
        };
    }
};

/// Iterates over every placement of one chunk hash
pub const ChunkLookup = struct {
    /// Reader the table lives in
    reader: Reader,
    /// Hash being looked up
    hash: hashing.Hash,
    /// Entries not yet returned
    remaining: []const ChunkLocation,

    /// Starts a lookup at the first entry that can match `hash`
    pub fn init(reader: Reader, table: []const ChunkLocation, hash: hashing.Hash) ChunkLookup {
        const i = std.sort.lowerBound(ChunkLocation, table, hashing.truncated(hash), ChunkLocation.compare);
        return .{ .reader = reader, .hash = hash, .remaining = table[i..] };
    }

    /// Returns the next placement, or null when no entry matches
    pub fn next(self: *ChunkLookup) !?ChunkInfo {
        while (self.remaining.len != 0) {
            const entry = self.remaining[0];
            if (entry.prefix() != hashing.truncated(self.hash)) return null;
            self.remaining = self.remaining[1..];
            const object = try self.reader.xorbAt(std.mem.littleToNative(u32, entry.xorb_index_le));
            const index = std.mem.littleToNative(u32, entry.chunk_index_le);
            const chunk = try object.chunk(index);
            if (hashing.eql(chunk.hash, self.hash)) return .{ .object = object, .index = index };
        }
        return null;
    }
};

/// Where one chunk can be found
pub const ChunkInfo = struct {
    /// The Xorb that holds the chunk
    object: XorbInfo,
    /// Chunk index inside that Xorb
    index: u32,
};

/// A Xorb record read through a `Reader`
pub const XorbInfo = struct {
    /// Reader the record lives in
    reader: Reader,
    /// Start of the record
    offset: usize,
    /// Object hash
    hash: hashing.Hash,
    /// Number of chunks
    count: u32,
    /// Total decoded size of every chunk
    raw_size: u32,
    /// Encoded size of the object, or zero when unknown
    serialized_size: u32,

    /// Returns chunk `index`
    pub fn chunk(self: XorbInfo, index: u32) !Chunk {
        if (index >= self.count) return error.InvalidRange;
        const offset = self.offset + entry_size * (@as(usize, index) + 1);
        return .{
            .hash = try readHash(self.reader.data, offset),
            .byte_range_start = try readU32(self.reader.data, offset + 32),
            .unpacked_segment_bytes = try readU32(self.reader.data, offset + 36),
            .flags = try readU32(self.reader.data, offset + 40),
        };
    }

    /// Copies the record into storage owned by the caller
    pub fn decode(self: XorbInfo, allocator: std.mem.Allocator) !Xorb {
        const nodes = try allocator.alloc(hashing.Node, self.count);
        errdefer allocator.free(nodes);
        var flags: []u32 = &.{};
        errdefer allocator.free(flags);
        var offset: u64 = 0;
        for (nodes, 0..) |*node, i| {
            const item = try self.chunk(@intCast(i));
            if (item.byte_range_start != offset) return error.InvalidRange;
            node.* = .{ .hash = item.hash, .size = item.unpacked_segment_bytes };
            if (item.flags != 0 and flags.len == 0) {
                flags = try allocator.alloc(u32, self.count);
                @memset(flags[0..i], 0);
            }
            if (flags.len != 0) flags[i] = item.flags;
            offset += node.size;
        }
        return .{
            .hash = self.hash,
            .flags = try readU32(self.reader.data, self.offset + 32),
            .chunks = nodes,
            .chunk_flags = flags,
            .raw_size = self.raw_size,
            .serialized_size = self.serialized_size,
        };
    }
};

test "complete shard round trip with sorted lookups" {
    const allocator = std.testing.allocator;
    const chunk_hash = hashing.data("chunk");
    const object_hash = hashing.data("object");
    const file_hash = hashing.data("file");
    const chunks = [_]hashing.Node{.{
        .hash = chunk_hash,
        .size = 5,
    }};
    const segments = [_]Segment{.{
        .xorb_hash = object_hash,
        .unpacked_segment_bytes = 5,
        .chunk_index_start = 0,
        .chunk_index_end = 1,
    }};
    const checks = [_]hashing.Hash{hashing.verification(&.{chunk_hash})};
    const bytes = try serialize(allocator, &.{.{
        .hash = file_hash,
        .segments = &segments,
        .verification = &checks,
    }}, &.{.{
        .hash = object_hash,
        .chunks = &chunks,
        .raw_size = 5,
        .serialized_size = 13,
    }});
    defer allocator.free(bytes);
    try std.testing.expectEqual(@as(usize, 48 + 5 * 48 + 2 * 48 + 12 + 12 + 16 + 200), bytes.len);
    const reader = try Reader.init(bytes);
    const info = (try reader.findFile(file_hash)).?;
    const segment = try info.segment(0);
    try std.testing.expectEqual(object_hash, segment.xorb_hash);
    try std.testing.expectEqual(checks[0], try info.verification(0));
    const object = try reader.xorbAt(0);
    try std.testing.expectEqual(chunk_hash, (try object.chunk(0)).hash);
    var lookup = try reader.findChunks(chunk_hash);
    const located = (try lookup.next()).?;
    try std.testing.expectEqual(object_hash, located.object.hash);
    try std.testing.expectEqual(@as(u32, 0), located.index);
    try std.testing.expect((try lookup.next()) == null);
    var missing = try reader.findChunks(hashing.data("missing"));
    try std.testing.expect((try missing.next()) == null);
    try std.testing.expect((try reader.findFile(hashing.data("missing"))) == null);
}

test "decoded Xorbs preserve chunk flags and check stored offsets" {
    const a = std.testing.allocator;
    const object: Xorb = .{
        .hash = hashing.data("object"),
        .chunks = &.{ .{ .hash = hashing.data("a"), .size = 1 }, .{ .hash = hashing.data("bc"), .size = 2 } },
        .chunk_flags = &.{ 0, 7 },
        .raw_size = 3,
        .serialized_size = 19,
    };
    const bytes = try serialize(a, &.{}, &.{object});
    defer a.free(bytes);
    const reader = try Reader.init(bytes);
    const info = try reader.xorbAt(0);
    const decoded = try info.decode(a);
    defer decoded.deinit(a);
    try std.testing.expect(sameXorb(&object, &decoded));
    bytes[info.offset + 2 * entry_size + 32] = 0;
    try std.testing.expectError(error.InvalidRange, info.decode(a));
}

test "identical duplicate xorbs coalesce but conflicting duplicates fail" {
    const allocator = std.testing.allocator;
    const chunks = [_]hashing.Node{.{
        .hash = hashing.data("chunk"),
        .size = 5,
    }};
    const object = Xorb{
        .hash = hashing.data("object"),
        .chunks = &chunks,
        .raw_size = 5,
        .serialized_size = 13,
    };
    var explicit = object;
    explicit.chunk_flags = &.{0};
    const bytes = try serialize(allocator, &.{}, &.{ object, explicit });
    defer allocator.free(bytes);
    const reader = try Reader.init(bytes);
    try std.testing.expectEqual(@as(usize, 1), reader.footer.xorb_count);
    var conflicting = object;
    conflicting.serialized_size += 1;
    try std.testing.expectError(error.InvalidCounts, serialize(
        allocator,
        &.{},
        &.{ object, conflicting },
    ));
}

test "shard rejects malformed counts and offsets" {
    const allocator = std.testing.allocator;
    const bytes = try serialize(allocator, &.{}, &.{});
    defer allocator.free(bytes);
    _ = try Reader.init(bytes);
    bytes[bytes.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidOffset, Reader.init(bytes));
}

test "shard rejects oversized lookup counts without overflowing" {
    const allocator = std.testing.allocator;
    const bytes = try serialize(allocator, &.{}, &.{});
    defer allocator.free(bytes);
    const footer_start = bytes.len - footer_size;
    for ([_]usize{ 32, 48, 64 }) |offset| {
        std.mem.writeInt(u64, bytes[footer_start + offset ..][0..8], std.math.maxInt(u64), .little);
        try std.testing.expectError(error.InvalidCounts, Reader.init(bytes));
    }
}

test "record indices allow a bookend after the last addressable entry" {
    if (@bitSizeOf(usize) <= 32) return error.SkipZigTest;
    const limit = (std.math.maxInt(u32) + 1) * entry_size;
    try std.testing.expect(validRecordSection(limit));
    try std.testing.expect(!validRecordSection(limit + entry_size));
}

test "indexed records end before their bookends" {
    const a = std.testing.allocator;
    const id = hashing.data("file");
    const bytes = try serialize(a, &.{.{ .hash = id, .segments = &.{} }}, &.{});
    defer a.free(bytes);
    const reader = try Reader.init(bytes);
    const end = reader.footer.xorb_info_offset;
    bytes[end - 1] ^= 1;
    try std.testing.expectError(error.InvalidShard, Reader.init(bytes));
    bytes[end - 1] ^= 1;
    std.mem.writeInt(u32, bytes[header_size + 36 ..][0..4], 1, .little);
    try std.testing.expectError(error.InvalidCounts, reader.findFile(id));
    try std.testing.expectError(error.InvalidRange, serialize(a, &.{.{
        .hash = @splat(0xff),
        .segments = &.{},
    }}, &.{}));
}

test "empty files inherit shard verification and need no placeholder entries" {
    const a = std.testing.allocator;
    const empty = File{ .hash = hashing.zero, .segments = &.{} };
    const id = hashing.data("file");
    const segment = Segment{
        .xorb_hash = hashing.data("xorb"),
        .unpacked_segment_bytes = 4,
        .chunk_index_start = 0,
        .chunk_index_end = 1,
    };
    for ([_]bool{ true, false }) |verified| {
        const file = File{
            .hash = id,
            .segments = &.{segment},
            .verification = if (verified) &.{hashing.verification(&.{id})} else &.{},
        };
        const bytes = try serialize(a, &.{ empty, file }, &.{});
        defer a.free(bytes);
        const reader = try Reader.init(bytes);
        for ([_]hashing.Hash{ hashing.zero, id }) |hash| {
            const info = (try reader.findFile(hash)).?;
            try std.testing.expectEqual(verified, info.flags & verification_flag != 0);
        }
        try std.testing.expectEqual(0, (try reader.findFile(hashing.zero)).?.count);
    }
    const bytes = try serialize(a, &.{empty}, &.{});
    defer a.free(bytes);
    const reader = try Reader.init(bytes);
    try std.testing.expectEqual(verification_flag, (try reader.findFile(hashing.zero)).?.flags);
    try std.testing.expectEqual(header_size + 3 * entry_size, reader.footer.file_lookup_offset);
}
