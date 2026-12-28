//! LZ4 frames for Xorb chunks. The encoder emits independent blocks of up to 64 KiB.

const std = @import("std");

const magic: u32 = 0x184d2204;
const block_size = 64 * 1024;
const last_literals = 5;
const match_end_padding = 12;

/// Size of the frame header, block header and trailer before compressed data.
pub const overhead = 15 + 4 + 8;

/// Errors a frame can report
pub const Error = error{
    InvalidFrame,
    UnsupportedFrame,
    ChecksumMismatch,
    InvalidSize,
};

fn checksum(data: []const u8) u32 {
    return std.hash.XxHash32.hash(0, data);
}

fn lenSize(n: usize) usize {
    return if (n >= 15) (n - 15) / 255 + 1 else 0;
}

fn writeLen(dst: []u8, pos: *usize, n: usize) void {
    const end = pos.* + n / 255;
    @memset(dst[pos.*..end], 255);
    dst[end] = @intCast(n % 255);
    pos.* = end + 1;
}

fn writeSeq(
    dst: []u8,
    pos: *usize,
    lits: []const u8,
    match: ?struct { offset: usize, len: usize },
) bool {
    const match_len = if (match) |m| m.len - 4 else 0;
    const needed = 1 + lenSize(lits.len) + lits.len +
        if (match != null) 2 + lenSize(match_len) else 0;
    if (pos.* + needed >= dst.len) return false;

    const lit_token: u8 = @intCast(@min(lits.len, 15));
    const match_token: u8 = @intCast(@min(match_len, 15));
    dst[pos.*] = (lit_token << 4) | match_token;
    pos.* += 1;
    if (lits.len >= 15) writeLen(dst, pos, lits.len - 15);
    @memcpy(dst[pos.*..][0..lits.len], lits);
    pos.* += lits.len;
    if (match) |m| {
        std.mem.writeInt(u16, dst[pos.*..][0..2], @intCast(m.offset), .little);
        pos.* += 2;
        if (match_len >= 15) writeLen(dst, pos, match_len - 15);
    }
    return true;
}

fn readLen(src: []const u8, pos: *usize, initial: usize) !usize {
    if (initial != 15) return initial;
    var len = initial;
    while (true) {
        if (pos.* >= src.len) return error.InvalidFrame;
        const byte = src[pos.*];
        pos.* += 1;
        len = std.math.add(usize, len, byte) catch return error.InvalidFrame;
        if (byte != 255) return len;
    }
}

/// Reusable match table. Use one per encoder.
pub const Scratch = struct {
    /// Position of the last match for each hash slot
    table: [1 << 13]u16 = undefined,
};

/// Expects `dst.len == input.len`. Returns null unless the block shrinks.
fn encodeBlock(scratch: *Scratch, input: []const u8, dst: []u8) ?usize {
    std.debug.assert(input.len <= block_size);
    std.debug.assert(dst.len == input.len);
    // Every empty slot can point at the first word. Start at byte one so
    // every candidate precedes pos and a single word comparison suffices.
    @memset(&scratch.table, 0);

    var out_pos: usize = 0;
    var anchor: usize = 0;
    var pos: usize = 1;
    while (pos + match_end_padding <= input.len) {
        const word = std.mem.readInt(u32, input[pos..][0..4], .little);
        const slot: usize = @intCast((word *% 2654435761) >> 19);
        var prev: usize = scratch.table[slot];
        scratch.table[slot] = @intCast(pos);
        if (word == std.math.rotl(u32, word, 8) and input[pos - 1] == input[pos])
            prev = pos - 1;
        if (std.mem.readInt(u32, input[prev..][0..4], .little) != word) {
            pos += 1 + ((pos - anchor) >> 6);
            continue;
        }
        while (pos > anchor and prev != 0 and input[prev - 1] == input[pos - 1]) {
            pos -= 1;
            prev -= 1;
        }

        const limit = input.len - last_literals;
        var len: usize = 4;
        const Block = @Vector(32, u8);
        while (pos + len + 32 <= limit) : (len += 32) {
            const a: Block = input[pos + len ..][0..32].*;
            const b: Block = input[prev + len ..][0..32].*;
            if (@reduce(.Or, a != b)) break;
        }
        while (pos + len < limit and input[prev + len] == input[pos + len]) : (len += 1) {}
        if (!writeSeq(dst, &out_pos, input[anchor..pos], .{
            .offset = pos - prev,
            .len = len,
        })) return null;
        pos += len;
        anchor = pos;
    }
    if (!writeSeq(dst, &out_pos, input[anchor..], null)) return null;
    return out_pos;
}

fn decodeBlock(
    src: []const u8,
    dst: []u8,
    dst_pos: *usize,
    history: usize,
    separate_buffers: bool,
) !void {
    var pos: usize = 0;
    var out = dst_pos.*;
    defer dst_pos.* = out;

    while (pos < src.len) {
        const token = src[pos];
        pos += 1;

        const literal_code: usize = token >> 4;
        const match_code: usize = token & 0x0f;
        if (separate_buffers and literal_code < 15 and match_code <= 12 and
            src.len - pos >= 16 and dst.len - out >= 32)
        {
            // Three zero tokens encode consecutive four-byte matches.
            if (token | src[pos + 2] | src[pos + 5] == 0) {
                var offsets: [3]usize = undefined;
                inline for (&offsets, 0..) |*v, i| v.* = std.mem.readInt(u16, src[pos + 3 * i ..][0..2], .little);
                var valid = true;
                inline for (offsets, 0..) |d, i| valid = valid and d >= 4 and d <= out - history + 4 * i;
                if (valid) {
                    inline for (offsets, 0..) |d, i| {
                        const at = out + 4 * i;
                        @memcpy(dst[at..][0..4], dst[at - d ..][0..4]);
                    }
                    pos += 8;
                    out += 12;
                    continue;
                }
            }

            const match_start = out + literal_code;
            const offset = std.mem.readInt(u16, src[pos + literal_code ..][0..2], .little);
            if (offset >= 16 and offset <= match_start - history) {
                @memcpy(dst[out..][0..16], src[pos..][0..16]);
                @memcpy(dst[match_start..][0..16], dst[match_start - offset ..][0..16]);
                pos += literal_code + 2;
                out = match_start + match_code + 4;
                continue;
            }
        }

        const lit_len = try readLen(src, &pos, literal_code);
        const too_long = lit_len > src.len - pos or
            lit_len > dst.len - out;
        if (too_long) {
            return error.InvalidFrame;
        }
        @memmove(dst[out..][0..lit_len], src[pos..][0..lit_len]);
        pos += lit_len;
        out += lit_len;
        if (pos == src.len) {
            if (match_code != 0) return error.InvalidFrame;
            return;
        }
        if (src.len - pos < 2) return error.InvalidFrame;

        const offset = std.mem.readInt(u16, src[pos..][0..2], .little);
        pos += 2;
        if (offset == 0 or offset > out - history) return error.InvalidFrame;
        const short_len = try readLen(src, &pos, match_code);
        const match_len = std.math.add(usize, short_len, 4) catch
            return error.InvalidFrame;
        if (match_len > dst.len - out) return error.InvalidFrame;

        if (offset >= match_len) {
            @memcpy(dst[out..][0..match_len], dst[out - offset ..][0..match_len]);
        } else if (offset == 1) {
            @memset(dst[out..][0..match_len], dst[out - 1]);
        } else {
            @memcpy(dst[out..][0..offset], dst[out - offset ..][0..offset]);
            var copied: usize = offset;
            while (copied < match_len) {
                const n = @min(copied, match_len - copied);
                @memcpy(dst[out + copied ..][0..n], dst[out..][0..n]);
                copied += n;
            }
        }
        out += match_len;
    }
}

/// Decodes a frame into a new buffer of `expected_size` bytes
pub fn decompress(
    allocator: std.mem.Allocator,
    input: []const u8,
    expected_size: usize,
) (Error || std.mem.Allocator.Error)![]u8 {
    const output = try allocator.alloc(u8, expected_size);
    errdefer allocator.free(output);
    try decompressInto(input, output);
    return output;
}

/// Decodes a frame into `output`, whose length must match the frame size.
/// For in-place decoding, writes must preserve every unread byte of the frame.
pub fn decompressInto(input: []const u8, output: []u8) Error!void {
    const expected_size = output.len;
    if (input.len < 7 or std.mem.readInt(u32, input[0..4], .little) != magic)
        return error.InvalidFrame;
    const flags = input[4];
    const descriptor = input[5];
    if (flags >> 6 != 1 or flags & 0x02 != 0 or descriptor & 0x8f != 0)
        return error.UnsupportedFrame;
    const block_code = (descriptor >> 4) & 0x07;
    if (block_code < 4) return error.UnsupportedFrame;
    const maximum_block_size: usize = @as(usize, 64 * 1024) << @intCast(2 * (block_code - 4));

    const has_content_size = flags & 0x08 != 0;
    const has_dictionary = flags & 0x01 != 0;
    if (has_dictionary) return error.UnsupportedFrame;
    const descriptor_length: usize = 2 + @as(usize, if (has_content_size) 8 else 0);
    if (input.len < 4 + descriptor_length + 1) return error.InvalidFrame;
    if (@as(u8, @truncate(checksum(input[4 .. 4 + descriptor_length]) >> 8)) !=
        input[4 + descriptor_length]) return error.ChecksumMismatch;

    if (has_content_size) {
        const declared_size = std.mem.readInt(u64, input[6..14], .little);
        if (declared_size != expected_size) return error.InvalidSize;
    }

    const src_addr = @intFromPtr(input.ptr);
    const dst_addr = @intFromPtr(output.ptr);
    const separate_buffers = if (src_addr <= dst_addr)
        dst_addr - src_addr >= input.len
    else
        src_addr - dst_addr >= output.len;

    var output_position: usize = 0;
    var position: usize = 4 + descriptor_length + 1;
    const independent = flags & 0x20 != 0;
    const has_block_checksum = flags & 0x10 != 0;
    const has_content_checksum = flags & 0x04 != 0;

    while (true) {
        if (position > input.len or input.len - position < 4) return error.InvalidFrame;
        const block_header = std.mem.readInt(u32, input[position..][0..4], .little);
        position += 4;
        if (block_header == 0) break;
        const size: usize = block_header & 0x7fffffff;
        if (size > maximum_block_size or size > input.len - position) return error.InvalidFrame;
        const block = input[position..][0..size];
        position += size;
        if (has_block_checksum) {
            if (position > input.len or input.len - position < 4) return error.InvalidFrame;
            const expected = std.mem.readInt(u32, input[position..][0..4], .little);
            position += 4;
            if (checksum(block) != expected) return error.ChecksumMismatch;
        }

        const history_start = if (independent) output_position else 0;
        if (block_header & 0x80000000 != 0) {
            if (size > output.len - output_position) return error.InvalidSize;
            @memmove(output[output_position..][0..size], block);
            output_position += size;
        } else {
            const limit = output_position + @min(maximum_block_size, output.len - output_position);
            try decodeBlock(block, output[0..limit], &output_position, history_start, separate_buffers);
        }
    }

    if (has_content_checksum) {
        if (position > input.len or input.len - position < 4) return error.InvalidFrame;
        const expected = std.mem.readInt(u32, input[position..][0..4], .little);
        position += 4;
        if (checksum(output[0..output_position]) != expected) return error.ChecksumMismatch;
    }
    if (position != input.len or output_position != output.len) return error.InvalidSize;
}

/// Encodes `input` as one frame and appends it to `output`
pub fn compressInto(
    allocator: std.mem.Allocator,
    input: []const u8,
    output: *std.ArrayList(u8),
    scratch: *Scratch,
) !void {
    _ = try appendFrame(allocator, input, output, scratch, false);
}

/// Appends a frame only if it is smaller than the input. Otherwise leaves `output`
/// unchanged.
pub fn compressIfSmaller(
    allocator: std.mem.Allocator,
    input: []const u8,
    output: *std.ArrayList(u8),
    scratch: *Scratch,
) !bool {
    return appendFrame(allocator, input, output, scratch, true);
}

/// Maximum room used while encoding one frame, including raw blocks.
pub fn frameBound(size: usize) usize {
    const blocks = (size + block_size - 1) / block_size;
    return 15 + size + blocks * 4 + 8;
}

fn appendFrame(
    allocator: std.mem.Allocator,
    input: []const u8,
    output: *std.ArrayList(u8),
    scratch: *Scratch,
    comptime smaller_only: bool,
) !bool {
    const frame_start = output.items.len;
    errdefer output.shrinkRetainingCapacity(frame_start);
    if (smaller_only and input.len <= overhead) return false;
    try output.ensureUnusedCapacity(allocator, frameBound(input.len));

    var header: [15]u8 = undefined;
    std.mem.writeInt(u32, header[0..4], magic, .little);
    header[4] = 0x6c;
    header[5] = 0x40;
    std.mem.writeInt(u64, header[6..14], input.len, .little);
    header[14] = @truncate(checksum(header[4..14]) >> 8);
    output.appendSliceAssumeCapacity(&header);

    // A raw first block may belong to a frame we discard. Copy it
    // only once we know the frame is smaller than the input.
    var raw_start: ?usize = null;
    var pos: usize = 0;
    while (pos < input.len) {
        const size = @min(block_size, input.len - pos);
        const block = input[pos..][0..size];
        output.items.len += 4;
        const payload_pos = output.items.len;
        output.items.len += size;
        const dst = output.items[payload_pos..][0..size];

        if (encodeBlock(scratch, block, dst)) |encoded_size| {
            output.items.len = payload_pos + encoded_size;
            std.mem.writeInt(
                u32,
                output.items[payload_pos - 4 ..][0..4],
                @intCast(encoded_size),
                .little,
            );
        } else {
            if (smaller_only and output.items.len - frame_start + 8 >= input.len) {
                output.shrinkRetainingCapacity(frame_start);
                return false;
            }
            if (smaller_only and pos == 0) raw_start = payload_pos else @memcpy(dst, block);
            std.mem.writeInt(
                u32,
                output.items[payload_pos - 4 ..][0..4],
                @as(u32, @intCast(size)) | 0x80000000,
                .little,
            );
        }
        pos += size;
    }

    if (smaller_only and output.items.len - frame_start + 8 >= input.len) {
        output.shrinkRetainingCapacity(frame_start);
        return false;
    }
    // A partial raw first block would have failed the size check above.
    if (raw_start) |start| @memcpy(output.items[start..][0..block_size], input[0..block_size]);
    var trailer: [8]u8 = @splat(0);
    std.mem.writeInt(u32, trailer[4..8], checksum(input), .little);
    output.appendSliceAssumeCapacity(&trailer);
    return true;
}

/// Encodes `input` into a new frame owned by the caller
pub fn compress(allocator: std.mem.Allocator, input: []const u8) ![]u8 {
    var output: std.ArrayList(u8) = .empty;
    errdefer output.deinit(allocator);
    const scratch = try allocator.create(Scratch);
    defer allocator.destroy(scratch);
    try compressInto(allocator, input, &output, scratch);
    return output.toOwnedSlice(allocator);
}

test "encoder catches a repeated byte immediately after a match" {
    const input = "abcz_abczzzzzzzz12345";
    var scratch: Scratch = .{};
    var encoded: [input.len]u8 = undefined;
    const n = encodeBlock(&scratch, input, &encoded) orelse return error.TestUnexpectedResult;
    try std.testing.expect(n <= 17);
    var decoded: [input.len]u8 = undefined;
    var out: usize = 0;
    try decodeBlock(encoded[0..n], &decoded, &out, 0, true);
    try std.testing.expectEqualStrings(input, decoded[0..out]);
}

test "consecutive matches can use earlier copies but cannot cross the history limit" {
    const t = std.testing;
    const tail = "abcdefghijklmnopqrst";
    var src = ("\x00\x04\x00\x00\x08\x00\x00\x04\x00\xf0\x05" ++ tail).*;
    var dst: [40]u8 = undefined;
    dst[0..8].* = "pastabcd".*;
    var out: usize = 8;
    try decodeBlock(&src, &dst, &out, 4, true);
    try t.expectEqualStrings("pastabcdabcdabcdabcd" ++ tail, dst[0..out]);

    // The second match reaches one byte before the allowed history.
    src[4] = 9;
    out = 8;
    try t.expectError(error.InvalidFrame, decodeBlock(&src, &dst, &out, 4, true));
    src[4] = 1;
    out = 8;
    try decodeBlock(&src, &dst, &out, 4, true);
    try t.expectEqualStrings("pastabcdabcddddddddd" ++ tail, dst[0..out]);
}

test "short copies preserve unread tokens in shared decode storage" {
    const prefix = "abcdefghijklmnop";
    const digits = "0123456789ab";
    const tail = "hello world";
    const expected = prefix ++ prefix ++ prefix ++ "qbcde" ++ digits ++ "bbbb" ++ tail;

    var storage: [95]u8 = undefined;
    const frame = storage[28..];
    @memcpy(frame[0..7], "\x04\x22\x4d\x18\x60\x40\x82");
    const block = frame[11..];
    var len: usize = 0;
    try std.testing.expect(writeSeq(block, &len, prefix, .{ .offset = 16, .len = 32 }));
    try std.testing.expect(writeSeq(block, &len, "q", .{ .offset = 16, .len = 4 }));
    try std.testing.expect(writeSeq(block, &len, digits, .{ .offset = 1, .len = 4 }));
    try std.testing.expect(writeSeq(block, &len, tail, null));
    std.mem.writeInt(u32, frame[7..11], @intCast(len), .little);
    @memset(block[len..][0..4], 0);

    const output = storage[0..expected.len];
    try decompressInto(frame[0 .. 11 + len + 4], output);
    try std.testing.expectEqualStrings(expected, output);
}

test "block decoder handles non-overlapping and repeating matches" {
    const allocator = std.testing.allocator;
    var prefix: [128]u8 = undefined;
    for (&prefix, 0..) |*byte, index| byte.* = @truncate(index *% 73 +% 11);
    for ([_]usize{ 1, 2, 3, 4, 7, 16, 64, 128 }) |offset| {
        for ([_]usize{ 4, 5, 15, 16, 19, 20, 64, 255, 273, 274, 275, 529, 1024 }) |match_length| {
            var encoded_buf: [256]u8 = undefined;
            var encoded_len: usize = 0;
            try std.testing.expect(writeSeq(&encoded_buf, &encoded_len, prefix[0..offset], .{
                .offset = offset,
                .len = match_length,
            }));

            const expected = try allocator.alloc(u8, offset + match_length);
            defer allocator.free(expected);
            @memcpy(expected[0..offset], prefix[0..offset]);
            for (offset..expected.len) |index| expected[index] = expected[index - offset];

            const decoded = try allocator.alloc(u8, expected.len);
            defer allocator.free(decoded);
            var decoded_length: usize = 0;
            try decodeBlock(encoded_buf[0..encoded_len], decoded, &decoded_length, 0, true);
            try std.testing.expectEqual(decoded.len, decoded_length);
            try std.testing.expectEqualSlices(u8, expected, decoded);

            const padded = try allocator.alloc(u8, expected.len + 16);
            defer allocator.free(padded);
            decoded_length = 0;
            try decodeBlock(encoded_buf[0..encoded_len], padded, &decoded_length, 0, true);
            try std.testing.expectEqualSlices(u8, expected, padded[0..decoded_length]);
        }
    }
}

test "LZ4 round trips and compresses repeated data" {
    const allocator = std.testing.allocator;
    const phrase = "the quick brown fox jumps over the lazy dog; ";
    var original: [phrase.len * 3000]u8 = undefined;
    for (0..3000) |i| @memcpy(original[i * phrase.len ..][0..phrase.len], phrase);
    const encoded = try compress(allocator, &original);
    defer allocator.free(encoded);
    try std.testing.expect(encoded.len < original.len / 2);
    const decoded = try decompress(allocator, encoded, original.len);
    defer allocator.free(decoded);
    try std.testing.expectEqualStrings(&original, decoded);
    const direct = try allocator.alloc(u8, original.len);
    defer allocator.free(direct);
    try decompressInto(encoded, direct);
    try std.testing.expectEqualSlices(u8, &original, direct);
}

test "LZ4 round trips many sizes and incompressible blocks" {
    const allocator = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(42);
    for ([_]usize{ 0, 1, 15, 16, 255, 4096, 65535, 65536, 65537, 200000 }) |size| {
        const original = try allocator.alloc(u8, size);
        defer allocator.free(original);
        prng.random().bytes(original);
        const encoded = try compress(allocator, original);
        defer allocator.free(encoded);
        const decoded = try decompress(allocator, encoded, size);
        defer allocator.free(decoded);
        try std.testing.expectEqualSlices(u8, original, decoded);
    }
}

test "every truncated frame is rejected without reading out of bounds" {
    const allocator = std.testing.allocator;
    const encoded = try compress(allocator, "hello hello hello hello");
    defer allocator.free(encoded);
    for (0..encoded.len) |length| {
        if (decompress(allocator, encoded[0..length], 23)) |decoded| {
            allocator.free(decoded);
            return error.TestUnexpectedResult;
        } else |_| {}
    }
    const raw = [_]u8{
        0x04, 0x22, 0x4d, 0x18, 0x60, 0x40, 0x82,
        1,    0,    0,    0,    0x01, 0,    0,
        0,    0,
    };
    try std.testing.expectError(error.InvalidFrame, decompress(allocator, &raw, 0));
}

test "LZ4 validates the content checksum only on decoded output" {
    const allocator = std.testing.allocator;
    const encoded = try compress(allocator, "a");
    defer allocator.free(encoded);

    const frame = try allocator.alloc(u8, encoded.len - 8);
    defer allocator.free(frame);
    @memcpy(frame[0..6], encoded[0..6]);
    frame[4] &= ~@as(u8, 0x08);
    frame[6] = @truncate(checksum(frame[4..6]) >> 8);
    @memcpy(frame[7..], encoded[15..]);

    var output: [2]u8 = @splat(0xff);
    try std.testing.expectError(error.InvalidSize, decompressInto(frame, &output));
}

test "LZ4 rejects corruption and wrong output size" {
    const allocator = std.testing.allocator;
    const encoded = try compress(allocator, "hello hello hello hello");
    defer allocator.free(encoded);
    try std.testing.expectError(error.InvalidSize, decompress(allocator, encoded, 2));
    encoded[encoded.len - 1] ^= 1;
    try std.testing.expectError(error.ChecksumMismatch, decompress(allocator, encoded, 23));
}

test "block descriptors allow the standard sizes and bound decoded blocks" {
    const a = std.testing.allocator;
    for (4..8) |code| {
        const size = @as(usize, 64 << 10) << @intCast(2 * (code - 4));
        const frame = try a.alloc(u8, 7 + 4 + size + 4);
        defer a.free(frame);
        frame[0..7].* = "\x04\x22\x4d\x18\x60\x40\x00".*;
        frame[5] = @intCast(code << 4);
        frame[6] = @truncate(checksum(frame[4..6]) >> 8);
        std.mem.writeInt(u32, frame[7..11], @as(u32, @intCast(size)) | 0x80000000, .little);
        @memset(frame[11..][0..size], 42);
        @memset(frame[11 + size ..], 0);
        const out = try decompress(a, frame, size);
        defer a.free(out);
        try std.testing.expectEqualSlices(u8, frame[11..][0..size], out);
        try decompressInto(frame, frame[0..size]);
        try std.testing.expectEqualSlices(u8, out, frame[0..size]);
    }

    const size = block_size + 1;
    var encoded: [512]u8 = undefined;
    encoded[0..7].* = "\x04\x22\x4d\x18\x60\x40\x82".*;
    var n: usize = 11;
    try std.testing.expect(writeSeq(&encoded, &n, "z", .{ .offset = 1, .len = size - 6 }));
    try std.testing.expect(writeSeq(&encoded, &n, "zzzzz", null));
    std.mem.writeInt(u32, encoded[7..11], @intCast(n - 11), .little);
    @memset(encoded[n..][0..4], 0);
    try std.testing.expectError(error.InvalidFrame, decompress(a, encoded[0 .. n + 4], size));
}

test "a raw first block survives only when the complete frame shrinks" {
    const a = std.testing.allocator;
    const input = try a.alloc(u8, 2 * block_size);
    defer a.free(input);
    var random = std.Random.DefaultPrng.init(19);
    random.random().bytes(input);
    var scratch: Scratch = .{};
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    try out.append(a, 42);
    try std.testing.expect(!try compressIfSmaller(a, input, &out, &scratch));
    try std.testing.expectEqualSlices(u8, &.{42}, out.items);
    @memset(input[block_size..], 0);
    try std.testing.expect(try compressIfSmaller(a, input, &out, &scratch));
    const frame = out.items[1..];
    try std.testing.expectEqual(0x80000000 | block_size, std.mem.readInt(u32, frame[15..19], .little));
    const decoded = try decompress(a, frame, input.len);
    defer a.free(decoded);
    try std.testing.expectEqualSlices(u8, input, decoded);
}
