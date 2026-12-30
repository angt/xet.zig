//! LZ4 frames for Xorb chunks. The encoder emits independent blocks of up to 64 KiB.

const std = @import("std");

const magic: u32 = 0x184d2204;
const block_size = 64 * 1024;
const last_literals = 5;
const match_end_padding = 12;

// Xorb headers already carry the decoded size. Emit independent 64 KiB
// blocks, with the mandatory descriptor checksum and no optional fields.
const frame_header = "\x04\x22\x4d\x18\x60\x40\x82";
const end_mark = "\x00\x00\x00\x00";

/// Fixed overhead of a single-block frame.
pub const overhead = frame_header.len + 4 + end_mark.len;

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
        // Long runs and long literal strings use one 0xff per 255 bytes.
        if (src.len - pos.* >= 8 and std.mem.readInt(u64, src[pos.*..][0..8], .little) == std.math.maxInt(u64)) {
            len = std.math.add(usize, len, 8 * 255) catch return error.InvalidFrame;
            pos.* += 8;
            continue;
        }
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

// Update in order. Never insert the second position if the first matches.
inline fn probe(scratch: *Scratch, input: []const u8, pos: usize) ?usize {
    const word = std.mem.readInt(u32, input[pos..][0..4], .little);
    const slot = (word *% 2654435761) >> 19;
    var prev: usize = scratch.table[slot];
    scratch.table[slot] = @intCast(pos);
    if (word == std.math.rotl(u32, word, 8) and input[pos - 1] == @as(u8, @truncate(word)))
        prev = pos - 1;
    return if (std.mem.readInt(u32, input[prev..][0..4], .little) == word) prev else null;
}

inline fn equalPrefix8(input: []const u8, a: usize, b: usize) usize {
    const x = std.mem.readInt(u64, input[a..][0..8], .little);
    const y = std.mem.readInt(u64, input[b..][0..8], .little);
    return @ctz(x ^ y) / 8;
}

fn extendMatch(input: []const u8, pos: usize, prev: usize) usize {
    const limit = input.len - last_literals - pos;
    var len: usize = 4;
    // The first four bytes already matched. Most matches end in these two words.
    if (limit >= 20) {
        inline for (0..2) |_| {
            const n = equalPrefix8(input, pos + len, prev + len);
            len += n;
            if (n != 8) return len;
        }
    }
    const V = @Vector(16, u8);
    while (len + 64 <= limit) : (len += 64) {
        var changed: V = @splat(0);
        inline for (0..4) |j| {
            const at = len + j * 16;
            const x: V = input[pos + at ..][0..16].*;
            const y: V = input[prev + at ..][0..16].*;
            changed |= x ^ y;
        }
        if (@reduce(.Max, changed) != 0) break;
    }
    while (len + 8 <= limit) : (len += 8) {
        const n = equalPrefix8(input, pos + len, prev + len);
        if (n != 8) return len + n;
    }
    while (len < limit and input[pos + len] == input[prev + len]) : (len += 1) {}
    return len;
}

// Only the count is needed. NEON can sum equality lanes directly,
// whereas x86 has efficient comparison masks and a scalar population count.
inline fn clustered(sample: *const [65]u8) bool {
    const V = @Vector(64, u8);
    const x: V = sample[0..64].*;
    const y: V = sample[1..65].*;
    if (@import("builtin").cpu.arch.isX86())
        return @popCount(@as(u64, @bitCast(x == y))) >= 3;
    const Lane = @Vector(16, u8);
    var counts: Lane = @splat(0);
    inline for (0..4) |j| {
        const a: Lane = sample[j * 16 ..][0..16].*;
        const b: Lane = sample[j * 16 + 1 ..][0..16].*;
        counts -%= @select(u8, a == b, @as(Lane, @splat(255)), @as(Lane, @splat(0)));
    }
    return @reduce(.Add, counts) >= 3;
}

// Build a bit set of matching positions before emitting any sequences.
// A hit can span other candidates. Save each reference before updating
// the table so every selected offset points strictly into the past.
fn candidates(scratch: *Scratch, input: []const u8, start: usize, refs: *[64]u64) u64 {
    var hits: u64 = 0;
    var i: usize = 0;
    while (i < 64) : (i += 4) {
        var bits: u64 = 0;
        // Probe three positions per word. Hash five bytes to favor longer
        // matches in the low-entropy planes, then check the legal minimum.
        inline for (0..3) |j| {
            const pos = start + i + j;
            const word = std.mem.readInt(u64, input[pos..][0..8], .little);
            const slot: usize = @intCast(((word << 24) *% 0x9e3779b185ebca87) >> 51);
            const prev = scratch.table[slot];
            scratch.table[slot] = @intCast(pos);
            // For a hit the low four bytes of diff are zero. Put the
            // reference there and retain the next four comparison bytes.
            // Misses are never read, so they need no mask or branch.
            const diff = word ^ std.mem.readInt(u64, input[prev..][0..8], .little);
            refs[i + j] = diff | prev;
            const match = @as(u32, @truncate(diff)) == 0;
            bits |= @as(u64, @intFromBool(match)) << j;
        }
        hits |= bits << @intCast(i);
    }
    return hits;
}

// Keep the literal and match extensions out of the short sequence loop.
noinline fn writeExtended(
    input: []const u8,
    dst: []u8,
    anchor: usize,
    pos: usize,
    prev: usize,
    out: usize,
    prefix: usize,
) ?struct { len: usize, end: usize } {
    // extendMatch skips four already matched bytes. We know eight.
    const len = if (prefix == 8) 4 + extendMatch(input, pos + 4, prev + 4) else prefix;
    var end = out;
    if (!writeSeq(dst, &end, input[anchor..pos], .{ .offset = pos - prev, .len = len })) return null;
    return .{ .len = len, .end = end };
}

noinline fn encodeGrouped(noalias scratch: *Scratch, noalias input: []const u8, noalias dst: []u8) ?usize {
    @memset(&scratch.table, 0);
    var out: usize = 0;
    var anchor: usize = 0;
    var i: usize = 0;
    // Keep enough input for the speculative literal copy, one word
    // after a four-byte match and the five required last literals.
    while (i + 64 + 17 <= input.len) : (i += 64) {
        const start = i + 1;
        if (start + 64 <= anchor) continue;
        // A sparse run of equal neighbors usually marks a noisy plane.
        if (start >= anchor + 48 and !clustered(input[start..][0..65])) continue;

        var refs: [64]u64 = undefined;
        const hits = candidates(scratch, input, start, &refs);
        var cursor = anchor -| start;
        while (cursor < 64) {
            const remaining = hits >> @intCast(cursor);
            if (remaining == 0) break;
            const at = cursor + @as(usize, @ctz(remaining));
            const pos = start + at;
            const prev: usize = @as(u32, @truncate(refs[at]));
            const tail: u32 = @intCast(refs[at] >> 32);
            const prefix = 4 + @as(usize, @ctz(tail)) / 8;
            const n = pos - anchor;
            var len: usize = undefined;
            if (n < 15 and prefix < 8 and out + 19 <= dst.len) {
                @branchHint(.likely);
                dst[out] = @intCast((n << 4) | (prefix - 4));
                @memcpy(dst[out + 1 ..][0..16], input[anchor..][0..16]);
                std.mem.writeInt(u16, dst[out + 1 + n ..][0..2], @intCast(pos - prev), .little);
                out += n + 3;
                len = prefix;
            } else {
                const seq = writeExtended(input, dst, anchor, pos, prev, out, prefix) orelse return null;
                out = seq.end;
                len = seq.len;
            }
            cursor = at + len;
            anchor = start + cursor;
        }
    }
    if (!writeSeq(dst, &out, input[anchor..], null)) return null;
    return out;
}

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
    search: while (pos + match_end_padding <= input.len) {
        // Until 64 literals, the next probe is exactly one byte away.
        // A pair can skip the step calculation when both probes fit.
        var prev: usize = found: {
            if (pos - anchor < 63 and pos + match_end_padding < input.len) {
                if (probe(scratch, input, pos)) |hit| break :found hit;
                pos += 1;
                if (probe(scratch, input, pos)) |hit| break :found hit;
                pos += 1;
                continue;
            }
            // Once skipping starts, stay here until a match or the block tail.
            while (true) {
                if (probe(scratch, input, pos)) |hit| break :found hit;
                pos += 1 + ((pos - anchor) >> 6);
                if (pos + match_end_padding > input.len) break :search;
            }
        };
        var len = extendMatch(input, pos, prev);
        while (pos > anchor and prev != 0 and input[prev - 1] == input[pos - 1]) {
            pos -= 1;
            prev -= 1;
            len += 1;
        }

        // A search always has at least 12 input bytes left. Copy one word
        // inside the reserved output, then overwrite any surplus literals.
        const literals = pos - anchor;
        if (literals <= 8 and len <= 18 and out_pos + 11 <= dst.len) {
            dst[out_pos] = @intCast((literals << 4) | (len - 4));
            @memcpy(dst[out_pos + 1 ..][0..8], input[anchor..][0..8]);
            std.mem.writeInt(u16, dst[out_pos + 1 + literals ..][0..2], @intCast(pos - prev), .little);
            out_pos += literals + 3;
        } else if (!writeSeq(dst, &out_pos, input[anchor..pos], .{ .offset = pos - prev, .len = len })) return null;
        pos += len;
        anchor = pos;
    }
    if (!writeSeq(dst, &out_pos, input[anchor..], null)) return null;
    return out_pos;
}

// Keep frame parsing and checksum state out of the token loop.
noinline fn decodeBlock(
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
        // Fixed-width copies may run past the logical end of a sequence,
        // never past either buffer. Only commit the cursors for a complete
        // sequence. The exact path below handles tails and overlapping buffers.
        // We allow either a literal extension or a match extension here.
        const literal_limit = 32;
        const max_match = 3 * 16;
        // Token, one length byte, literals, offset, and the next token.
        const read_limit = literal_limit + 5;
        const write_limit = @max(14 + max_match, literal_limit + 16);
        if (separate_buffers and src.len - pos >= read_limit and dst.len - out >= write_limit) {
            const input_last = @intFromPtr(src.ptr + (src.len - read_limit));
            const output_last = @intFromPtr(dst.ptr + (dst.len - write_limit));
            const base = @intFromPtr(dst.ptr + history);
            var ip = src.ptr + pos;
            var op = dst.ptr + out;
            var code: usize = ip[0];
            while (@intFromPtr(ip) <= input_last and @intFromPtr(op) <= output_last) {
                const lit: usize = code >> 4;
                const m: usize = code & 15;
                if (code >= 0xf0) {
                    @branchHint(.unlikely);
                    if (ip[1] > literal_limit - 15 or m > 12) break;
                    const len = 15 + @as(usize, ip[1]);
                    const d = std.mem.readInt(u16, (ip + len + 2)[0..2], .little);
                    const at = op + len;
                    if (d < 16 or d > @intFromPtr(at) - base) break;
                    @memcpy(op[0..literal_limit], ip[2 .. 2 + literal_limit]);
                    @memcpy(at[0..16], (at - d)[0..16]);
                    op = at + m + 4;
                    ip += len + 4;
                    code = ip[0];
                    continue;
                }
                @memcpy(op[0..16], ip[1..17]);
                const at = op + lit;
                const next = ip + lit + 3;
                // This is the next token unless the match has an extension.
                // Load it before the dependent match copy.
                code = next[0];
                const d = std.mem.readInt(u16, (ip + lit + 1)[0..2], .little);
                if (d > @intFromPtr(at) - base) break;
                const ref = at - d;
                if (m <= 12) {
                    @branchHint(.likely);
                    if (d < m + 4) break;
                    // Only the unused end of the move may overlap. The
                    // bytes we keep must already exist in history.
                    @memmove(at[0..16], ref[0..16]);
                    ip = next;
                    op = at + m + 4;
                } else {
                    if (d < 16) break;
                    // Keep the copies ordered so distance 16 can repeat.
                    @memcpy(at[0..16], ref[0..16]);
                    @memcpy(at[16..32], ref[16..32]);
                    if (m == 15) {
                        const extra = code;
                        if (extra > max_match - 19) break;
                        code = next[1];
                        if (extra > 32 - 19) @memcpy(at[32..48], ref[32..48]);
                        op = at + 19 + extra;
                        ip = next + 1;
                    } else {
                        op = at + m + 4;
                        ip = next;
                    }
                }
            }
            pos = ip - src.ptr;
            out = op - dst.ptr;
        }
        if (pos == src.len) return;
        const token = src[pos];
        pos += 1;
        const literal_code: usize = token >> 4;
        const match_code: usize = token & 0x0f;
        const lit_len = try readLen(src, &pos, literal_code);
        const too_long = lit_len > src.len - pos or
            lit_len > dst.len - out;
        if (too_long) {
            return error.InvalidFrame;
        }
        if (separate_buffers) @memcpy(dst[out..][0..lit_len], src[pos..][0..lit_len]) else @memmove(dst[out..][0..lit_len], src[pos..][0..lit_len]);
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
    _ = try appendFrame(allocator, input, output, scratch, .always);
}

/// Maximum room used while encoding one frame, including raw blocks.
pub fn frameBound(size: usize) usize {
    const blocks = (size + block_size - 1) / block_size;
    return frame_header.len + size + blocks * 4 + end_mark.len;
}

/// Append a plain frame unconditionally (.always), or commit only if
/// smaller using the ordinary (.smaller) or grouped (.grouped) search.
pub fn appendFrame(
    allocator: std.mem.Allocator,
    input: []const u8,
    output: *std.ArrayList(u8),
    scratch: *Scratch,
    comptime mode: enum { always, smaller, grouped },
) !bool {
    const encode = if (mode == .grouped) encodeGrouped else encodeBlock;
    const smaller_only = mode != .always;
    if (smaller_only and input.len <= overhead) return false;
    try output.ensureUnusedCapacity(allocator, frameBound(input.len));
    // Commit the frame only after its size is known. A rejected
    // frame leaves the caller's length and bytes untouched.
    const frame = output.unusedCapacitySlice();
    var pos: usize = frame_header.len;
    var rest = input;
    var defer_first = false;
    while (rest.len != 0) {
        const block = rest[0..@min(block_size, rest.len)];
        const dst = frame[pos + 4 ..][0..block.len];
        const n = encode(scratch, block, dst);
        const size = n orelse block.len;
        const end = pos + 4 + size;
        if (smaller_only and end + end_mark.len >= input.len) return false;
        const raw: u32 = if (n == null) 0x80000000 else 0;
        std.mem.writeInt(u32, frame[pos..][0..4], raw | @as(u32, @intCast(size)), .little);
        // Avoid copying an incompressible first block twice on raw fallback.
        if (n == null) {
            if (smaller_only and rest.len == input.len) defer_first = true else @memcpy(dst, block);
        }
        pos = end;
        rest = rest[block.len..];
    }
    // A partial first block stored raw would have failed the size check.
    if (defer_first) @memcpy(frame[frame_header.len + 4 ..][0..block_size], input[0..block_size]);
    frame[0..frame_header.len].* = frame_header.*;
    frame[pos..][0..end_mark.len].* = end_mark.*;
    output.items.len += pos + end_mark.len;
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

test "LZ4 encoder preserves exact match boundaries around both word probes" {
    const t = std.testing;
    var scratch: Scratch = .{};
    var random = std.Random.DefaultPrng.init(0x1298);
    var raw: [512]u8 = undefined;
    var encoded: [512]u8 = undefined;
    var decoded: [512]u8 = undefined;
    for ([_]usize{ 61, 62, 63, 64, 65, 66, 67, 68 }) |at| {
        for ([_]usize{ 4, 5, 7, 8, 11, 12, 13, 16, 19, 20, 21, 83, 84, 85 }) |length| {
            random.random().bytes(&raw);
            for (at..at + length) |i| raw[i] = raw[i - at];
            @memset(raw[at + length + 8 ..], 0);
            const size = encodeBlock(&scratch, &raw, &encoded) orelse return error.TestUnexpectedResult;
            var n: usize = 0;
            try decodeBlock(encoded[0..size], &decoded, &n, 0, true);
            try t.expectEqualSlices(u8, &raw, decoded[0..n]);
        }
    }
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

test "minimal frames validate the header and exact output size" {
    const t = std.testing;
    const input = "hello hello hello hello";
    const encoded = try compress(t.allocator, input);
    defer t.allocator.free(encoded);
    try t.expectEqualSlices(u8, frame_header, encoded[0..7]);
    try t.expectEqualSlices(u8, end_mark, encoded[encoded.len - 4 ..]);
    var buf: [input.len + 1]u8 = undefined;
    try t.expectError(error.InvalidSize, decompressInto(encoded, &buf));
    encoded[6] ^= 1;
    try t.expectError(error.ChecksumMismatch, decompressInto(encoded, buf[0..input.len]));
}

test "optional checksums cover block bytes and decoded bytes respectively" {
    const t = std.testing;
    // One compressed block with a final literal. No optional size.
    var frame = [_]u8{ 4, 34, 77, 24, 0x74, 0x40, 0, 2, 0, 0, 0, 0x10, 'a', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 };
    frame[6] = @truncate(checksum(frame[4..6]) >> 8);
    std.mem.writeInt(u32, frame[13..17], checksum(frame[11..13]), .little);
    std.mem.writeInt(u32, frame[21..25], checksum("a"), .little);
    var buf: [2]u8 = @splat(0xff);
    try decompressInto(&frame, buf[0..1]);
    try t.expectEqual(@as(u8, 'a'), buf[0]);
    try t.expectError(error.InvalidSize, decompressInto(&frame, &buf));
    for ([_]usize{ 13, 21 }) |at| {
        frame[at] ^= 1;
        try t.expectError(error.ChecksumMismatch, decompressInto(&frame, buf[0..1]));
        frame[at] ^= 1;
    }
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
    try std.testing.expect(!try appendFrame(a, input, &out, &scratch, .smaller));
    try std.testing.expectEqualSlices(u8, &.{42}, out.items);
    @memset(input[block_size..], 0);
    try std.testing.expect(try appendFrame(a, input, &out, &scratch, .smaller));
    const frame = out.items[1..];
    try std.testing.expectEqual(0x80000000 | block_size, std.mem.readInt(u32, frame[7..11], .little));
    const decoded = try decompress(a, frame, input.len);
    defer a.free(decoded);
    try std.testing.expectEqualSlices(u8, input, decoded);
}

test "LZ4 short matches may overlap only in the speculative copy tail" {
    const t = std.testing;
    const prefix = "abcdefghijklmnop";
    const tail = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    var src = [_]u8{ 0, 0, 0, 0xf0, tail.len - 15 } ++ tail.*;
    var dst: [128]u8 = undefined;
    for (4..17) |len| {
        src[0] = @intCast(len - 4);
        for (1..17) |distance| {
            src[1] = @intCast(distance);
            @memcpy(dst[0..prefix.len], prefix);
            var n: usize = prefix.len;
            const start = prefix.len - distance;
            try decodeBlock(&src, &dst, &n, start, true);
            for (0..len) |i| try t.expectEqual(prefix[start + i % distance], dst[prefix.len + i]);
            try t.expectEqualStrings(tail, dst[prefix.len + len .. n]);
            n = prefix.len;
            try t.expectError(error.InvalidFrame, decodeBlock(&src, &dst, &n, start + 1, true));
        }
    }
}

test "short sequences fall back at the second token without replaying the first" {
    const t = std.testing;
    const prefix = "abcdefghijklmnop";
    // First match has sixteen bytes of history. The second offset
    // deliberately overlaps and needs the scalar expansion.
    var input = [_]u8{ 0, 16, 0, 0, 1, 0, 0xf0, 15 } ++ "ABCDEFGHIJKLMNOPQRSTUVWXYZabcd".*;
    var output: [160]u8 = undefined;
    @memcpy(output[0..prefix.len], prefix);
    var n: usize = prefix.len;
    try decodeBlock(&input, &output, &n, 0, true);
    try t.expectEqualStrings(prefix ++ "abcdddddABCDEFGHIJKLMNOPQRSTUVWXYZabcd", output[0..n]);
    input[4] = 0;
    n = prefix.len;
    try t.expectError(error.InvalidFrame, decodeBlock(&input, &output, &n, 0, true));
    input[4] = 21;
    n = prefix.len;
    try t.expectError(error.InvalidFrame, decodeBlock(&input, &output, &n, 0, true));
    input[4] = 1;
    n = prefix.len;
    try t.expectError(error.InvalidFrame, decodeBlock(&input, &output, &n, 1, true));
}

test "longer matches copy in order at the exact history boundary" {
    const t = std.testing;
    const prefix = "abcdefghijklmnop";
    const tail = "abcdefghijklmnopqrstuvwxyzABCD";
    // The second vector of a 48-byte match copies the first vector.
    // The second token uses an 18-byte match without an extension.
    const src = [_]u8{ 15, 16, 0, 29, 14, 32, 0, 0xf0, 15 } ++ tail.*;
    var dst: [160]u8 = undefined;
    @memcpy(dst[0..prefix.len], prefix);
    var n: usize = prefix.len;
    try decodeBlock(&src, &dst, &n, 0, true);
    try t.expectEqualStrings(prefix ++ prefix ++ prefix ++ prefix ++ prefix ++ "ab" ++ tail, dst[0..n]);
}

test "extended literals provide history for the same sequence" {
    const t = std.testing;
    const prefix = "0123456789abcdef";
    const tail = "abcdefghijklmnopqrst";
    var src = [_]u8{ 0xfc, 17 } ++ prefix.* ++ prefix.* ++ [_]u8{ 32, 0, 0xf0, 5 } ++ tail.*;
    var dst: [128]u8 = undefined;
    var n: usize = 0;
    try decodeBlock(&src, &dst, &n, 0, true);
    try t.expectEqualStrings(prefix ++ prefix ++ prefix ++ tail, dst[0..n]);
    src[34] = 33;
    n = 0;
    try t.expectError(error.InvalidFrame, decodeBlock(&src, &dst, &n, 0, true));
    src[34] = 1;
    n = 0;
    try decodeBlock(&src, &dst, &n, 0, true);
    try t.expectEqualStrings(prefix ++ prefix ++ "ffffffffffffffff" ++ tail, dst[0..n]);
}

test "length extensions consume complete words and require a terminator" {
    const t = std.testing;
    const src = @as([16]u8, @splat(255)) ++ [_]u8{ 3, 255 };
    for (0..17) |end| {
        var pos: usize = 0;
        try t.expectError(error.InvalidFrame, readLen(src[0..end], &pos, 15));
    }
    var pos: usize = 0;
    try t.expectEqual(15 + 16 * 255 + 3, try readLen(&src, &pos, 15));
    try t.expectEqual(17, pos);
}

test "LZ4 token lookahead stops on the last readable byte" {
    const t = std.testing;
    const prefix = "0123456789abcdef";
    const block = [_]u8{ 0xfc, 17 } ++ prefix.* ++ prefix.* ++ [_]u8{ 16, 0, 0 };
    var out: [62]u8 = undefined;
    var n: usize = 0;
    try decodeBlock(&block, &out, &n, 0, true);
    try t.expectEqualStrings(prefix ++ prefix ++ prefix, out[0..n]);

    // The byte at the tentative next token is really a length extension.
    const more = [_]u8{ 0x0f, 16, 0, 30, 0xf0, 16 } ++ "abcdefghijklmnopqrstuvwxyzABCDE".*;
    var expanded: [128]u8 = undefined;
    @memcpy(expanded[0..prefix.len], prefix);
    n = prefix.len;
    try decodeBlock(&more, &expanded, &n, 0, true);
    try t.expectEqualStrings(prefix ++ prefix ++ prefix ++ prefix ++ "0abcdefghijklmnopqrstuvwxyzABCDE", expanded[0..n]);
}

test "grouped LZ4 round trips a raw block in either order" {
    const a = std.testing.allocator;
    var random = std.Random.DefaultPrng.init(231);
    var input: [block_size * 2]u8 = undefined;
    var decoded: [input.len]u8 = undefined;
    var scratch: Scratch = .{};
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(a);
    for (0..2) |raw| {
        random.random().bytes(&input);
        const start = (1 - raw) * block_size;
        @memset(input[start..][0..block_size], 49);
        out.clearRetainingCapacity();
        try std.testing.expect(try appendFrame(a, &input, &out, &scratch, .grouped));
        const first = std.mem.readInt(u32, out.items[7..11], .little);
        const second = 11 + @as(usize, first & 0x7fffffff);
        const second_header = std.mem.readInt(u32, out.items[second..][0..4], .little);
        try std.testing.expectEqual(@as(u32, 0x80000000 | block_size), if (raw == 0) first else second_header);
        try decompressInto(out.items, &decoded);
        try std.testing.expectEqualSlices(u8, &input, &decoded);
    }
}

test "grouped LZ4 dense search counts adjacent pairs across SIMD boundaries" {
    var sample: [65]u8 = undefined;
    for (0..64) |j| {
        for (&sample, 0..) |*b, i| b.* = @intCast(i);
        sample[j + 1] = sample[j];
        const k = (j + 16) % 64;
        sample[k + 1] = sample[k];
        try std.testing.expect(!clustered(&sample));
        const l = (j + 32) % 64;
        sample[l + 1] = sample[l];
        try std.testing.expect(clustered(&sample));
    }
}

test "grouped probes retain the reference and the matching prefix" {
    var scratch: Scratch = .{};
    var data: [160]u8 = undefined;
    var refs: [64]u64 = undefined;
    for (3..10) |len| {
        @memset(&scratch.table, 7);
        @memset(&data, 0);
        for (0..10) |i| data[7 + i] = @intCast(i + 13);
        @memcpy(data[65..][0..len], data[7..][0..len]);
        const hits = candidates(&scratch, &data, 65, &refs);
        try std.testing.expectEqual(len >= 4, hits & 1 != 0);
        if (len < 4) continue;
        try std.testing.expectEqual(@as(u32, 7), @as(u32, @truncate(refs[0])));
        const tail: u32 = @intCast(refs[0] >> 32);
        try std.testing.expectEqual(@min(len, 8), 4 + @as(usize, @ctz(tail)) / 8);
    }
}
