//! One-shot keyed BLAKE3 for Xet data chunks. Compare with std using
//! `zig build bench -- hash` after Zig upgrades.

const std = @import("std");
const builtin = @import("builtin");
const constants = @import("constants.zig");

const width = std.simd.suggestVectorLength(u32) orelse 1;
const CV = [8]u32;
const key: CV = @bitCast(constants.data_key);
const iv = [_]u32{ 0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a };
const chunk_start = 1;
const chunk_end = 2;
const parent = 4;
const root = 8;
const keyed_hash = 16;

pub fn hash(bytes: []const u8) ?[32]u8 {
    // BLAKE3 uses little-endian words. Our loads and bit casts use native byte order.
    if (@inComptime() or builtin.cpu.arch.endian() != .little or width < 4) return null;
    if (bytes.len < constants.min_chunk_size or bytes.len > constants.max_chunk_size) return null;

    // Each 1 KiB BLAKE3 chunk produces one chaining value. Reduce in place,
    // carrying an unpaired right child unchanged to the next level.
    comptime std.debug.assert(constants.min_chunk_size >= 4096);
    var tree: [(constants.max_chunk_size + 1023) / 1024]CV align(64) = undefined;
    var count = (bytes.len + 1023) / 1024;
    many(tree[0..count], bytes, false);
    while (count > 2) {
        const pairs = count / 2;
        many(tree[0..pairs], std.mem.sliceAsBytes(tree[0 .. pairs * 2]), true);
        if (count % 2 != 0) tree[pairs] = tree[count - 1];
        count = (count + 1) / 2;
    }
    return @bitCast(single(key, tree[0] ++ tree[1], 0, 64, parent | root));
}

fn many(out: []CV, input: []const u8, comptime parents: bool) void {
    const stride = if (parents) 64 else 1024;
    const full = input.len / stride;

    // Prefetch the first two blocks in the widest batch. Later blocks
    // are requested by the compression loop. Skip small inputs and parents.
    const lanes = if (width >= 16) 16 else 8;
    if (!parents and width >= 8 and full >= lanes) {
        inline for (0..lanes) |j| {
            @prefetch(input.ptr + j * 1024, .{});
            @prefetch(input.ptr + j * 1024 + 64, .{});
        }
    }

    var i: usize = 0;
    if (use_five and !parents) {
        // The size guard above guarantees at least five complete leaves.
        comptime std.debug.assert(constants.min_chunk_size >= 5 * 1024);
        while (i < full) {
            const first = @min(i, full - 5);
            five(out[first..][0..5], input.ptr + first * stride, first);
            i = first + 5;
        }
    } else inline for (.{ 16, 8, 4 }) |n| {
        if (width >= n and full >= n) {
            // A final overlapping batch can cover more than half a vector
            // in one pass. Four lanes are the smallest available. Parents
            // overwrite their input and must never overlap.
            const min_count = if (parents) n else if (n == 4) 1 else n / 2 + 1;
            while (full - i >= min_count) {
                const first = @min(i, full - n);
                // Keep the 4-lane loop separate on narrow targets. Inlining
                // it into the tree walk spills more vector state on NEON.
                @call(if (width == 4) .never_inline else .auto, batch, .{ n, out[first..][0..n], input.ptr + first * stride, first, parents });
                i = first + n;
            }
        }
    }
    if (parents) {
        while (i < out.len) : (i += 1) {
            const block = std.mem.bytesToValue([16]u32, input[i * 64 ..][0..64]);
            out[i] = single(key, block, 0, 64, parent);
        }
        return;
    }
    if (full < out.len) {
        var rest = input[full * stride ..];
        const counter: u32 = @intCast(full);
        var cv = key;
        var flags: u32 = chunk_start;
        while (rest.len > 64) : (rest = rest[64..]) {
            cv = single(cv, std.mem.bytesToValue([16]u32, rest[0..64]), counter, 64, flags);
            flags = 0;
        }
        var last: [64]u8 = @splat(0);
        @memcpy(last[0..rest.len], rest);
        const block = std.mem.bytesToValue([16]u32, &last);
        out[full] = single(cv, block, counter, @intCast(rest.len), flags | chunk_end);
    }
}

fn batch(comptime n: usize, out: *[n]CV, input: [*]const u8, first: usize, comptime parents: bool) void {
    const V = @Vector(n, u32);
    const stride: usize = if (parents) 64 else 1024;
    const base: V = @splat(@intCast(first));
    const counter: V = if (parents) @splat(0) else base + std.simd.iota(u32, n);
    var cv: [8]V = undefined;
    inline for (key, &cv) |k, *word| word.* = @splat(k);
    var offset: usize = 0;
    while (offset < stride) : (offset += 64) {
        // Each lane walks a separate 1 KiB leaf. Fetch two blocks ahead
        // while compressing this one. Parent inputs have only one block.
        if (n >= 8 and offset + 128 < stride) {
            inline for (0..n) |i| @prefetch(input + i * 1024 + offset + 128, .{});
        }
        const block = load(n, input + offset, stride);
        var flags: u32 = if (parents) parent else 0;
        if (!parents and offset == 0) flags |= chunk_start;
        if (!parents and offset + 64 == stride) flags |= chunk_end;
        cv = compress(V, cv, block, counter, 64, flags);
    }
    inline for (out, 0..) |*row, i| {
        inline for (cv, row) |word, *value| value.* = word[i];
    }
}

// Transpose n blocks in square tiles so each lane hashes one input.
inline fn load(comptime n: usize, input: [*]const u8, stride: usize) [16]@Vector(n, u32) {
    @setEvalBranchQuota(10000);
    const V = @Vector(n, u32);
    var block: [16]V = undefined;
    if (n == 16) {
        // Combine the same half-block from two leaves. Transpose in
        // four-row groups before shuffling across the full vector.
        const Half = @Vector(8, u32);
        inline for (0..2) |part| {
            var groups: [2][4]V = undefined;
            inline for (0..2) |g| {
                var rows: [4]V = undefined;
                inline for (0..4) |j| {
                    const p = input + (4 * g + j) * stride + part * 32;
                    const x = std.mem.bytesToValue(Half, p[0..32]);
                    const y = std.mem.bytesToValue(Half, (p + 8 * stride)[0..32]);
                    rows[j] = std.simd.join(x, y);
                }
                inline for (0..2) |k| {
                    const take = comptime tileMask(0, k);
                    const ab = @shuffle(u32, rows[0], rows[1], take);
                    const cd = @shuffle(u32, rows[2], rows[3], take);
                    inline for (0..2) |h| {
                        groups[g][2 * k + h] = @shuffle(u32, ab, cd, tileMask(1, h));
                    }
                }
            }
            inline for (0..4) |i| {
                inline for (0..2) |k| {
                    block[part * 8 + 4 * k + i] = @shuffle(u32, groups[0][i], groups[1][i], tileMask(2, k));
                }
            }
        }
        return block;
    }

    inline for (0..16 / n) |tile| {
        var rows: [n]V = undefined;
        inline for (&rows, 0..) |*row, i| {
            const ptr = input + i * stride + tile * @sizeOf(V);
            row.* = std.mem.bytesToValue(V, ptr[0..@sizeOf(V)]);
        }
        inline for (0..@ctz(n)) |_| {
            const prev = rows;
            inline for (0..n / 2) |i| {
                const pair = std.simd.interlace(.{ prev[i], prev[i + n / 2] });
                rows[2 * i] = std.simd.extract(pair, 0, n);
                rows[2 * i + 1] = std.simd.extract(pair, n, n);
            }
        }
        block[tile * n ..][0..n].* = rows;
    }
    return block;
}

// Select pairs, then alternating words, then groups of four words.
// Negative shuffle indices select the second input vector.
fn tileMask(comptime stage: u2, comptime k: usize) [16]i32 {
    var m: [16]i32 = undefined;
    for (&m, 0..) |*x, i| {
        const j: i32 = @intCast(switch (stage) {
            0 => i / 4 * 4 + 2 * k + i % 2,
            1 => i / 4 * 4 + 2 * (i % 2) + k,
            2 => i / 8 * 8 + 4 * k + i % 4,
            else => unreachable,
        });
        x.* = if (i & (if (stage == 2) @as(usize, 4) else 2) == 0) j else ~j;
    }
    return m;
}

inline fn broadcast(comptime T: type, x: u32) T {
    return if (T == u32) x else @splat(x);
}

// Keep the scalar path shared by short tails and the root. The vector
// version is inlined so its state stays local across all sixteen blocks.
fn single(cv: CV, block: [16]u32, counter: u32, len: u32, flags: u32) CV {
    return compress(u32, cv, block, counter, len, flags);
}

const use_five = builtin.cpu.arch == .aarch64 and width == 4;
const perm = [16]i32{ 2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8 };

inline fn initState(comptime T: type, cv: [8]T, counter: T, len: u32, flags: u32) [16]T {
    var v: [16]T = undefined;
    v[0..8].* = cv;
    inline for (iv, 8..) |word, i| v[i] = broadcast(T, word);
    v[12] = counter;
    v[13] = broadcast(T, 0);
    v[14] = broadcast(T, len);
    v[15] = broadcast(T, keyed_hash | flags);
    return v;
}

// Each stream consumes one 64-byte block per step. The four NEON lanes
// and one independent integer lane use the same permutation and flags.
noinline fn five(out: *[5]CV, input: [*]const u8, first: usize) void {
    @setEvalBranchQuota(50000);
    const V = @Vector(4, u32);
    const counter = @as(V, @splat(@intCast(first))) + std.simd.iota(u32, 4);
    var cv: [8]V = undefined;
    inline for (key, &cv) |k, *word| word.* = @splat(k);
    var extra = key;
    var offset: usize = 0;
    while (offset < 1024) : (offset += 64) {
        const block = load(4, input + offset, 1024);
        const tail = std.mem.bytesToValue([16]u32, (input + 4 * 1024 + offset)[0..64]);
        const flags: u32 = if (offset == 0) chunk_start else if (offset == 960) chunk_end else 0;
        var v = initState(V, cv, counter, 64, flags);
        var w = initState(u32, extra, @intCast(first + 4), 64, flags);
        comptime var order = std.simd.iota(u8, 16);
        inline for (0..7) |_| {
            inline for (0..2) |diag| {
                inline for (0..2) |half| {
                    mixFour(V, &v, &block, order, diag, half);
                    mixFour(u32, &w, &tail, order, diag, half);
                }
                // Tie two live values at each half-round so LLVM cannot
                // schedule the two independent streams in separate runs.
                // This empty constraint emits no machine instruction.
                var vector = v[4];
                var scalar = w[4];
                asm volatile (""
                    : [vo] "=w" (vector),
                      [so] "=r" (scalar),
                    : [vi] "0" (vector),
                      [si] "1" (scalar),
                      [v2] "w" (v[6]),
                      [s2] "r" (w[6]),
                );
                v[4] = vector;
                w[4] = scalar;
            }
            order = @shuffle(u8, order, undefined, perm);
        }
        inline for (0..8) |i| {
            cv[i] = v[i] ^ v[i + 8];
            extra[i] = w[i] ^ w[i + 8];
        }
    }
    inline for (out[0..4], 0..) |*row, i| {
        inline for (cv, row) |word, *value| value.* = word[i];
    }
    out[4] = extra;
}

inline fn compress(comptime T: type, cv: [8]T, block: [16]T, counter: T, len: u32, flags: u32) [8]T {
    @setEvalBranchQuota(10000);
    var v = initState(T, cv, counter, len, flags);
    comptime var order = std.simd.iota(u8, 16);
    inline for (0..7) |_| {
        // Mix columns, then diagonals.
        inline for (0..2) |diag| {
            if (T == u32) {
                inline for (0..4) |i| {
                    const b = 4 + (i + diag) % 4;
                    const c = 8 + (i + 2 * diag) % 4;
                    const d = 12 + (i + 3 * diag) % 4;
                    const j = 8 * diag + 2 * i;
                    mixScalar(&v, i, b, c, d, block[order[j]], block[order[j + 1]]);
                }
            } else {
                inline for (0..2) |half| mixFour(T, &v, &block, order, diag, half);
            }
        }
        order = @shuffle(u8, order, undefined, perm);
    }
    inline for (0..8) |i| v[i] ^= v[i + 8];
    return v[0..8].*;
}

inline fn mixScalar(v: *[16]u32, a: usize, b: usize, c: usize, d: usize, x: u32, y: u32) void {
    v[a] +%= v[b] +% x;
    v[d] = std.math.rotr(u32, v[d] ^ v[a], 16);
    v[c] +%= v[d];
    v[b] = std.math.rotr(u32, v[b] ^ v[c], 12);
    v[a] +%= v[b] +% y;
    v[d] = std.math.rotr(u32, v[d] ^ v[a], 8);
    v[c] +%= v[d];
    v[b] = std.math.rotr(u32, v[b] ^ v[c], 7);
}

// Issue each operation across all four independent mixes before consuming
// the results. This shortens dependency chains in the vector loop.
inline fn mixFour(
    comptime T: type,
    v: *[16]T,
    block: *const [16]T,
    comptime order: @Vector(16, u8),
    comptime diag: usize,
    comptime half: usize,
) void {
    inline for (0..4) |i| {
        const j = 8 * diag + 2 * i + half;
        v[i] +%= block[order[j]];
    }
    inline for (0..4) |i| v[i] +%= v[4 + (i + diag) % 4];
    inline for (0..4) |i| {
        const d = 12 + (i + 3 * diag) % 4;
        const x = v[d] ^ v[i];
        v[d] = if (half == 0) std.math.rotr(T, x, 16) else rotr8(T, x);
    }
    inline for (0..4) |i| {
        const d = 12 + (i + 3 * diag) % 4;
        const c = 8 + (i + 2 * diag) % 4;
        v[c] +%= v[d];
    }
    inline for (0..4) |i| {
        const b = 4 + (i + diag) % 4;
        const c = 8 + (i + 2 * diag) % 4;
        v[b] = rotate(T, v[b] ^ v[c], if (half == 0) 12 else 7);
    }
}

inline fn rotr8(comptime T: type, x: T) T {
    // The byte shuffle lowers to one TBL on NEON.
    if (T != @Vector(4, u32)) return std.math.rotr(T, x, 8);
    const mask = [16]i32{ 1, 2, 3, 0, 5, 6, 7, 4, 9, 10, 11, 8, 13, 14, 15, 12 };
    const bytes: @Vector(16, u8) = @bitCast(x);
    return @bitCast(@shuffle(u8, bytes, undefined, mask));
}

// ARM experiment using the same two rotate instructions as blake3_neon.c.
const Vec4 = @Vector(4, u32);
extern fn @"llvm.aarch64.neon.vsri.v4i32"(Vec4, Vec4, u32) Vec4;
inline fn rotate(comptime T: type, x: T, comptime by: u5) T {
    if (builtin.cpu.arch == .aarch64 and builtin.zig_backend == .stage2_llvm and T == Vec4) return @"llvm.aarch64.neon.vsri.v4i32"(x << @splat(1 + ~by), x, by);
    return std.math.rotr(T, x, by);
}
