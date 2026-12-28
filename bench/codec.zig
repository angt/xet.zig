//! Keep the match-length sweep separate from chunking and Xorb allocation.
const std = @import("std");
const xet = @import("xet");
const fixture = @import("fixture.zig");
const Case = @import("suite.zig").Case;
const Trial = @import("measure.zig").Trial;

pub const size = 2 * fixture.MiB;
const block = 64 * 1024;
const tiny = 4096;

// Editing the encoder must not change its input. Refuse to compare different
// source snapshots, including after edits to the benchmark itself.
const source = @embedFile("fixture.zig") ++ @embedFile("main.zig") ++
    @embedFile("measure.zig") ++ @embedFile("report.zig") ++
    @embedFile("server.zig") ++ @embedFile("suite.zig");

pub fn sourceHash(c: Case) u64 {
    return switch (c) {
        .@"codec.source", .@"lz4.source" => std.hash.Wyhash.hash(0, source),
        else => 0,
    };
}

fn tokens(data: []u8, token: []const u8) void {
    // Leave three independent random bytes between repetitions.
    const stride = token.len + 3;
    for (0..data.len / stride) |i| @memcpy(data[i * stride ..][0..token.len], token);
}

pub fn fill(c: Case, data: []u8, scratch: []u8) void {
    var rng = std.Random.DefaultPrng.init(fixture.seed);
    const random = rng.random();
    random.bytes(data);
    switch (c) {
        .@"codec.random", .@"lz4.random", .@"lz4.tiny" => {},
        .@"codec.bg4", .@"lz4.dense", .@"lz4.bg4" => {
            for (0..data.len / 4096) |i| {
                const page = data[i * 4096 ..][0..4096];
                @memcpy(page[2048..], page[0..2048]);
            }
            // Only the standalone frame needs an explicit byte shuffle.
            if (c == .@"lz4.bg4") {
                const n = data.len / 4;
                for (0..n) |i| for (0..4) |j| {
                    scratch[j * n + i] = data[4 * i + j];
                };
                @memcpy(data, scratch[0..data.len]);
            }
        },
        .@"codec.floats", .@"lz4.floats" => for (0..data.len / 4) |i| {
            data[4 * i + 3] = 0x3f;
        },
        .@"codec.source", .@"lz4.source" => for (data, 0..) |*b, i| {
            b.* = source[i % source.len];
        },
        .@"codec.token4" => tokens(data, "toke"),
        .@"codec.token5", .@"lz4.token" => tokens(data, "token"),
        .@"lz4.token4" => tokens(data, "ABCD"),
        .@"lz4.token5" => tokens(data, "ABCDE"),
        .@"lz4.token6" => tokens(data, "ABCDEF"),
        .@"lz4.token8" => tokens(data, "ABCDEFGH"),
        .@"lz4.token12" => tokens(data, "ABCDEFGHIJKL"),
        .@"lz4.token16" => tokens(data, "ABCDEFGHIJKLMNOP"),
        .@"lz4.token20" => tokens(data, "ABCDEFGHIJKLMNOPQRST"),
        .@"lz4.token28" => tokens(data, "ABCDEFGHIJKLMNOPQRSTUVWXYZ12"),
        .@"lz4.token32" => tokens(data, "ABCDEFGHIJKLMNOPQRSTUVWXYZ123456"),
        .@"codec.mixed", .@"lz4.varied" => {
            var i: usize = 0;
            while (i + 96 < data.len) {
                const n = random.uintLessThan(usize, 85) + 4;
                @memset(data[i..][0..n], 'a');
                i += n + 4;
            }
        },
        .@"lz4.periodic" => for (data, 0..) |*b, i| {
            b.* = @intCast(i % 49);
        },
        .@"codec.zero", .@"lz4.zero" => @memset(data, 0),
        else => unreachable,
    }
}

pub fn frames(c: Case, buf: []u8, t: *Trial) !void {
    const data = buf[0..size];
    fill(c, data, buf[size..]);
    const step: usize = if (c == .@"lz4.tiny") tiny else block;
    var ends: [size / tiny]usize = undefined;
    const offsets = ends[0 .. size / step];
    var storage = std.heap.FixedBufferAllocator.init(buf[size..]);
    const a = storage.allocator();
    var out = try std.ArrayList(u8).initCapacity(a, offsets.len * xet.lz4.frameBound(step));
    var scratch: xet.lz4.Scratch = .{};
    t.start();
    for (offsets, 0..) |*end, i| {
        try xet.lz4.compressInto(a, data[i * step ..][0..step], &out, &scratch);
        end.* = out.items.len;
    }
    t.stop();
    t.result.encoded_bytes = out.items.len;

    var decoded: [block]u8 = undefined;
    var start: usize = 0;
    for (offsets, 0..) |end, i| {
        try xet.lz4.decompressInto(out.items[start..end], decoded[0..step]);
        if (!std.mem.eql(u8, decoded[0..step], data[i * step ..][0..step])) return error.BadDecode;
        start = end;
    }
}
