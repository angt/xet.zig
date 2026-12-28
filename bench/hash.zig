//! Compare the same canonical chunks under the installed Zig toolchain.
const std = @import("std");
const builtin = @import("builtin");
const xet = @import("xet");

fn measure(io: std.Io, chunks: []const xet.chunker.Chunk, out: []xet.Hash, comptime local: bool) i64 {
    const start = std.Io.Timestamp.now(io, .awake);
    for (chunks, out) |chunk, *digest| {
        digest.* = if (local) xet.hash.data(chunk.data) else xet.hash.keyed(xet.data_key, chunk.data);
    }
    return @intCast(start.untilNow(io, .awake).toNanoseconds());
}

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const bytes = try arena.alloc(u8, 16 << 20);
    var rng = std.Random.DefaultPrng.init(1903);
    rng.random().bytes(bytes);
    const chunks = try xet.chunker.chunkBuffer(arena, bytes);
    const stock = try arena.alloc(xet.Hash, chunks.len);
    const local = try arena.alloc(xet.Hash, chunks.len);
    const print = std.debug.print;
    print("Zig {s}  {s}  {d} chunks  single-thread wall ms/GiB\n", .{
        builtin.zig_version_string, builtin.cpu.model.name, chunks.len,
    });

    // Warm up both paths. Alternate first access to the same 16 MiB buffer.
    for (0..5) |round| {
        var a: i64 = 0;
        var b: i64 = 0;
        for (0..@as(usize, if (round == 0) 2 else 64)) |i| {
            if (i % 2 == 0) a += measure(init.io, chunks, stock, false);
            b += measure(init.io, chunks, local, true);
            if (i % 2 != 0) a += measure(init.io, chunks, stock, false);
            if (!std.mem.eql(u8, std.mem.sliceAsBytes(stock), std.mem.sliceAsBytes(local)))
                return error.HashMismatch;
        }
        if (round == 0) continue;
        const std_ms = @as(f64, @floatFromInt(a)) / 1e6;
        const xet_ms = @as(f64, @floatFromInt(b)) / 1e6;
        print("std {d:.1}  xet {d:.1}  change {d:.2}%\n", .{
            std_ms, xet_ms, (xet_ms / std_ms - 1) * 100,
        });
    }
}
