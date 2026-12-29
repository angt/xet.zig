//! Cheap structural checks on real benchmark cases, independent of CPU speed.
const std = @import("std");
const suite = @import("suite.zig");
const fixture = @import("fixture.zig");
const measure = @import("measure.zig");
const MiB = fixture.MiB;
const expect = std.testing.expect;

test {
    _ = @import("report.zig");
}

test "cumulative allocation counts churn after priming" {
    var t: measure.Trial = .{};
    const a = t.allocator();
    const retained = try a.alloc(u8, 1024);
    t.prime();
    for (0..4) |_| {
        const buf = try a.alloc(u8, 4096);
        a.free(buf);
    }
    a.free(retained);
    try expect(t.memory.live.load(.monotonic) == 0);
    try expect(t.memory.peak.load(.monotonic) - t.memory.baseline == 4096);
    try expect(t.memory.allocated.load(.monotonic) == 4 * 4096);
    try expect(t.memory.calls.load(.monotonic) == 4);
}

test "encoding, synchronous staging and verified cache hits stay bounded" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var s = try suite.init(arena.allocator(), measure.instrument(std.testing.io), tmp.dir, 8, 8);
    defer s.deinit();
    const raw = try s.run(.@"codec.raw");
    try expect(raw.allocations <= 3 and raw.allocated_bytes < 9 * MiB);
    for ([_]suite.Case{ .@"codec.head", .@"codec.tail" }) |c| {
        const sparse = try s.run(c);
        try expect(sparse.peak_bytes < MiB and sparse.encoded_bytes < MiB);
    }
    for ([_]suite.Case{ .@"push.sync", .@"push.lz4", .@"push.relocated" }) |c| {
        const push = try s.run(c);
        // Eight or more flushes must recycle the same 1 MiB output buffer.
        try expect(push.allocated_bytes < 3 * MiB);
    }
    for ([_]suite.Case{ .@"codec.decode", .@"cache.borrow", .@"cache.scatter", .@"scan.reuse" }) |c| {
        const warm = try s.run(c);
        try expect(warm.allocations == 0);
    }
    const shared = try s.run(.@"pull.shared");
    try expect(shared.fetches == 1 and shared.peak_bytes < 7 * MiB);
    const local = try s.run(.@"pull.local");
    try expect(local.fetches == 0 and local.reused_bytes == 8 * MiB);
}

test "eight positional readers use bounded staging and align overwrite groups" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = arena.allocator();
    var s = try suite.init(a, measure.instrument(std.testing.io), tmp.dir, 8, 32);
    defer s.deinit();
    // Exercise a full eight-slot window with a smaller test fixture.
    s.image = try fixture.Image.build(a, s.input, 4 * MiB, .none);
    const file = try s.run(.@"pull.file");
    const tight = try s.run(.@"pull.tight");
    const overwrite = try s.run(.@"pull.overwrite");
    try expect(file.fetches == 8 and file.peak_bytes < 17 * MiB);
    try expect(tight.fetches == 8 and tight.peak_bytes < 9 * MiB);
    try expect(overwrite.unaligned_writes <= overwrite.fetches);
}

test "eight readers batch sustained downloads when a window fits" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = arena.allocator();
    var s = try suite.init(a, measure.instrument(std.testing.io), tmp.dir, 8, 40);
    defer s.deinit();
    s.image = try fixture.Image.build(a, s.input, 4 * MiB, .none);
    const file = try s.run(.@"pull.file");
    const tight = try s.run(.@"pull.tight");
    const overwrite = try s.run(.@"pull.overwrite");
    try expect(overwrite.fetches == 10 and overwrite.peak_bytes < 17 * MiB);
    // The fixture rounds each 4 MiB target up to the next chunk boundary.
    try expect(file.peak_bytes < 34 * MiB);
    try expect(file.fetches == 10 and file.overlap_bytes == 0);
    try expect(file.write_calls < tight.write_calls);
    try expect(tight.fetches == file.fetches and tight.peak_bytes < 9 * MiB);
}
