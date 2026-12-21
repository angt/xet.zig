//! Bounded CPU work on independent chunks. The caller participates.
const std = @import("std");
const Compute = @import("compute.zig");

// Chunk sizes vary by up to 16x. Claim indices as lanes become free.
// Each worker writes its own slots. Await publishes the results in full.
pub fn forEach(io: std.Io, lanes: usize, count: usize, comptime work: anytype, args: anytype) void {
    const Worker = struct {
        fn run(next: *std.atomic.Value(usize), len: usize, ctx: @TypeOf(args)) void {
            while (true) {
                const i = next.fetchAdd(1, .monotonic);
                if (i >= len) return;
                @call(.auto, work, ctx ++ .{i});
            }
        }
    };
    var next = std.atomic.Value(usize).init(0);
    var tasks: [Compute.max_lanes - 1]std.Io.Future(void) = undefined;
    const jobs = tasks[0 .. lanes - 1];
    for (jobs) |*job| job.* = io.async(Worker.run, .{ &next, count, args });
    Worker.run(&next, count, args);
    for (jobs) |*job| job.await(io);
}

test "parallel and inline workers process each slot exactly once" {
    const Counter = std.atomic.Value(usize);
    const Work = struct {
        fn count(hits: []Counter, i: usize) void {
            _ = hits[i].fetchAdd(1, .monotonic);
        }
    };
    for ([_]std.Io{ .failing, std.testing.io }) |io| {
        var hits: [257]Counter = @splat(.init(0));
        forEach(io, Compute.max_lanes, hits.len, Work.count, .{&hits});
        for (hits) |n| try std.testing.expectEqual(1, n.raw);
    }
}
