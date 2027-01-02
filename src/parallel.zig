//! Distribute independent compute work over a bounded number of lanes.

const std = @import("std");
const Compute = @import("compute.zig");

// Chunk sizes vary by up to 16x. Claim indices as lanes become free.
// Each worker writes its own slots. Await publishes the results in full.
pub fn forEach(io: std.Io, lanes: usize, count: usize, comptime work: anytype, args: anytype) void {
    _ = runWorkers(io, lanes, count, work, args, false);
}

/// Returns true if a helper completed inline instead of getting a future.
pub fn forEachLane(io: std.Io, lanes: usize, count: usize, comptime work: anytype, args: anytype) bool {
    return runWorkers(io, lanes, count, work, args, true);
}

fn runWorkers(io: std.Io, lanes: usize, count: usize, comptime work: anytype, args: anytype, comptime lane_id: bool) bool {
    const Worker = struct {
        fn run(next: *std.atomic.Value(usize), len: usize, lane: usize, ctx: @TypeOf(args)) void {
            while (true) {
                const i = next.fetchAdd(1, .monotonic);
                if (i >= len) return;
                if (lane_id) @call(.auto, work, ctx ++ .{ lane, i }) else @call(.auto, work, ctx ++ .{i});
            }
        }
    };
    var next = std.atomic.Value(usize).init(0);
    var tasks: [Compute.max_lanes - 1]std.Io.Future(void) = undefined;
    var active: usize = 0;
    defer for (tasks[0..active]) |*task| task.await(io);
    for (tasks[0 .. lanes - 1]) |*task| {
        task.* = io.async(Worker.run, .{ &next, count, active, args });
        active += 1;
        // A busy runtime can run the worker inline and drain the queue.
        if (next.load(.monotonic) >= count) return task.any_future == null;
    }
    Worker.run(&next, count, active, args);
    return false;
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
