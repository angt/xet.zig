//! Allocation counters used by the snapshot benchmark

const std = @import("std");
const Allocator = std.mem.Allocator;
const A = std.atomic.Value(usize);
const Self = @This();

/// Allocator used for the measured allocations.
child: Allocator,
/// Successful allocator calls
calls: A = .init(0),
/// Bytes that are allocated right now
live: A = .init(0),
/// Peak live bytes tracked by this allocator.
peak: A = .init(0),

/// Returns this counter as an allocator
pub fn allocator(self: *Self) Allocator {
    return .{
        .ptr = self,
        .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = remap,
            .free = free,
        },
    };
}

fn record(self: *Self, old: usize, new: usize) void {
    _ = self.calls.fetchAdd(1, .monotonic);
    if (new > old) {
        const delta = new - old;
        const live = self.live.fetchAdd(delta, .monotonic) + delta;
        _ = self.peak.fetchMax(live, .monotonic);
    } else {
        _ = self.live.fetchSub(old - new, .monotonic);
    }
}

/// Allocates `n` bytes and counts them
fn alloc(ctx: *anyopaque, n: usize, a: std.mem.Alignment, ret: usize) ?[*]u8 {
    const self: *Self = @ptrCast(@alignCast(ctx));
    const ptr = self.child.rawAlloc(n, a, ret) orelse return null;
    self.record(0, n);
    return ptr;
}

fn resize(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, n: usize, ret: usize) bool {
    const self: *Self = @ptrCast(@alignCast(ctx));
    if (!self.child.rawResize(buf, a, n, ret)) return false;
    self.record(buf.len, n);
    return true;
}

fn remap(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, n: usize, ret: usize) ?[*]u8 {
    const self: *Self = @ptrCast(@alignCast(ctx));
    const ptr = self.child.rawRemap(buf, a, n, ret) orelse return null;
    self.record(buf.len, n);
    return ptr;
}

fn free(ctx: *anyopaque, buf: []u8, a: std.mem.Alignment, ret: usize) void {
    const self: *Self = @ptrCast(@alignCast(ctx));
    self.child.rawFree(buf, a, ret);
    self.record(buf.len, 0);
}
