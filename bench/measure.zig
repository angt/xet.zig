//! Single active trial. The I/O wrapper preserves the runtime's userdata and
//! delegates every operation to its original vtable, including timeouts.
const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const Atomic = std.atomic.Value(usize);
const Count = std.atomic.Value(u64);
const heap = std.heap.smp_allocator;

pub const Sample = struct {
    wall_ns: u64 = 0,
    cpu_ns: u64 = 0,
    sync_ns: u64 = 0,
    peak_bytes: usize = 0,
    allocations: usize = 0,
    allocated_bytes: u64 = 0,
    rss_bytes: u64 = 0,
    minor_faults: u64 = 0,
    file_reads: u64 = 0,
    unaligned_writes: u64 = 0,
    fetches: u64 = 0,
    reused_bytes: u64 = 0,
    encoded_bytes: u64 = 0,
    read_calls: u64 = 0,
    read_cpu_ns: u64 = 0,
    concurrent_reads: usize = 0,
    write_calls: u64 = 0,
    write_cpu_ns: u64 = 0,
    written_bytes: u64 = 0,
    overlap_bytes: u64 = 0,
};

pub const Trial = struct {
    result: Sample = .{},
    memory: Memory = .{},
    wall: Io.Timestamp = .zero,
    cpu: Io.Timestamp = .zero,
    reads: Count = .init(0),
    read_cpu: Count = .init(0),
    active: Atomic = .init(0),
    peak: Atomic = .init(0),
    file_reads: Count = .init(0),
    unaligned: Count = .init(0),
    writes: Count = .init(0),
    write_cpu: Count = .init(0),
    written: Count = .init(0),
    writers: Atomic = .init(0),
    overlap: Count = .init(0),

    pub fn allocator(t: *Trial) Allocator {
        return .{ .ptr = &t.memory, .vtable = &Memory.vtable };
    }

    // Exclude the setup cost of a primed scanner or cache. It must still be
    // deinitialized before finish, so leaks are checked over the full lifetime.
    pub fn prime(t: *Trial) void {
        const live = t.memory.live.load(.monotonic);
        t.memory.baseline = live;
        t.memory.peak.store(live, .monotonic);
        t.memory.calls.store(0, .monotonic);
        t.memory.allocated.store(0, .monotonic);
    }

    pub fn start(t: *Trial) void {
        current = t;
        t.cpu = .now(base, .cpu_process);
        t.wall = .now(base, .awake);
    }

    pub fn stop(t: *Trial) void {
        t.result.wall_ns = elapsed(t.wall, .awake);
        t.result.cpu_ns = elapsed(t.cpu, .cpu_process);
        current = null;
    }

    pub fn detach(t: *Trial) void {
        if (current == t) current = null;
    }

    pub fn finish(t: *Trial) !Sample {
        if (t.memory.live.load(.monotonic) != 0) return error.LeakedAllocation;
        if (current != null or t.result.wall_ns == 0) return error.InvalidTimer;
        t.result.peak_bytes = t.memory.peak.load(.monotonic) - t.memory.baseline;
        t.result.allocated_bytes = t.memory.allocated.load(.monotonic);
        t.result.file_reads = t.file_reads.load(.monotonic);
        t.result.unaligned_writes = t.unaligned.load(.monotonic);
        t.result.allocations = t.memory.calls.load(.monotonic);
        t.result.read_calls = t.reads.load(.monotonic);
        t.result.read_cpu_ns = t.read_cpu.load(.monotonic);
        t.result.concurrent_reads = t.peak.load(.monotonic);
        t.result.write_calls = t.writes.load(.monotonic);
        t.result.write_cpu_ns = t.write_cpu.load(.monotonic);
        t.result.written_bytes = t.written.load(.monotonic);
        t.result.overlap_bytes = t.overlap.load(.monotonic);
        return t.result;
    }
};

var base: Io = undefined;
var table: Io.VTable = undefined;
var current: ?*Trial = null;

pub fn instrument(io: Io) Io {
    base = io;
    table = io.vtable.*;
    table.fileReadPositional = read;
    table.fileWritePositional = write;
    table.batchAwaitConcurrent = wait;
    return .{ .userdata = io.userdata, .vtable = &table };
}

pub fn elapsed(start: Io.Timestamp, clock: Io.Clock) u64 {
    return @intCast(@max(0, start.untilNow(base, clock).toNanoseconds()));
}

fn wait(ctx: ?*anyopaque, batch: *Io.Batch, timeout: Io.Timeout) Io.Batch.AwaitConcurrentError!void {
    const call = base.vtable.batchAwaitConcurrent;
    const t = current orelse return call(ctx, batch, timeout);
    if (batch.storage.len != 1 or batch.submitted.head == .none or
        batch.storage[0].submission.operation != .net_read) return call(ctx, batch, timeout);
    const n = t.active.fetchAdd(1, .monotonic) + 1;
    _ = t.peak.fetchMax(n, .monotonic);
    defer _ = t.active.fetchSub(1, .monotonic);
    const start = Io.Timestamp.now(base, .cpu_thread);
    try call(ctx, batch, timeout);
    _ = t.read_cpu.fetchAdd(elapsed(start, .cpu_thread), .monotonic);
    _ = t.reads.fetchAdd(1, .monotonic);
}

fn read(ctx: ?*anyopaque, file: Io.File, data: []const []u8, offset: u64) Io.File.ReadPositionalError!usize {
    const n = try base.vtable.fileReadPositional(ctx, file, data, offset);
    if (current) |t| _ = t.file_reads.fetchAdd(1, .monotonic);
    return n;
}

fn write(
    ctx: ?*anyopaque,
    file: Io.File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) Io.File.WritePositionalError!usize {
    const call = base.vtable.fileWritePositional;
    const t = current orelse return call(ctx, file, header, data, splat, offset);
    const others = t.writers.fetchAdd(1, .monotonic);
    defer _ = t.writers.fetchSub(1, .monotonic);
    const start = Io.Timestamp.now(base, .cpu_thread);
    const n = try call(ctx, file, header, data, splat, offset);
    _ = t.write_cpu.fetchAdd(elapsed(start, .cpu_thread), .monotonic);
    _ = t.writes.fetchAdd(1, .monotonic);
    if ((offset + n) % std.heap.pageSize() != 0) _ = t.unaligned.fetchAdd(1, .monotonic);
    _ = t.written.fetchAdd(n, .monotonic);
    if (others >= 2) _ = t.overlap.fetchAdd(n, .monotonic);
    return n;
}

// Count requested bytes, independent of OS page size and allocator retention.
const Memory = struct {
    live: Atomic = .init(0),
    peak: Atomic = .init(0),
    calls: Atomic = .init(0),
    baseline: usize = 0,
    allocated: Count = .init(0),

    const vtable: Allocator.VTable = .{
        .alloc = alloc,
        .resize = resize,
        .remap = remap,
        .free = free,
    };

    fn record(raw: *anyopaque, before: usize, after: usize) void {
        const m: *Memory = @ptrCast(@alignCast(raw));
        if (after > 0) _ = m.calls.fetchAdd(1, .monotonic);
        if (after > before) {
            const n = after - before;
            _ = m.allocated.fetchAdd(n, .monotonic);
            const live = m.live.fetchAdd(n, .monotonic) + n;
            _ = m.peak.fetchMax(live, .monotonic);
        } else _ = m.live.fetchSub(before - after, .monotonic);
    }

    fn alloc(p: *anyopaque, len: usize, a: std.mem.Alignment, ret: usize) ?[*]u8 {
        const ptr = heap.rawAlloc(len, a, ret) orelse return null;
        record(p, 0, len);
        return ptr;
    }

    fn resize(p: *anyopaque, buf: []u8, a: std.mem.Alignment, len: usize, ret: usize) bool {
        if (!heap.rawResize(buf, a, len, ret)) return false;
        record(p, buf.len, len);
        return true;
    }

    fn remap(p: *anyopaque, buf: []u8, a: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        const ptr = heap.rawRemap(buf, a, len, ret) orelse return null;
        record(p, buf.len, len);
        return ptr;
    }

    fn free(p: *anyopaque, buf: []u8, a: std.mem.Alignment, ret: usize) void {
        record(p, buf.len, 0);
        heap.rawFree(buf, a, ret);
    }
};
