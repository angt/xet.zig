//! Let readers wait for regions of a temporary file. The producer owns the
//! writer and signals a terminal result even when reconstruction fails.

const std = @import("std");
const Io = std.Io;
pub const workers = 16;

/// One producer and any number of readers. Hold this value at a stable address.
/// Start the producer separately and check its result before publishing the file.
pub const Fill = struct {
    io: Io,
    /// An empty, readable and writable regular file without append mode.
    /// Keep it open and exclusive to this fill until all calls end.
    file: Io.File,

    mutex: Io.Mutex = .init,
    changed: Io.Condition = .init,
    result: ?anyerror!u64 = null,
    // The writer publishes and clears this slice under the mutex before Client.fill returns.
    regions: []const Region = &.{},

    const Region = struct { start: u64, end: u64 };

    /// Wake readers if the producer could not be started.
    pub fn fail(f: *Fill, err: anyerror) void {
        f.finish(err);
    }

    fn finish(f: *Fill, result: anyerror!u64) void {
        f.mutex.lockUncancelable(f.io);
        defer f.mutex.unlock(f.io);
        std.debug.assert(f.result == null);
        f.regions = &.{};
        f.result = result;
        f.changed.broadcast(f.io);
    }

    /// Wait for len bytes at start. Does not wait for unrelated writes.
    pub fn wait(f: *Fill, start: u64, len: u64) !void {
        if (len == 0) return;
        const end = std.math.add(u64, start, len) catch return error.InvalidRange;
        try f.mutex.lock(f.io);
        defer f.mutex.unlock(f.io);
        while (f.result == null) {
            for (f.regions) |r| if (r.start <= start and end <= r.end) return;
            try f.changed.wait(f.io, &f.mutex);
        }
        if (end > try f.result.?) return error.InvalidRange;
    }

    /// Read exactly dest.len bytes from the destination as soon as they are written.
    pub fn read(f: *Fill, start: u64, dest: []u8) !void {
        try f.wait(start, dest.len);
        if (try f.file.readPositionalAll(f.io, dest, start) != dest.len) return error.SizeMismatch;
    }
};

// Only an active producer needs the writer and the region table. Clear the
// borrowed slice under the reader lock before returning from Client.fill.
pub const Producer = struct {
    fill: *Fill,
    writer: Io.File.Writer,
    regions: [workers]Fill.Region = undefined,

    pub fn init(f: *Fill, buffer: []u8, live: bool) Producer {
        var w = f.file.writer(f.io, buffer);
        if (live) w.interface.vtable = &.{ .drain = drain };
        return .{ .fill = f, .writer = w };
    }

    pub fn finish(p: *Producer, result: anyerror!u64) void {
        p.fill.finish(result);
    }
};

pub fn drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
    const out: *Io.File.Writer = @alignCast(@fieldParentPtr("interface", w));
    const start = out.pos;
    const n = try Io.File.Writer.drain(w, data, splat);
    publish(out, start, out.pos);
    return n;
}

// Each slot grows a single contiguous run. The first slot extends the prefix,
// and slots cannot be reused until all earlier work joins that prefix.
pub fn publish(out: *Io.File.Writer, start: u64, end: u64) void {
    if (out.interface.vtable.drain != drain or start == end) return;
    const o: *Producer = @fieldParentPtr("writer", out);
    const f = o.fill;
    f.mutex.lockUncancelable(f.io);
    defer f.mutex.unlock(f.io);
    var region: Fill.Region = .{ .start = start, .end = end };
    var count = f.regions.len;
    var i: usize = 0;
    while (i < count) {
        const r = o.regions[i];
        if (r.end == start) {
            region.start = r.start;
        } else if (r.start == end) {
            region.end = r.end;
        } else {
            i += 1;
            continue;
        }
        count -= 1;
        o.regions[i] = o.regions[count];
    }
    o.regions[count] = region;
    f.regions = o.regions[0 .. count + 1];
    f.changed.broadcast(f.io);
}

test "fill publishes only actual writes and joins both sides of a gap" {
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "tmp", .{ .read = true });
    defer file.close(io);
    var f: Fill = .{ .io = io, .file = file };
    var buf: [8]u8 = undefined;
    var out = Producer.init(&f, &buf, true);
    try out.writer.interface.writeAll("ab");
    try t.expectEqual(0, f.regions.len);
    try out.writer.interface.flush();
    try file.writePositionalAll(io, "ef", 4);
    publish(&out.writer, 4, 6);
    try t.expectEqual(2, f.regions.len);
    try f.read(4, buf[0..2]);
    try t.expectEqualStrings("ef", buf[0..2]);
    var canceled = try io.concurrent(Fill.wait, .{ &f, 1, 4 });
    try t.expectError(error.Canceled, canceled.cancel(io));
    var pending = try io.concurrent(Fill.read, .{ &f, 1, buf[0..4] });
    defer pending.cancel(io) catch {};
    try file.writePositionalAll(io, "cd", 2);
    publish(&out.writer, 2, 4);
    try t.expectEqual(1, f.regions.len);
    try pending.await(io);
    try t.expectEqualStrings("bcde", buf[0..4]);
    f.finish(error.HashMismatch);
    try t.expectEqual(0, f.regions.len);
    try t.expectError(error.HashMismatch, f.read(0, buf[0..1]));
}

test "fill tracks one bounded window across many rounds" {
    var f = Fill{ .io = std.testing.io, .file = .stdout() };
    var out = Producer.init(&f, &.{}, true);
    for (0..100) |i| {
        const base = i * 2 * workers;
        for (0..workers) |j| {
            const start = base + j * 2;
            publish(&out.writer, start, start + 1);
        }
        try std.testing.expectEqual(workers, f.regions.len);
        for (0..workers) |j| {
            const end = base + 2 * (workers - j);
            publish(&out.writer, end - 1, end);
        }
        try std.testing.expectEqual(1, f.regions.len);
        try std.testing.expectEqual(0, f.regions[0].start);
        try std.testing.expectEqual(base + 2 * workers, f.regions[0].end);
    }
    f.finish(100 * 2 * workers);
    try std.testing.expectEqual(0, f.regions.len);
    try f.wait(0, 100 * 2 * workers);
}

test "a short drain publishes only the committed prefix even if the next write fails" {
    const t = std.testing;
    const Short = struct {
        fn write(ctx: ?*anyopaque, file: Io.File, header: []const u8, _: []const []const u8, _: usize, offset: u64) Io.File.WritePositionalError!usize {
            if (offset != 0) return error.NoSpaceLeft;
            return t.io.vtable.fileWritePositional(ctx, file, header[0..2], &.{""}, 1, offset);
        }
    };
    var vt = t.io.vtable.*;
    vt.fileWritePositional = Short.write;
    const io: Io = .{ .vtable = &vt, .userdata = t.io.userdata };
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "short", .{ .read = true });
    defer file.close(io);
    var buf: [4]u8 = undefined;
    var f: Fill = .{ .io = io, .file = file };
    var out = Producer.init(&f, &buf, true);
    try out.writer.interface.writeAll("abcd");
    try t.expectError(error.WriteFailed, out.writer.interface.flush());
    try t.expectEqual(error.NoSpaceLeft, out.writer.err.?);
    try t.expectEqual(2, try file.length(io));
    try t.expectEqual(1, f.regions.len);
    try t.expectEqual(2, f.regions[0].end);
    try f.wait(0, 2);
    f.finish(out.writer.err.?);
    try t.expectError(error.NoSpaceLeft, f.wait(0, 2));
}
