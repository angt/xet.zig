//! The same executable serves deterministic Xorbs in a separate process.
//! The parent keeps stdin open. Losing the parent also ends the listener.
const std = @import("std");
const Io = std.Io;
const xet = @import("xet");
const fixture = @import("fixture.zig");
const Server = @This();
const Batch = fixture.Batch;

pub const rate = 400 * fixture.MiB;
io: Io,
image: fixture.Image,
plans: [2][]const u8,
batch_plan: []const u8,
batch_body: []const u8,
uploads: []const xet.xorb.Serialized,
fetches: std.atomic.Value(u64) = .init(0),
mutex: Io.Mutex = .init,
deadline: i96 = 0,

pub fn start(io: Io, a: std.mem.Allocator, mib: usize) !struct { child: std.process.Child, port: u16 } {
    const exe = try std.process.executablePathAlloc(io, a);
    const count = try std.fmt.allocPrint(a, "{d}", .{mib});
    var child = try std.process.spawn(io, .{
        .argv = &.{ exe, "--serve", count },
        .stdin = .pipe,
        .stdout = .pipe,
    });
    errdefer child.kill(io);
    var buf: [16]u8 = undefined;
    var pipe = child.stdout.?.readerStreaming(io, &buf);
    const port = try pipe.interface.takeInt(u16, .little);
    return .{ .child = child, .port = port };
}

pub fn serve(io: Io, a: std.mem.Allocator, mib: usize) !void {
    var tmp = std.heap.ArenaAllocator.init(std.heap.smp_allocator);
    defer tmp.deinit();
    const input = try fixture.Input.init(tmp.allocator(), mib * fixture.MiB, .random);
    const image = try fixture.Image.init(a, input);
    // Serial uploads submit at most 16 frames per Xorb. Derive their
    // expected wire bodies independently from the canonical file chunks.
    const raw = try fixture.Input.fromBytes(tmp.allocator(), input.bytes[0..fixture.size]);
    const uploads = try a.alloc(xet.xorb.Serialized, @divCeil(raw.chunks.len, 16));
    for (uploads, 0..) |*slot, i| {
        const part = raw.chunks[i * 16 .. @min(raw.chunks.len, (i + 1) * 16)];
        slot.* = try xet.xorb.serialize(a, part, .none);
    }
    var chunks: [Batch.count]xet.chunker.Chunk = undefined;
    for (&chunks, 0..) |*chunk, i| {
        const bytes = input.bytes[i * Batch.page ..][0..Batch.page];
        chunk.* = .{ .data = bytes, .hash = xet.hash.keyed(xet.data_key, bytes) };
    }
    const batch = try xet.xorb.serialize(a, &chunks, .none);

    const addr: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try addr.listen(io, .{});
    defer listener.deinit(io);
    const port = listener.socket.address.getPort();
    var s: Server = .{
        .io = io,
        .image = image,
        .uploads = uploads,
        .batch_plan = try batchPlan(a, batch, port, &chunks),
        .batch_body = batch.bytes[0..batch.body_length],
        .plans = .{ try plan(a, image, port, "fast"), try plan(a, image, port, "paced") },
    };
    _ = tmp.reset(.free_all);
    var task = try io.concurrent(accept, .{ &s, &listener });
    defer task.cancel(io);
    var ready: [2]u8 = undefined;
    std.mem.writeInt(u16, &ready, port, .little);
    try Io.File.stdout().writeStreamingAll(io, &ready);
    var byte: [1]u8 = undefined;
    // The parent requests a count after each client exits. The two pipes
    // also bound the server lifetime if the benchmark gets interrupted.
    while (true) {
        _ = Io.File.stdin().readStreaming(io, &.{&byte}) catch |err| switch (err) {
            error.EndOfStream => return,
            else => return err,
        };
        var count: [8]u8 = undefined;
        std.mem.writeInt(u64, &count, s.fetches.swap(0, .monotonic), .little);
        try Io.File.stdout().writeStreamingAll(io, &count);
    }
}

pub fn countFetches(io: Io, child: *std.process.Child) !u64 {
    try child.stdin.?.writeStreamingAll(io, "?");
    var buf: [8]u8 = undefined;
    var pipe = child.stdout.?.readerStreaming(io, &buf);
    return pipe.interface.takeInt(u64, .little);
}

fn plan(a: std.mem.Allocator, image: fixture.Image, port: u16, mode: []const u8) ![]const u8 {
    var out: Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    try w.writeAll("{\"terms\":[");
    for (image.plan.terms, 0..) |term, i| {
        if (i != 0) try w.writeByte(',');
        const hex = xet.hash.toHex(term.hash);
        try std.json.Stringify.value(.{
            .hash = @as([]const u8, &hex),
            .range = term.range,
            .unpacked_length = term.unpacked_length,
        }, .{}, w);
    }
    try w.writeAll("],\"xorbs\":{");
    for (image.plan.locations, 0..) |loc, i| {
        if (i != 0) try w.writeByte(',');
        try w.print("\"{s}\":[", .{xet.hash.toHex(loc.hash)});
        const url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}/{s}/{d}", .{ port, mode, i });
        try std.json.Stringify.value(.{
            .url = url,
            .ranges = .{.{ .chunks = loc.range, .bytes = loc.byte_range.? }},
        }, .{}, w);
        try w.writeByte(']');
    }
    try w.writeAll("}}");
    return out.written();
}

fn batchPlan(
    a: std.mem.Allocator,
    batch: xet.xorb.Serialized,
    port: u16,
    chunks: []const xet.chunker.Chunk,
) ![]const u8 {
    var out: Io.Writer.Allocating = .init(a);
    const w = &out.writer;
    const hash = xet.hash.toHex(batch.hash);
    try w.writeAll("{\"files\":{");
    for (chunks, 0..) |chunk, i| {
        if (i != 0) try w.writeByte(',');
        try w.print("\"{s}\":", .{xet.hash.toHex(try Batch.fileId(chunk))});
        try std.json.Stringify.value(.{.{
            .hash = @as([]const u8, &hash),
            .unpacked_length = Batch.page,
            .range = .{ .start = i, .end = i + 1 },
        }}, .{}, w);
    }
    try w.print("}},\"fetch_info\":{{\"{s}\":", .{hash});
    const url = try std.fmt.allocPrint(a, "http://127.0.0.1:{d}/batch/body", .{port});
    try std.json.Stringify.value(.{.{
        .url = url,
        .range = .{ .start = 0, .end = chunks.len },
        .url_range = .{ .start = 0, .end = batch.body_length - 1 },
    }}, .{}, w);
    try w.writeAll("}}");
    return out.written();
}

fn accept(s: *Server, listener: *Io.net.Server) void {
    var group: Io.Group = .init;
    defer group.cancel(s.io);
    while (true) {
        const stream = listener.accept(s.io) catch return;
        group.concurrent(s.io, connection, .{ s, stream }) catch {
            stream.close(s.io);
            return;
        };
    }
}

fn connection(s: *Server, stream: Io.net.Stream) void {
    defer stream.close(s.io);
    var in: [8192]u8 = undefined;
    var out: [8192]u8 = undefined;
    var reader = stream.reader(s.io, &in);
    var writer = stream.writer(s.io, &out);
    var http = std.http.Server.init(&reader.interface, &writer.interface);
    while (true) {
        var req = http.receiveHead() catch return;
        s.respond(&req) catch |err| {
            std.debug.print("Loopback request failed ({s})\n", .{@errorName(err)});
            return;
        };
    }
}

fn respond(s: *Server, req: *std.http.Server.Request) !void {
    const target = req.head.target;
    if (std.mem.startsWith(u8, target, "/batch/v1/reconstructions")) return req.respond(s.batch_plan, .{});
    if (std.mem.startsWith(u8, target, "/upload/")) {
        const path = target["/upload/".len..];
        const prefix = "v1/xorbs/default/";
        var buf: [8192]u8 = undefined;
        if (std.mem.startsWith(u8, path, prefix)) {
            const id = try xet.hash.fromHex(path[prefix.len..]);
            for (s.uploads) |object| {
                if (!xet.hash.eql(object.hash, id)) continue;
                const body = try req.readerExpectContinue(&buf);
                const heap = std.heap.smp_allocator;
                const bytes = try body.allocRemaining(heap, .limited(3 * fixture.MiB));
                defer heap.free(bytes);
                if (!std.mem.eql(u8, bytes, object.bytes[0..object.body_length])) return error.BadUpload;
                return req.respond("", .{});
            }
            return error.UnknownXorb;
        }
        if (!std.mem.eql(u8, path, "v2/shards")) return error.UnknownPath;
        const body = try req.readerExpectContinue(&buf);
        const heap = std.heap.smp_allocator;
        const shard = try body.allocRemaining(heap, .limited(fixture.MiB));
        defer heap.free(shard);
        _ = try xet.shard.Reader.init(shard);
        return req.respond("{\"type\":\"result\"}\n", .{});
    }
    const batch = std.mem.eql(u8, target, "/batch/body");
    const paced = std.mem.startsWith(u8, target, "/paced/");
    const bytes = if (batch) s.batch_body else blk: {
        if (!paced and !std.mem.startsWith(u8, target, "/fast/")) return error.UnknownPath;
        const path = target[if (paced) @as(usize, 7) else 6..];
        if (std.mem.startsWith(u8, path, "v2/reconstructions/"))
            return req.respond(s.plans[@intFromBool(paced)], .{});
        const i = try std.fmt.parseInt(usize, path, 10);
        if (i >= s.image.bodies.len) return error.InvalidObject;
        break :blk s.image.bodies[i];
    };
    var buf: [80]u8 = undefined;
    const range = try std.fmt.bufPrint(&buf, "bytes 0-{d}/{d}", .{ bytes.len - 1, bytes.len });
    const opts: std.http.Server.Request.RespondOptions = .{
        .status = .partial_content,
        .extra_headers = &.{.{ .name = "Content-Range", .value = range }},
    };
    _ = s.fetches.fetchAdd(1, .monotonic);
    if (!paced) return req.respond(bytes, opts);
    var body = try req.respondStreaming(&.{}, .{ .content_length = bytes.len, .respond_options = opts });
    var pos: usize = 0;
    while (pos < bytes.len) {
        const end = @min(bytes.len, pos + 65536);
        // All connections draw from the same clock, so more readers do not raise the cap.
        try s.mutex.lock(s.io);
        const now = Io.Clock.awake.now(s.io).nanoseconds;
        s.deadline = @max(now, s.deadline) + @as(i96, @intCast((end - pos) * @as(u64, 1_000_000_000) / rate));
        const delay = s.deadline - now;
        s.mutex.unlock(s.io);
        try Io.sleep(s.io, .fromNanoseconds(delay), .awake);
        try body.writer.writeAll(bytes[pos..end]);
        try body.flush();
        pos = end;
    }
    try body.end();
}
