//! The same executable serves deterministic Xorbs in a separate process.
//! The parent keeps stdin open. Losing the parent also ends the listener.
const std = @import("std");
const Io = std.Io;
const xet = @import("xet");
const fixture = @import("fixture.zig");
const Server = @This();

pub const rate = 400 * fixture.MiB;
io: Io,
image: fixture.Image,
plans: [2][]const u8,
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
    const input = try fixture.Input.init(tmp.allocator(), mib * fixture.MiB, false);
    const image = try fixture.Image.init(a, input);
    _ = tmp.reset(.free_all);

    const addr: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var listener = try addr.listen(io, .{});
    defer listener.deinit(io);
    const port = listener.socket.address.getPort();
    var s: Server = .{
        .io = io,
        .image = image,
        .plans = .{ try plan(a, image, port, "fast"), try plan(a, image, port, "paced") },
    };
    var task = try io.concurrent(accept, .{ &s, &listener });
    defer task.cancel(io);
    var ready: [2]u8 = undefined;
    std.mem.writeInt(u16, &ready, port, .little);
    try Io.File.stdout().writeStreamingAll(io, &ready);
    var byte: [1]u8 = undefined;
    _ = Io.File.stdin().readStreaming(io, &.{&byte}) catch |err| switch (err) {
        error.EndOfStream => return,
        else => return err,
    };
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
        s.respond(&req) catch return;
    }
}

fn respond(s: *Server, req: *std.http.Server.Request) !void {
    const target = req.head.target;
    const paced = std.mem.startsWith(u8, target, "/paced/");
    if (!paced and !std.mem.startsWith(u8, target, "/fast/")) return error.UnknownPath;
    const path = target[if (paced) @as(usize, 7) else 6..];
    if (std.mem.startsWith(u8, path, "v2/reconstructions/"))
        return req.respond(s.plans[@intFromBool(paced)], .{});

    const i = try std.fmt.parseInt(usize, path, 10);
    if (i >= s.image.bodies.len) return error.InvalidObject;
    const bytes = s.image.bodies[i];
    var buf: [80]u8 = undefined;
    const range = try std.fmt.bufPrint(&buf, "bytes 0-{d}/{d}", .{ bytes.len - 1, bytes.len });
    const opts: std.http.Server.Request.RespondOptions = .{
        .status = .partial_content,
        .extra_headers = &.{.{ .name = "Content-Range", .value = range }},
    };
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
