const std = @import("std");
const xet = @import("xet");
const Io = std.Io;
const a = std.testing.allocator;
const io = std.testing.io;
const Cache = xet.Cache;

const Source = struct {
    object: xet.xorb.Serialized,
    opens: std.atomic.Value(usize) = .init(0),
    gate: Io.Event = .unset,
    blocked: bool = false,

    const parts = [_][]const u8{ "aaa", "BBBB", "cc" };

    fn init() !Source {
        var chunks: [parts.len]xet.xorb.Chunk = undefined;
        for (&chunks, parts) |*c, data| c.* = .{ .data = data, .hash = xet.hash.data(data) };
        return .{ .object = try xet.xorb.serialize(a, &chunks, .none) };
    }

    fn opener(s: *Source) xet.stream.Opener {
        return .{ .context = s, .open_fn = open, .close_fn = close };
    }

    fn open(ctx: *anyopaque, req: xet.stream.Request) !*Io.Reader {
        const s: *Source = @ptrCast(@alignCast(ctx));
        _ = s.opens.fetchAdd(1, .monotonic);
        if (s.blocked) try s.gate.wait(io);
        const range = req.byte_range.?;
        const reader = try a.create(Io.Reader);
        reader.* = .fixed(s.object.bytes[range.start .. range.end + 1]);
        return reader;
    }

    fn close(_: *anyopaque, reader: *Io.Reader) void {
        a.destroy(reader);
    }

    const Piece = struct {
        terms: [1]xet.recon.Term,
        locations: [1]xet.recon.Location,

        fn view(p: *const Piece) xet.recon.Plan {
            return .{ .terms = &p.terms, .locations = &p.locations };
        }
    };

    fn piece(s: *Source, first: u32, end: u32, url: []const u8) !Piece {
        var size: u32 = 0;
        for (s.object.nodes[first..end]) |node| size += @intCast(node.size);
        const range: xet.recon.Range = .{ .start = first, .end = end };
        const frames = try xet.xorb.Frames.init(s.object.bytes);
        return .{ .terms = .{.{
            .hash = s.object.hash,
            .range = range,
            .unpacked_length = size,
        }}, .locations = .{.{
            .hash = s.object.hash,
            .range = range,
            .byte_range = try frames.range(first, end),
            .url = url,
        }} };
    }
};

fn fileId(bytes: []const u8) !xet.Hash {
    return xet.hash.file(a, &.{.{ .hash = xet.hash.data(bytes), .size = bytes.len }});
}

fn read(c: *Cache, s: *Source, plan: *const xet.recon.Plan, dest: []u8) anyerror!void {
    var w: Io.Writer = .fixed(dest);
    const count = try c.tryConsume(a, plan, s.opener(), &w, .{}) orelse return error.Bypass;
    try std.testing.expectEqual(dest.len, count);
    try std.testing.expectEqual(dest.len, w.end);
}

fn waitFor(counter: anytype, expected: usize) !void {
    for (0..4000) |_| {
        const n = if (@TypeOf(counter) == *Cache) counter.stats().joins else counter.load(.monotonic);
        if (n >= expected) return;
        try Io.sleep(io, .fromMilliseconds(1), .awake);
    }
    return error.TimedOut;
}

test "cold and cached verification capture the original short chunks" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const piece = try s.piece(0, 3, "stored");
    var plan = piece.view();
    plan.file_hash = try xet.hash.file(a, s.object.nodes);
    var c = try Cache.init(a, io, .{});
    defer c.deinit();
    var nodes: std.ArrayList(xet.hash.Node) = .empty;
    defer nodes.deinit(a);
    for ([_]usize{ 1, 4 }) |window| {
        nodes.clearRetainingCapacity();
        var bytes: [9]u8 = undefined;
        var writer: Io.Writer = .fixed(&bytes);
        const n = try c.tryConsume(a, &plan, s.opener(), &writer, .{ .window = window, .chunks = &nodes });
        try std.testing.expectEqual(bytes.len, n.?);
        try std.testing.expectEqualStrings("aaaBBBBcc", &bytes);
        try std.testing.expectEqualSlices(xet.hash.Node, s.object.nodes, nodes.items);
    }
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
}

test "Xorb cache shares a verified fill with another file and a canceled reader without retaining data" {
    var source = try Source.init();
    defer source.object.deinit(a);
    const full_data = try source.piece(0, 3, "first-grant");
    var full = full_data.view();
    full.file_hash = try fileId("aaaBBBBcc");
    const other_data = try source.piece(1, 2, "independent-grant");
    var other = other_data.view();
    other.offset_into_first_range = 1;
    other.output_length = 2;
    var c = try Cache.init(a, io, .{ .retain = false, .max_entries = 1, .max_bytes = 33 });
    defer c.deinit();
    source.blocked = true;
    var file: [9]u8 = undefined;
    var sub: [2]u8 = undefined;
    var unused: [2]u8 = undefined;
    var leader = try io.concurrent(read, .{ &c, &source, &full, &file });
    defer leader.cancel(io) catch {};
    try waitFor(&source.opens, 1);
    var reader = try io.concurrent(read, .{ &c, &source, &other, &sub });
    defer reader.cancel(io) catch {};
    var canceled = try io.concurrent(read, .{ &c, &source, &other, &unused });
    defer canceled.cancel(io) catch {};
    try waitFor(&c, 2);
    try std.testing.expectError(error.Canceled, canceled.cancel(io));
    source.gate.set(io);
    try leader.await(io);
    try reader.await(io);
    try std.testing.expectEqualStrings("aaaBBBBcc", &file);
    try std.testing.expectEqualStrings("BB", &sub);
    try std.testing.expectEqual(1, source.opens.load(.monotonic));
    try std.testing.expectEqual(0, c.stats().bytes);
    try std.testing.expectEqual(0, c.stats().entries);
}

test "Xorb cache pins verified views, evicts idle runs and bypasses oversized transfers" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const full_data = try s.piece(0, 3, "first");
    var full = full_data.view();
    full.file_hash = try fileId("aaaBBBBcc");
    var other_data = try s.piece(2, 3, "second");
    var other = other_data.view();
    var c = try Cache.init(a, io, .{ .max_entries = 1, .max_bytes = 33 });
    defer c.deinit();
    var buf: [9]u8 = undefined;
    try read(&c, &s, &full, &buf);
    try read(&c, &s, &other, buf[0..2]);
    try std.testing.expectEqualStrings("cc", buf[0..2]);
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
    other_data.terms[0].hash = xet.hash.data("another object");
    other_data.locations[0].hash = other.terms[0].hash;
    {
        var view = (try c.get(full.file_hash.?, .{ .start = 2, .end = 6 })).?;
        defer view.release();
        try std.testing.expectError(error.Bypass, read(&c, &s, &other, buf[0..2]));
        try std.testing.expectEqualStrings("aBBBB", view.bytes);
    }
    try read(&c, &s, &other, buf[0..2]);
    try std.testing.expectEqual(1, c.stats().evictions);
    try std.testing.expectEqual(10, c.stats().bytes);
    try std.testing.expect(try c.get(full.file_hash.?, null) == null);
    var tiny = try Cache.init(a, io, .{ .max_bytes = 8 });
    defer tiny.deinit();
    try std.testing.expectError(error.Bypass, read(&tiny, &s, &full, &buf));
    try std.testing.expectEqual(2, s.opens.load(.monotonic));
}

test "Xorb cache never publishes a failed verification and drops poisoned range data" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const plan_data = try s.piece(0, 3, "grant");
    var plan = plan_data.view();
    const id = try fileId("aaaBBBBcc");
    var buf: [9]u8 = @splat(0);
    var c = try Cache.init(a, io, .{});
    defer c.deinit();
    plan.file_hash = id;
    s.object.bytes[8] ^= 1;
    var chunks: std.ArrayList(xet.hash.Node) = .empty;
    defer chunks.deinit(a);
    try chunks.append(a, .{ .hash = id, .size = 9 });
    var writer: Io.Writer = .fixed(&buf);
    try std.testing.expectError(error.HashMismatch, c.tryConsume(a, &plan, s.opener(), &writer, .{ .chunks = &chunks }));
    try std.testing.expectEqual(1, chunks.items.len);
    try std.testing.expectEqual(0, c.stats().bytes);
    try std.testing.expect(try c.get(id, null) == null);
    try std.testing.expect(std.mem.allEqual(u8, &buf, 0));
    plan.file_hash = null;
    try read(&c, &s, &plan, &buf);
    try std.testing.expect(try c.get(id, null) == null);
    s.object.bytes[8] ^= 1;
    plan.file_hash = id;
    try std.testing.expectError(error.Bypass, read(&c, &s, &plan, &buf));
    try std.testing.expectEqual(0, c.stats().bytes);
    try read(&c, &s, &plan, &buf);
    try std.testing.expectEqualStrings("aaaBBBBcc", &buf);
    var hit = (try c.get(id, null)).?;
    defer hit.release();
    try std.testing.expectEqualStrings(&buf, hit.bytes);
}

test "Xorb cache releases failed reservations and wakes followers on producer cancellation" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const plan_data = try s.piece(0, 3, "grant");
    var plan = plan_data.view();
    var c = try Cache.init(a, io, .{});
    defer c.deinit();
    s.blocked = true;
    var buf: [9]u8 = undefined;
    var follower: [9]u8 = undefined;
    var first = try io.concurrent(read, .{ &c, &s, &plan, &buf });
    defer first.cancel(io) catch {};
    try waitFor(&s.opens, 1);
    var second = try io.concurrent(read, .{ &c, &s, &plan, &follower });
    defer second.cancel(io) catch {};
    try waitFor(&c, 1);
    try std.testing.expectError(error.Canceled, first.cancel(io));
    try std.testing.expectError(error.Bypass, second.await(io));
    try std.testing.expectEqual(0, c.stats().entries);
    s.blocked = false;
    try read(&c, &s, &plan, &buf);
    try std.testing.expectEqualStrings("aaaBBBBcc", &buf);
}

test "Xorb cache handles allocation failure at every reservation and decode" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const plan_data = try s.piece(0, 3, "grant");
    var plan = plan_data.view();
    plan.file_hash = try fileId("aaaBBBBcc");
    const Check = struct {
        fn run(alloc: std.mem.Allocator, source: *Source, p: *const xet.recon.Plan) !void {
            var c = try Cache.init(alloc, io, .{ .max_entries = 2, .retain = false });
            defer c.deinit();
            var buf: [18]u8 = undefined;
            var w: Io.Writer = .fixed(&buf);
            var chunks: std.ArrayList(xet.hash.Node) = .empty;
            defer chunks.deinit(alloc);
            const n = try c.tryConsume(alloc, p, source.opener(), &w, .{ .chunks = &chunks });
            try std.testing.expectEqual(9 * p.terms.len, n.?);
            try std.testing.expectEqual(1, chunks.items.len);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{ &s, &plan });
    var repeated = xet.recon.Plan{ .terms = &.{ plan.terms[0], plan.terms[0] }, .locations = plan.locations };
    repeated.file_hash = try fileId("aaaBBBBccaaaBBBBcc");
    try std.testing.checkAllAllocationFailures(a, Check.run, .{ &s, &repeated });
}

test "Xorb cache writes verified spans across terms and only fetches the requested prefix" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const first = try s.piece(0, 1, "first");
    var last_data = try s.piece(1, 3, "last");
    var last = last_data.view();
    var plan = xet.recon.Plan{ .terms = &.{ first.terms[0], last.terms[0] }, .locations = &.{ first.locations[0], last.locations[0] } };
    const id = try fileId("aaaBBBBcc");
    var c = try Cache.init(a, io, .{ .max_entries = 2 });
    defer c.deinit();
    var buf: [9]u8 = undefined;
    plan.output_length = 2;
    try read(&c, &s, &plan, buf[0..2]);
    try std.testing.expectEqualStrings("aa", buf[0..2]);
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
    plan.output_length = null;
    plan.file_hash = id;
    try read(&c, &s, &plan, &buf);
    try std.testing.expectEqualStrings("aaaBBBBcc", &buf);
    try std.testing.expectEqual(2, s.opens.load(.monotonic));
    try std.testing.expect(try c.get(id, null) == null);
    var out: Io.Writer = .fixed(&buf);
    try std.testing.expectEqual(6, (try c.write(id, .{ .start = 2, .end = 7 }, &out)).?);
    try std.testing.expectEqualStrings("aBBBBc", out.buffered());
    out.end = 0;
    try std.testing.expectEqual(9, (try c.write(id, null, &out)).?);
    try std.testing.expectEqualStrings("aaaBBBBcc", out.buffered());
    var borrow = (try c.get(id, .{ .start = 0, .end = 0 })).?;
    defer borrow.release();
    last_data.terms[0].hash = xet.hash.data("replacement");
    last_data.locations[0].hash = last.terms[0].hash;
    try read(&c, &s, &last, buf[0..6]);
    out.end = 0;
    try std.testing.expect(try c.write(id, null, &out) == null);
    try std.testing.expectEqual(0, out.end);
}

test "Xorb cache fills a shared response in frame order and verifies in file order" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const grant = try s.piece(0, 3, "all");
    const first = try s.piece(0, 1, "first");
    const middle = try s.piece(1, 2, "middle");
    const last = try s.piece(2, 3, "last");
    const bytes = "ccBBBBaaacc";
    const plan = xet.recon.Plan{
        .terms = &.{ last.terms[0], middle.terms[0], first.terms[0], last.terms[0] },
        .locations = &grant.locations,
        .file_hash = try fileId(bytes),
    };
    var c = try Cache.init(a, io, .{ .max_entries = 4, .max_bytes = 33 });
    defer c.deinit();
    var buf: [bytes.len]u8 = undefined;
    var w: Io.Writer = .fixed(&buf);
    var chunks: std.ArrayList(xet.hash.Node) = .empty;
    defer chunks.deinit(a);
    var result = (try c.borrowPlan(a, &plan, s.opener(), .{ .window = 4, .chunks = &chunks })).?;
    try std.testing.expectEqual(2, result.reused);
    try std.testing.expectEqual(bytes.len, try result.write(&w));
    try std.testing.expectEqualStrings(bytes, w.buffered());
    try std.testing.expectEqual(1, chunks.items.len);
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
    try std.testing.expectEqual(33, c.stats().bytes);
    w.end = 0;
    try std.testing.expectEqual(bytes.len, (try c.write(plan.file_hash.?, null, &w)).?);
    try std.testing.expectEqualStrings(bytes, w.buffered());
}

test "Xorb cache copies overlapping frames and rejects an invalid shared fill" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const grant = try s.piece(0, 3, "all");
    const left = try s.piece(0, 2, "left");
    const right = try s.piece(1, 3, "right");
    const bytes = "BBBBccaaaBBBB";
    var terms = [_]xet.recon.Term{ right.terms[0], left.terms[0] };
    const plan = xet.recon.Plan{ .terms = &terms, .locations = &grant.locations, .file_hash = try fileId(bytes) };
    var c = try Cache.init(a, io, .{});
    defer c.deinit();
    var buf: [bytes.len]u8 = undefined;
    terms[0].unpacked_length = 3;
    try std.testing.expectError(error.SizeMismatch, read(&c, &s, &plan, &buf));
    try std.testing.expectEqual(0, c.stats().entries);
    try std.testing.expect(try c.borrow(plan.file_hash.?, null) == null);
    terms[0] = right.terms[0];
    try read(&c, &s, &plan, &buf);
    try std.testing.expectEqualStrings(bytes, &buf);
    try std.testing.expectEqual(2, s.opens.load(.monotonic));
    const last = try s.piece(2, 3, "last");
    try read(&c, &s, &last.view(), buf[0..2]);
    try std.testing.expectEqualStrings("cc", buf[0..2]);
    try std.testing.expectEqual(2, s.opens.load(.monotonic));
}

test "Xorb cache lends repeated spans and shared subranges after verifying each file" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const full = try s.piece(0, 3, "a");
    const mid_data = try s.piece(1, 2, "b");
    var mid = mid_data.view();
    mid.file_hash = try fileId("BBBB");
    var repeated = xet.recon.Plan{ .terms = &.{ full.terms[0], mid.terms[0], full.terms[0] }, .locations = &full.locations };
    const bytes = "aaaBBBBccBBBBaaaBBBBcc";
    repeated.file_hash = try fileId(bytes);
    var c = try Cache.init(a, io, .{ .max_entries = 3, .max_bytes = 33 });
    defer c.deinit();
    var buf: [bytes.len]u8 = undefined;
    try read(&c, &s, &repeated, &buf);
    try std.testing.expectEqualStrings(bytes, &buf);
    try read(&c, &s, &mid, buf[0..4]);
    var view = (try c.get(mid.file_hash.?, null)).?;
    defer view.release();
    try std.testing.expectEqualStrings("BBBB", view.bytes);
    @memset(&buf, 0);
    var sink: Io.Writer = .fixed(&buf);
    try std.testing.expectEqual(bytes.len, (try c.write(repeated.file_hash.?, null, &sink)).?);
    try std.testing.expectEqualStrings(bytes, sink.buffered());
    try std.testing.expectEqual(1, c.stats().entries);
    try std.testing.expectEqual(33, c.stats().bytes);
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
}

test "Xorb cache verifies repeated subranges across frame groups and partial chunks" {
    const size = 128 * 1024;
    const frame = try a.alloc(u8, size);
    defer a.free(frame);
    @memset(frame, 0x77);
    const chunk: xet.xorb.Chunk = .{ .data = frame, .hash = xet.hash.data(frame) };
    const tail: xet.xorb.Chunk = .{ .data = "abc", .hash = xet.hash.data("abc") };
    var chunks: [34]xet.xorb.Chunk = @splat(chunk);
    chunks[33] = tail;
    var s = Source{ .object = try xet.xorb.serialize(a, &chunks, .lz4) };
    defer s.object.deinit(a);
    const full = try s.piece(0, chunks.len, "full");
    const sub = try s.piece(15, 18, "other");
    var plan = xet.recon.Plan{ .terms = &.{ full.terms[0], sub.terms[0], sub.terms[0] }, .locations = &full.locations };

    const data = try a.alloc(u8, 39 * size + 3);
    defer a.free(data);
    @memset(data, 0x77);
    @memcpy(data[33 * size ..][0..3], "abc");
    const canonical = try xet.chunker.chunkBuffer(a, data);
    defer a.free(canonical);
    var expected: std.ArrayList(xet.hash.Node) = .empty;
    defer expected.deinit(a);
    for (canonical) |part| try expected.append(a, .{ .hash = part.hash, .size = part.data.len });
    plan.file_hash = try xet.hash.file(a, expected.items);
    const dest = try a.alloc(u8, data.len);
    defer a.free(dest);
    var cpu: Io.Threaded = .init(a, .{ .async_limit = .limited(2), .concurrent_limit = .nothing });
    defer cpu.deinit();
    const cases = [_]?xet.Compute{
        null,
        .{ .io = io },
        .{ .io = cpu.io(), .lanes = 3 },
        .{ .io = io, .lanes = 1 },
    };
    for (cases) |compute| {
        var c = try Cache.init(a, io, .{});
        defer c.deinit();
        var manifest: std.ArrayList(xet.hash.Node) = .empty;
        defer manifest.deinit(a);
        var sink: Io.Writer = .fixed(dest);
        const n = try c.tryConsume(a, &plan, s.opener(), &sink, .{
            .window = if (compute == null) 1 else 4,
            .compute = compute,
            .chunks = &manifest,
        });
        try std.testing.expectEqual(data.len, n.?);
        try std.testing.expectEqualSlices(u8, data, sink.buffered());
        try std.testing.expectEqualSlices(xet.hash.Node, expected.items, manifest.items);
        try std.testing.expectEqual(1, c.stats().entries);

        // A warm read has only frame offsets, including two nonzero starts.
        if (compute == null) {
            var read_back = (try c.borrowPlan(a, &plan, s.opener(), .{
                .compute = .{ .io = io, .min_bytes = 0 },
            })).?;
            defer read_back.release();
            try std.testing.expectEqual(data.len, read_back.reused);
        }
    }
    try std.testing.expectEqual(cases.len, s.opens.load(.monotonic));
}

test "Xorb cache borrows a clipped vector, pins every run and releases after writer failure" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const first = try s.piece(0, 1, "first");
    const last = try s.piece(1, 3, "last");
    var plan = xet.recon.Plan{ .terms = &.{ first.terms[0], last.terms[0] }, .locations = &.{ first.locations[0], last.locations[0] } };
    const id = try fileId("aaaBBBBcc");
    plan.file_hash = id;
    var c = try Cache.init(a, io, .{ .max_entries = 2, .retain = false });
    defer c.deinit();
    var sub = sub: {
        var full = (try c.borrowPlan(a, &plan, s.opener(), .{ .window = 2 })).?;
        defer full.release();
        try std.testing.expect(full.verified);
        try std.testing.expectEqual(9, full.len);
        try std.testing.expectEqual(0, full.reused);
        try std.testing.expectEqual(2, full.buffers().len);
        var copy = (try c.borrow(id, null)).?;
        var slot: ?Cache.View = null;
        var storage: [9]u8 = undefined;
        var writer: Io.Writer = .fixed(&storage);
        try std.testing.expectEqual(9, try copy.writeOrLend(&writer, &slot));
        try std.testing.expect(slot == null);
        try std.testing.expectEqualStrings("aaaBBBBcc", writer.buffered());
        var view = (try c.borrow(id, .{ .start = 2, .end = 7 })).?;
        try std.testing.expectEqual(full.buffers()[0].ptr + 2, view.buffers()[0].ptr);
        try std.testing.expectEqual(full.buffers()[1].ptr, view.buffers()[1].ptr);
        break :sub view;
    };
    {
        defer sub.release();
        // A hit on both ranges needs no transfer allocation for selecting URLs.
        var request = plan;
        request.file_hash = null;
        var hit = (try c.borrowPlan(std.testing.failing_allocator, &request, s.opener(), .{})).?;
        defer hit.release();
        try std.testing.expectEqual(9, hit.reused);
        const other_data = try s.piece(0, 3, "other");
        const other = other_data.view();
        try std.testing.expect(try c.borrowPlan(a, &other, s.opener(), .{}) == null);
        try std.testing.expectEqual(2, c.stats().entries);
        var tiny: Io.Writer = .fixed(&.{});
        try std.testing.expectError(error.WriteFailed, c.write(id, null, &tiny));
        const Short = struct {
            writer: Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
            bytes: [6]u8 = undefined,
            used: usize = 0,

            fn drain(w: *Io.Writer, data: []const []const u8, _: usize) Io.Writer.Error!usize {
                const self: *@This() = @fieldParentPtr("writer", w);
                const n = @min(2, data[0].len);
                @memcpy(self.bytes[self.used..][0..n], data[0][0..n]);
                self.used += n;
                return n;
            }
        };
        var short: Short = .{};
        try short.writer.writeVecAll(sub.buffers());
        try std.testing.expectEqualStrings("aBBBBc", &short.bytes);
        try std.testing.expectEqual(6, sub.len);
        try std.testing.expectEqual(6, sub.reused);
        try std.testing.expectEqualStrings("a", sub.buffers()[0]);
        try std.testing.expectEqualStrings("BBBBc", sub.buffers()[1]);
    }
    try std.testing.expectEqual(0, c.stats().entries);
    plan.file_hash = null;
    plan.offset_into_first_range = 4;
    plan.output_length = 3;
    var tail = (try c.borrowPlan(a, &plan, s.opener(), .{})).?;
    defer tail.release();
    try std.testing.expect(!tail.verified);
    try std.testing.expectEqualStrings("BBB", tail.buffers()[0]);
    try std.testing.expectEqual(3, s.opens.load(.monotonic));
    try std.testing.expect(try c.borrow(id, null) == null);
}

test "Xorb cache unwinds every pin if growing a borrowed vector fails" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const first = try s.piece(0, 1, "first");
    const last = try s.piece(1, 3, "last");
    var plan = xet.recon.Plan{ .terms = &.{ first.terms[0], last.terms[0] }, .locations = &.{ first.locations[0], last.locations[0] } };
    plan.file_hash = try fileId("aaaBBBBcc");
    const Check = struct {
        fn run(alloc: std.mem.Allocator, source: *Source, p: *const xet.recon.Plan) !void {
            var c = try Cache.init(alloc, io, .{ .max_entries = 2, .retain = false });
            defer c.deinit();
            var cold = (try c.borrowPlan(alloc, p, source.opener(), .{})).?;
            defer cold.release();
            var warm = (try c.borrow(p.file_hash.?, null)).?;
            defer warm.release();
            try std.testing.expectEqual(cold.len, warm.len);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{ &s, &plan });
}

test "Xorb cache borrows a prefix once per ID and rolls back pins on cancellation" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const first_data = try s.piece(0, 1, "first");
    var first = first_data.view();
    const next_data = try s.piece(1, 2, "next");
    var next = next_data.view();
    const id = try fileId("aaa");
    first.file_hash = id;
    next.file_hash = try fileId("BBBB");
    var cache = try Cache.init(a, io, .{ .max_entries = 2, .retain = false });
    defer cache.deinit();
    var warm = (try cache.borrowPlan(a, &first, s.opener(), .{})).?;
    const ids = [_]xet.Hash{ id, id, next.file_hash.?, id };
    var buf: [ids.len]Cache.View = undefined;
    const prefix = try cache.getPrefix(&ids, &buf);
    try std.testing.expectEqual(2, prefix.len);
    try std.testing.expectEqual(prefix[0].bytes.ptr, prefix[1].bytes.ptr);
    Cache.View.releaseAll(prefix);
    Cache.View.releaseAll(try cache.getPrefix(&.{}, &.{}));

    s.blocked = true;
    var bytes: [4]u8 = undefined;
    var producer = try io.concurrent(read, .{ &cache, &s, &next, &bytes });
    defer producer.cancel(io) catch {};
    try waitFor(&s.opens, 2);
    const ready = try cache.getReadyPrefix(&ids, &buf);
    try std.testing.expectEqual(2, ready.len);
    Cache.View.releaseAll(ready);
    try std.testing.expectEqual(0, cache.stats().joins);
    var waiter = try io.concurrent(Cache.getPrefix, .{ &cache, &ids, &buf });
    defer _ = waiter.cancel(io) catch {};
    try waitFor(&cache, 1);
    try std.testing.expectError(error.Canceled, waiter.cancel(io));
    warm.release();
    try std.testing.expectEqual(1, cache.stats().entries);
    s.gate.set(io);
    try producer.await(io);
    try std.testing.expectEqual(0, cache.stats().entries);
}

test "verified offsets survive repeated aliases and eviction" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const first = try s.piece(0, 1, "first");
    const count = 128;
    const terms: [count]xet.recon.Term = @splat(first.terms[0]);
    var plan = xet.recon.Plan{ .terms = &terms, .locations = &first.locations };
    const expected: [3 * count]u8 = @splat('a');
    const id = try fileId(&expected);
    plan.file_hash = id;
    var c = try Cache.init(a, io, .{ .max_entries = count, .max_bytes = 33 });
    defer c.deinit();
    var buf: [expected.len]u8 = undefined;
    try read(&c, &s, &plan, &buf);
    try read(&c, &s, &plan, &buf);
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
    try std.testing.expectEqual(count - 1, c.extra_aliases);
    try std.testing.expect(try c.get(id, null) == null);
    for (0..count) |i| {
        const pos = ((i * 73) % count) * 3;
        var view = (try c.get(id, .{ .start = pos, .end = pos + 2 })).?;
        defer view.release();
        try std.testing.expectEqualStrings("aaa", view.bytes);
    }
    {
        var hit = (try c.borrow(id, .{ .start = 1, .end = expected.len + 20 })).?;
        defer hit.release();
        try std.testing.expectEqual(expected.len - 1, hit.len);
        try std.testing.expectEqual(count, hit.buffers().len);
    }
    const full_data = try s.piece(0, 3, "full");
    var full = full_data.view();
    full.file_hash = try fileId("aaaBBBBcc");
    try read(&c, &s, &full, buf[0..9]);
    try std.testing.expectEqual(0, c.extra_aliases);
    try std.testing.expect(try c.borrow(id, null) == null);
    try std.testing.expectEqual(1, c.stats().evictions);
}

test "a verified whole run and a split layout can share file offsets" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const first = try s.piece(0, 1, "first");
    const last = try s.piece(1, 3, "last");
    var split = xet.recon.Plan{ .terms = &.{ first.terms[0], last.terms[0] }, .locations = &.{ first.locations[0], last.locations[0] } };
    const id = try fileId("aaaBBBBcc");
    split.file_hash = id;
    const full_data = try s.piece(0, 3, "full");
    var full = full_data.view();
    full.file_hash = id;
    var c = try Cache.init(a, io, .{ .max_entries = 3 });
    defer c.deinit();
    var bytes: [9]u8 = undefined;
    try read(&c, &s, &split, &bytes);
    try read(&c, &s, &full, &bytes);
    try std.testing.expectEqual(3, c.stats().entries);
    var view = (try c.get(id, null)).?;
    defer view.release();
    try std.testing.expectEqualStrings("aaaBBBBcc", view.bytes);
    var range = (try c.get(id, .{ .start = 2, .end = 7 })).?;
    defer range.release();
    try std.testing.expectEqualStrings("aBBBBc", range.bytes);
}

test "packed chunks reuse covering runs and survive collisions and eviction" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const one_data = try s.piece(1, 2, "chunk");
    var one = one_data.view();
    const whole_data = try s.piece(0, 3, "whole");
    var whole = whole_data.view();
    whole.file_hash = try fileId("aaaBBBBcc");
    var other_data = try s.piece(2, 3, "other");
    var other = other_data.view();
    other_data.terms[0].hash[31] ^= 1;
    other_data.locations[0].hash = other.terms[0].hash;
    var c = try Cache.init(a, io, .{ .max_entries = 2 });
    defer c.deinit();

    var buf: [4]u8 = undefined;
    try read(&c, &s, &one, &buf);
    try read(&c, &s, &one, &buf);
    try std.testing.expectEqual(1, s.opens.load(.monotonic));
    var full = (try c.borrowPlan(a, &whole, s.opener(), .{})).?;
    defer full.release();
    {
        var sub = (try c.borrowPlan(a, &one, s.opener(), .{})).?;
        defer sub.release();
        try std.testing.expect(!sub.verified);
        try std.testing.expectEqual(full.buffers()[0].ptr + 3, sub.buffers()[0].ptr);
    }
    try read(&c, &s, &other, buf[0..2]);
    try read(&c, &s, &one, &buf);
    try std.testing.expectEqualStrings("BBBB", &buf);
    try std.testing.expectEqual(3, s.opens.load(.monotonic));
    try std.testing.expectEqual(1, c.stats().evictions);
}

test "concurrent single reads and batch releases share pins under eviction pressure" {
    const Worker = struct {
        fn run(c: *Cache, s: *Source, plans: *const [3]xet.recon.Plan) !void {
            for (0..256) |i| {
                const plan = &plans[i % plans.len];
                const id = plan.file_hash.?;
                var r = try c.borrow(id, null) orelse
                    try c.borrowPlan(a, plan, s.opener(), .{}) orelse continue;
                defer r.release();
                var views: [2]Cache.View = undefined;
                const hits = try c.getPrefix(&.{ id, id }, &views);
                try std.testing.expectEqual(2, hits.len);
                if (i % 2 == 0) {
                    Cache.View.releaseAll(hits);
                } else {
                    for (hits) |*v| v.release();
                }
                try std.testing.expectEqualStrings(Source.parts[i % plans.len], r.buffers()[0]);
            }
        }
    };
    var s = try Source.init();
    defer s.object.deinit(a);
    var plans: [3]xet.recon.Plan = undefined;
    const pieces = [_]Source.Piece{ try s.piece(0, 1, "a"), try s.piece(1, 2, "b"), try s.piece(2, 3, "c") };
    for (&plans, &pieces) |*plan, *piece| plan.* = piece.view();
    for (&plans, 0..) |*plan, i| plan.file_hash = try fileId(Source.parts[i]);
    var c = try Cache.init(a, io, .{ .max_entries = 2 });
    defer c.deinit();
    try xet.concurrent.runWorkers(a, io, 4, Worker.run, .{ &c, &s, &plans });
    const last_data = try s.piece(0, 3, "all");
    var last = last_data.view();
    var buf: [9]u8 = undefined;
    try read(&c, &s, &last, &buf);
    try std.testing.expectEqualStrings("aaaBBBBcc", &buf);
    try std.testing.expect(c.stats().evictions != 0);
}

test "interleaved terms charge each decoded range once and publish verified aliases" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const left = try s.piece(0, 1, "left");
    const right = try s.piece(1, 3, "right");
    const tail = try s.piece(2, 3, "tail");
    const data = "aaaBBBBccaaaccaaaBBBBcc";
    var plan = xet.recon.Plan{ .terms = &.{
        left.terms[0], right.terms[0], left.terms[0], tail.terms[0], left.terms[0], right.terms[0],
    }, .locations = &.{ left.locations[0], right.locations[0], tail.locations[0] } };
    plan.file_hash = try fileId(data);
    var c = try Cache.init(a, io, .{ .max_entries = 6, .max_bytes = 33 });
    defer c.deinit();
    var buf: [data.len]u8 = undefined;
    try read(&c, &s, &plan, &buf);
    try std.testing.expectEqualStrings(data, &buf);
    try std.testing.expectEqual(2, s.opens.load(.monotonic));
    try std.testing.expectEqual(33, c.stats().bytes);
    try std.testing.expectEqual(2, c.stats().entries);
    var w: Io.Writer = .fixed(&buf);
    try std.testing.expectEqual(data.len, (try c.write(plan.file_hash.?, null, &w)).?);
    try std.testing.expectEqualStrings(data, w.buffered());
    var small = try Cache.init(a, io, .{ .max_entries = 6, .max_bytes = 32 });
    defer small.deinit();
    try std.testing.expectError(error.Bypass, read(&small, &s, &plan, &buf));
    try std.testing.expectEqual(2, s.opens.load(.monotonic));
}

test "a miss does not evict an idle run needed later in the plan" {
    var s = try Source.init();
    defer s.object.deinit(a);
    const left = try s.piece(0, 1, "left");
    const middle = try s.piece(1, 2, "middle");
    const tail = try s.piece(2, 3, "tail");
    const plan = xet.recon.Plan{
        .terms = &.{ tail.terms[0], left.terms[0] },
        .locations = &.{ tail.locations[0], left.locations[0] },
        .file_hash = try fileId("ccaaa"),
    };
    for ([_]Cache.Options{ .{ .max_entries = 2 }, .{ .max_bytes = 23 } }) |opts| {
        var c = try Cache.init(a, io, opts);
        defer c.deinit();
        var buf: [5]u8 = undefined;
        try read(&c, &s, &left.view(), buf[0..3]);
        try read(&c, &s, &middle.view(), buf[0..4]);
        const before = s.opens.load(.monotonic);
        try read(&c, &s, &plan, &buf);
        try std.testing.expectEqualStrings("ccaaa", &buf);
        try std.testing.expectEqual(1, s.opens.load(.monotonic) - before);
        try std.testing.expectEqual(1, c.stats().evictions);
    }
}
