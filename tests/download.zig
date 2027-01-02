//! Download integration tests.

const std = @import("std");
const xet = @import("xet");
const support = @import("test_support");

test "invalid byte ranges fail before cache lookup, URL parsing or output" {
    const t = std.testing;
    var cache = try xet.Cache.init(t.allocator, t.io, .{});
    defer cache.deinit();
    var client = try xet.Client.init(t.allocator, t.io, "", "");
    defer client.deinit();
    const id = xet.hash.zero;
    const Never = struct {
        fn read(_: *anyopaque, _: xet.Hash, _: xet.Download.ByteRange, _: *std.Io.Writer) !void {
            return error.UnexpectedDispatch;
        }
    };
    const source: xet.Download.Source = .{ .context = &client, .read_fn = Never.read };
    var writer = std.Io.Writer.fixed(&.{});
    for ([_]?*xet.Cache{ null, &cache }) |c| {
        client.cache = c;
        for ([_]xet.Download.ByteRange{
            .{ .start = 2, .end = 1 },
            .{ .start = 0, .end = std.math.maxInt(u64) },
        }) |r| {
            try t.expectError(error.InvalidRange, source.read(id, r, &writer));
            try t.expectError(error.InvalidRange, client.getPlan(id, r));
            try t.expectError(error.InvalidRange, client.borrow(id, .{ .range = r }));
            try t.expectError(error.InvalidRange, client.download(id, &writer, .{ .range = r }));
        }
    }
}

test "simple HTTP upload and download keep client and operation allocators separate" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "AAA", .hash = xet.hash.data("AAA") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var responses = [_]support.HttpResponse{
        .{ .status = .not_found },
        .{},
        .{ .status = .not_found },
        .{ .body = support.result_json },
        .{ .status = .not_found },
        .{},
        .{},
    };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    const body = try makeReconJson(allocator, url, &object, 3, 0);
    defer allocator.free(body);
    responses[5].body = body;
    responses[6].body = object.bytes;
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    const operation_allocator = tracker.allocator();

    const published = try support.uploadBytes(&client, "AAA", .{ .compression = .none });
    var output: std.Io.Writer.Allocating = .init(operation_allocator);
    defer output.deinit();
    _ = try client.download(published.file_hash, &output.writer, .{});
    try std.testing.expectEqualStrings("AAA", output.written());
    try server.finish();
    try std.testing.expectEqual(@as(usize, 7), server.exchanges.items.len);
    try support.checkXorbBody(server.exchanges.items[1].body);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
}

test "download appends to a file writer with buffered data" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const chunk = xet.xorb.Chunk{ .data = "abc", .hash = xet.hash.data("abc") };
    const id = try xet.hash.file(a, &.{.{ .hash = chunk.hash, .size = 3 }});
    var object = try xet.xorb.serialize(a, &.{chunk}, .none);
    defer object.deinit(a);
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const plan = try makeReconJson(a, url, &object, 3, 0);
    defer a.free(plan);
    responses[1].body = plan;
    responses[2].body = object.bytes;
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "out", .{ .read = true });
    defer file.close(io);
    var buffer: [16]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try writer.interface.writeAll("prefix");
    try std.testing.expectEqual(3, try client.download(id, &writer.interface, .{}));
    try writer.interface.flush();
    var result: [9]u8 = undefined;
    try std.testing.expectEqual(result.len, try file.readPositionalAll(io, &result, 0));
    try std.testing.expectEqualStrings("prefixabc", &result);
    try server.finish();
}

test "HTTP upload and download support fixed chunk boundaries" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const data = try support.deterministicData(allocator);
    defer allocator.free(data);
    var fixed = try xet.chunker.Fixed.init(16 * 1024);
    const fixed_chunks = try xet.chunker.chunkWith(allocator, data, fixed.strategy());
    defer allocator.free(fixed_chunks);
    try std.testing.expect(fixed_chunks.len > 1);
    const nodes = try allocator.alloc(xet.hash.Node, fixed_chunks.len);
    defer allocator.free(nodes);
    for (fixed_chunks, nodes) |chunk, *node| {
        node.* = .{ .hash = chunk.hash, .size = @intCast(chunk.data.len) };
    }
    const expected_hash = try xet.hash.file(allocator, nodes);
    var object = try xet.xorb.serialize(allocator, fixed_chunks, .none);
    defer object.deinit(allocator);
    var responses = [_]support.HttpResponse{
        .{ .status = .not_found },
        .{},
        .{ .status = .not_found },
        .{ .body = support.result_json },
        .{},
        .{},
        .{},
        .{},
        .{},
        .{},
        .{},
        .{},
    };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    const hash_hex = xet.hash.toHex(object.hash);
    const terms = [_]ReconTerm{.{
        .hash = &hash_hex,
        .unpacked_length = @intCast(data.len),
        .range = .{ .start = 0, .end = @intCast(fixed_chunks.len) },
    }};
    const locations = [_]FetchInfo{.{
        .range = .{ .start = 0, .end = @intCast(fixed_chunks.len) },
        .url = url,
        .url_range = .{ .start = 0, .end = object.bytes.len - 1 },
    }};
    const Descriptor = struct {
        chunks: xet.recon.Range,
        bytes: xet.recon.ByteRange,
    };
    const Xorb = struct {
        url: []const u8,
        ranges: [1]Descriptor,
    };
    const v2_locations = [_]Xorb{.{
        .url = url,
        .ranges = .{.{
            .chunks = locations[0].range,
            .bytes = locations[0].url_range,
        }},
    }};
    const body = try writeReconJson(allocator, 0, &terms, "xorbs", &hash_hex, &v2_locations);
    defer allocator.free(body);
    responses[4].body = body;
    responses[5].body = object.bytes;
    responses[6].body = body;
    responses[7].body = object.bytes;
    responses[8].body = body;
    responses[9].body = object.bytes;
    responses[10].body = body;
    responses[11].body = object.bytes;
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();

    var recorded: std.ArrayList(xet.hash.Node) = .empty;
    defer recorded.deinit(allocator);
    const published = try support.uploadBytes(&client, data, .{
        .compression = .none,
        .strategy = fixed.strategy(),
        .chunks = &recorded,
        .sha256 = false,
    });
    try std.testing.expectEqualSlices(xet.hash.Node, nodes, recorded.items);
    try std.testing.expect(xet.hash.eql(published.file_hash, expected_hash));
    const canonical_chunks = try xet.chunker.chunkBuffer(allocator, data);
    defer allocator.free(canonical_chunks);
    try std.testing.expect(canonical_chunks.len > 1);
    const rebuilt_nodes = try allocator.alloc(xet.hash.Node, canonical_chunks.len);
    defer allocator.free(rebuilt_nodes);
    for (canonical_chunks, rebuilt_nodes) |chunk, *node| {
        node.* = .{ .hash = chunk.hash, .size = @intCast(chunk.data.len) };
    }
    try std.testing.expect(!xet.hash.eql(
        try xet.hash.file(allocator, rebuilt_nodes),
        expected_hash,
    ));
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectEqual(data.len, try client.download(
        published.file_hash,
        &output.writer,
        .{},
    ));
    try std.testing.expectEqualSlices(u8, data, output.written());
    output.clearRetainingCapacity();
    try std.testing.expectError(error.InvalidOptions, client.download(published.file_hash, &output.writer, .{
        .range = .{ .start = 0, .end = 0 },
        .chunks = &recorded,
    }));
    _ = try client.download(published.file_hash, &output.writer, .{ .strategy = fixed.strategy(), .chunks = &recorded });
    try std.testing.expectEqualSlices(xet.hash.Node, nodes, recorded.items[nodes.len..]);
    try std.testing.expectEqualSlices(u8, data, output.written());

    // One writer can be shared in ordered mode. Each file resets its detector.
    output.clearRetainingCapacity();
    const out: xet.Download.Output = .{
        .id = published.file_hash,
        .writer = &output.writer,
        .strategy = fixed.strategy(),
    };
    try client.downloadManyConcurrent(&.{ out, out }, 1);
    try std.testing.expectEqualSlices(u8, data, output.written()[0..data.len]);
    try std.testing.expectEqualSlices(u8, data, output.written()[data.len..]);
    try server.finish();
    const metadata = try xet.shard.Reader.init(server.exchanges.items[3].body);
    try std.testing.expect((try (try metadata.findFile(published.file_hash)).?.sha256()) == null);
}

test "simple HTTP download releases output after a hash mismatch" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "AAA", .hash = xet.hash.data("AAA") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    responses[1].body = try makeReconJson(allocator, url, &object, 3, 0);
    defer allocator.free(@constCast(responses[1].body));
    responses[2].body = object.bytes;
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();

    var sink: std.Io.Writer.Discarding = .init(&.{});
    try std.testing.expectError(error.HashMismatch, client.download(
        xet.hash.zero,
        &sink.writer,
        .{},
    ));
    try server.finish();
    try std.testing.expectEqual(@as(usize, 3), server.exchanges.items.len);
}

test "canceled object body read preserves the cancel error" {
    const allocator = std.testing.allocator;
    const data = try allocator.alloc(u8, 128 * 1024);
    defer allocator.free(data);
    for (data, 0..) |*byte, index| byte.* = @truncate(index);
    const chunks = [_]xet.xorb.Chunk{.{ .data = data, .hash = xet.hash.data(data) }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    responses[1].body = try makeReconJson(allocator, url, &object, @intCast(data.len), 0);
    defer allocator.free(@constCast(responses[1].body));
    responses[2].body = object.bytes;
    try server.start();
    const io = support.cancelAfterReadBytes(16 * 1024);
    defer support.stopCanceling();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var sink: std.Io.Writer.Discarding = .init(&.{});
    try std.testing.expectError(error.Canceled, client.download(xet.hash.zero, &sink.writer, .{}));
}

test "canceled object read propagates through recon" {
    const allocator = std.testing.allocator;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "AAA", .hash = xet.hash.data("AAA") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    responses[1].body = try makeReconJson(allocator, url, &object, 3, 0);
    defer allocator.free(@constCast(responses[1].body));
    responses[2].body = object.bytes;
    try server.start();
    const io = support.cancelAtRead(2);
    defer support.stopCanceling();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var sink: std.Io.Writer.Discarding = .init(&.{});
    try std.testing.expectError(error.Canceled, client.download(xet.hash.zero, &sink.writer, .{}));
}

fn exerciseFileRange(
    allocator: std.mem.Allocator,
    io: std.Io,
    range: xet.recon.ByteRange,
    expected: []const u8,
) !void {
    const chunks = [_]xet.xorb.Chunk{.{ .data = "abc", .hash = xet.hash.data("abc") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var content_range_buffer: [80]u8 = undefined;
    const content_range = try std.fmt.bufPrint(
        &content_range_buffer,
        "bytes 0-{d}/{d}",
        .{ object.bytes.len - 1, object.bytes.len },
    );
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    const body = try makeReconJson(allocator, url, &object, @intCast(object.raw_size), range.start);
    defer allocator.free(body);
    responses[1].body = body;
    responses[2].status = .partial_content;
    responses[2].body = object.bytes;
    responses[2].content_range = content_range;
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var plan_owner = try client.getPlan(xet.hash.data("file"), range);
    defer plan_owner.deinit(allocator);
    var plan = plan_owner.plan;
    try std.testing.expectEqual(range.start, plan.offset_into_first_range);
    try std.testing.expectEqual(@as(u32, @intCast(object.raw_size)), plan.terms[0].unpacked_length);
    const output = try xet.recon.reconstruct(allocator, &plan, client.opener());
    defer allocator.free(output);
    try server.finish();
    try std.testing.expectEqual(@as(usize, 3), server.exchanges.items.len);
    try std.testing.expect(std.mem.startsWith(
        u8,
        server.exchanges.items[0].target,
        "/v2/reconstructions/",
    ));
    try std.testing.expect(std.mem.startsWith(
        u8,
        server.exchanges.items[1].target,
        "/v1/reconstructions/",
    ));
    try std.testing.expectEqualStrings(expected, output);
    try std.testing.expectEqual(@as(?u64, expected.len), plan.output_length);
}

test "file range crossing EOF returns the available suffix" {
    try exerciseFileRange(std.testing.allocator, std.testing.io, .{ .start = 1, .end = 9 }, "bc");
}

test "file range in-bounds returns the requested bytes" {
    try exerciseFileRange(std.testing.allocator, std.testing.io, .{ .start = 0, .end = 2 }, "abc");
}

test "short decoded term fails independently of EOF clipping" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "ab", .hash = xet.hash.data("ab") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var content_range_buffer: [80]u8 = undefined;
    const content_range = try std.fmt.bufPrint(
        &content_range_buffer,
        "bytes 0-{d}/{d}",
        .{ object.bytes.len - 1, object.bytes.len },
    );
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    const body = try makeReconJson(allocator, url, &object, 3, 0);
    defer allocator.free(body);
    responses[1].body = body;
    responses[2].status = .partial_content;
    responses[2].body = object.bytes;
    responses[2].content_range = content_range;
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var plan_owner = try client.getPlan(xet.hash.data("file"), .{ .start = 0, .end = 1 });
    defer plan_owner.deinit(allocator);
    var plan = plan_owner.plan;
    try std.testing.expectError(error.SizeMismatch, xet.recon.reconstruct(
        allocator,
        &plan,
        client.opener(),
    ));
    try server.finish();
    try std.testing.expectEqual(@as(usize, 3), server.exchanges.items.len);
}

fn makeHttpRangePlan(
    allocator: std.mem.Allocator,
    object: *const xet.xorb.Serialized,
    url: []const u8,
) !xet.recon.OwnedPlan {
    const plan: xet.recon.Plan = .{ .terms = &.{.{
        .hash = object.hash,
        .unpacked_length = 3,
        .range = .{ .start = 1, .end = 2 },
    }}, .locations = &.{.{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 2 },
        .url = url,
        .byte_range = .{ .start = 11, .end = 21 },
    }} };
    return plan.dupe(allocator);
}

const RangeScenario = enum { matching, ignored, wrong, missing };

fn exerciseHttpRanges(allocator: std.mem.Allocator, io: std.Io, scenario: RangeScenario) !void {
    const chunks = [_]xet.xorb.Chunk{
        .{ .data = "AAA", .hash = xet.hash.data("AAA") },
        .{ .data = "BBB", .hash = xet.hash.data("BBB") },
    };
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    var content_range_buffer: [80]u8 = undefined;
    const content_range = if (scenario == .wrong)
        try std.fmt.bufPrint(&content_range_buffer, "bytes 0-10/{d}", .{object.bytes.len})
    else
        try std.fmt.bufPrint(&content_range_buffer, "bytes 11-21/{d}", .{object.bytes.len});
    const response = switch (scenario) {
        .matching, .missing => support.HttpResponse{
            .status = .partial_content,
            .body = object.bytes[11..22],
            .content_range = if (scenario == .matching) content_range else null,
        },
        .ignored => support.HttpResponse{ .status = .ok, .body = object.bytes },
        .wrong => support.HttpResponse{
            .status = .partial_content,
            .body = object.bytes[0..11],
            .content_range = content_range,
        },
    };
    const responses = [_]support.HttpResponse{response};
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.start();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    var plan_owner = try makeHttpRangePlan(allocator, &object, url);
    defer plan_owner.deinit(allocator);
    var plan = plan_owner.plan;
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var sink = std.Io.Writer.Allocating.init(allocator);
    defer sink.deinit();
    const result = xet.recon.consume(allocator, &plan, client.opener(), &sink.writer);
    switch (scenario) {
        .matching, .ignored => {
            try std.testing.expectEqual(@as(u64, 3), try result);
            try std.testing.expectEqualStrings("BBB", sink.written());
        },
        .wrong, .missing => {
            try std.testing.expectError(error.InvalidResponse, result);
            try std.testing.expectEqual(@as(usize, 0), sink.written().len);
        },
    }
    try server.finish();
    try std.testing.expectEqual(@as(usize, 1), server.exchanges.items.len);
    try std.testing.expectEqualStrings("bytes=11-21", server.exchanges.items[0].range.?);
}

test "object opener checks the offset of partial and full responses" {
    for (std.enums.values(RangeScenario)) |scenario|
        try exerciseHttpRanges(std.testing.allocator, std.testing.io, scenario);
}

test "streaming HTTP zero-start range trims an oversized full-object response" {
    const allocator = std.testing.allocator;
    const responses = [_]support.HttpResponse{.{ .body = "0123456789extra" }};
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    var client = try xet.Client.init(allocator, std.testing.io, server.origin, "");
    defer client.deinit();
    const source = try client.opener().open(.{
        .hash = xet.hash.zero,
        .url = url,
        .byte_range = .{ .start = 0, .end = 9 },
    });
    defer client.opener().close(source);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var buffer: [16]u8 = undefined;
    while (true) {
        const count = try source.readSliceShort(&buffer);
        if (count == 0) break;
        try output.writer.writeAll(buffer[0..count]);
    }
    try std.testing.expectEqual(@as(usize, 10), output.written().len);
    try std.testing.expectEqualStrings("0123456789", output.written());
    try server.finish();
    try std.testing.expectEqual(@as(usize, 1), server.exchanges.items.len);
    try std.testing.expectEqualStrings("bytes=0-9", server.exchanges.items[0].range.?);
}

const raw_records = "\x00\x03\x00\x00\x00\x03\x00\x00AAA" ++
    "\x00\x03\x00\x00\x00\x03\x00\x00BBB";

const second_record_range = xet.recon.ByteRange{ .start = 11, .end = 21 };
const deterministic_gzip_records = [_]u8{
    31, 139, 8, 0,  0,   0,   0,   0, 2, 3,   99, 96,  102, 96, 96, 0, 98, 71,
    71, 71,  6, 40, 211, 201, 201, 9, 0, 137, 80, 230, 211, 22, 0,  0, 0,
};

test "streaming raw xorb range rejects a gzip response" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const responses = [_]support.HttpResponse{.{
        .body = &deterministic_gzip_records,
        .content_encoding = "gzip",
    }};
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.start();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    const request = xet.recon.Request{
        .hash = xet.hash.zero,
        .url = url,
        .byte_range = second_record_range,
    };
    const opener = client.opener();
    try std.testing.expectError(error.HttpContentEncodingUnsupported, opener.open(request));
    try server.finish();
    try std.testing.expectEqual(@as(usize, 1), server.exchanges.items.len);
    try std.testing.expectEqualStrings("bytes=11-21", server.exchanges.items[0].range.?);
    const accept_encoding = server.exchanges.items[0].accept_encoding orelse return error.TestMissingAcceptEncoding;
    try std.testing.expectEqualStrings("identity", accept_encoding);
}

test "compressed recon JSON still negotiates gzip" {
    const allocator = std.testing.allocator;
    const compressed = [_]u8{
        31, 139, 8,   0,   0,   0,   0,  0,   2,   3,  171, 86, 42, 73,  45,  202,
        45, 86,  178, 138, 142, 213, 81, 170, 200, 47, 74,  2,  50, 171, 107, 107,
        1,  187, 174, 49,  186, 23,  0,  0,   0,
    };
    const responses = [_]support.HttpResponse{.{ .body = &compressed, .content_encoding = "gzip" }};
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(allocator, std.testing.io, server.origin, "");
    defer client.deinit();
    var plan_owner = try client.getPlan(xet.hash.data("file"), null);
    defer plan_owner.deinit(allocator);
    const plan = plan_owner.plan;
    try std.testing.expectEqual(@as(usize, 0), plan.terms.len);
    try server.finish();
    try std.testing.expectEqual(@as(usize, 1), server.exchanges.items.len);
    const accepted = server.exchanges.items[0].accept_encoding orelse return error.TestMissingAcceptEncoding;
    try std.testing.expect(std.mem.indexOf(u8, accepted, "gzip") != null);
}

test "streaming transport opens full object for unknown encoded length" {
    const allocator = std.testing.allocator;
    const responses = [_]support.HttpResponse{.{ .body = raw_records }};
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    var client = try xet.Client.init(allocator, std.testing.io, server.origin, "");
    defer client.deinit();
    const request = xet.recon.Request{
        .hash = xet.hash.zero,
        .url = url,
        .byte_range = null,
    };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const opener = client.opener();
    const source = try opener.open(request);
    defer opener.close(source);
    var buffer: [7]u8 = undefined;
    while (true) {
        const count = try source.readSliceShort(&buffer);
        if (count == 0) break;
        try output.writer.writeAll(buffer[0..count]);
    }
    try std.testing.expectEqualStrings(raw_records, output.written());
    try server.finish();
    try std.testing.expectEqual(@as(usize, 1), server.exchanges.items.len);
    try std.testing.expect(server.exchanges.items[0].range == null);
    try std.testing.expectEqualStrings("identity", server.exchanges.items[0].accept_encoding.?);
}

fn twoChunkFixture(allocator: std.mem.Allocator) !struct {
    object: xet.xorb.Serialized,
    file_hash: xet.Hash,
} {
    const chunks = [_]xet.xorb.Chunk{
        .{ .data = "AAA", .hash = xet.hash.data("AAA") },
        .{ .data = "BBB", .hash = xet.hash.data("BBB") },
    };
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    errdefer object.deinit(allocator);
    const file_hash = try xet.hash.file(allocator, &.{.{
        .hash = xet.hash.data("AAABBB"),
        .size = 6,
    }});
    return .{ .object = object, .file_hash = file_hash };
}

test "V2 recon splits multi-range descriptors and reconstructs in order" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var fixture = try twoChunkFixture(allocator);
    defer fixture.object.deinit(allocator);
    var responses = [_]support.HttpResponse{ .{}, .{}, .{} };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    responses[0].body = try makeV2ReconJson(allocator, url, &fixture.object);
    defer allocator.free(@constCast(responses[0].body));
    responses[1].status = .partial_content;
    responses[1].body = fixture.object.bytes[0..11];
    responses[1].content_range = "bytes 0-10/22";
    responses[2].status = .partial_content;
    responses[2].body = fixture.object.bytes[11..22];
    responses[2].content_range = "bytes 11-21/22";
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var plan_owner = try client.getPlan(fixture.file_hash, null);
    defer plan_owner.deinit(allocator);
    var plan = plan_owner.plan;
    try std.testing.expectEqual(@as(usize, 2), plan.locations.len);
    const output = try xet.recon.reconstruct(allocator, &plan, client.opener());
    defer allocator.free(output);
    try std.testing.expectEqualStrings("AAABBB", output);
    try server.finish();
    try std.testing.expectEqual(@as(usize, 3), server.exchanges.items.len);
    try std.testing.expectEqualStrings("bytes=0-10", server.exchanges.items[1].range.?);
    try std.testing.expectEqualStrings("bytes=11-21", server.exchanges.items[2].range.?);
}

test "V1 recon fallback is cached across plans" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var fixture = try twoChunkFixture(allocator);
    defer fixture.object.deinit(allocator);
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{} };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(allocator);
    defer allocator.free(url);
    const body = try makeReconJson(allocator, url, &fixture.object, 3, 0);
    defer allocator.free(body);
    responses[1].body = body;
    responses[2].body = body;
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    var first_owner = try client.getPlan(fixture.file_hash, null);
    defer first_owner.deinit(allocator);
    var second_owner = try client.getPlan(fixture.file_hash, null);
    defer second_owner.deinit(allocator);
    try server.finish();
    try std.testing.expectEqual(@as(usize, 3), server.exchanges.items.len);
    try std.testing.expect(std.mem.startsWith(
        u8,
        server.exchanges.items[0].target,
        "/v2/reconstructions/",
    ));
    try std.testing.expect(std.mem.startsWith(
        u8,
        server.exchanges.items[1].target,
        "/v1/reconstructions/",
    ));
    try std.testing.expect(std.mem.startsWith(
        u8,
        server.exchanges.items[2].target,
        "/v1/reconstructions/",
    ));
}

const ReconTerm = struct {
    hash: []const u8,
    unpacked_length: u32,
    range: xet.recon.Range,
};

const FetchInfo = struct {
    range: xet.recon.Range,
    url: []const u8,
    url_range: xet.recon.ByteRange,
};

fn writeReconJson(
    allocator: std.mem.Allocator,
    offset: u64,
    terms: anytype,
    locations_name: []const u8,
    hash: []const u8,
    locations: anytype,
) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();

    var json: std.json.Stringify = .{ .writer = &out.writer };
    try json.beginObject();
    try json.objectField("offset_into_first_range");
    try json.write(offset);
    try json.objectField("terms");
    try json.write(terms);
    try json.objectField(locations_name);
    try json.beginObject();
    try json.objectField(hash);
    try json.write(locations);
    try json.endObject();
    try json.endObject();

    return out.toOwnedSlice();
}

fn makeReconJson(
    allocator: std.mem.Allocator,
    url: []const u8,
    object: *const xet.xorb.Serialized,
    declared_length: u32,
    offset: u64,
) ![]u8 {
    const hash = xet.hash.toHex(object.hash);
    const terms = [_]ReconTerm{.{
        .hash = &hash,
        .unpacked_length = declared_length,
        .range = .{ .start = 0, .end = 1 },
    }};
    const locations = [_]FetchInfo{.{
        .range = .{ .start = 0, .end = 1 },
        .url = url,
        .url_range = .{ .start = 0, .end = object.bytes.len - 1 },
    }};
    return writeReconJson(allocator, offset, terms, "fetch_info", &hash, locations);
}

fn makeV2ReconJson(
    allocator: std.mem.Allocator,
    url: []const u8,
    object: *const xet.xorb.Serialized,
) ![]u8 {
    const hash = xet.hash.toHex(object.hash);
    const terms = [_]ReconTerm{
        .{
            .hash = &hash,
            .unpacked_length = 3,
            .range = .{ .start = 0, .end = 1 },
        },
        .{
            .hash = &hash,
            .unpacked_length = 3,
            .range = .{ .start = 1, .end = 2 },
        },
    };
    const Descriptor = struct {
        chunks: xet.recon.Range,
        bytes: xet.recon.ByteRange,
    };
    const Xorb = struct {
        url: []const u8,
        ranges: [2]Descriptor,
    };
    const locations = [_]Xorb{.{
        .url = url,
        .ranges = .{
            .{
                .chunks = .{ .start = 0, .end = 1 },
                .bytes = .{ .start = 0, .end = 10 },
            },
            .{
                .chunks = .{ .start = 1, .end = 2 },
                .bytes = .{ .start = 11, .end = 21 },
            },
        },
    }};
    return writeReconJson(allocator, 0, terms, "xorbs", &hash, locations);
}

test "a verified plan accepts an exact 206 slice without Content-Range" {
    const a = std.testing.allocator;
    const chunks = [_]xet.xorb.Chunk{
        .{ .data = "AAA", .hash = xet.hash.data("AAA") },
        .{ .data = "BBB", .hash = xet.hash.data("BBB") },
    };
    var object = try xet.xorb.serialize(a, &chunks, .none);
    defer object.deinit(a);
    const response = support.HttpResponse{
        .status = .partial_content,
        .body = object.bytes[11..22],
    };
    const responses = [_]support.HttpResponse{ response, response };
    var server = try support.Loopback.init(a, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    const url = try server.objectUrl(a);
    defer a.free(url);
    var plan_owner = try makeHttpRangePlan(a, &object, url);
    defer plan_owner.deinit(a);
    var plan = plan_owner.plan;
    var client = try xet.Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    var result: [3]u8 = undefined;
    var sink: std.Io.Writer = .fixed(&result);
    plan.file_hash = try xet.hash.file(a, &.{.{ .hash = chunks[1].hash, .size = 3 }});
    try std.testing.expectEqual(3, try plan.write(a, client.opener(), &sink));
    try std.testing.expectEqualStrings("BBB", sink.buffered());
    plan.file_hash = try xet.hash.file(a, &.{.{ .hash = chunks[0].hash, .size = 3 }});
    sink.end = 0;
    try std.testing.expectError(error.HashMismatch, plan.write(a, client.opener(), &sink));
    try server.finish();
}

test "downloadMany shares a covering range across files and verifies each root" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const filler = "\x00\x03\x00\x00\x00\x03\x00\x00---";
    const frames = filler ++ raw_records[0..11] ++ filler ++ raw_records[11..];
    const object = xet.hash.toHex(xet.hash.data(frames));
    const first = try xet.hash.file(a, &.{.{ .hash = xet.hash.data("AAA"), .size = 3 }});
    const second = try xet.hash.file(a, &.{.{ .hash = xet.hash.data("BBB"), .size = 3 }});

    for ([_]xet.Hash{ second, xet.hash.zero, second, xet.hash.zero }, 0..) |id, i| {
        var responses = [_]support.HttpResponse{
            .{}, .{ .body = frames }, .{ .status = .bad_request },
        };
        var server = try support.Loopback.init(a, io, &responses);
        defer server.deinit();
        const url = try server.objectUrl(a);
        defer a.free(url);
        var body: std.Io.Writer.Allocating = .init(a);
        defer body.deinit();
        var json: std.json.Stringify = .{ .writer = &body.writer };
        try json.beginObject();
        try json.objectField("files");
        try json.beginObject();
        for ([_]xet.Hash{ first, id }, [_]u32{ 6, 8 }) |file_id, start| {
            try json.objectField(&xet.hash.toHex(file_id));
            try json.write(.{.{
                .hash = &object,
                .unpacked_length = 3,
                .range = .{ .start = start, .end = start + 1 },
            }});
        }
        try json.endObject();
        try json.objectField("fetch_info");
        try json.beginObject();
        try json.objectField(&object);
        try json.write(.{.{ .url = url, .range = .{ .start = 5, .end = 9 }, .url_range = .{ .start = 55, .end = 55 + frames.len - 1 } }});
        try json.endObject();
        try json.endObject();
        responses[0].body = body.written();
        try server.start();
        var client = try xet.Client.init(a, io, server.origin, "");
        defer client.deinit();
        var stats: xet.Stats = .{};
        client.stats = &stats;
        var cache = try xet.Cache.init(a, io, .{ .max_entries = 2 });
        defer cache.deinit();
        if (i >= 2) client.cache = &cache;
        var buf: [6]u8 = undefined;
        var out1 = std.Io.Writer.fixed(buf[0..3]);
        var out2 = std.Io.Writer.fixed(buf[3..]);
        var left: std.ArrayList(xet.hash.Node) = .empty;
        defer left.deinit(a);
        var right: std.ArrayList(xet.hash.Node) = .empty;
        defer right.deinit(a);
        const result = client.downloadMany(&.{
            .{ .id = first, .writer = &out1, .chunks = &left },
            .{ .id = id, .writer = &out2, .chunks = &right },
        });
        if (xet.hash.eql(id, second)) {
            try result;
            try std.testing.expectEqualStrings("AAABBB", &buf);
            try std.testing.expectEqual(first, try xet.hash.file(a, left.items));
            try std.testing.expectEqual(id, try xet.hash.file(a, right.items));
            if (client.cache != null) {
                out1.end = 0;
                out2.end = 0;
                try client.downloadMany(&.{
                    .{ .id = id, .writer = &out1 },
                    .{ .id = first, .writer = &out2 },
                });
                try std.testing.expectEqualStrings("BBBAAA", &buf);
                try std.testing.expectEqual(2, cache.stats().file_hits);
            }
        } else {
            try std.testing.expectError(error.HashMismatch, result);
            try std.testing.expect(try cache.get(id, null) == null);
        }
        const totals = stats.snapshot();
        try std.testing.expectEqual(@as(u64, if (i == 2) 12 else if (i == 0) 6 else 3), totals.logical);
        try std.testing.expectEqual(totals.logical, totals.verified);
        try std.testing.expectEqual(@as(u64, if (i == 2) 6 else 0), totals.reused);
        server.exchange_mutex.lockUncancelable(io);
        defer server.exchange_mutex.unlock(io);
        try std.testing.expectEqual(@as(usize, 2), server.exchanges.items.len);
        try std.testing.expectEqualStrings("bytes=55-98", server.exchanges.items[1].range.?);
    }
}

test "pack fills reversed files with one reconstruction and one shared GET" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    const first = try xet.hash.file(a, &.{.{ .hash = xet.hash.data("AAA"), .size = 3 }});
    const second = try xet.hash.file(a, &.{.{ .hash = xet.hash.data("BBB"), .size = 3 }});
    const obj = xet.hash.toHex(xet.hash.data(raw_records));
    var replies = [_]support.HttpResponse{ .{}, .{ .body = raw_records }, .{ .status = .bad_request } };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const body = try std.fmt.allocPrint(a,
        \\{{"files":{{
        \\"{s}":[{{"hash":"{s}","unpacked_length":3,"range":{{"start":0,"end":1}}}}],
        \\"{s}":[{{"hash":"{s}","unpacked_length":3,"range":{{"start":1,"end":2}}}}]}},
        \\"fetch_info":{{"{s}":[{{"url":"{s}","range":{{"start":0,"end":2}},"url_range":{{"start":0,"end":21}}}}]}}}}
    , .{ xet.hash.toHex(first), obj, xet.hash.toHex(second), obj, obj, url });
    defer a.free(body);
    replies[0].body = body;
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    try client.createPack(dir.dir, "cache", &.{ .{ .id = second, .size = 3 }, .{ .id = first, .size = 3 } }, 1);
    const data = try dir.dir.readFileAlloc(io, "cache", a, .limited(8192));
    defer a.free(data);
    const pack = try xet.Pack.open(data);
    try std.testing.expectEqualStrings("BBB", (try pack.get(second)).?);
    try std.testing.expectEqualStrings("AAA", (try pack.get(first)).?);
    try std.testing.expectEqualSlices(u8, &@as([61]u8, @splat(0)), data[4099..4160]);
    server.exchange_mutex.lockUncancelable(io);
    defer server.exchange_mutex.unlock(io);
    try std.testing.expectEqual(2, server.exchanges.items.len);
    try std.testing.expectEqualStrings("/v1/reconstructions", server.exchanges.items[0].target);
}

test "independent batches propagate worker errors and join before returning" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    const empty = xet.hash.toHex(xet.hash.zero);
    const bad = xet.hash.data("not empty");
    const bad_hex = xet.hash.toHex(bad);
    const response = try std.fmt.allocPrint(a,
        \\{{"files":{{"{s}":[],"{s}":[]}},"fetch_info":{{}}}}
    , .{ &empty, &bad_hex });
    defer a.free(response);
    const replies: [2]support.HttpResponse = @splat(.{ .body = response });
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var writers: [96]std.Io.Writer = @splat(std.Io.Writer.fixed(&.{}));
    var outputs: [96]xet.Download.Output = undefined;
    for (&outputs, &writers) |*out, *writer| out.* = .{ .id = xet.hash.zero, .writer = writer };
    try std.testing.expectError(error.InvalidConcurrency, client.downloadManyConcurrent(&outputs, 0));
    outputs[48].id = bad;
    try std.testing.expectError(error.HashMismatch, client.downloadManyConcurrent(&outputs, 2));
}

test "duplicate outputs append separate manifests even when they share a list" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const content = "AAA";
    const node = xet.hash.Node{ .hash = xet.hash.data(content), .size = content.len };
    const id = try xet.hash.file(a, &.{node});
    const hex = xet.hash.toHex(id);
    const wire = raw_records[0..11];
    const obj = xet.hash.toHex(xet.hash.data(wire));
    var replies = [_]support.HttpResponse{ .{}, .{ .body = wire } };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const body = try std.fmt.allocPrint(a,
        \\{{"files":{{"{s}":[{{"hash":"{s}","unpacked_length":3,"range":{{"start":0,"end":1}}}}]}},
        \\"fetch_info":{{"{s}":[{{"url":"{s}","range":{{"start":0,"end":1}},"url_range":{{"start":0,"end":10}}}}]}}}}
    , .{ &hex, &obj, &obj, url });
    defer a.free(body);
    replies[0].body = body;
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    var list: std.ArrayList(xet.hash.Node) = .empty;
    defer list.deinit(a);
    try list.append(a, node);
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    try client.downloadMany(&.{
        .{ .id = id, .writer = &output.writer },
        .{ .id = id, .writer = &output.writer, .chunks = &list },
        .{ .id = id, .writer = &output.writer, .chunks = &list },
    });
    try server.finish();
    try std.testing.expectEqual(9, stats.snapshot().logical);
    try std.testing.expectEqual(9, stats.snapshot().verified);
    try std.testing.expectEqual(6, stats.snapshot().reused);
    try std.testing.expectEqual(wire.len, stats.snapshot().received);
    try std.testing.expectEqualStrings("AAAAAAAAA", output.written());
    try std.testing.expectEqualSlices(xet.hash.Node, &.{ node, node, node }, list.items);
}

test "oversized reconstruction requests retry with fewer IDs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const empty = xet.hash.zero;
    const bad = xet.hash.data("nonempty");
    const body = try std.fmt.allocPrint(a,
        \\{{"files":{{"{s}":[],"{s}":[]}},"fetch_info":{{}}}}
    , .{ xet.hash.toHex(empty), xet.hash.toHex(bad) });
    defer a.free(body);
    const replies = [_]support.HttpResponse{
        .{ .status = .payload_too_large }, .{ .status = .uri_too_long },
        .{ .body = body },                 .{ .body = body },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var sink: std.Io.Writer = .fixed(&.{});
    var outputs: [4]xet.Download.Output = @splat(.{ .id = empty, .writer = &sink });
    outputs[2].id = bad;
    outputs[3].id = bad;
    try std.testing.expectError(error.HashMismatch, client.downloadMany(&outputs));
    try server.finish();
    const req = server.exchanges.items;
    try std.testing.expectEqual(4, req.len);
    try std.testing.expect(req[0].body.len > req[2].body.len);
    try std.testing.expectEqual(req[2].body.len, req[3].body.len);
    const keys = try std.json.parseFromSlice([]struct { prefix: []u8, hash: []u8 }, a, req[0].body, .{});
    defer keys.deinit();
    try std.testing.expectEqual(2, keys.value.len);
    try std.testing.expectEqualStrings("default", keys.value[0].prefix);
    try std.testing.expectEqualStrings(&xet.hash.toHex(bad), keys.value[1].hash);
}

test "a rejected large POST limits later batches without growing GET URLs" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    const replies = [_]support.HttpResponse{
        .{ .status = .payload_too_large },
        .{ .status = .method_not_allowed },
        .{ .status = .unauthorized },
        .{ .status = .unauthorized },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();

    var sink = std.Io.Writer.fixed(&.{});
    var files: [2 * xet.Download.batch_limit]xet.Download.Output = undefined;
    for (&files, 0..) |*out, i| out.* = .{
        .id = xet.hash.data(&.{@intCast(i)}),
        .writer = &sink,
        .size = 4096,
    };
    try std.testing.expectError(error.Unauthorized, client.downloadMany(&files));
    try std.testing.expectError(error.Unauthorized, client.downloadMany(&files));
    try server.finish();
    const req = server.exchanges.items;
    try std.testing.expectEqual(files.len, std.mem.count(u8, req[0].body, "\"hash\""));
    try std.testing.expectEqual(files.len / 2, std.mem.count(u8, req[1].body, "\"hash\""));
    try std.testing.expectEqual(files.len / 2, std.mem.count(u8, req[2].target, "file_id="));
    try std.testing.expectEqualStrings(req[1].body, req[3].body);
}

test "a GET-only reconstruction endpoint is remembered across batches" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const body = try std.fmt.allocPrint(a,
        \\{{"files":{{"{s}":[]}},"fetch_info":{{}}}}
    , .{xet.hash.toHex(xet.hash.zero)});
    defer a.free(body);
    const replies = [_]support.HttpResponse{
        .{ .status = .bad_gateway }, .{ .status = .method_not_allowed }, .{ .body = body }, .{ .body = body },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    var sink: std.Io.Writer = .fixed(&.{});
    const outputs: [2]xet.Download.Output = @splat(.{ .id = xet.hash.zero, .writer = &sink });
    try client.downloadMany(&outputs);
    try client.downloadMany(&outputs);
    try server.finish();
    const req = server.exchanges.items;
    try std.testing.expectEqual(4, req.len);
    try std.testing.expectEqualStrings("/v1/reconstructions", req[0].target);
    try std.testing.expectEqualStrings(req[0].target, req[1].target);
    try std.testing.expectEqualStrings(req[0].body, req[1].body);
    try std.testing.expect(std.mem.startsWith(u8, req[2].target, "/v1/reconstructions?file_id="));
    try std.testing.expectEqualStrings(req[2].target, req[3].target);
    try std.testing.expectEqualStrings(req[2].body, req[3].body);
    try std.testing.expectEqual(0, stats.snapshot().sent);
}

test "equal concurrent outputs share one transfer across batch boundaries" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const data = "tile";
    const chunks = [_]xet.xorb.Chunk{.{ .data = data, .hash = xet.hash.data(data) }};
    var obj = try xet.xorb.serialize(a, &chunks, .none);
    defer obj.deinit(a);
    const node: xet.hash.Node = .{ .hash = chunks[0].hash, .size = data.len };
    const id = try xet.hash.file(a, &.{node});
    var replies = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{ .body = obj.bytes } };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const body = try makeReconJson(a, url, &obj, data.len, 0);
    defer a.free(body);
    replies[1].body = body;
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    var outputs: [51]xet.Download.Output = undefined;
    var writers: [outputs.len]std.Io.Writer = undefined;
    var bufs: [outputs.len][data.len]u8 = undefined;
    var lists: [2]std.ArrayList(xet.hash.Node) = @splat(.empty);
    defer for (&lists) |*list| list.deinit(a);
    try lists[0].append(a, node);
    for (&outputs, &writers, &bufs) |*out, *w, *buf| {
        w.* = .fixed(buf);
        out.* = .{ .id = id, .writer = w };
    }
    outputs[2].chunks = &lists[0];
    outputs[50].chunks = &lists[1];
    try client.downloadManyConcurrent(&outputs, 4);
    const totals = stats.snapshot();
    try std.testing.expectEqual(outputs.len * data.len, totals.logical);
    try std.testing.expectEqual(totals.logical, totals.verified);
    try std.testing.expectEqual((outputs.len - 1) * data.len, totals.reused);
    try std.testing.expectEqual(0, totals.active_requests);
    try server.finish();
    for (&writers) |*w| try std.testing.expectEqualStrings(data, w.buffered());
    try std.testing.expectEqualSlices(xet.hash.Node, &.{ node, node }, lists[0].items);
    try std.testing.expectEqualSlices(xet.hash.Node, &.{node}, lists[1].items);
}

test "readRanges joins adjacent, overlapping and nested reads and detects short reads" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const id = xet.hash.data("file");
    const chunks = [_]xet.xorb.Chunk{.{ .data = "0123456789", .hash = xet.hash.data("0123456789") }};
    var object = try xet.xorb.serialize(a, &chunks, .lz4);
    defer object.deinit(a);
    var responses = [_]support.HttpResponse{ .{ .status = .not_found }, .{}, .{}, .{}, .{}, .{}, .{} };
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const body = try makeReconJson(a, url, &object, 10, 1);
    defer a.free(body);
    const content_range = try std.fmt.allocPrint(a, "bytes 0-{d}/{d}", .{ object.bytes.len - 1, object.bytes.len });
    defer a.free(content_range);
    responses[1].body = body;
    responses[2] = .{ .status = .partial_content, .body = object.bytes, .content_range = content_range };
    responses[3] = responses[1];
    responses[4] = responses[2];
    responses[5] = responses[1];
    responses[6] = responses[2];
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    var buf: [12]u8 = @splat('!');
    var overlap: [14]u8 = undefined;
    const ranges = [_]xet.Download.Range{
        .{ .id = id, .start = 3, .dest = buf[0..4] },
        .{ .id = id, .start = 1, .dest = buf[8..10] },
        .{ .id = id, .start = std.math.maxInt(u64), .dest = buf[0..0] },
        .{ .id = id, .start = 7, .dest = buf[5..6] },
        .{ .id = id, .start = 2, .dest = overlap[0..4] },
        .{ .id = id, .start = 2, .dest = overlap[4..8] },
        .{ .id = id, .start = 4, .dest = overlap[8..9] },
        .{ .id = id, .start = 7, .dest = overlap[9..10] },
        .{ .id = id, .start = 3, .dest = overlap[10..14] },
    };
    try std.testing.expectError(error.InvalidConcurrency, client.readRanges(&ranges, 0));
    try client.readRanges(&ranges, 4);
    try std.testing.expectEqual(7, stats.snapshot().logical);
    try std.testing.expectEqual(0, stats.snapshot().verified);
    try std.testing.expectEqualStrings("3456!7!!12!!", &buf);
    try std.testing.expectEqualStrings("23452345473456", &overlap);
    try std.testing.expectError(error.InvalidRange, client.readRanges(&.{.{ .id = id, .start = std.math.maxInt(u64), .dest = buf[0..2] }}, 1));
    try std.testing.expectError(error.SizeMismatch, client.readRanges(&.{.{ .id = id, .start = 1, .dest = &buf }}, 1));
    var sink: std.Io.Writer = .fixed(&buf);
    const source = client.source();
    try std.testing.expectError(error.InvalidRange, source.read(id, .{ .start = 4, .end = 3 }, &sink));
    try std.testing.expectError(error.SizeMismatch, source.read(id, .{ .start = 1, .end = 12 }, &sink));
    try server.finish();
    try std.testing.expectEqualStrings("bytes=1-7", server.exchanges.items[1].range.?);
    try std.testing.expectEqualStrings("bytes=1-12", server.exchanges.items[3].range.?);
}

test "readRanges joins workers before returning a failed transfer" {
    const a = std.testing.allocator;
    const responses: [3]support.HttpResponse = @splat(.{ .status = .bad_request });
    var server = try support.Loopback.init(a, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    var buf: [3]u8 = @splat('!');
    var ranges: [3]xet.Download.Range = undefined;
    for (&ranges, 0..) |*r, i| r.* = .{ .id = xet.hash.zero, .start = 2 * i, .dest = buf[i..][0..1] };
    try std.testing.expectError(error.BadRequest, client.readRanges(&ranges, 3));
    try std.testing.expectEqualStrings("!!!", &buf);
}

fn waitForReaders(session: *xet.Download, n: usize) !void {
    for (0..5000) |_| {
        session.mutex.lockUncancelable(session.io);
        var count: usize = 0;
        for (session.slots) |*slot| count += slot.readers + slot.waiters.len();
        session.mutex.unlock(session.io);
        if (count == n) return;
        try std.Io.sleep(session.io, .fromMilliseconds(1), .awake);
    }
    return error.ReadersDidNotJoin;
}

test "download session shares one HTTP reconstruction and object across 64 independent reads without a cache" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var data: [8192]u8 = undefined;
    var rng = std.Random.DefaultPrng.init(213);
    rng.random().bytes(&data);
    const id = xet.hash.data(&data);
    const chunks = [_]xet.xorb.Chunk{.{ .data = &data, .hash = id }};
    var object = try xet.xorb.serialize(a, &chunks, .none);
    defer object.deinit(a);
    var responses: [2]support.HttpResponse = @splat(.{});
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const body = try makeReconJson(a, url, &object, data.len, 1024);
    defer a.free(body);
    const content_range = try std.fmt.allocPrint(a, "bytes 0-{d}/{d}", .{ object.bytes.len - 1, object.bytes.len });
    defer a.free(content_range);
    responses[0].body = body;
    responses[1] = .{ .status = .partial_content, .body = object.bytes, .content_range = content_range };
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    var session = try client.downloadSession(a, .{ .max_requests = 1, .max_bytes = 4096 });
    defer session.deinit();
    var buffers: [64][4096]u8 = undefined;
    var tasks: [buffers.len]std.Io.Future(anyerror!void) = undefined;
    var started: usize = 0;
    defer for (tasks[0..started]) |*task| {
        task.cancel(io) catch {};
    };
    for (&tasks, &buffers) |*task, *buf| {
        task.* = try io.concurrent(xet.Download.read, .{ &session, id, 1024, buf });
        started += 1;
    }
    try waitForReaders(&session, 63);
    try server.start();
    for (&tasks, &buffers) |*task, *buf| {
        try task.await(io);
        try std.testing.expectEqualSlices(u8, data[1024..5120], buf);
    }
    try server.finish();
    try std.testing.expectEqual(2, server.exchanges.items.len);
    try std.testing.expectEqualStrings("bytes=1024-5119", server.exchanges.items[0].range.?);
    try std.testing.expectEqualStrings("/object", server.exchanges.items[1].target);
}

const MemorySource = struct {
    calls: std.atomic.Value(usize) = .init(0),

    fn source(self: *MemorySource) xet.Download.Source {
        return .{ .context = self, .read_fn = read };
    }

    fn read(ctx: *anyopaque, id: xet.Hash, range: xet.Download.ByteRange, w: *std.Io.Writer) !void {
        const self: *MemorySource = @ptrCast(@alignCast(ctx));
        _ = self.calls.fetchAdd(1, .monotonic);
        var offset = range.start;
        while (true) : (offset += 1) {
            try w.writeByte(@as(u8, @truncate(offset)) +% id[0]);
            if (offset == range.end) break;
        }
    }
};

test "range writer keeps partial and full destinations across flushes" {
    const Source = struct {
        fn read(_: *anyopaque, _: xet.Hash, _: xet.Download.ByteRange, w: *std.Io.Writer) !void {
            try w.writeByte('a');
            try w.flush();
            try std.testing.expectError(error.WriteFailed, w.writableSlice(3));
            try w.writeAll("bc");
            try w.flush();
            (try w.writableSlice(1))[0] = 'd';
            try w.flush();
            try w.writeAll("");
            try std.testing.expectEqual(0, try w.writeSplat(&.{ "", "ignored" }, 0));
            try std.testing.expectError(error.WriteFailed, w.writeByte('!'));
        }
    };
    var buf: [5]u8 = undefined;
    const source: xet.Download.Source = .{ .context = &buf, .read_fn = Source.read };
    try source.readRanges(std.testing.allocator, std.testing.io, &.{
        .{ .id = xet.hash.zero, .start = 0, .dest = buf[0..3] },
        .{ .id = xet.hash.zero, .start = 2, .dest = buf[3..] },
    }, 1);
    try std.testing.expectEqualStrings("abccd", &buf);
}

test "download session splits scatter runs at the byte limit and never retains completed reads" {
    const a = std.testing.allocator;
    var memory: MemorySource = .{};
    try std.testing.expectError(error.InvalidConcurrency, xet.Download.init(a, std.testing.io, memory.source(), .{ .max_requests = 0 }));
    try std.testing.expectError(error.InvalidOptions, xet.Download.init(a, std.testing.io, memory.source(), .{ .max_bytes = 0 }));
    var d = try xet.Download.init(a, std.testing.io, memory.source(), .{ .max_bytes = 4 });
    defer d.deinit();
    const id = xet.hash.zero;
    var buf: [19]u8 = undefined;
    const ranges = [_]xet.Download.Range{
        .{ .id = id, .start = 6, .dest = buf[0..7] },
        .{ .id = id, .start = 4, .dest = buf[7..9] },
        .{ .id = id, .start = 2, .dest = buf[9..17] },
        .{ .id = id, .start = 12, .dest = buf[17..] },
    };
    try d.readRanges(&ranges);
    for (ranges) |r| for (r.dest, r.start..) |byte, i| try std.testing.expectEqual(i, byte);
    try std.testing.expectEqual(3, memory.calls.load(.monotonic));
    @memset(&buf, 0);
    try d.read(id, 2, buf[0..4]);
    try std.testing.expectEqualSlices(u8, &.{ 2, 3, 4, 5 }, buf[0..4]);
    try std.testing.expectEqual(4, memory.calls.load(.monotonic));
    try d.read(id, std.math.maxInt(u64), buf[0..1]);
    try std.testing.expectEqual(255, buf[0]);
    try d.read(id, std.math.maxInt(u64), &.{});
    try std.testing.expectError(error.InvalidRange, d.read(id, std.math.maxInt(u64), &buf));
    try std.testing.expectError(error.InvalidRange, xet.Download.Request.init(&ranges));
}

test "download session shares a scattered middle and reads only the two missing ends" {
    const io = std.testing.io;
    var memory: MemorySource = .{};
    var d = try xet.Download.init(std.testing.allocator, io, memory.source(), .{});
    defer d.deinit();
    const id = xet.hash.zero;
    var buf: [12]u8 = undefined;
    const first = [_]xet.Download.Range{
        .{ .id = id, .start = 5, .dest = buf[0..5] },
        .{ .id = id, .start = 7, .dest = buf[5..6] },
        .{ .id = id, .start = 8, .dest = buf[6..12] },
    };
    var req = try xet.Download.Request.init(&first);
    var op = (try d.next(&req)).?;
    var dest: [24]u8 = undefined;
    const other = [_]xet.Download.Range{
        .{ .id = id, .start = 2, .dest = dest[0..7] },
        .{ .id = id, .start = 8, .dest = dest[7..19] },
        .{ .id = id, .start = 9, .dest = dest[19..24] },
    };
    var task = try io.concurrent(xet.Download.readRanges, .{ &d, &other });
    defer task.cancel(io) catch {};
    try waitForReaders(&d, 1);
    try op.run();
    try task.await(io);
    try std.testing.expect(try d.next(&req) == null);
    try std.testing.expectEqual(3, memory.calls.load(.monotonic));
    for (first ++ other) |r| for (r.dest, r.start..) |byte, i| try std.testing.expectEqual(i, byte);
}

test "download session isolates canceled readers and retries canceled producers" {
    const io = std.testing.io;
    var memory: MemorySource = .{};
    var d = try xet.Download.init(std.testing.allocator, io, memory.source(), .{ .max_requests = 1 });
    defer d.deinit();
    const id = xet.hash.zero;
    var buf: [16]u8 = undefined;
    const ranges = [_]xet.Download.Range{.{ .id = id, .start = 0, .dest = &buf }};
    for ([_]bool{ false, true }) |polling| for (0..4) |i| {
        var req = try xet.Download.Request.init(&ranges);
        var op = if (polling) (try d.poll(&req)).ready else (try d.next(&req)).?;
        var dest: [8]u8 = @splat(88);
        var task = try io.concurrent(xet.Download.read, .{ &d, id, 4, &dest });
        defer task.cancel(io) catch {};
        try waitForReaders(&d, 1);
        switch (i) {
            0 => {
                try std.testing.expectError(error.Canceled, task.cancel(io));
                try op.run();
            },
            1 => {
                op.fail(error.TestFailure);
                try std.testing.expectError(error.TestFailure, task.await(io));
            },
            2 => {
                try op.writer.writeByte(0);
                try std.testing.expectError(error.SizeMismatch, op.complete());
                try std.testing.expectError(error.SizeMismatch, task.await(io));
            },
            else => {
                op.deinit();
                try task.await(io);
                try std.testing.expectEqualSlices(u8, &.{ 4, 5, 6, 7, 8, 9, 10, 11 }, &dest);
                continue;
            },
        }
        try std.testing.expectEqualSlices(u8, &@as([8]u8, @splat(88)), &dest);
    };
    try std.testing.expectEqual(4, memory.calls.load(.monotonic));
}

test "download session enforces limits across concurrent batches and isolates file IDs" {
    const io = std.testing.io;
    const Probe = struct {
        mutex: std.Io.Mutex = .init,
        active: usize = 0,
        bytes: u64 = 0,
        limit: xet.Download.Options,

        fn read(ctx: *anyopaque, id: xet.Hash, range: xet.Download.ByteRange, w: *std.Io.Writer) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const len = range.end - range.start + 1;
            self.mutex.lockUncancelable(io);
            self.active += 1;
            self.bytes += len;
            const valid = self.bytes <= self.limit.max_bytes and self.active <= self.limit.max_requests;
            self.mutex.unlock(io);
            defer {
                self.mutex.lockUncancelable(io);
                self.bytes -= len;
                self.active -= 1;
                self.mutex.unlock(io);
            }
            if (!valid) return error.BudgetExceeded;
            try std.Io.sleep(io, .fromMilliseconds(1), .awake);
            try w.splatByteAll(id[0], @intCast(len));
        }

        fn batch(d: *xet.Download, seed: u8) !void {
            var buffers: [8][39]u8 = undefined;
            var ranges: [8]xet.Download.Range = undefined;
            for (&ranges, &buffers, 0..) |*r, *buf, i| {
                const b: u8 = @intCast((i * 3 + seed) % 8);
                r.* = .{ .id = @splat(b), .start = (seed * 11 + b) % 23, .dest = buf };
            }
            try d.readRanges(&ranges);
            for (ranges) |r| try std.testing.expect(std.mem.allEqual(u8, r.dest, r.id[0]));
        }
    };
    for ([_]xet.Download.Options{
        .{ .max_requests = 2, .max_bytes = 1024 },
        .{ .max_requests = 6, .max_bytes = 48 },
    }) |opts| {
        var probe: Probe = .{ .limit = opts };
        var d = try xet.Download.init(std.testing.allocator, io, .{ .context = &probe, .read_fn = Probe.read }, opts);
        defer d.deinit();
        var first = try io.concurrent(Probe.batch, .{ &d, 0 });
        defer first.cancel(io) catch {};
        var second = try io.concurrent(Probe.batch, .{ &d, 1 });
        defer second.cancel(io) catch {};
        try Probe.batch(&d, 2);
        try first.await(io);
        try second.await(io);
    }
}

test "client borrows a cold HTTP file and serves a verified subrange without a second plan" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "abc", .hash = xet.hash.data("abc") }};
    var object = try xet.xorb.serialize(a, &chunks, .none);
    defer object.deinit(a);
    const id = try xet.hash.file(a, object.nodes);
    var responses = [_]support.HttpResponse{ .{}, .{ .body = object.bytes } };
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const body = try makeReconJson(a, url, &object, 3, 0);
    defer a.free(body);
    responses[0].body = body;
    try server.start();
    var cache = try xet.Cache.init(a, io, .{ .retain = false });
    defer cache.deinit();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    client.recon_version.store(1, .monotonic);
    try std.testing.expect(try client.borrow(id, .{}) == null);
    client.cache = &cache;
    try std.testing.expectError(error.InvalidConcurrency, client.borrow(id, .{ .window = 0 }));
    var nodes: std.ArrayList(xet.hash.Node) = .empty;
    defer nodes.deinit(a);
    const range = xet.Download.ByteRange{ .start = 1, .end = 10 };
    try std.testing.expectError(error.InvalidOptions, client.borrow(id, .{ .range = range, .chunks = &nodes }));
    {
        var file = (try client.borrow(id, .{ .chunks = &nodes })).?;
        defer file.release();
        try std.testing.expect(file.verified);
        try std.testing.expectEqual(1, nodes.items.len);
        try std.testing.expectEqualStrings("abc", file.buffers()[0]);
        try server.finish();
        try std.testing.expectEqual(2, server.exchanges.items.len);
        var sub = (try client.borrow(id, .{ .range = range })).?;
        defer sub.release();
        try std.testing.expect(sub.verified);
        try std.testing.expectEqualStrings("bc", sub.buffers()[0]);
        try std.testing.expectEqual(file.buffers()[0].ptr + 1, sub.buffers()[0].ptr);
    }
    try std.testing.expectEqual(0, cache.stats().entries);
    const totals = stats.snapshot();
    try std.testing.expectEqual(5, totals.logical);
    try std.testing.expectEqual(5, totals.verified);
    try std.testing.expectEqual(2, totals.reused);
    try std.testing.expectEqual(object.bytes.len, totals.received);
}

test "independent fills and hits lend verified bytes and release unclaimed pins on failure" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var object = try xet.xorb.serialize(a, &.{.{ .data = "abc", .hash = xet.hash.data("abc") }}, .none);
    defer object.deinit(a);
    const id = try xet.hash.file(a, object.nodes);
    var replies = [_]support.HttpResponse{
        .{},
        .{ .raw = "HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n\x00\x03\x00" },
        .{ .status = .partial_content, .body = object.bytes },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const plan = try makeReconJson(a, url, &object, 3, 0);
    defer a.free(plan);
    replies[0].body = plan;
    try server.start();
    var cache = try xet.Cache.init(a, io, .{ .retain = false });
    defer cache.deinit();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.cache = &cache;
    client.recon_version.store(1, .monotonic);

    var empty = std.Io.Writer.fixed(&.{});
    var buf: [3]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buf);
    var slots: [4]?xet.Cache.View = @splat(null);
    {
        defer for (&slots) |*slot| if (slot.*) |*v| v.release();
        for (slots[0..2]) |*slot| {
            try client.downloadManyConcurrent(&.{.{ .id = id, .writer = &empty, .view = slot }}, 2);
            try std.testing.expectEqualStrings("abc", slot.*.?.bytes);
        }
        try std.testing.expectError(error.WriteFailed, client.downloadMany(&.{
            .{ .id = id, .writer = &writer },
            .{ .id = id, .writer = &empty, .view = &slots[2] },
            .{ .id = id, .writer = &empty },
            .{ .id = id, .writer = &empty, .view = &slots[3] },
        }));
        try std.testing.expectEqualStrings("abc", writer.buffered());
        try std.testing.expectEqualStrings("abc", slots[2].?.bytes);
        try std.testing.expect(slots[3] == null);
    }
    try std.testing.expectEqual(0, cache.stats().entries);
    try server.finish();
    const requests = server.exchanges.items;
    try std.testing.expectEqualStrings(requests[1].range.?, requests[2].range.?);
}

test "mixed batches send only the missing middle file and preserve ordered writes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const chunk: xet.xorb.Chunk = .{ .data = "CCC", .hash = xet.hash.data("CCC") };
    var object = try xet.xorb.serialize(a, &.{chunk}, .none);
    defer object.deinit(a);
    const missing = try xet.hash.file(a, object.nodes);

    for ([_]bool{ false, true }) |independent| {
        var replies = [_]support.HttpResponse{ .{}, .{ .body = object.bytes }, .{}, .{ .body = object.bytes } };
        const count: usize = if (independent) 4 else 2;
        var server = try support.Loopback.init(a, io, replies[0..count]);
        defer server.deinit();
        const url = try server.objectUrl(a);
        defer a.free(url);
        const plan = try makeReconJson(a, url, &object, 3, 0);
        defer a.free(plan);
        replies[0].body = plan;
        replies[2].body = plan;
        try server.start();
        var cache = try xet.Cache.init(a, io, .{ .max_entries = 3 });
        defer cache.deinit();
        var client = try xet.Client.init(a, io, server.origin, "");
        defer client.deinit();
        client.cache = &cache;
        client.recon_version.store(1, .monotonic);

        var ids: [2]xet.Hash = undefined;
        var reader = std.Io.Reader.fixed(raw_records);
        var decoder: xet.xorb.Decoder = .{ .allocator = a, .source = &reader };
        defer decoder.clearAndFree();
        for (&ids, [_][]const u8{ "AAA", "BBB" }, 0..) |*id, bytes, i| {
            const start: u32 = @intCast(i);
            id.* = try xet.hash.file(a, &.{.{ .hash = xet.hash.data(bytes), .size = 3 }});
            var view = (try cache.borrowOpened(id.*, .{
                .hash = xet.hash.data(raw_records),
                .range = .{ .start = start, .end = start + 1 },
                .unpacked_length = 3,
            }, start, &decoder, null)).?;
            view.release();
        }
        var buf: [9]u8 = undefined;
        var nodes: std.ArrayList(xet.hash.Node) = .empty;
        defer nodes.deinit(a);
        if (independent) {
            var left = std.Io.Writer.fixed(buf[0..3]);
            var middle = std.Io.Writer.fixed(buf[3..6]);
            var right = std.Io.Writer.fixed(buf[6..]);
            try client.downloadManyConcurrent(&.{
                .{ .id = ids[0], .writer = &left },
                .{ .id = missing, .writer = &middle, .chunks = &nodes },
                .{ .id = ids[1], .writer = &right },
            }, 2);
            try std.testing.expectEqualStrings("AAACCCBBB", &buf);

            // The canonical ID is now cached. Neither that hit nor duplicate
            // writers may suppress a different boundary check on the same ID.
            var fixed = try xet.chunker.Fixed.init(2);
            left.end = 0;
            middle.end = 0;
            right.end = 0;
            try std.testing.expectError(error.HashMismatch, client.downloadManyConcurrent(&.{
                .{ .id = missing, .writer = &left },
                .{ .id = missing, .writer = &middle, .strategy = fixed.strategy() },
                .{ .id = missing, .writer = &right },
            }, 2));
        } else {
            var writer = std.Io.Writer.fixed(&buf);
            try client.downloadMany(&.{
                .{ .id = ids[0], .writer = &writer },
                .{ .id = ids[1], .writer = &writer },
                .{ .id = missing, .writer = &writer, .chunks = &nodes },
            });
            try std.testing.expectEqualStrings("AAABBBCCC", &buf);
        }
        try server.finish();
        try std.testing.expectEqual(count, server.exchanges.items.len);
        try std.testing.expect(std.mem.endsWith(u8, server.exchanges.items[0].target, &xet.hash.toHex(missing)));
        try std.testing.expectEqual(missing, try xet.hash.file(a, nodes.items));
    }
}

test "partial overlap starts only the missing edge and joins it before returning" {
    const io = std.testing.io;
    const Probe = struct {
        memory: MemorySource = .{},
        started: std.Io.Event = .unset,
        edge: xet.Download.ByteRange = undefined,
        fail: bool = false,
        block: bool = false,

        fn read(ctx: *anyopaque, id: xet.Hash, range: xet.Download.ByteRange, w: *std.Io.Writer) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.edge = range;
            self.started.set(io);
            if (self.fail) return error.EdgeFailed;
            if (self.block) try std.Io.sleep(io, .fromSeconds(5), .awake);
            try MemorySource.read(&self.memory, id, range, w);
        }
    };
    const Case = enum { prefix, suffix, retry, failed_edge, failed_leader, cancel };
    for (std.enums.values(Case)) |case| {
        var probe: Probe = .{ .fail = case == .failed_edge, .block = case == .failed_leader or case == .cancel };
        var d = try xet.Download.init(std.testing.allocator, io, .{ .context = &probe, .read_fn = Probe.read }, .{
            .max_requests = 2,
            .max_bytes = 12,
        });
        defer d.deinit();
        const id = xet.hash.zero;
        var src: [8]u8 = undefined;
        var dest: [8]u8 = undefined;
        const ranges = [_]xet.Download.Range{.{ .id = id, .start = 4, .dest = &src }};
        var req = try xet.Download.Request.init(&ranges);
        var leader = (try d.next(&req)).?;
        var issued = true;
        defer if (issued) leader.deinit();
        const start: usize = if (case == .prefix) 0 else 8;
        var follower = try io.concurrent(xet.Download.read, .{ &d, id, start, &dest });
        defer follower.cancel(io) catch {};
        try probe.started.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
        const gap: u64 = if (case == .prefix) 0 else 12;
        try std.testing.expectEqual(gap, probe.edge.start);
        try std.testing.expectEqual(gap + 3, probe.edge.end);
        if (case == .cancel) try std.testing.expectError(error.Canceled, follower.cancel(io));
        issued = false;
        switch (case) {
            .retry => leader.deinit(),
            .failed_leader => leader.fail(error.LeaderFailed),
            else => {
                try leader.writer.writeAll(&.{ 4, 5, 6, 7, 8, 9, 10, 11 });
                try leader.complete();
            },
        }
        switch (case) {
            .failed_edge => try std.testing.expectError(error.EdgeFailed, follower.await(io)),
            .failed_leader => try std.testing.expectError(error.LeaderFailed, follower.await(io)),
            .cancel => {},
            else => {
                try follower.await(io);
                for (dest, start..) |b, i| try std.testing.expectEqual(i, b);
                try std.testing.expectEqual(@as(usize, if (case == .retry) 2 else 1), probe.memory.calls.load(.monotonic));
            },
        }
        try std.testing.expectEqual(0, d.in_flight);
    }
}

test "partial overlap respects capacity and falls back when concurrency is unavailable" {
    const a = std.testing.allocator;
    var runtime = std.Io.Threaded.init(a, .{ .concurrent_limit = .nothing });
    defer runtime.deinit();
    const io = std.testing.io;
    for ([_]usize{ 8, 12 }) |budget| {
        var source: MemorySource = .{};
        var d = try xet.Download.init(a, if (budget == 8) io else runtime.io(), source.source(), .{
            .max_requests = 2,
            .max_bytes = budget,
        });
        defer d.deinit();
        const id = xet.hash.zero;
        const top = std.math.maxInt(u64);
        var src: [8]u8 = undefined;
        var dest: [8]u8 = undefined;
        const ranges = [_]xet.Download.Range{.{ .id = id, .start = top - 11, .dest = &src }};
        var req = try xet.Download.Request.init(&ranges);
        var leader = (try d.next(&req)).?;
        var follower = try io.concurrent(xet.Download.read, .{ &d, id, top - 7, &dest });
        defer follower.cancel(io) catch {};
        try waitForReaders(&d, 1);
        try std.testing.expectEqual(0, source.calls.load(.monotonic));
        try leader.run();
        try follower.await(io);
        try std.testing.expectEqual(2, source.calls.load(.monotonic));
        try std.testing.expectEqualSlices(u8, &.{ 248, 249, 250, 251, 252, 253, 254, 255 }, &dest);
    }
}

test "uncached readRanges fetches each interleaved Xorb range once per read" {
    const a = std.testing.allocator;
    var fixture = try twoChunkFixture(a);
    defer fixture.object.deinit(a);
    var responses: [6]support.HttpResponse = @splat(.{});
    var server = try support.Loopback.init(a, std.testing.io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const hash = xet.hash.toHex(fixture.object.hash);
    const left = ReconTerm{ .hash = &hash, .unpacked_length = 3, .range = .{ .start = 0, .end = 1 } };
    const right = ReconTerm{ .hash = &hash, .unpacked_length = 3, .range = .{ .start = 1, .end = 2 } };
    const terms = [_]ReconTerm{ left, right, left, right, left };
    const locations = [_]FetchInfo{
        .{ .range = left.range, .url = url, .url_range = .{ .start = 0, .end = 10 } },
        .{ .range = right.range, .url = url, .url_range = .{ .start = 11, .end = 21 } },
    };
    const body = try writeReconJson(a, 1, terms, "fetch_info", &hash, locations);
    defer a.free(body);
    responses[0].body = body;
    responses[1] = .{ .status = .partial_content, .body = fixture.object.bytes[0..11], .content_range = "bytes 0-10/22" };
    responses[2] = .{ .status = .partial_content, .body = fixture.object.bytes[11..22], .content_range = "bytes 11-21/22" };
    @memcpy(responses[3..], responses[0..3]);
    try server.start();
    var client = try xet.Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    const text = "AAABBBAAABBBAAA";
    const id = try xet.hash.file(a, &.{.{ .hash = xet.hash.data(text), .size = text.len }});
    for (0..2) |_| {
        var dest: [13]u8 = undefined;
        try client.readRanges(&.{.{ .id = id, .start = 1, .dest = &dest }}, 1);
        try std.testing.expectEqualStrings(text[1..14], &dest);
    }
    try server.finish();
    try std.testing.expectEqual(6, server.exchanges.items.len);
    for ([_]usize{ 0, 3 }) |i| {
        try std.testing.expectEqualStrings("bytes=1-13", server.exchanges.items[i].range.?);
        try std.testing.expectEqualStrings("bytes=0-10", server.exchanges.items[i + 1].range.?);
        try std.testing.expectEqualStrings("bytes=11-21", server.exchanges.items[i + 2].range.?);
    }
}

test "HTTP retry recovers an interrupted plan and resumes the original signed range" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const replies = [_]support.HttpResponse{
        .{ .raw = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{" },
        .{ .body = "{\"terms\":[],\"xorbs\":{}}" },
        .{ .status = .too_many_requests },
        .{ .raw = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 3-8/9\r\nContent-Length: 6\r\n\r\nabc" },
        .{ .body = "000abcdef" },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    var budget: xet.Budget = .{ .requests = 1 };
    client.budget = &budget;
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    var plan_owner = try client.getPlan(xet.hash.data("file"), null);
    defer plan_owner.deinit(a);
    const op = client.opener();
    const url = try a.dupe(u8, server.origin);
    defer a.free(url);
    const reader = try op.open(.{ .hash = xet.hash.zero, .url = url, .byte_range = .{ .start = 3, .end = 8 } });
    defer op.close(reader);
    @memset(url, 'x'); // The public opener owns its URL across retries.
    var bytes: [6]u8 = undefined;
    try reader.readSliceAll(&bytes);
    try std.testing.expectEqualStrings("abcdef", &bytes);
    try std.testing.expectEqual(12, stats.snapshot().received);
    try std.testing.expectEqual(1, stats.snapshot().active_requests);
    try std.testing.expectError(error.EndOfStream, reader.takeByte());
    try server.finish();
    for (server.exchanges.items[2..]) |item| try std.testing.expectEqualStrings("bytes=3-8", item.range.?);
}

test "HTTP retry times out a stalled response and respects a long Retry-After" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const replies = [_]support.HttpResponse{
        .{ .raw = "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\na", .stall_ms = 200 },
        .{ .raw = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 120\r\nContent-Length: 0\r\n\r\n" },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.transport.timeout_ms = 100;
    const op = client.opener();
    const reader = try op.open(.{ .hash = xet.hash.zero, .url = server.origin, .byte_range = null });
    defer op.close(reader);
    try std.testing.expectEqual('a', try reader.takeByte());
    try std.testing.expectError(error.ReadFailed, reader.takeByte());
    try std.testing.expectEqual(error.RateLimited, op.readError(reader, error.ReadFailed));
    try server.finish();
}

test "HTTP retry distinguishes interrupted compression from malformed content" {
    const a = std.testing.allocator;
    const gzip = "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 42\r\n\r\n";
    const prefix = "\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\x03\xab\x56";
    const replies = [_]support.HttpResponse{
        .{ .raw = gzip ++ "invalid gzip header" },
        .{ .body = prefix, .content_encoding = "gzip" },
        .{ .raw = gzip ++ prefix },
        .{ .raw = "HTTP/1.1 200 OK\r\nContent-Encoding: deflate\r\nContent-Length: 31\r\n\r\n\x78\x9c\xab\x56" },
        .{ .body = "{\"terms\":[],\"xorbs\":{}}" },
    };
    var server = try support.Loopback.init(a, std.testing.io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    try std.testing.expectError(error.ReadFailed, client.getPlan(xet.hash.zero, null));
    try std.testing.expectError(error.ReadFailed, client.getPlan(xet.hash.zero, null));
    var plan_owner = try client.getPlan(xet.hash.zero, null);
    defer plan_owner.deinit(a);
    try server.finish();
    try std.testing.expectEqual(replies.len, server.exchanges.items.len);
}

test "HTTP retry respects an HTTP-date Retry-After" {
    const a = std.testing.allocator;
    const replies = [_]support.HttpResponse{
        .{ .raw = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: Thu, 01 Jan 2099 00:00:00 GMT\r\nContent-Length: 0\r\nConnection: close\r\n\r\n" },
        .{ .status = .forbidden },
    };
    var server = try support.Loopback.init(a, std.testing.io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    try std.testing.expectError(error.RateLimited, client.getPlan(xet.hash.zero, null));
    try std.testing.expectError(error.Forbidden, client.getPlan(xet.hash.zero, null));
    try server.finish();
}

test "HTTP send bounds a stalled connect unless timeouts are disabled" {
    const Ip = std.Io.net.IpAddress;
    var vtable = std.testing.io.vtable.*;
    vtable.netConnectIp = struct {
        fn connect(_: ?*anyopaque, _: *const Ip, _: Ip.ConnectOptions) Ip.ConnectError!std.Io.net.Socket {
            try std.Io.sleep(std.testing.io, .fromMilliseconds(200), .awake);
            return error.ConnectionRefused;
        }
    }.connect;
    const io: std.Io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable };
    var http: std.http.Client = .{ .allocator = std.testing.allocator, .io = io };
    defer http.deinit();
    var t: xet.Client.Transport = .{ .io = io, .timeout_ms = 25 };
    const uri = try std.Uri.parse("http://127.0.0.1/");
    const opts: std.http.Client.RequestOptions = .{ .redirect_behavior = .unhandled };
    try std.testing.expectError(error.ConnectionTimedOut, t.send(&http, .GET, uri, opts, null));
    var starts: std.Io.Semaphore = .{ .permits = 0 };
    try std.testing.expectError(error.ConnectionTimedOut, t.sendQueued(&http, .GET, uri, opts, null, &starts));
    try std.testing.expectEqual(0, starts.permits);
    starts.post(io);
    try std.testing.expectError(error.ConnectionTimedOut, t.sendQueued(&http, .GET, uri, opts, null, &starts));
    try std.testing.expectEqual(1, starts.permits);

    // Failing to schedule a task must also return its launch permit.
    var unavailable: xet.Client.Transport = .{ .io = .failing };
    try std.testing.expectError(error.ConcurrencyUnavailable, unavailable.sendQueued(&http, .POST, uri, opts, null, &starts));
    try std.testing.expectEqual(1, starts.permits);
    t.timeout_ms = 0;
    try std.testing.expectError(error.ConnectionRefused, t.send(&http, .GET, uri, opts, null));
}

test "fill serves early and late readers from one HTTP download and propagates errors" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const data = "one transfer";
    const hash = xet.hash.data(data);
    const id = try xet.hash.file(a, &.{.{ .hash = hash, .size = data.len }});
    var object = try xet.xorb.serialize(a, &.{.{ .data = data, .hash = hash }}, .none);
    defer object.deinit(a);
    var responses: [4]support.HttpResponse = @splat(.{});
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    const url = try server.objectUrl(a);
    defer a.free(url);
    const plan = try makeReconJson(a, url, &object, data.len, 0);
    defer a.free(plan);
    responses = .{ .{ .body = plan }, .{ .body = object.bytes }, .{ .body = plan }, .{ .body = object.bytes } };
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);

    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "tmp", .{ .read = true });
    defer file.close(io);
    var buf: [32]u8 = undefined;
    var fill: xet.Download.Fill = .{ .io = io, .file = file };
    var dest: [4]u8 = undefined;
    var reader = try io.concurrent(xet.Download.Fill.read, .{ &fill, 1, &dest });
    defer reader.cancel(io) catch {};
    try t.expectEqual(data.len, try client.fill(id, &fill, &buf, .{}));
    try reader.await(io);
    try t.expectEqualStrings(data[1..5], &dest);
    try fill.read(8, &dest);
    try t.expectEqualStrings(data[8..], &dest);
    try t.expectError(error.InvalidRange, fill.read(9, &dest));
    try t.expectError(error.InvalidRange, fill.read(std.math.maxInt(u64), &dest));

    const bad = try tmp.dir.createFile(io, "bad", .{ .read = true });
    defer bad.close(io);
    var failed: xet.Download.Fill = .{ .io = io, .file = bad };
    var waiting = try io.concurrent(xet.Download.Fill.wait, .{ &failed, 0, 100 });
    defer waiting.cancel(io) catch {};
    try t.expectError(error.HashMismatch, client.fill(xet.hash.zero, &failed, &.{}, .{}));
    try t.expectError(error.HashMismatch, waiting.await(io));
    try t.expectError(error.HashMismatch, failed.read(0, &dest));
    try server.finish();
    try t.expectEqual(4, server.exchanges.items.len);
}

test "local files and an unpublished base share a plan and roll back stale reads" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const left = try tmp.dir.createFile(io, "left", .{ .read = true });
    defer left.close(io);
    const right = try tmp.dir.createFile(io, "right", .{ .read = true });
    defer right.close(io);
    try left.writePositionalAll(io, "abc", 0);
    try right.writePositionalAll(io, "def", 0);
    const first = xet.hash.Node{ .hash = xet.hash.data("abc"), .size = 3 };
    const second = xet.hash.Node{ .hash = xet.hash.data("def"), .size = 3 };
    const id = try xet.hash.file(a, &.{.{ .hash = xet.hash.data("abcdef"), .size = 6 }});
    const Files = struct {
        id: xet.Hash,
        file: ?std.Io.File,
        calls: usize = 0,

        fn find(raw: *anyopaque, wanted: xet.Hash, size: u64) !?std.Io.File {
            const files: *@This() = @ptrCast(@alignCast(raw));
            if (files.file != null) try std.testing.expectEqual(files.id, wanted);
            try std.testing.expectEqual(3, size);
            files.calls += 1;
            return files.file;
        }
    };
    var files = Files{ .id = try xet.hash.file(a, &.{second}), .file = right };
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    const body = try std.fmt.allocPrint(a,
        \\{{"terms":[{{"hash":"{[0]s}","range":{{"start":0,"end":1}},"unpacked_length":3}},
        \\{{"hash":"{[1]s}","range":{{"start":0,"end":1}},"unpacked_length":3}}],
        \\"fetch_info":{{"{[0]s}":[{{"url":"{[2]s}/a","range":{{"start":0,"end":1}},"url_range":{{"start":0,"end":10}}}}],
        \\"{[1]s}":[{{"url":"{[2]s}/b","range":{{"start":0,"end":1}},"url_range":{{"start":0,"end":10}}}}]}}}}
    , .{ xet.hash.toHex(first.hash), xet.hash.toHex(second.hash), server.origin });
    defer a.free(body);
    const remote = [_]support.HttpResponse{
        .{ .body = body },
        .{ .body = "\x00\x03\x00\x00\x00\x03\x00\x00abc" },
        .{ .body = "\x00\x03\x00\x00\x00\x03\x00\x00def" },
    };
    const plan = remote[0..1].*;
    // Rewindable and streaming destinations each get a valid and stale attempt.
    server.responses = &(plan ++ remote ++ plan ++ remote ++ plan ++ plan ++ remote ++ remote);
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    client.files = .{ .context = &files, .find_fn = Files.find };
    var stats: xet.Stats = .{};
    client.stats = &stats;
    const base = xet.Download.Base{ .file = left, .nodes = &.{first} };
    var scratch: [6]u8 = undefined;
    for ([_]bool{ false, true }) |stream| {
        for (0..2) |i| {
            try right.writePositionalAll(io, if (i == 0) "def" else "xxx", 0);
            @memset(&scratch, 0);
            var buf: [7]u8 = undefined;
            var fixed: std.Io.Writer = .fixed(&buf);
            try fixed.writeByte('!');
            var pipe: std.Io.Writer.Allocating = .init(a);
            defer pipe.deinit();
            var chunks: std.ArrayList(xet.hash.Node) = .empty;
            defer chunks.deinit(a);
            const before = stats.snapshot().reused;
            try t.expectEqual(6, try client.download(id, if (stream) &pipe.writer else &fixed, .{
                .base = base,
                .reuse_buffer = &scratch,
                .window = 1,
                .chunks = &chunks,
            }));
            try t.expectEqualStrings(if (stream) "abcdef" else "!abcdef", if (stream) pipe.written() else fixed.buffered());
            try t.expectEqual(1, chunks.items.len);
            try t.expectEqual(before + @as(u64, if (i == 0) 6 else 0), stats.snapshot().reused);
            if (!stream) try t.expectEqual(@as([6]u8, @splat(0)), scratch);
        }
    }

    // Only one output supplies scratch, the other supplies the local base.
    try right.writePositionalAll(io, "def", 0);
    var first_out: std.Io.Writer.Allocating = .init(a);
    defer first_out.deinit();
    var other: std.Io.Writer.Allocating = .init(a);
    defer other.deinit();
    try client.downloadManyConcurrent(&.{
        .{ .id = id, .writer = &first_out.writer, .reuse_buffer = &scratch },
        .{ .id = id, .writer = &other.writer, .base = base },
    }, 2);
    try t.expectEqualStrings("abcdef", first_out.written());
    try t.expectEqualStrings("abcdef", other.written());

    var failed: std.Io.Writer = .fixed(&.{});
    var list: std.ArrayList(xet.hash.Node) = .empty;
    defer list.deinit(a);
    try list.append(a, first);
    const before = stats.snapshot().reused;
    try t.expectError(error.WriteFailed, client.download(id, &failed, .{
        .base = base,
        .reuse_buffer = &scratch,
        .chunks = &list,
        .window = 1,
    }));
    try t.expectEqualSlices(xet.hash.Node, &.{first}, list.items);
    try t.expectEqual(before, stats.snapshot().reused);

    // Insufficient space skips lookup. A miss leaves all scratch untouched.
    try t.expectEqual(6, files.calls);
    for (5..7) |size| {
        if (size == 6) files.file = null;
        @memset(&scratch, 0);
        var out: std.Io.Writer.Allocating = .init(a);
        defer out.deinit();
        try t.expectEqual(6, try client.download(id, &out.writer, .{ .window = 1, .reuse_buffer = scratch[0..size] }));
        try t.expectEqualStrings("abcdef", out.written());
        try t.expectEqual(@as([6]u8, @splat(0)), scratch);
        try t.expectEqual(@as(usize, if (size == 5) 6 else 8), files.calls);
    }
    try server.finish();
    try t.expectEqual(16, server.exchanges.items.len);
}

test "poll shares a scattered read and issues only the missing edge without workers" {
    const t = std.testing;
    var memory: MemorySource = .{};
    var d = try xet.Download.init(t.allocator, .failing, memory.source(), .{ .max_requests = 2, .max_bytes = 12 });
    defer d.deinit();
    const id = xet.hash.zero;
    var src: [8]u8 = undefined;
    var dest: [10]u8 = undefined;
    var a = try xet.Download.Request.init(&.{.{ .id = id, .start = 4, .dest = &src }});
    var b = try xet.Download.Request.init(&.{
        .{ .id = id, .start = 8, .dest = dest[0..5] },
        .{ .id = id, .start = 11, .dest = dest[5..] },
    });
    {
        try t.expect(d.mutex.tryLock());
        defer d.mutex.unlock(d.io);
        try t.expect(try d.poll(&a) == .pending);
    }
    var first = (try d.poll(&a)).ready;
    var edge = (try d.poll(&b)).ready;
    try t.expectEqual(12, edge.range.start);
    try t.expectEqual(15, edge.range.end);
    try t.expect(try d.poll(&a) == .pending);
    try t.expect(try d.poll(&b) == .pending);
    try t.expectEqual(0, memory.calls.load(.monotonic));
    try edge.run();
    try t.expect(try d.poll(&b) == .pending);
    try first.writer.writeAll(&.{ 4, 5, 6, 7, 8, 9, 10, 11 });
    try first.complete();
    try t.expect(try d.poll(&a) == .done);
    try t.expect(try d.poll(&b) == .done);
    try t.expectEqualSlices(u8, &.{ 8, 9, 10, 11, 12, 11, 12, 13, 14, 15 }, &dest);
}

test "poll respects shared capacity and cancellation" {
    const t = std.testing;
    var memory: MemorySource = .{};
    var d = try xet.Download.init(t.allocator, .failing, memory.source(), .{ .max_requests = 2, .max_bytes = 4 });
    defer d.deinit();
    var small: [2]u8 = undefined;
    var buf: [9]u8 = undefined;
    const id = xet.hash.zero;
    for (0..3) |case| {
        var a = try xet.Download.Request.init(&.{.{ .id = id, .start = 16, .dest = &small }});
        var b = try xet.Download.Request.init(&.{.{ .id = id, .start = 0, .dest = &buf }});
        var held = (try d.poll(&a)).ready;
        try t.expect(try d.poll(&b) == .pending);
        try held.run();
        var op = (try d.poll(&b)).ready;
        try t.expectEqual(3, op.range.end);
        if (case == 0) {
            d.cancel(&b);
            try t.expect(try d.poll(&b) == .pending);
            op.cancel();
            try t.expectError(error.Canceled, d.poll(&b));
        } else if (case == 1) {
            op.fail(error.Injected);
            try t.expectError(error.Injected, d.poll(&b));
        } else {
            try op.run();
            while (true) switch (try d.poll(&b)) {
                .ready => |issued| {
                    var more = issued;
                    try more.run();
                },
                .pending => return error.TestUnexpectedResult,
                .done => break,
            };
            try t.expectEqualSlices(u8, &.{ 0, 1, 2, 3, 4, 5, 6, 7, 8 }, &buf);
        }
        try t.expectEqual(0, d.in_flight);
    }
}

test "poll detaches canceled followers, retries a canceled source and rejects short reads" {
    const t = std.testing;
    var memory: MemorySource = .{};
    var d = try xet.Download.init(t.allocator, .failing, memory.source(), .{ .max_requests = 1 });
    defer d.deinit();
    const top = std.math.maxInt(u64);
    for (0..3) |case| {
        var data: [3][2]u8 = @splat(@splat(1));
        var ranges: [3]xet.Download.Range = undefined;
        var requests: [3]xet.Download.Request = undefined;
        for (&ranges, &requests, &data) |*range, *req, *buf| {
            range.* = .{ .id = xet.hash.zero, .start = top - 1, .dest = buf };
            req.* = try .init(range[0..1]);
        }
        var leader = (try d.poll(&requests[0])).ready;
        for (requests[1..]) |*req| try t.expect(try d.poll(req) == .pending);
        d.cancel(&requests[1]);
        try t.expectError(error.Canceled, d.poll(&requests[1]));
        if (case == 0) {
            leader.cancel();
            try t.expectError(error.Canceled, d.poll(&requests[0]));
            var retry = (try d.poll(&requests[2])).ready;
            try retry.run();
        } else if (case == 1) {
            try leader.writer.writeByte(0);
            try t.expectError(error.SizeMismatch, leader.complete());
            try t.expectError(error.SizeMismatch, d.poll(&requests[0]));
            try t.expectError(error.SizeMismatch, d.poll(&requests[2]));
            try t.expectEqualSlices(u8, &.{ 1, 1 }, &data[2]);
            continue;
        } else {
            try leader.run();
            try t.expect(try d.poll(&requests[0]) == .done);
        }
        try t.expect(try d.poll(&requests[2]) == .done);
        try t.expectEqualSlices(u8, &.{ 1, 1 }, &data[1]);
        try t.expectEqualSlices(u8, &.{ 254, 255 }, &data[2]);
    }
}

test "poll drains both edges before releasing a failed request" {
    const t = std.testing;
    var memory: MemorySource = .{};
    var d = try xet.Download.init(t.allocator, .failing, memory.source(), .{ .max_requests = 3, .max_bytes = 12 });
    defer d.deinit();
    const id = xet.hash.zero;
    var middle: [4]u8 = undefined;
    var dest: [12]u8 = undefined;
    var a = try xet.Download.Request.init(&.{.{ .id = id, .start = 4, .dest = &middle }});
    var b = try xet.Download.Request.init(&.{.{ .id = id, .start = 0, .dest = &dest }});
    var op = (try d.poll(&a)).ready;
    var left = (try d.poll(&b)).ready;
    try op.run();
    var right = (try d.poll(&b)).ready;
    try t.expectEqual(0, left.range.start);
    try t.expectEqual(8, right.range.start);
    right.fail(error.Injected);
    try t.expect(try d.poll(&b) == .pending);
    left.cancel();
    try t.expectError(error.Injected, d.poll(&b));
    try t.expect(try d.poll(&a) == .done);
}
