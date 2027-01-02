//! Deduplication integration tests.

const std = @import("std");
const xet = @import("xet");
const support = @import("test_support");

fn exerciseGlobalAllocationFailure(fail_at: ?usize) !usize {
    const allocator = std.testing.allocator;
    const data = try support.deterministicData(allocator);
    defer allocator.free(data);
    const chunked = try xet.chunker.chunkBuffer(allocator, data);
    defer allocator.free(chunked);
    var object = try xet.xorb.serialize(allocator, chunked, .none);
    defer object.deinit(allocator);
    const shard_bytes = try support.makeGlobalDedupShard(allocator, &object, null);
    var index: xet.dedup.ShardIndex = .{};
    defer index.deinit(allocator);
    _ = try index.addOwned(allocator, shard_bytes, 0);
    var tracker = support.TrackingAllocator{ .backing = allocator, .fail_at = fail_at };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    _ = {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{
            .compression = .none,
            .dedup_source = .init(&index),
        });
        defer publisher.deinit();
        try publisher.write(data);
        var plan = try publisher.finishPlan();
        plan.deinit(tracker.allocator());
    };
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    return tracker.allocation_count;
}

test "global dedup allocation failures clean up pending matches and chunks" {
    const allocations = try exerciseGlobalAllocationFailure(null);
    for (0..allocations) |fail_at| {
        try std.testing.expectError(error.OutOfMemory, exerciseGlobalAllocationFailure(fail_at));
    }
}

test "publishing ABC reuses one segment after AD shadows its first chunk" {
    const a = std.testing.allocator;
    var index = xet.dedup.SessionIndex.init(a);
    defer index.deinit();
    const words = [_][]const u8{ "ABC", "AD" };
    for (words) |word| {
        var chunks: [3]xet.hash.Node = undefined;
        for (word, 0..) |_, i| chunks[i] = .{
            .hash = xet.hash.data(word[i..][0..1]),
            .size = 1,
        };
        try index.addXorb(.{
            .hash = xet.hash.data(word),
            .chunks = chunks[0..word.len],
            .raw_size = @intCast(word.len),
            .serialized_size = @intCast(9 * word.len),
        });
    }
    var fixed = try xet.chunker.Fixed.init(1);
    var packing = xet.store.Packing.init(a, xet.store.noStore(), xet.store.noStore(), .none);
    defer packing.deinit();
    var publisher = try packing.begin(.{
        .strategy = fixed.strategy(),
        .dedup_source = index.source(),
    });
    defer publisher.deinit();
    try publisher.write("ABC");
    _ = try packing.endFile(&publisher);
    try packing.seal();
    const plan = packing.batch.plans.keys()[0];
    try std.testing.expectEqual(@as(usize, 1), plan.file.segments.len);
    const term = plan.file.segments[0];
    try std.testing.expectEqual(xet.hash.data("ABC"), term.xorb_hash);
    try std.testing.expectEqual(@as(u32, 0), term.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 3), term.chunk_index_end);
    try std.testing.expectEqual(@as(usize, 0), packing.writer.xorbs.items.len);
}

test "Client.upload reuses a server-provided global chunk match" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "AAA", .hash = xet.hash.data("AAA") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const hmac_key = xet.hash.data("global shard key");
    var responses = [_]support.HttpResponse{
        .{ .body = try support.makeGlobalDedupShard(allocator, &object, hmac_key) },
        .{ .status = .not_found },
        .{ .body = support.result_json },
    };
    defer allocator.free(@constCast(responses[0].body));
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.startGlobalDedup(responses[0].body);
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    const result = try support.uploadBytes(&client, "AAA", .{ .compression = .none });
    try server.finish();
    try std.testing.expectEqual(@as(usize, 2), server.exchanges.items.len);
    const expected_target = try std.fmt.allocPrint(
        allocator,
        "/v1/chunks/default-merkledb/{s}",
        .{xet.hash.toHex(chunks[0].hash)},
    );
    defer allocator.free(expected_target);
    try std.testing.expectEqualStrings(expected_target, server.exchanges.items[0].target);
    try std.testing.expectEqualStrings(
        "/v2/shards",
        server.exchanges.items[server.exchanges.items.len - 1].target,
    );
    const reader = try xet.shard.Reader.init(
        server.exchanges.items[server.exchanges.items.len - 1].body,
    );
    try std.testing.expectEqual(@as(usize, 0), reader.footer.xorb_count);
    const file = (try reader.findFile(result.file_hash)).?;
    const segment = try file.segment(0);
    try std.testing.expectEqual(object.hash, segment.xorb_hash);
    try std.testing.expectEqual(@as(u32, 0), segment.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 1), segment.chunk_index_end);
    try std.testing.expectEqual(
        xet.hash.verification(&.{chunks[0].hash}),
        try file.verification(0),
    );
}

fn uploadRepeatedAbc(
    client: *xet.Client,
    allocator: std.mem.Allocator,
    comptime streaming: bool,
) !xet.store.PublishResult {
    if (!streaming) return support.uploadBytes(client, "AAA", .{ .compression = .none });
    var session = try client.uploadSession(allocator, .{ .pack = .{ .compression = .none } });
    defer session.deinit();
    var file: xet.Client.UploadSession.File = undefined;
    try session.beginFile(&file);
    defer file.deinit();
    for ("AAA") |byte| try file.write(&.{byte});
    const result = try file.finish();
    try session.finish();
    return result;
}

fn exerciseFreshClientDedup(comptime streaming: bool) !void {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{
        .data = "AAA",
        .hash = xet.hash.data("AAA"),
    }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const global_shard = try support.makeGlobalDedupShard(allocator, &object, null);
    defer allocator.free(global_shard);
    const responses = [_]support.HttpResponse{
        .{ .status = .not_found },
        .{},
        .{ .body = support.result_json },
        .{ .body = global_shard },
        .{ .body = support.result_json },
    };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.start();

    var first = try xet.Client.init(allocator, io, server.origin, "");
    defer first.deinit();
    var first_stats: xet.Stats = .{};
    first.stats = &first_stats;
    const first_result = try uploadRepeatedAbc(&first, allocator, streaming);
    var second = try xet.Client.init(allocator, io, server.origin, "");
    defer second.deinit();
    var second_stats: xet.Stats = .{};
    second.stats = &second_stats;
    const second_result = try uploadRepeatedAbc(&second, allocator, streaming);
    try server.finish();
    try std.testing.expectEqual(@as(usize, 5), server.exchanges.items.len);

    try std.testing.expectEqual(first_result, second_result);
    try std.testing.expectEqualStrings(
        "/v1/xorbs/default/" ++ xet.hash.toHex(object.hash),
        server.exchanges.items[1].target,
    );
    try std.testing.expectEqual(
        @as(usize, object.body_length),
        server.exchanges.items[1].body.len,
    );
    try std.testing.expectEqualStrings(
        "/v1/chunks/default-merkledb/" ++ xet.hash.toHex(chunks[0].hash),
        server.exchanges.items[3].target,
    );
    try std.testing.expectEqual(@as(usize, 0), server.exchanges.items[3].body.len);
    try std.testing.expectEqualStrings("/v2/shards", server.exchanges.items[2].target);
    try std.testing.expectEqualStrings("/v2/shards", server.exchanges.items[4].target);
    try std.testing.expectEqual(3, first_stats.snapshot().logical);
    try std.testing.expectEqual(0, first_stats.snapshot().deduplicated);
    try std.testing.expectEqual(3, second_stats.snapshot().logical);
    try std.testing.expectEqual(3, second_stats.snapshot().deduplicated);
    try std.testing.expectEqual(global_shard.len, second_stats.snapshot().received);
    const first_bytes = server.exchanges.items[1].body.len + server.exchanges.items[2].body.len;
    try std.testing.expectEqual(@as(u64, @intCast(first_bytes)), first_stats.snapshot().sent);
    try std.testing.expectEqual(
        @as(u64, @intCast(server.exchanges.items[4].body.len)),
        second_stats.snapshot().sent,
    );
    var uploads: usize = 0;
    for (server.exchanges.items) |exchange| {
        if (std.mem.startsWith(u8, exchange.target, "/v1/xorbs/default/")) uploads += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), uploads);
    const reader = try xet.shard.Reader.init(server.exchanges.items[4].body);
    try std.testing.expectEqual(@as(usize, 0), reader.footer.xorb_count);
    try std.testing.expect((try reader.findFile(second_result.file_hash)) != null);
}

test "fresh clients deduplicate repeated HTTP xorb uploads" {
    try exerciseFreshClientDedup(false);
}

test "incremental uploads through fresh clients retain global dedup" {
    try exerciseFreshClientDedup(true);
}

test "global lookup failures and expired shards fall back to normal uploads" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const chunks = [_]xet.xorb.Chunk{.{ .data = "AAA", .hash = xet.hash.data("AAA") }};
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const expired = try support.makeGlobalDedupShard(allocator, &object, null);
    defer allocator.free(expired);
    std.mem.writeInt(u64, expired[expired.len - xet.shard.footer_size + 112 ..][0..8], 1, .little);
    var responses = [_]support.HttpResponse{
        .{ .status = .internal_server_error },
        .{},
        .{ .body = support.result_json },
        .{ .body = expired },
        .{},
        .{ .body = support.result_json },
    };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    _ = try support.uploadBytes(&client, "AAA", .{ .compression = .none });
    _ = try support.uploadBytes(&client, "AAA", .{ .compression = .none });
    try server.finish();
    try std.testing.expectEqual(@as(usize, 6), server.exchanges.items.len);
    try support.checkXorbBody(server.exchanges.items[1].body);
    try support.checkXorbBody(server.exchanges.items[4].body);
}

test "Client.upload reuses a contiguous run from one global lookup" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const data = try support.deterministicData(allocator);
    defer allocator.free(data);
    const chunked = try xet.chunker.chunkBuffer(allocator, data);
    defer allocator.free(chunked);
    try std.testing.expect(chunked.len >= 2);
    var object = try xet.xorb.serialize(allocator, chunked, .none);
    defer object.deinit(allocator);
    var responses = [_]support.HttpResponse{
        .{ .body = try support.makeGlobalDedupShard(allocator, &object, null) },
        .{ .status = .not_found },
        .{ .status = .not_found },
        .{},
        .{ .body = support.result_json },
    };
    defer allocator.free(@constCast(responses[0].body));
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.startGlobalDedup(responses[0].body);
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    const result = try support.uploadBytes(&client, data, .{ .compression = .none });
    try server.finish();
    try std.testing.expectEqual(@as(usize, 2), server.exchanges.items.len);
    const reader = try xet.shard.Reader.init(
        server.exchanges.items[server.exchanges.items.len - 1].body,
    );
    try std.testing.expectEqual(@as(usize, 0), reader.footer.xorb_count);
    const file = (try reader.findFile(result.file_hash)).?;
    try std.testing.expectEqual(@as(u32, 1), file.count);
    const segment = try file.segment(0);
    try std.testing.expectEqual(@as(u32, @intCast(chunked.len)), segment.chunk_index_end);
    try std.testing.expectEqual(@as(u32, @intCast(data.len)), segment.unpacked_segment_bytes);
}

test "Client.upload mixes global matches with new chunks" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const data = try support.deterministicData(allocator);
    defer allocator.free(data);
    const original_chunks = try xet.chunker.chunkBuffer(allocator, data);
    defer allocator.free(original_chunks);
    var original_xorbs: std.ArrayList(xet.xorb.Serialized) = .empty;
    defer {
        for (original_xorbs.items) |*object| object.deinit(allocator);
        original_xorbs.deinit(allocator);
    }
    var first: usize = 0;
    while (first < original_chunks.len) {
        const end = @min(first + 2, original_chunks.len);
        const object = try xet.xorb.serialize(allocator, original_chunks[first..end], .none);
        try original_xorbs.append(allocator, object);
        first = end;
    }
    data[287_345] ^= 0x5a;
    var responses = [_]support.HttpResponse{
        .{ .body = try support.makeGlobalDedupShard(allocator, &original_xorbs.items[0], null) },
        .{ .status = .not_found },
        .{ .status = .not_found },
        .{},
        .{},
        .{},
        .{ .body = support.result_json },
    };
    defer allocator.free(@constCast(responses[0].body));
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.startGlobalDedup(responses[0].body);
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    const result = try support.uploadBytes(
        &client,
        data,
        .{ .compression = .none, .max_xorb_size = 128 * 1024 },
    );
    try server.finish();
    try std.testing.expectEqual(@as(usize, 5), server.exchanges.items.len);
    var lookups: usize = 0;
    var uploads: usize = 0;
    for (server.exchanges.items[0 .. server.exchanges.items.len - 1]) |exchange| {
        if (std.mem.startsWith(u8, exchange.target, "/v1/chunks/default-merkledb/")) lookups += 1;
        if (std.mem.startsWith(u8, exchange.target, "/v1/xorbs/default/")) uploads += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), lookups);
    try std.testing.expectEqual(@as(usize, 3), uploads);
    try std.testing.expectEqualStrings(
        "/v2/shards",
        server.exchanges.items[server.exchanges.items.len - 1].target,
    );
    const reader = try xet.shard.Reader.init(
        server.exchanges.items[server.exchanges.items.len - 1].body,
    );
    try std.testing.expectEqual(@as(usize, 3), reader.footer.xorb_count);
    const file = (try reader.findFile(result.file_hash)).?;
    try std.testing.expect(file.count >= 2);
}

test "Client.upload gates remote misses after the first chunk" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    const data = try allocator.alloc(u8, 9 * 1024 * 1024);
    defer allocator.free(data);
    for (data, 0..) |*byte, index| byte.* = @truncate(index *% 73 +% index / 131);
    const responses = [_]support.HttpResponse{};
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try xet.Client.init(allocator, io, server.origin, "");
    defer client.deinit();
    _ = try support.uploadBytes(&client, data, .{ .compression = .none });
    try server.finish();
    var lookups: usize = 0;
    for (server.exchanges.items) |exchange| {
        if (std.mem.startsWith(u8, exchange.target, "/v1/chunks/default-merkledb/")) lookups += 1;
    }
    try std.testing.expect(lookups >= 1);
    try std.testing.expect(lookups <= 4);
}

test "automatic probes follow remote matches across shards" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var responses = [_]support.HttpResponse{ .{}, .{}, .{ .body = support.result_json } };
    var count: usize = 0;
    defer for (responses[0..count]) |r| a.free(r.body);
    for ([_][]const u8{ "AAA", "BBB" }) |data| {
        const hash = xet.hash.data(data);
        try std.testing.expect(!xet.dedup.eligible(hash));
        var object = try xet.xorb.serialize(a, &.{.{ .data = data, .hash = hash }}, .none);
        defer object.deinit(a);
        responses[count].body = try support.makeGlobalDedupShard(a, &object, null);
        count += 1;
    }
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    for ([_][]const u8{ "AAA", "AAA", "BBB", "AAA" }) |data|
        _ = try session.add(.{ .bytes = data });
    try session.finish();
    try server.finish();
    for (server.exchanges.items[0..2]) |req|
        try std.testing.expect(std.mem.startsWith(u8, req.target, "/v1/chunks/"));
    const reader = try xet.shard.Reader.init(server.exchanges.items[2].body);
    try std.testing.expectEqual(0, reader.footer.xorb_count);
}

test "automatic probes back off on cold data and check the buffered batch" {
    try checkAdaptive(.{}, 2);
    try checkAdaptive(.{ .pack = .{ .max_xorb_chunks = 1 }, .probes = .{ .backoff = 2 } }, 5);
    try checkAdaptive(.{ .probes = .{ .per_file_min = 2 } }, 64);
    try checkAdaptive(.{ .probes = .{ .first = .per_file } }, 64);
}

test "adaptive directory probes stop on cold data" {
    try checkAdaptive(.{ .probes = .{ .first = .adaptive } }, 2);
    try checkAdaptive(.{ .probes = .{ .first = .adaptive, .backoff = 2 } }, 6);
}

fn checkAdaptive(opts: xet.Client.UploadOptions, expected: usize) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, opts);
    defer session.deinit();
    for (0..64) |i| {
        var data = [_]u8{ @intCast(i), 0 };
        while (xet.dedup.eligible(xet.hash.data(&data))) data[1] += 1;
        _ = try session.add(.{ .bytes = &data });
    }
    try session.finish();
    try server.finish();
    var lookups: usize = 0;
    for (server.exchanges.items) |req| {
        if (std.mem.startsWith(u8, req.target, "/v1/chunks/")) lookups += 1;
    }
    try std.testing.expectEqual(expected, lookups);
}

test "first-chunk probes and sampling are independent of local reuse" {
    const ordinary = "AAA";
    try std.testing.expect(!xet.dedup.eligible(xet.hash.data(ordinary)));
    var sampled: [4]u8 = undefined;
    var i: u32 = 0;
    while (true) : (i += 1) {
        std.mem.writeInt(u32, &sampled, i, .little);
        if (xet.dedup.eligible(xet.hash.data(&sampled))) break;
    }

    try checkProbes(.{ .first = .per_session }, &sampled, &.{ ordinary, &sampled });
    try checkProbes(.{ .first = .per_session, .sample = false }, &sampled, &.{ordinary});
    try checkProbes(.{ .first = .never }, &sampled, &.{&sampled});
    try checkProbes(.none, &sampled, &.{});
}

fn checkProbes(probes: xet.Client.Probes, sampled: []const u8, expected: []const []const u8) !void {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{ .pack = .{ .max_xorb_chunks = 1 }, .probes = probes });
    defer session.deinit();
    session.fallback_chunk = xet.hash.data("unused");
    try session.prefetchChunks(&.{session.fallback_chunk.?});

    for ([_][]const u8{ "", "AAA", "BBB", sampled, "AAA", sampled }) |input| {
        var reader = std.Io.Reader.fixed(input);
        _ = try session.add(.{ .reader = &reader });
    }
    try session.finish();
    try server.finish();
    var lookups: usize = 0;
    var xorbs: usize = 0;
    for (server.exchanges.items) |exchange| {
        if (std.mem.startsWith(u8, exchange.target, "/v1/chunks/")) {
            try std.testing.expect(lookups < expected.len);
            const hash = xet.hash.data(expected[lookups]);
            try std.testing.expect(std.mem.endsWith(u8, exchange.target, &xet.hash.toHex(hash)));
            lookups += 1;
        }
        if (std.mem.startsWith(u8, exchange.target, "/v1/xorbs/")) xorbs += 1;
    }
    try std.testing.expectEqual(expected.len, lookups);
    try std.testing.expectEqual(3, xorbs);
}

test "disabled probes still consult a caller index" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var index = xet.dedup.SessionIndex.init(a);
    defer index.deinit();
    try index.addXorb(.{
        .hash = xet.hash.data("stored"),
        .chunks = &.{.{ .hash = xet.hash.data("a"), .size = 1 }},
        .raw_size = 1,
        .serialized_size = 9,
    });
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{ .probes = .none });
    defer session.deinit();
    session.dedup_source = index.source();
    _ = try session.add(.{ .bytes = "a" });
    try session.finish();
    try server.finish();
    try std.testing.expectEqual(1, server.exchanges.items.len);
    try std.testing.expectEqualStrings("/v2/shards", server.exchanges.items[0].target);
}

test "a later probe can recover buffered files before publication" {
    try checkBuffered(.{ .first = .adaptive }, 16, 2, 15);
    try checkBuffered(.{}, 8, 2, 3);
    try checkBuffered(.{}, 40, 4096, 32);
}

fn checkBuffered(probes: xet.Client.Probes, comptime n: usize, comptime len: usize, hit: usize) !void {
    const a = std.testing.allocator;
    var bytes: [n][len]u8 = undefined;
    var chunks: [n]xet.xorb.Chunk = undefined;
    for (&bytes, &chunks, 0..) |*data, *chunk, i| {
        @memset(data, @intCast(i));
        while (xet.dedup.eligible(xet.hash.data(data))) data[1] +%= 1;
        chunk.* = .{ .data = data, .hash = xet.hash.data(data) };
    }
    var obj = try xet.xorb.serialize(a, &chunks, .none);
    defer obj.deinit(a);
    const remote = try support.makeGlobalDedupShard(a, &obj, null);
    defer a.free(remote);
    const replies = [_]support.HttpResponse{
        .{ .status = .not_found },
        .{ .body = remote },
        .{},
        .{ .body = support.result_json },
    };
    var server = try support.Loopback.init(a, std.testing.io, &replies);
    defer server.deinit();
    try server.start();
    var client = try xet.Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    var stats: xet.Stats = .{};
    client.stats = &stats;
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    session.probes = probes;
    _ = try session.add(.{ .bytes = "AAA" });
    for (chunks) |chunk| _ = try session.add(.{ .bytes = chunk.data });
    try session.finish();
    try std.testing.expectEqual(3 + len * n, stats.snapshot().logical);
    try std.testing.expectEqual(len * n, stats.snapshot().deduplicated);
    try server.finish();
    try std.testing.expectEqual(4, server.exchanges.items.len);
    try std.testing.expect(std.mem.endsWith(u8, server.exchanges.items[1].target, &xet.hash.toHex(chunks[hit].hash)));
    try support.checkXorbBody(server.exchanges.items[2].body);
    const reader = try xet.shard.Reader.init(server.exchanges.items[3].body);
    try std.testing.expectEqual(1 + n, reader.footer.file_count);
    try std.testing.expectEqual(1, reader.footer.chunk_count);
}

test "auto uses file extents and leaves unknown streams and explicit probes alone" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try xet.Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{ .probes = .{ .per_file_min = 3, .sample = false } });
    defer session.deinit();
    _ = try session.add(.{ .bytes = "a" });
    _ = try session.add(.{ .bytes = "bb" });
    _ = try session.add(.{ .chunks = &.{.{ .data = "ccc", .hash = xet.hash.data("ccc") }} });
    _ = try session.add(.{ .chunks = &.{.{ .data = "dd", .hash = xet.hash.data("dd") }} });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    try file.writeStreamingAll(io, "eee");
    _ = try session.addFile(file, .{});
    _ = try session.addFile(file, .{ .size = 2 });
    const nodes = [_]xet.hash.Node{.{ .hash = xet.hash.data("e"), .size = 1 }};
    _ = try session.addFile(file, .{ .data = .{ .nodes = &nodes } });
    var reader = std.Io.Reader.fixed("f");
    _ = try session.add(.{ .reader = &reader });
    session.probes.first = .per_file;
    _ = try session.add(.{ .bytes = "g" });
    try session.finish();
    try server.finish();
    const expected = [_][]const u8{ "a", "ccc", "eee", "f", "g" };
    var n: usize = 0;
    for (server.exchanges.items) |req| {
        if (!std.mem.startsWith(u8, req.target, "/v1/chunks/")) continue;
        try std.testing.expect(n < expected.len);
        try std.testing.expect(std.mem.endsWith(u8, req.target, &xet.hash.toHex(xet.hash.data(expected[n]))));
        n += 1;
    }
    try std.testing.expectEqual(expected.len, n);
}
