//! Transfer tests for the HTTP client and the stream helpers

const std = @import("std");
const xet = @import("xet");
const support = @import("test_support");

const StoreOpener = struct {
    store: *const support.MemoryStore,
    reader: std.Io.Reader = undefined,

    fn opener(self: *StoreOpener) xet.stream.Opener {
        return .{ .context = self, .open_fn = open, .close_fn = close };
    }

    fn close(_: *anyopaque, _: *std.Io.Reader) void {}

    fn open(raw: *anyopaque, request: xet.stream.Request) !*std.Io.Reader {
        const self: *StoreOpener = @ptrCast(@alignCast(raw));
        for (self.store.objects.items) |object| {
            if (object.kind == .xorb and xet.hash.eql(object.hash, request.hash)) {
                self.reader = .fixed(object.data);
                return &self.reader;
            }
        }
        return error.NotFound;
    }
};

fn discardUpload(session: *xet.upload.Session) !void {
    while (session.next()) |operation_value| {
        var operation = operation_value;
        operation.deinit();
    }
}

/// Keeps an issued operation owned until the test completes it
const Issued = struct {
    operation: xet.upload.Operation,
    done: bool = false,

    fn complete(self: *Issued) void {
        self.operation.complete();
        self.done = true;
    }

    fn release(self: *Issued) void {
        if (self.done) return;
        self.operation.deinit();
        self.done = true;
    }
};

/// Ends input, then runs the queued work and releases every issued operation
fn uploadAll(session: *xet.upload.Session, destination: *support.MemoryStore) !void {
    try session.close();
    while (session.next()) |operation_value| {
        var issued = Issued{ .operation = operation_value };
        defer issued.release();
        switch (issued.operation.work) {
            .store => |value| try destination.store().put(value),
            .reference => {},
        }
        issued.complete();
    }
}

test "concurrent upload bounds Xorbs and publishes after the writes" {
    const a = std.testing.allocator;
    const Sink = struct {
        objects: std.atomic.Value(usize) = .init(0),
        shards: usize = 0,

        fn put(raw: *anyopaque, item: xet.store.Store.Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            switch (item.kind) {
                .xorb => {
                    const footer = try xet.xorb.parseFooter(item.data);
                    if (footer.chunk_count != 1) return error.InvalidObject;
                    _ = self.objects.fetchAdd(1, .release);
                },
                .shard => {
                    const reader = try xet.shard.Reader.init(item.data);
                    if (self.objects.load(.acquire) != 8 or reader.footer.file_count != 1)
                        return error.PrematurePublication;
                    self.shards += 1;
                },
            }
        }
    };
    var sink = Sink{};
    const store = xet.store.Store{ .context = &sink, .put_fn = Sink.put };
    try std.testing.expectError(error.InvalidConcurrency, xet.upload.Session.initConcurrent(a, std.testing.io, store, .{ .max_requests = 0 }));
    var upload = try xet.upload.Session.initConcurrent(a, std.testing.io, store, .{ .max_requests = 2 });
    defer upload.deinit();

    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.upload.Session.FileOptions{ .strategy = fixed.strategy(), .max_xorb_chunks = 1 };
    const first = try upload.add(0, .{ .bytes = "abcdefgh" }, opts);
    try std.testing.expect(sink.objects.load(.acquire) >= 6);
    try std.testing.expectEqual(0, upload.pending());
    try std.testing.expect(upload.next() == null);
    try std.testing.expectError(error.ConcurrentUpload, upload.poll());
    try std.testing.expectEqual(0, sink.shards);
    try upload.flushBatch();
    try std.testing.expectEqual(1, sink.shards);

    var reader = std.Io.Reader.fixed("abcdefgh");
    const second = try upload.add(1, .{ .reader = &reader }, opts);
    try std.testing.expectEqual(first.file_hash, second.file_hash);
    try upload.finish();
    try std.testing.expectEqual(2, sink.shards);
    try std.testing.expectEqual(8, sink.objects.load(.acquire));
}

test "packing a nearly full Xorb bounds growth by its encoded size" {
    var upload = xet.Upload.init(std.testing.allocator, xet.store.noStore(), .{});
    defer upload.deinit();

    const bytes: [8192]u8 = @splat('a');
    const opts: xet.Upload.FileOptions = .{
        .compression = .none,
        .max_xorb_size = bytes.len + 1,
        .max_xorb_chunks = 2,
    };
    _ = try upload.add(0, .{ .bytes = &bytes }, opts);
    const capacity = upload.core.packing.writer.serializer.output.capacity;
    _ = try upload.add(1, .{ .bytes = "b" }, opts);
    var op = upload.next().?;
    defer op.deinit();
    try std.testing.expect(capacity <= op.work.store.data.len);
}

test "synchronous uploads bound retained space by both packing limits" {
    const a = std.testing.allocator;
    var bytes: [128 * 1024]u8 = undefined;
    var random = std.Random.DefaultPrng.init(0);
    random.random().bytes(&bytes);
    var fixed = try xet.chunker.Fixed.init(bytes.len);
    for ([_]xet.Upload.FileOptions{
        .{ .max_xorb_chunks = 1 },
        .{ .max_xorb_size = bytes.len },
    }) |limits| {
        var dst = support.MemoryStore{ .allocator = a };
        defer dst.deinit();
        var upload = try xet.Upload.initConcurrent(a, std.testing.io, dst.store(), .{ .max_bytes = 0 });
        defer upload.deinit();

        var opts = limits;
        opts.compression = .lz4;
        opts.strategy = fixed.strategy();
        _ = try upload.add(0, .{ .bytes = &bytes }, opts);
        const capacity = upload.core.packing.writer.serializer.output.capacity;
        // At most sixteen canonical chunks fit, with less than 1 KiB of metadata.
        try std.testing.expect(capacity <= bytes.len + 1024);
        try upload.finish();
    }
}

test "a chunk can outgrow a small upload target without reallocating for each byte" {
    const a = std.testing.allocator;
    var dst = support.MemoryStore{ .allocator = a };
    defer dst.deinit();
    var upload = try xet.Upload.initConcurrent(a, std.testing.io, dst.store(), .{ .max_bytes = 0 });
    defer upload.deinit();

    const bytes: [8193]u8 = @splat('a');
    var fixed = try xet.chunker.Fixed.init(bytes.len);
    const opts: xet.Upload.FileOptions = .{
        .compression = .none,
        .max_xorb_size = 8192,
        .strategy = fixed.strategy(),
    };
    const output = &upload.core.packing.writer.serializer.output;
    _ = try upload.add(0, .{ .bytes = bytes[0..8192] }, opts);
    const first = output.capacity;
    _ = try upload.add(1, .{ .bytes = &bytes }, opts);
    try std.testing.expectEqual(first, output.capacity);
    try upload.finish();
}

test "a single upload slot returns its completed buffer to the packer" {
    const a = std.testing.allocator;
    var dst = support.MemoryStore{ .allocator = a };
    defer dst.deinit();
    var upload = try xet.Upload.initConcurrent(a, std.testing.io, dst.store(), .{ .max_requests = 1 });
    defer upload.deinit();

    const output = &upload.core.packing.writer.serializer.output;
    _ = try upload.add(0, .{ .bytes = "a" }, .{ .max_xorb_chunks = 1 });
    try std.testing.expectEqual(0, output.capacity);
    _ = try upload.add(1, .{ .bytes = "b" }, .{ .max_xorb_chunks = 1 });
    try std.testing.expectEqual(0, output.items.len);
    try std.testing.expect(output.capacity != 0);
    try upload.finish();
    try std.testing.expectEqual(dst.objects.items[0].data.len, output.capacity);
}

test "zero staging keeps the buffer across smaller Xorbs and stores the tail once" {
    const a = std.testing.allocator;
    var dst = support.MemoryStore{ .allocator = a };
    defer dst.deinit();
    var upload = try xet.Upload.initConcurrent(a, std.testing.io, dst.store(), .{ .max_bytes = 0 });
    defer upload.deinit();

    const output = &upload.core.packing.writer.serializer.output;
    const opts: xet.Upload.FileOptions = .{ .max_xorb_chunks = 1, .compression = .none };
    const bytes: [8192]u8 = @splat('a');
    _ = try upload.add(0, .{ .bytes = &bytes }, opts);
    const capacity = output.capacity;
    try std.testing.expect(capacity >= bytes.len);
    _ = try upload.add(1, .{ .bytes = "b" }, opts);
    try std.testing.expectEqual(capacity, output.capacity);
    _ = try upload.add(2, .{ .bytes = "tail" }, .{ .compression = .none });
    try upload.finish();

    const objects = dst.objects.items;
    try std.testing.expectEqual(4, objects.len);
    for (objects[0..3], [_][]const u8{ &bytes, "b", "tail" }) |object, data| {
        try std.testing.expectEqual(.xorb, object.kind);
        try std.testing.expectEqualSlices(u8, data, object.data[8..][0..data.len]);
    }
    try std.testing.expectEqual(.shard, objects[3].kind);
}

test "a failed concurrent Xorb prevents shard publication" {
    const a = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = a, .fail_on_put = 0 };
    defer destination.deinit();
    var upload = try xet.upload.Session.initConcurrent(a, std.testing.io, destination.store(), .{ .max_requests = 1 });
    defer upload.deinit();
    _ = try upload.add(0, .{ .bytes = "tail" }, .{});
    try std.testing.expectError(error.InjectedStoreFailure, upload.finish());
    try std.testing.expectError(error.InjectedStoreFailure, upload.finish());
    try std.testing.expectEqual(1, destination.puts);
    try std.testing.expectEqual(0, destination.count(.shard));
}

test "an oversized Xorb is sent directly and its failure prevents publication" {
    const a = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = a, .fail_on_put = 0 };
    defer destination.deinit();
    var upload = try xet.upload.Session.initConcurrent(a, std.testing.io, destination.store(), .{ .max_requests = 4, .max_bytes = 0 });
    defer upload.deinit();
    _ = try upload.add(0, .{ .bytes = "tail" }, .{});
    try std.testing.expectError(error.InjectedStoreFailure, upload.finish());
    try std.testing.expectError(error.OperationFailed, upload.finish());
    try std.testing.expectEqual(1, destination.puts);
    try std.testing.expectEqual(0, destination.count(.shard));
}

test "flushBatch drains dependencies, drops plans and reuses chunks across batches" {
    const a = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = xet.upload.Session.init(a, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    var first: xet.upload.File = undefined;
    try session.beginFile(&first, 0, .{});
    var first_live = true;
    defer if (first_live) first.deinit();
    try std.testing.expectError(error.ActiveFile, session.flushBatch());
    try first.write("ABC");
    const id = (try first.finish()).file_hash;
    try std.testing.expectError(error.PendingOperations, session.flushBatch());
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
    try uploadAll(&session, &destination);
    try session.flushBatch();
    try std.testing.expectEqual(@as(usize, 0), session.core.packing.batch.plans.capacity());
    try std.testing.expectEqual(@as(usize, 0), session.core.packing.writer.xorbs.capacity);
    try session.flushBatch();
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));

    var second: xet.upload.File = undefined;
    try session.beginFile(&second, 1, .{});
    defer second.deinit();
    first.deinit();
    first_live = false;
    try second.write("ABC");
    try std.testing.expectEqual(id, (try second.finish()).file_hash);
    const value = session.next() orelse return error.TestExpectedReference;
    var ref = Issued{ .operation = value };
    defer ref.release();
    try std.testing.expect(ref.operation.work == .reference);
    try std.testing.expectError(error.PendingOperations, session.flushBatch());
    ref.complete();
    try session.finish();
    try std.testing.expectError(error.AlreadyFinished, session.flushBatch());
    try std.testing.expectEqual(@as(usize, 2), destination.count(.shard));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
}

test "a failed batch stays closed and preserves previously published files" {
    const a = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = xet.upload.Session.init(a, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    const first = try session.add(0, .{ .bytes = "first" }, .{});
    try uploadAll(&session, &destination);
    try session.flushBatch();
    _ = try session.add(1, .{ .bytes = "second" }, .{});
    try uploadAll(&session, &destination);
    destination.fail_on_put = destination.puts;
    try std.testing.expectError(error.InjectedStoreFailure, session.flushBatch());
    try std.testing.expectError(error.AlreadyFinished, session.add(2, .{ .bytes = "third" }, .{}));
    try std.testing.expectError(error.AlreadyFinished, session.flushBatch());
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    for (destination.objects.items) |item| {
        if (item.kind != .shard) continue;
        const r = try xet.shard.Reader.init(item.data);
        try std.testing.expect((try r.findFile(first.file_hash)) != null);
    }
}

test "upload operations own deferred payloads and deduplicate multiple files" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    const data = "a moderately sized shared payload";
    _ = try session.add(10, .{ .bytes = data }, .{ .compression = .none });
    var second: xet.upload.File = undefined;
    try session.beginFile(&second, 20, .{ .compression = .none });
    for (data) |byte| try second.write(&.{byte});
    _ = try second.finish();
    second.deinit();
    _ = try session.add(30, .{ .bytes = "an independent file" }, .{ .compression = .none });
    try session.close();

    var remaining: [4]xet.upload.Operation = undefined;
    var remaining_count: usize = 0;
    defer for (remaining[0..remaining_count]) |*operation| operation.deinit();
    var references: usize = 0;
    while (session.next()) |operation| {
        if (operation.work == .reference) references += 1;
        remaining[remaining_count] = operation;
        remaining_count += 1;
    }
    try std.testing.expect(session.next() == null);
    try std.testing.expectError(error.PendingOperations, session.finish());
    try std.testing.expectEqual(@as(usize, 1), remaining_count);
    try std.testing.expectEqual(@as(usize, 0), references);
    var index = remaining_count;
    while (index != 0) {
        index -= 1;
        switch (remaining[index].work) {
            .reference => |value| try std.testing.expectEqual(
                @as(xet.upload.FileId, 20),
                value.file_id,
            ),
            .store => |value| try destination.store().put(value),
        }
        remaining[index].complete();
        remaining_count = index;
    }
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    try std.testing.expectEqual(@as(usize, 2), session.core.packing.batch.plans.count());

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    const reader = try xet.shard.Reader.init(shard_bytes);
    try std.testing.expectEqual(@as(usize, 2), reader.footer.file_count);
    var opener = StoreOpener{ .store = &destination };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[0].file.hash,
    );
    defer manifest.deinit(allocator);
    const reconstructed = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(reconstructed);
    try std.testing.expectEqualStrings(data, reconstructed);
}

test "small files pack into one xorb and reconstruct independently" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    const inputs = [_][]const u8{ "alpha", "bravo" };
    for (inputs, 0..) |input, index| _ = try session.add(index + 1, .{ .bytes = input }, .{});
    try std.testing.expectEqual(@as(usize, 0), session.pending());
    try session.close();
    var stores: usize = 0;
    while (session.next()) |operation_value| {
        var issued = Issued{ .operation = operation_value };
        defer issued.release();
        try destination.store().put(issued.operation.work.store);
        issued.complete();
        stores += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), stores);
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    try std.testing.expectEqual(inputs.len, session.core.packing.batch.plans.count());

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    const reader = try xet.shard.Reader.init(shard_bytes);
    var shared: ?xet.Hash = null;
    for (inputs, session.core.packing.batch.plans.keys(), 0..) |input, plan, index| {
        const file = (try reader.findFile(plan.file.hash)).?;
        const segment = try file.segment(0);
        try std.testing.expectEqual(@as(u32, @intCast(index)), segment.chunk_index_start);
        try std.testing.expectEqual(@as(u32, @intCast(index + 1)), segment.chunk_index_end);
        if (shared) |hash| {
            try std.testing.expectEqual(hash, segment.xorb_hash);
        } else {
            shared = segment.xorb_hash;
        }
        var opener = StoreOpener{ .store = &destination };
        var manifest = try xet.Manifest.fromShard(allocator, shard_bytes, plan.file.hash);
        defer manifest.deinit(allocator);
        const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
        defer allocator.free(output);
        try std.testing.expectEqualStrings(input, output);
    }
}

/// Rejects Xorbs, so only the caller's worker can store them
const ShardOnly = struct {
    shards: support.MemoryStore,
    xorbs: usize = 0,

    fn put(raw: *anyopaque, object: xet.store.Object) !void {
        const self: *ShardOnly = @ptrCast(@alignCast(raw));
        if (object.kind == .xorb) {
            self.xorbs += 1;
            return error.XorbBypassedOperations;
        }
        try self.shards.store().put(object);
    }
};

test "the final Xorb uses the operation queue instead of the session destination" {
    const allocator = std.testing.allocator;
    var destination = ShardOnly{ .shards = .{ .allocator = allocator } };
    defer destination.shards.deinit();
    var worker = support.MemoryStore{ .allocator = allocator };
    defer worker.deinit();
    var session = xet.upload.Session.init(
        allocator,
        .{ .context = &destination, .put_fn = ShardOnly.put },
        .{},
    );
    defer session.deinit();
    errdefer discardUpload(&session) catch {};

    _ = try session.add(1, .{ .bytes = "alpha" }, .{ .compression = .none });
    try std.testing.expect(session.next() == null);
    try std.testing.expectError(error.InputOpen, session.finish());
    try session.close();

    var issued = Issued{ .operation = session.next().? };
    defer issued.release();
    try worker.store().put(issued.operation.work.store);
    issued.complete();
    try session.close();
    try session.finish();

    try std.testing.expectEqual(@as(usize, 0), destination.xorbs);
    try std.testing.expectEqual(@as(usize, 1), worker.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.shards.count(.shard));

    const shard_bytes = destination.shards.objects.items[0].data;
    var opener = StoreOpener{ .store = &worker };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[0].file.hash,
    );
    defer manifest.deinit(allocator);
    const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(output);
    try std.testing.expectEqualStrings("alpha", output);
}

test "close ends the input stream and rejects later files" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};

    _ = try session.add(1, .{ .bytes = "alpha" }, .{ .compression = .none });
    try session.close();
    try uploadAll(&session, &destination);
    try session.close();

    var rejected: xet.upload.File = undefined;
    try std.testing.expectError(error.InputClosed, session.beginFile(&rejected, 2, .{ .compression = .none }));
    try std.testing.expectError(error.InputClosed, session.add(2, .{ .bytes = "bravo" }, .{}));

    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    try std.testing.expectEqual(@as(usize, 1), session.core.packing.batch.plans.count());
}

test "close queues nothing after a worker reports failure" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();

    _ = try session.add(1, .{ .bytes = "alpha" }, .{ .compression = .none, .max_xorb_chunks = 1 });
    _ = try session.add(2, .{ .bytes = "beta" }, .{ .compression = .none });
    var failed = Issued{ .operation = session.next().? };
    try std.testing.expect(failed.operation.work == .store);
    failed.release();

    try std.testing.expectError(error.OperationFailed, session.close());
    try std.testing.expectEqual(@as(usize, 0), session.pending());
    try std.testing.expectEqual(@as(usize, 0), destination.count(.xorb));
    try std.testing.expectError(error.OperationFailed, session.finish());
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

test "many small files route every Xorb through the caller's worker" {
    const allocator = std.testing.allocator;
    var destination = ShardOnly{ .shards = .{ .allocator = allocator } };
    defer destination.shards.deinit();
    var worker = support.MemoryStore{ .allocator = allocator };
    defer worker.deinit();
    var session = xet.upload.Session.init(
        allocator,
        .{ .context = &destination, .put_fn = ShardOnly.put },
        .{},
    );
    defer session.deinit();
    errdefer discardUpload(&session) catch {};

    const count = 1000;
    var stores: usize = 0;
    var input: [4]u8 = undefined;
    for (0..count) |i| {
        std.mem.writeInt(u32, &input, @intCast(i), .little);
        _ = try session.add(i, .{ .bytes = &input }, .{ .compression = .none });
        while (session.next()) |operation_value| {
            var issued = Issued{ .operation = operation_value };
            try worker.store().put(issued.operation.work.store);
            issued.complete();
            stores += 1;
        }
    }
    try session.close();
    while (session.next()) |operation_value| {
        var issued = Issued{ .operation = operation_value };
        defer issued.release();
        try worker.store().put(issued.operation.work.store);
        issued.complete();
        stores += 1;
    }
    try session.close();
    try session.finish();

    try std.testing.expectEqual(@as(usize, 1), stores);
    try std.testing.expectEqual(@as(usize, 0), destination.xorbs);
    try std.testing.expectEqual(@as(usize, 1), worker.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.shards.count(.shard));
    try std.testing.expectEqual(@as(usize, count), session.core.packing.batch.plans.count());

    const shard_bytes = destination.shards.objects.items[0].data;
    var opener = StoreOpener{ .store = &worker };
    for (0..count) |i| {
        std.mem.writeInt(u32, &input, @intCast(i), .little);
        var manifest = try xet.Manifest.fromShard(
            allocator,
            shard_bytes,
            session.core.packing.batch.plans.keys()[i].file.hash,
        );
        defer manifest.deinit(allocator);
        const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
        defer allocator.free(output);
        try std.testing.expectEqualSlices(u8, &input, output);
    }
}

test "deinitializing a finished file keeps the next file's upload listener" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    const opts: xet.store.PackOptions = .{ .compression = .none, .max_xorb_chunks = 1 };

    var first: xet.upload.File = undefined;
    try session.beginFile(&first, 1, opts);
    try first.write("alpha");
    _ = try first.finish();

    var second: xet.upload.File = undefined;
    try session.beginFile(&second, 2, opts);
    try second.write("bravo");
    first.deinit();
    try second.write("charlie");
    _ = try second.finish();
    second.deinit();

    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 2), destination.count(.xorb));

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    var opener = StoreOpener{ .store = &destination };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[1].file.hash,
    );
    defer manifest.deinit(allocator);
    const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(output);
    try std.testing.expectEqualStrings("bravocharlie", output);
}

test "upload queue allocation failures release retained operations" {
    const allocator = std.testing.allocator;
    const data = "queued upload allocation coverage";
    var baseline_tracker = support.TrackingAllocator{ .backing = allocator };
    var baseline = support.MemoryStore{ .allocator = baseline_tracker.allocator() };
    var session = xet.upload.Session.init(baseline_tracker.allocator(), baseline.store(), .{});
    _ = try session.add(1, .{ .bytes = data }, .{ .compression = .none });
    try discardUpload(&session);
    session.deinit();
    baseline.deinit();
    const allocations = baseline_tracker.allocation_count;
    baseline_tracker.deinit();

    var fail_at: usize = 0;
    while (fail_at < allocations) : (fail_at += 1) {
        var tracker = support.TrackingAllocator{ .backing = allocator, .fail_at = fail_at };
        {
            var destination = support.MemoryStore{ .allocator = tracker.allocator() };
            defer destination.deinit();
            var current = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
            defer current.deinit();
            try std.testing.expectError(error.OutOfMemory, current.add(1, .{ .bytes = data }, .{ .compression = .none }));
            try discardUpload(&current);
        }
        try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
        try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
        try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
        tracker.deinit();
    }
}

test "upload supports fixed chunks and canonical defaults simultaneously" {
    const allocator = std.testing.allocator;
    const data = "abcdefghij";
    const expected_nodes = [_]xet.hash.Node{
        .{ .hash = xet.hash.data("abcd"), .size = 4 },
        .{ .hash = xet.hash.data("efgh"), .size = 4 },
        .{ .hash = xet.hash.data("ij"), .size = 2 },
    };
    const expected_hash = try xet.hash.file(allocator, &expected_nodes);
    var fixed = try xet.chunker.Fixed.init(4);
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};

    _ = try session.add(1, .{ .bytes = data }, .{ .compression = .none });
    _ = try session.add(2, .{ .bytes = data }, .{ .compression = .none, .strategy = fixed.strategy() });
    try session.close();
    while (session.next()) |operation_value| {
        var issued = Issued{ .operation = operation_value };
        defer issued.release();
        switch (issued.operation.work) {
            .reference => |value| try std.testing.expectEqual(
                @as(xet.upload.FileId, 2),
                value.file_id,
            ),
            .store => |value| try destination.store().put(value),
        }
        issued.complete();
    }
    try session.close();
    try session.finish();
    try std.testing.expect(!xet.hash.eql(
        session.core.packing.batch.plans.keys()[0].file.hash,
        expected_hash,
    ));
    try std.testing.expect(xet.hash.eql(
        session.core.packing.batch.plans.keys()[1].file.hash,
        expected_hash,
    ));
    try std.testing.expectEqual(
        @as(u32, 1),
        session.core.packing.batch.plans.keys()[1].file.segments[0].chunk_index_start,
    );
    try std.testing.expectEqual(
        @as(u32, 4),
        session.core.packing.batch.plans.keys()[1].file.segments[0].chunk_index_end,
    );
    var package = try xet.store.pack(
        allocator,
        data,
        .{ .compression = .none, .strategy = fixed.strategy() },
    );
    defer package.deinit(allocator);
    try std.testing.expect(xet.hash.eql(package.file_hash, expected_hash));

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    var manifest = try xet.Manifest.fromShard(allocator, shard_bytes, expected_hash);
    defer manifest.deinit(allocator);
    var opener = StoreOpener{ .store = &destination };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    _ = try xet.recon.consumeWith(
        allocator,
        &manifest.plan,
        opener.opener(),
        &output.writer,
        fixed.strategy(),
    );
    try std.testing.expectEqualStrings(data, output.written());

    output.clearRetainingCapacity();
    _ = try xet.recon.consumeVerified(
        allocator,
        &manifest.plan,
        opener.opener(),
        manifest.chunks,
        &output.writer,
    );
    try std.testing.expectEqualStrings(data, output.written());
}

const ExternalSource = struct {
    object: *const xet.xorb.Serialized,

    pub fn find(self: *@This(), nodes: []const xet.hash.Node) !?xet.Upload.Run {
        if (!xet.hash.eql(nodes[0].hash, self.object.nodes[0].hash)) return null;
        return .{ .nodes = self.object.nodes, .xorb_hash = self.object.hash, .chunk_index_start = 0 };
    }
};

test "upload reference queue allocation failures release cloned metadata" {
    const allocator = std.testing.allocator;
    const data = "external reference allocation coverage";
    var fixture = try Fixture.init(allocator, &.{data});
    defer fixture.deinit(allocator);
    var source = ExternalSource{ .object = &fixture.object };
    var baseline_tracker = support.TrackingAllocator{ .backing = allocator };
    var baseline = support.MemoryStore{ .allocator = baseline_tracker.allocator() };
    var session = xet.upload.Session.init(baseline_tracker.allocator(), baseline.store(), .{
        .dedup_source = .init(&source),
    });
    _ = try session.add(1, .{ .bytes = data }, .{ .compression = .none });
    try discardUpload(&session);
    session.deinit();
    baseline.deinit();
    const allocations = baseline_tracker.allocation_count;
    baseline_tracker.deinit();

    var fail_at: usize = 0;
    while (fail_at < allocations) : (fail_at += 1) {
        var tracker = support.TrackingAllocator{ .backing = allocator, .fail_at = fail_at };
        {
            var destination = support.MemoryStore{ .allocator = tracker.allocator() };
            defer destination.deinit();
            var current = xet.upload.Session.init(tracker.allocator(), destination.store(), .{
                .dedup_source = .init(&source),
            });
            defer current.deinit();
            try std.testing.expectError(error.OutOfMemory, current.add(1, .{ .bytes = data }, .{ .compression = .none }));
            try discardUpload(&current);
        }
        try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
        try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
        try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
        tracker.deinit();
    }
}

test "a trusted run borrows its nodes and reference reporting preserves the shard" {
    const a = std.testing.allocator;
    var seed = support.MemoryStore{ .allocator = a };
    defer seed.deinit();
    var original = xet.upload.Session.init(a, seed.store(), .{});
    defer original.deinit();
    const expected = try original.add(0, .{ .bytes = "seed bytes" }, .{});
    try uploadAll(&original, &seed);
    try original.finish();
    const xorb = seed.objects.items[0];
    try std.testing.expectEqual(.xorb, xorb.kind);
    var shard_id: ?xet.Hash = null;
    for ([_]bool{ true, false }) |report| {
        var dest = support.MemoryStore{ .allocator = a };
        defer dest.deinit();
        var session = xet.upload.Session.init(a, dest.store(), .{ .report_references = report });
        defer session.deinit();

        var failed: xet.upload.File = undefined;
        try session.beginFile(&failed, 2, .{});
        defer failed.deinit();
        var nodes = [_]xet.hash.Node{.{ .hash = xet.hash.data("seed bytes"), .size = 10 }};
        const run: xet.upload.Session.Run = .{ .xorb_hash = xorb.hash, .chunk_index_start = 0, .nodes = &nodes };
        var invalid = run;
        invalid.xorb_hash = xet.hash.zero;
        try failed.write("discard");
        try std.testing.expectError(error.InvalidDedupMatch, failed.reuse(invalid));

        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 3, .{});
        defer file.deinit();
        try std.testing.expectError(error.WriteFailed, failed.reuse(run));
        try file.reuse(run);
        nodes[0].size = 99;
        const result = try file.finish();
        try std.testing.expectEqual(expected.file_hash, result.file_hash);
        try std.testing.expectEqual(expected.size, result.size);
        try std.testing.expectError(error.AlreadyFinished, file.reuse(run));
        try session.close();
        if (report) {
            var ref = Issued{ .operation = session.next() orelse return error.MissingReference };
            defer ref.release();
            try std.testing.expectEqual(@as(u64, 10), ref.operation.work.reference.nodes[0].size);
            ref.complete();
        }
        try std.testing.expect(session.next() == null);
        try session.finish();
        try std.testing.expectEqual(@as(usize, 1), dest.objects.items.len);
        const shard = dest.objects.items[0];
        try std.testing.expectEqual(.shard, shard.kind);
        if (shard_id) |id| try std.testing.expectEqual(id, shard.hash);
        shard_id = shard.hash;
    }
}

test "upload accepts an external deduplication source" {
    const allocator = std.testing.allocator;
    const data = "external database chunk";
    var fixture = try Fixture.init(allocator, &.{data});
    defer fixture.deinit(allocator);
    var source = ExternalSource{ .object = &fixture.object };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{
        .dedup_source = .init(&source),
    });
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = data }, .{ .compression = .none });
    var issued = Issued{ .operation = session.next().? };
    defer issued.release();
    try std.testing.expect(issued.operation.work == .reference);
    issued.complete();
    try std.testing.expect(session.next() == null);
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 0), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
}

/// Returns the queried hash with a size unrelated to the buffered input
const MismatchedSizeSource = struct {
    copy: [1]xet.hash.Node = undefined,

    pub fn find(self: *@This(), nodes: []const xet.hash.Node) !?xet.Upload.Run {
        self.copy[0] = .{ .hash = nodes[0].hash, .size = 42 };
        return .{
            .nodes = &self.copy,
            .xorb_hash = xet.hash.data("external xorb"),
            .chunk_index_start = 0,
        };
    }
};

test "upload rejects external dedup matches whose sizes disagree with input" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var source: MismatchedSizeSource = .{};
    var session = xet.upload.Session.init(allocator, destination.store(), .{
        .dedup_source = .init(&source),
    });
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    try std.testing.expectError(
        error.InvalidDedupMatch,
        session.add(1, .{ .bytes = "A" }, .{ .compression = .none }),
    );
    try std.testing.expectEqual(@as(usize, 0), session.pending());
    try std.testing.expectEqual(@as(usize, 0), session.core.packing.batch.plans.count());
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

test "upload references a duplicate xorb instead of silently dropping it" {
    const allocator = std.testing.allocator;
    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = "aa" }, opts);

    var stores: usize = 0;
    var references: usize = 0;
    while (session.next()) |operation_value| {
        var issued = Issued{ .operation = operation_value };
        defer issued.release();
        switch (issued.operation.work) {
            .store => |value| {
                try destination.store().put(value);
                stores += 1;
            },
            .reference => references += 1,
        }
        issued.complete();
    }
    try std.testing.expectEqual(@as(usize, 1), stores);
    try std.testing.expectEqual(@as(usize, 1), references);
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    try std.testing.expectEqual(
        @as(usize, 2),
        session.core.packing.batch.plans.keys()[0].file.segments.len,
    );

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[0].file.hash,
    );
    defer manifest.deinit(allocator);
    var opener = StoreOpener{ .store = &destination };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    _ = try xet.recon.consumeWith(
        allocator,
        &manifest.plan,
        opener.opener(),
        &output.writer,
        fixed.strategy(),
    );
    try std.testing.expectEqualStrings("aa", output.written());
}

test "duplicate files reference the open xorb instead of closing it" {
    const allocator = std.testing.allocator;
    const count = 500;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};

    var input: [4]u8 = undefined;
    for (0..count) |i| {
        std.mem.writeInt(u32, &input, @intCast(i), .little);
        _ = try session.add(2 * i + 1, .{ .bytes = &input }, .{ .compression = .none });
        _ = try session.add(2 * i + 2, .{ .bytes = &input }, .{ .compression = .none });
    }
    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();

    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    for (session.core.packing.batch.plans.keys()) |plan| {
        for (plan.file.segments) |segment|
            try std.testing.expect(!xet.hash.eql(segment.xorb_hash, xet.hash.zero));
    }

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    const reader = try xet.shard.Reader.init(shard_bytes);
    try std.testing.expectEqual(@as(u32, count), reader.footer.file_count);
    var opener = StoreOpener{ .store = &destination };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[0].file.hash,
    );
    defer manifest.deinit(allocator);
    const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(output);
    std.mem.writeInt(u32, &input, 0, .little);
    try std.testing.expectEqualSlices(u8, &input, output);
}

test "a file references chunks the open xorb already holds" {
    const allocator = std.testing.allocator;
    var fixed = try xet.chunker.Fixed.init(1);
    const opts: xet.store.PackOptions = .{ .compression = .none, .strategy = fixed.strategy() };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = "a" }, opts);
    _ = try session.add(2, .{ .bytes = "ab" }, opts);
    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();

    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    const reader = try xet.shard.Reader.init(shard_bytes);
    const file = (try reader.findFile(session.core.packing.batch.plans.keys()[1].file.hash)).?;
    try std.testing.expectEqual(@as(u32, 2), file.count);
    const repeated = try file.segment(0);
    const fresh = try file.segment(1);
    try std.testing.expectEqual(repeated.xorb_hash, fresh.xorb_hash);
    try std.testing.expectEqual(@as(u32, 0), repeated.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 1), repeated.chunk_index_end);
    try std.testing.expectEqual(@as(u32, 1), fresh.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 2), fresh.chunk_index_end);

    var opener = StoreOpener{ .store = &destination };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[1].file.hash,
    );
    defer manifest.deinit(allocator);
    manifest.plan.file_hash = null;
    const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(output);
    try std.testing.expectEqualStrings("ab", output);
}

test "a repeated chunk keeps file order around a new chunk" {
    const allocator = std.testing.allocator;
    var fixed = try xet.chunker.Fixed.init(1);
    const opts: xet.store.PackOptions = .{ .compression = .none, .strategy = fixed.strategy() };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = "a" }, opts);
    _ = try session.add(2, .{ .bytes = "aba" }, opts);
    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();

    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    const reader = try xet.shard.Reader.init(shard_bytes);
    const file = (try reader.findFile(session.core.packing.batch.plans.keys()[1].file.hash)).?;
    try std.testing.expectEqual(@as(u32, 3), file.count);
    const first = try file.segment(0);
    const middle = try file.segment(1);
    const last = try file.segment(2);
    try std.testing.expectEqual(first.xorb_hash, middle.xorb_hash);
    try std.testing.expectEqual(first.xorb_hash, last.xorb_hash);
    try std.testing.expectEqual(@as(u32, 0), first.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 1), first.chunk_index_end);
    try std.testing.expectEqual(@as(u32, 1), middle.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 2), middle.chunk_index_end);
    try std.testing.expectEqual(@as(u32, 0), last.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 1), last.chunk_index_end);

    var opener = StoreOpener{ .store = &destination };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[1].file.hash,
    );
    defer manifest.deinit(allocator);
    manifest.plan.file_hash = null;
    const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(output);
    try std.testing.expectEqualStrings("aba", output);
}

test "a repeat splits segments inside one file" {
    const allocator = std.testing.allocator;
    var fixed = try xet.chunker.Fixed.init(1);
    const opts: xet.store.PackOptions = .{ .compression = .none, .strategy = fixed.strategy() };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = "aab" }, opts);
    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();

    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    const reader = try xet.shard.Reader.init(shard_bytes);
    const file = (try reader.findFile(session.core.packing.batch.plans.keys()[0].file.hash)).?;
    const first = try file.segment(0);
    const second = try file.segment(1);
    const third = try file.segment(2);
    try std.testing.expectEqual(@as(u32, 1), first.chunk_index_end - first.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 0), second.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 1), second.chunk_index_end);
    try std.testing.expectEqual(@as(u32, 1), third.chunk_index_start);
    try std.testing.expectEqual(@as(u32, 2), third.chunk_index_end);

    var opener = StoreOpener{ .store = &destination };
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[0].file.hash,
    );
    defer manifest.deinit(allocator);
    manifest.plan.file_hash = null;
    const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
    defer allocator.free(output);
    try std.testing.expectEqualStrings("aab", output);
}

test "upload store failure survives cleanup with zero outstanding operations" {
    const allocator = std.testing.allocator;
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    {
        var destination = support.MemoryStore{ .allocator = tracker.allocator(), .fail_on_put = 0 };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        _ = try session.add(1, .{ .bytes = "aa" }, opts);

        try std.testing.expectError(error.InjectedStoreFailure, uploadAll(&session, &destination));
        try std.testing.expectEqual(@as(usize, 1), destination.puts);
        try discardUpload(&session);
        try std.testing.expectEqual(@as(usize, 0), session.pending());
        try std.testing.expectError(error.OperationFailed, session.finish());
        try std.testing.expectEqual(@as(usize, 0), destination.count(.xorb));
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
}

/// Re-enters the session from the dedup query issued during plan finalization
const ReentrantSource = struct {
    session: ?*xet.upload.Session = null,
    queries: usize = 0,
    nested_finish: ?anyerror = null,
    nested_begin: ?anyerror = null,

    fn source(self: *ReentrantSource) xet.dedup.Source {
        return .{ .context = self, .query_fn = query };
    }

    fn query(raw: *anyopaque, _: []const xet.hash.Node) !?xet.Upload.Run {
        const self: *ReentrantSource = @ptrCast(@alignCast(raw));
        self.queries += 1;
        const session = self.session orelse return null;
        self.nested_finish = null;
        session.finish() catch |err| {
            self.nested_finish = err;
        };
        var nested: xet.upload.File = undefined;
        if (session.beginFile(&nested, 2, .{ .compression = .none })) |_| {
            nested.deinit();
        } else |err| {
            self.nested_begin = err;
        }
        return null;
    }
};

test "upload keeps the active file guard through plan finalization" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var source = ReentrantSource{};
    var session = xet.upload.Session.init(allocator, destination.store(), .{
        .dedup_source = source.source(),
    });
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    var file: xet.upload.File = undefined;
    try session.beginFile(&file, 1, .{ .compression = .none });
    source.session = &session;
    try file.write("payload re-entering the upload session");
    _ = try file.finish();
    file.deinit();
    source.session = null;

    try std.testing.expect(source.queries > 0);
    try std.testing.expectEqual(@as(?anyerror, error.ActiveFile), source.nested_finish);
    try std.testing.expectEqual(@as(?anyerror, error.ActiveFile), source.nested_begin);
    var probe: xet.upload.File = undefined;
    try session.beginFile(&probe, 2, .{ .compression = .none });
    probe.deinit();
    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 1), session.core.packing.batch.plans.count());
    try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
}

test "upload cancelled operations prevent metadata publication" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = "new payload" }, .{ .compression = .none, .max_xorb_chunks = 1 });
    var operation = session.next().?;
    operation.deinit();
    try std.testing.expectError(error.OperationFailed, session.finish());
    var rejected: xet.upload.File = undefined;
    try std.testing.expectError(error.OperationFailed, session.beginFile(&rejected, 2, .{}));
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

/// The dedup window holds 64 chunks, so 70 emit six operations
const chunks_per_file = 70;
const operations_per_file = chunks_per_file - 64;

test "upload discards queued work when a file is abandoned" {
    const allocator = std.testing.allocator;
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var fixed = try xet.chunker.Fixed.init(2);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    const abandoned = @as([2 * chunks_per_file]u8, @splat('b'));
    var package = try xet.store.pack(allocator, "aa", opts);
    defer package.deinit(allocator);
    {
        var destination = support.MemoryStore{ .allocator = tracker.allocator() };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        _ = try session.add(1, .{ .bytes = "aa" }, opts);

        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 2, opts);
        try file.write(&abandoned);
        try std.testing.expectEqual(@as(usize, 1 + operations_per_file), session.pending());
        file.deinit();
        try std.testing.expectEqual(@as(usize, 1), session.pending());

        var issued = Issued{ .operation = session.next().? };
        defer issued.release();
        try std.testing.expect(issued.operation.work == .store);
        try destination.store().put(issued.operation.work.store);
        issued.complete();
        try std.testing.expect(session.next() == null);
        try session.close();
        try session.finish();

        try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
        const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
        const reader = try xet.shard.Reader.init(shard_bytes);
        try std.testing.expectEqual(@as(u32, 1), reader.footer.file_count);
        try std.testing.expectEqual(@as(u32, 1), reader.footer.xorb_count);
        try std.testing.expect((try reader.findFile(package.file_hash)) != null);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
}

const FaultyChunks = struct {
    size: u32,
    fail_at: usize,
    calls: usize = 0,
    session: ?*xet.upload.Session = null,
    queued: usize = 0,

    fn strategy(self: *FaultyChunks) xet.chunker.Strategy {
        return .{ .context = self, .next_fn = next };
    }

    fn next(raw: *anyopaque, previous: []const u8, input: []const u8) !?usize {
        const self: *FaultyChunks = @ptrCast(@alignCast(raw));
        const remaining = self.size -| previous.len;
        if (remaining == 0) return error.InvalidChunkBoundary;
        if (input.len < remaining) return null;
        self.calls += 1;
        if (self.calls == self.fail_at) {
            if (self.session) |session| self.queued = session.pending();
            return error.InjectedChunkFailure;
        }
        return remaining;
    }
};

test "upload discards queued work when a write fails after enqueue" {
    const allocator = std.testing.allocator;
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var fixed = try xet.chunker.Fixed.init(2);
    const good = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    var faulty = FaultyChunks{ .size = 2, .fail_at = chunks_per_file };
    const bad = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = faulty.strategy(),
    };
    const input = @as([2 * chunks_per_file]u8, @splat('c'));
    {
        var destination = support.MemoryStore{ .allocator = tracker.allocator() };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        _ = try session.add(1, .{ .bytes = "aa" }, good);

        faulty.session = &session;
        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 2, bad);
        try std.testing.expectError(error.InjectedChunkFailure, file.write(&input));
        try std.testing.expect(faulty.queued > 1);
        try std.testing.expectError(error.WriteFailed, file.write(&input));
        try std.testing.expectEqual(@as(usize, 1), session.pending());
        file.deinit();
        try std.testing.expectEqual(@as(usize, 1), session.pending());

        var issued = Issued{ .operation = session.next().? };
        defer issued.release();
        try std.testing.expect(issued.operation.work == .store);
        try destination.store().put(issued.operation.work.store);
        issued.complete();
        try std.testing.expect(session.next() == null);
        try session.close();
        try session.finish();
        try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
        try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
}

test "a session cannot roll the writer back under the active file" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .strategy = fixed.strategy(),
    };

    var file: xet.upload.File = undefined;
    try session.beginFile(&file, 1, opts);
    defer file.deinit();
    try file.write("a");

    try std.testing.expectError(error.ActivePublisher, session.core.packing.writer.rollback());
    try std.testing.expectError(error.ActivePublisher, session.core.packing.writer.discardBuffered());
    try file.write("b");
    _ = try file.finish();
    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();

    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    var manifest = try xet.Manifest.fromShard(
        allocator,
        shard_bytes,
        session.core.packing.batch.plans.keys()[0].file.hash,
    );
    defer manifest.deinit(allocator);
    var opener = StoreOpener{ .store = &destination };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    _ = try xet.recon.consumeWith(
        allocator,
        &manifest.plan,
        opener.opener(),
        &output.writer,
        fixed.strategy(),
    );
    try std.testing.expectEqualStrings("ab", output.written());
}

test "a file aborted by its final boundary callback never reaches the shard" {
    const allocator = std.testing.allocator;
    const Aborting = struct {
        file: ?*xet.upload.File = null,
        aborted: bool = false,

        fn strategy(self: *@This()) xet.chunker.Strategy {
            return .{ .context = self, .next_fn = next };
        }

        fn next(raw: *anyopaque, _: []const u8, input: []const u8) !?usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (input.len != 0) return input.len;
            if (!self.aborted) {
                self.aborted = true;
                self.file.?.publisher.abort();
            }
            return null;
        }
    };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var state = Aborting{};
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};

    var file: xet.upload.File = undefined;
    try session.beginFile(&file, 1, .{ .compression = .none, .strategy = state.strategy() });
    state.file = &file;
    try file.write("abandoned");

    try std.testing.expectError(error.WriteFailed, file.finish());
    file.deinit();
    state.file = null;

    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 0), session.core.packing.batch.plans.count());
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

test "the append window keeps a finished file's chunks until the plan is accepted" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .strategy = fixed.strategy(),
    };

    var file: xet.upload.File = undefined;
    try session.beginFile(&file, 1, opts);
    try file.write("a");
    _ = try file.finish();
    file.deinit();

    try session.core.packing.writer.rollback();
    try session.core.packing.writer.discardBuffered();
    try std.testing.expectEqual(@as(u32, 1), session.core.packing.writer.count());

    try uploadAll(&session, &destination);
    try session.close();
    try session.finish();
    try reconstructUploaded(
        allocator,
        &destination,
        session.core.packing.batch.plans.keys()[0].file.hash,
        "a",
        fixed.strategy(),
    );
}

fn reconstructUploaded(
    allocator: std.mem.Allocator,
    destination: *support.MemoryStore,
    file_hash: xet.Hash,
    expected: []const u8,
    strategy: xet.chunker.Strategy,
) !void {
    const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
    var manifest = try xet.Manifest.fromShard(allocator, shard_bytes, file_hash);
    defer manifest.deinit(allocator);
    var opener = StoreOpener{ .store = destination };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    _ = try xet.recon.consumeWith(
        allocator,
        &manifest.plan,
        opener.opener(),
        &output.writer,
        strategy,
    );
    try std.testing.expectEqualStrings(expected, output.written());
}

/// Leaves the batch no spare capacity, so the next append must allocate
fn exhaustBatch(session: *xet.upload.Session, allocator: std.mem.Allocator) void {
    session.core.packing.batch.plans.shrinkAndFree(allocator, session.core.packing.batch.plans.count());
    session.core.packing.batch.waiting.shrinkAndFree(allocator, session.core.packing.batch.waiting.items.len);
}

test "retrying a failed file finish publishes every Xorb the shard names" {
    const allocator = std.testing.allocator;
    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    const first = "aa";
    const retried = "bb";
    const baseline_allocations = blk: {
        var tracker = support.TrackingAllocator{ .backing = allocator };
        defer tracker.deinit();
        var destination = support.MemoryStore{ .allocator = tracker.allocator() };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        _ = try session.add(1, .{ .bytes = first }, opts);
        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 2, opts);
        try file.write(retried);
        exhaustBatch(&session, tracker.allocator());
        const start = tracker.allocation_count;
        _ = try file.finish();
        const used = tracker.allocation_count - start;
        file.deinit();
        break :blk used;
    };
    try std.testing.expect(baseline_allocations > 0);

    for (0..baseline_allocations) |offset| {
        var tracker = support.TrackingAllocator{ .backing = allocator };
        defer tracker.deinit();
        {
            var destination = support.MemoryStore{ .allocator = tracker.allocator() };
            defer destination.deinit();
            var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
            defer session.deinit();
            _ = try session.add(1, .{ .bytes = first }, opts);

            var file: xet.upload.File = undefined;
            try session.beginFile(&file, 2, opts);
            try file.write(retried);
            exhaustBatch(&session, tracker.allocator());
            tracker.fail_at = tracker.allocation_count + offset;
            const outcome = file.finish();
            tracker.fail_at = null;
            file.deinit();
            if (outcome) |_| return error.TestUnexpectedFinishSuccess else |_| {}

            _ = try session.add(2, .{ .bytes = retried }, opts);
            try uploadAll(&session, &destination);
            try session.close();
            try session.finish();
            try std.testing.expectEqual(@as(usize, 2), session.core.packing.batch.plans.count());

            const expected = [_][]const u8{ first, retried };
            for (session.core.packing.batch.plans.keys(), expected) |plan, input|
                try reconstructUploaded(
                    allocator,
                    &destination,
                    plan.file.hash,
                    input,
                    fixed.strategy(),
                );
        }
        try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
        try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
        try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    }
}

test "upload abandons a file that flushed a shared Xorb mid-write" {
    const allocator = std.testing.allocator;
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var fixed = try xet.chunker.Fixed.init(2);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    const block = @as([2 * chunks_per_file]u8, @splat('b'));
    {
        var destination = support.MemoryStore{ .allocator = tracker.allocator() };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        _ = try session.add(1, .{ .bytes = "shared payload" }, .{ .compression = .none });
        try std.testing.expectEqual(@as(usize, 0), session.pending());

        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 2, opts);
        try file.write(&block);
        try std.testing.expect(session.pending() > 0);
        file.deinit();

        try std.testing.expectEqual(@as(usize, 1), session.pending());
        try uploadAll(&session, &destination);
        try session.close();
        try session.finish();
        try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
        try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
        try std.testing.expectEqual(@as(usize, 1), session.core.packing.batch.plans.count());

        const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
        var manifest = try xet.Manifest.fromShard(
            allocator,
            shard_bytes,
            session.core.packing.batch.plans.keys()[0].file.hash,
        );
        defer manifest.deinit(allocator);
        var opener = StoreOpener{ .store = &destination };
        const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
        defer allocator.free(output);
        try std.testing.expectEqualStrings("shared payload", output);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
}

test "a failed final Xorb write leaves nothing publishable" {
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    _ = try session.add(1, .{ .bytes = "alpha" }, .{ .compression = .none });
    try std.testing.expectEqual(@as(usize, 0), session.pending());
    try session.close();

    destination.fail_on_put = destination.puts;
    var issued = Issued{ .operation = session.next().? };
    try std.testing.expectError(
        error.InjectedStoreFailure,
        destination.store().put(issued.operation.work.store),
    );
    issued.release();
    try std.testing.expectError(error.OperationFailed, session.finish());
    try std.testing.expectEqual(@as(usize, 0), destination.count(.xorb));
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

fn runCommittedFlushFailure(offset: ?usize) !usize {
    const allocator = std.testing.allocator;
    const inputs = [_][]const u8{ "alpha", "b" };
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var fixed = try xet.chunker.Fixed.init(1);
    var allocations: usize = 0;
    {
        var destination = support.MemoryStore{ .allocator = tracker.allocator() };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        errdefer discardUpload(&session) catch {};
        _ = try session.add(1, .{ .bytes = inputs[0] }, .{ .compression = .none });
        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 2, .{
            .compression = .none,
            .max_xorb_chunks = 1,
            .strategy = fixed.strategy(),
        });
        var retain = true;
        defer if (retain) file.deinit();
        try file.write(inputs[1]);
        const start = tracker.allocation_count;
        if (offset) |value| tracker.fail_at = start + value;
        if (file.finish()) |_| {} else |err| try std.testing.expectEqual(error.OutOfMemory, err);
        retain = false;
        allocations = tracker.allocation_count - start;
        tracker.fail_at = null;
        file.deinit();

        uploadAll(&session, &destination) catch |err| switch (err) {
            error.OperationFailed => {},
            else => return err,
        };
        session.finish() catch |err| {
            try std.testing.expectEqual(error.OperationFailed, err);
            try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
            try discardUpload(&session);
            return allocations;
        };

        const plans = session.core.packing.batch.plans.keys();
        try std.testing.expect(plans.len != 0 and plans.len <= inputs.len);
        const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
        const reader = try xet.shard.Reader.init(shard_bytes);
        for (plans, 0..) |plan, index| {
            const segment = try (try reader.findFile(plan.file.hash)).?.segment(0);
            try std.testing.expect(!xet.hash.eql(segment.xorb_hash, xet.hash.zero));
            var manifest = try xet.Manifest.fromShard(allocator, shard_bytes, plan.file.hash);
            defer manifest.deinit(allocator);
            var opener = StoreOpener{ .store = &destination };
            const output = try xet.recon.reconstruct(allocator, &manifest.plan, opener.opener());
            defer allocator.free(output);
            try std.testing.expectEqualStrings(inputs[index], output);
        }
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    return allocations;
}

test "a failed flush of a committed Xorb never publishes unresolved metadata" {
    const allocations = try runCommittedFlushFailure(null);
    try std.testing.expect(allocations > 0);
    for (0..allocations) |offset| _ = try runCommittedFlushFailure(offset);
}

test "upload queue storage follows outstanding work" {
    const allocator = std.testing.allocator;
    var fixed = try xet.chunker.Fixed.init(1);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = xet.upload.Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    var file: xet.upload.File = undefined;
    try session.beginFile(&file, 1, opts);
    defer file.deinit();

    var emitted: usize = 0;
    var peak_len: usize = 0;
    var peak_capacity: usize = 0;
    var input: [8]u8 = undefined;
    for (0..256) |i| {
        for (&input, 0..) |*byte, offset| byte.* = @truncate('a' + (i + offset) % 26);
        try file.write(&input);
        while (session.pending() > 1) {
            var issued = Issued{ .operation = session.next().? };
            defer issued.release();
            if (issued.operation.work == .store) try destination.store().put(
                issued.operation.work.store,
            );
            issued.complete();
            emitted += 1;
        }
        peak_len = @max(peak_len, session.queue.items.len);
        peak_capacity = @max(peak_capacity, session.queue.capacity);
    }
    try std.testing.expectEqual(@as(usize, 1), session.pending());
    try std.testing.expect(emitted > 200);
    try std.testing.expect(peak_len <= 8);
    try std.testing.expect(peak_capacity <= 32);

    _ = try file.finish();
    while (session.next()) |operation_value| {
        var issued = Issued{ .operation = operation_value };
        defer issued.release();
        if (issued.operation.work == .store) try destination.store().put(
            issued.operation.work.store,
        );
        issued.complete();
    }
    try session.close();
    try session.finish();
}

test "upload rollback keeps an issued operation usable" {
    const allocator = std.testing.allocator;
    var tracker = support.TrackingAllocator{ .backing = allocator };
    defer tracker.deinit();
    var fixed = try xet.chunker.Fixed.init(2);
    const opts = xet.store.PackOptions{
        .compression = .none,
        .max_xorb_chunks = 1,
        .strategy = fixed.strategy(),
    };
    const abandoned = @as([2 * chunks_per_file]u8, @splat('d'));
    {
        var destination = support.MemoryStore{ .allocator = tracker.allocator() };
        defer destination.deinit();
        var session = xet.upload.Session.init(tracker.allocator(), destination.store(), .{});
        defer session.deinit();
        _ = try session.add(1, .{ .bytes = "aa" }, opts);
        var early = Issued{ .operation = session.next().? };
        defer early.release();

        var file: xet.upload.File = undefined;
        try session.beginFile(&file, 2, opts);
        try file.write(&abandoned);
        var late = Issued{ .operation = session.next().? };
        defer late.release();
        file.deinit();
        try std.testing.expectEqual(@as(usize, 2), session.pending());

        try destination.store().put(late.operation.work.store);
        late.complete();
        try destination.store().put(early.operation.work.store);
        early.complete();
        try std.testing.expect(session.next() == null);
        try session.close();
        try session.finish();

        try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
        const shard_bytes = destination.objects.items[destination.objects.items.len - 1].data;
        const reader = try xet.shard.Reader.init(shard_bytes);
        try std.testing.expectEqual(@as(u32, 1), reader.footer.file_count);
        try std.testing.expectEqual(@as(u32, 1), reader.footer.xorb_count);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
}

test "upload completions can run concurrently after file finalization" {
    const allocator = std.testing.allocator;
    const Destination = struct {
        store: support.MemoryStore,
        mutex: std.Io.Mutex = .init,
        ready: std.atomic.Value(usize) = .init(0),
        release: std.atomic.Value(bool) = .init(false),

        fn put(raw: *anyopaque, object: xet.store.Object) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.ready.fetchAdd(1, .acq_rel);
            while (!self.release.load(.acquire)) {
                std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch {};
            }
            self.mutex.lockUncancelable(std.testing.io);
            defer self.mutex.unlock(std.testing.io);
            try self.store.store().put(object);
        }
    };
    const Task = struct {
        fn run(destination: *Destination, operation: *xet.upload.Operation) void {
            std.debug.assert(operation.work == .store);
            Destination.put(destination, operation.work.store) catch {
                operation.deinit();
                return;
            };
            operation.complete();
        }
    };
    var destination = Destination{ .store = .{ .allocator = allocator } };
    defer destination.store.deinit();
    var session = xet.upload.Session.init(allocator, destination.store.store(), .{});
    defer session.deinit();
    errdefer discardUpload(&session) catch {};
    const opts = xet.store.PackOptions{ .compression = .none, .max_xorb_chunks = 1 };
    _ = try session.add(1, .{ .bytes = "first independent payload" }, opts);
    _ = try session.add(2, .{ .bytes = "second independent payload" }, opts);
    var first = session.next().?;
    var second = session.next().?;
    var first_pending = true;
    var second_pending = true;
    defer if (first_pending) first.deinit();
    defer if (second_pending) second.deinit();
    var first_future: std.Io.Future(void) = undefined;
    var second_future: std.Io.Future(void) = undefined;
    var first_running = false;
    var second_running = false;
    defer if (second_running) {
        destination.release.store(true, .release);
        second_future.await(std.testing.io);
        second_pending = false;
    };
    defer if (first_running) {
        destination.release.store(true, .release);
        first_future.await(std.testing.io);
        first_pending = false;
    };
    first_future = try std.testing.io.concurrent(Task.run, .{ &destination, &first });
    first_running = true;
    second_future = try std.testing.io.concurrent(Task.run, .{ &destination, &second });
    second_running = true;

    var reached: usize = 0;
    for (0..1000) |_| {
        reached = destination.ready.load(.acquire);
        if (reached == 2) break;
        std.Io.sleep(std.testing.io, .fromMilliseconds(1), .awake) catch {};
    }
    try std.testing.expectEqual(@as(usize, 2), reached);
    destination.release.store(true, .release);
    first_future.await(std.testing.io);
    second_future.await(std.testing.io);
    first_running = false;
    second_running = false;
    first_pending = false;
    second_pending = false;
    try session.close();
    try session.finish();
    try std.testing.expectEqual(@as(usize, 2), destination.store.count(.xorb));
    try std.testing.expectEqual(@as(usize, 0), session.pending());
}

const Fixture = struct {
    object: xet.xorb.Serialized,
    manifest: xet.Manifest,

    fn init(allocator: std.mem.Allocator, inputs: []const []const u8) !Fixture {
        const chunks = try allocator.alloc(xet.xorb.Chunk, inputs.len);
        defer allocator.free(chunks);
        var nodes: xet.hash.Aggregator = .{};
        var size: u64 = 0;
        for (inputs, chunks) |input, *chunk| {
            chunk.* = .{ .data = input, .hash = xet.hash.data(input) };
            try nodes.add(.{ .hash = chunk.hash, .size = input.len });
            size += input.len;
        }
        var object = try xet.xorb.serialize(allocator, chunks, .none);
        errdefer object.deinit(allocator);
        const file_hash = try nodes.fileHash();
        const bytes = try xet.shard.serialize(allocator, &.{.{
            .hash = file_hash,
            .segments = &.{.{
                .xorb_hash = object.hash,
                .unpacked_segment_bytes = @intCast(size),
                .chunk_index_start = 0,
                .chunk_index_end = @intCast(inputs.len),
            }},
            .verification = &.{object.verificationHash()},
        }}, &.{object.record()});
        defer allocator.free(bytes);
        return .{
            .object = object,
            .manifest = try xet.Manifest.fromShard(allocator, bytes, file_hash),
        };
    }

    fn deinit(self: *Fixture, allocator: std.mem.Allocator) void {
        self.object.deinit(allocator);
        self.manifest.deinit(allocator);
    }
};

const MemoryBase = struct {
    bytes: []const u8,

    fn match(raw: *anyopaque, target: xet.delta.TargetChunk) !?xet.delta.BaseMatch {
        const self: *MemoryBase = @ptrCast(@alignCast(raw));
        if (target.offset + target.size > self.bytes.len) return null;
        const bytes = self.bytes[@intCast(target.offset)..][0..target.size];
        if (!xet.hash.eql(xet.hash.data(bytes), target.hash)) return null;
        return .{ .context = @constCast(bytes.ptr) };
    }
};

fn decodeFetch(
    allocator: std.mem.Allocator,
    fixture: *const Fixture,
    fetch: *xet.delta.Fetch,
    output: *std.Io.Writer,
) !void {
    var reader: std.Io.Reader = .fixed(fixture.object.bytes);
    var plan = fetch.plan();
    _ = try xet.recon.decodeOpenedTermVerified(
        allocator,
        &plan,
        &reader,
        fetch.expected_chunks,
        output,
    );
}

test "download cursor mixes memory copies and verified fetched ranges" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "alpha", "beta", "gamma" });
    defer fixture.deinit(allocator);
    var base = MemoryBase{ .bytes = "alphabetaXXXXX" };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &fixture.manifest.plan,
        fixture.manifest.chunks,
        .{ .context = &base, .match_fn = MemoryBase.match },
    );
    defer cursor.deinit();
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var copies: usize = 0;
    var fetches: usize = 0;
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        defer operation.deinit();
        switch (operation) {
            .copy => |copy| {
                const bytes: [*]const u8 = @ptrCast(copy.source.context);
                try output.writer.writeAll(bytes[0..copy.target.size]);
                copies += 1;
            },
            .fetch => |*fetch| {
                try decodeFetch(allocator, &fixture, fetch, &output.writer);
                fetches += 1;
            },
        }
    }
    try std.testing.expectEqual(@as(usize, 2), copies);
    try std.testing.expectEqual(@as(usize, 1), fetches);
    try std.testing.expectEqualStrings("alphabetagamma", output.written());
}

test "download cursor serves a fully cached file without remote locations" {
    const allocator = std.testing.allocator;
    const hash = xet.hash.data("object");
    var terms = [_]xet.recon.Term{.{
        .hash = hash,
        .unpacked_length = 3,
        .range = .{ .start = 0, .end = 2 },
    }};
    const expected = [_]xet.recon.ExpectedChunk{
        .{ .hash = xet.hash.data("a"), .size = 1 },
        .{ .hash = xet.hash.data("bb"), .size = 2 },
    };
    const plan = xet.recon.Plan{ .terms = &terms, .locations = &.{} };
    var base = MemoryBase{ .bytes = "abb" };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &plan,
        &expected,
        .{ .context = &base, .match_fn = MemoryBase.match },
    );
    defer cursor.deinit();
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var copies: usize = 0;
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        defer operation.deinit();
        try std.testing.expect(operation == .copy);
        const bytes: [*]const u8 = @ptrCast(operation.copy.source.context);
        try output.writer.writeAll(bytes[0..operation.copy.target.size]);
        copies += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), copies);
    try std.testing.expectEqualStrings("abb", output.written());
    try std.testing.expectEqual(@as(u64, 3), cursor.size);
}

test "download cursor reports a missing location only for an emitted fetch" {
    const allocator = std.testing.allocator;
    const hash = xet.hash.data("object");
    var terms = [_]xet.recon.Term{.{
        .hash = hash,
        .unpacked_length = 2,
        .range = .{ .start = 0, .end = 2 },
    }};
    const expected = [_]xet.recon.ExpectedChunk{
        .{ .hash = xet.hash.data("a"), .size = 1 },
        .{ .hash = xet.hash.data("b"), .size = 1 },
    };
    const plan = xet.recon.Plan{ .terms = &terms, .locations = &.{} };
    var base = MemoryBase{ .bytes = "a" };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &plan,
        &expected,
        .{ .context = &base, .match_fn = MemoryBase.match },
    );
    defer cursor.deinit();
    var operation = (try cursor.next()).?;
    defer operation.deinit();
    try std.testing.expect(operation == .copy);
    try std.testing.expectError(error.MissingLocation, cursor.next());
}

/// Serves exactly the requested inclusive byte range of a serialized xorb
const RangeOpener = struct {
    bytes: []const u8,
    opens: usize = 0,
    reader: std.Io.Reader = undefined,

    fn opener(self: *RangeOpener) xet.stream.Opener {
        return .{ .context = self, .open_fn = open, .close_fn = close };
    }

    fn close(_: *anyopaque, _: *std.Io.Reader) void {}

    fn open(raw: *anyopaque, request: xet.stream.Request) !*std.Io.Reader {
        const self: *RangeOpener = @ptrCast(@alignCast(raw));
        const range = request.byte_range orelse xet.stream.ByteRange{
            .start = 0,
            .end = self.bytes.len - 1,
        };
        if (range.start > range.end or range.end >= self.bytes.len) return error.InvalidRange;
        self.opens += 1;
        const start: usize = @intCast(range.start);
        self.reader = .fixed(self.bytes[start..][0..@intCast(range.end - range.start + 1)]);
        return &self.reader;
    }
};

fn fetchWith(
    allocator: std.mem.Allocator,
    fetch: *xet.delta.Fetch,
    sources: *RangeOpener,
    output: *std.Io.Writer,
) !void {
    const location = fetch.locations[0];
    const source = try sources.opener().open(.{
        .hash = location.hash,
        .url = location.url,
        .byte_range = location.byte_range,
    });
    defer sources.opener().close(source);
    var plan = fetch.plan();
    _ = try xet.recon.decodeOpenedTermVerified(
        allocator,
        &plan,
        source,
        fetch.expected_chunks,
        output,
    );
}

test "one download index produces independent owned file plans" {
    const a = std.testing.allocator;
    var alpha = blk: {
        var objects = support.MemoryStore{ .allocator = a };
        defer objects.deinit();
        var upload = xet.upload.Session.init(a, objects.store(), .{});
        defer upload.deinit();
        const first = try upload.add(0, .{ .bytes = "alpha" }, .{});
        const second = try upload.add(1, .{ .bytes = "beta" }, .{});
        try uploadAll(&upload, &objects);
        try upload.finish();
        const bytes = objects.objects.items[objects.objects.items.len - 1].data;
        const index = try xet.Manifest.Index.init(bytes);
        try std.testing.expectError(error.NotFound, index.plan(a, xet.hash.zero));
        var beta = try index.plan(a, second.file_hash);
        defer beta.deinit(a);
        try std.testing.expectEqual(xet.hash.data("beta"), beta.chunks[0].hash);
        const Check = struct {
            fn run(alloc: std.mem.Allocator, view: xet.Manifest.Index, hash: xet.Hash) !void {
                var result = try view.plan(alloc, hash);
                defer result.deinit(alloc);
            }
        };
        try std.testing.checkAllAllocationFailures(a, Check.run, .{ index, first.file_hash });
        break :blk try index.plan(a, first.file_hash);
    };
    defer alpha.deinit(a);
    try std.testing.expectEqual(xet.hash.data("alpha"), alpha.chunks[0].hash);
    try std.testing.expectEqual(@as(u32, 5), alpha.plan.terms[0].unpacked_length);
    try std.testing.expectEqual(alpha.plan.terms[0].hash, alpha.plan.locations[0].hash);
}

test "frame locations resolve only missing runs and allow retry or late binding" {
    const a = std.testing.allocator;
    var fixture = try Fixture.init(a, &.{ "aa", "bb", "cc" });
    defer fixture.deinit(a);
    const D = xet.delta.Cursor;
    const Cache = struct {
        frames: D.Frames,
        available: bool = true,
        calls: usize = 0,

        fn locate(raw: *anyopaque, term: D.Term) !?D.Location {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.calls == 1) return error.Busy;
            if (!self.available or !xet.hash.eql(term.hash, self.frames.hash)) return null;
            return .{
                .hash = self.frames.hash,
                .range = term.range,
                .url = "memory://frames",
                .byte_range = try self.frames.range(term.range.start, term.range.end),
            };
        }
    };
    const obj = fixture.object;
    const footer = obj.bytes[obj.body_length..];
    var cache: Cache = .{ .frames = try D.Frames.initTail(footer, obj.bytes.len) };
    try std.testing.expectError(error.InvalidXorb, D.Frames.initTail(footer[1..], obj.bytes.len));
    try std.testing.expectError(error.InvalidXorb, D.Frames.initTail(footer, obj.bytes.len + 1));
    try std.testing.expectError(error.InvalidRange, cache.frames.range(1, 1));
    try std.testing.expectError(error.InvalidRange, cache.frames.range(0, 4));
    try std.testing.expectEqual(xet.stream.ByteRange{ .start = 0, .end = 29 }, try cache.frames.range(0, 3));

    const Mode = enum { early, late, miss };
    for ([_]Mode{ .early, .late, .miss }) |mode| {
        cache.available = mode != .miss;
        var base: MemoryBase = .{ .bytes = "aaXXcc" };
        var cursor = try D.init(a, &fixture.manifest.plan, fixture.manifest.chunks, .{ .context = &base, .match_fn = MemoryBase.match });
        defer cursor.deinit();
        if (mode != .late) cursor.resolver = .{ .context = &cache, .locate_fn = Cache.locate };
        var first = (try cursor.next()).?;
        defer first.deinit();
        try std.testing.expect(first == .copy);
        if (mode == .early) {
            try std.testing.expectEqual(@as(usize, 0), cache.calls);
            try std.testing.expectError(error.Busy, cursor.next());
        }
        var op = (try cursor.next()).?;
        defer op.deinit();
        try std.testing.expect(op == .fetch);
        const f = &op.fetch;
        if (mode == .late) {
            const exact = (try Cache.locate(&cache, f.terms[0])).?;
            var wrong = exact;
            wrong.hash = xet.hash.zero;
            try std.testing.expectError(error.MissingLocation, f.useLocation(wrong));
            try f.useLocation(exact);
        }
        const expected_range: xet.stream.ByteRange = if (mode == .miss)
            .{ .start = 0, .end = 29 }
        else
            .{ .start = 10, .end = 19 };
        try std.testing.expectEqual(expected_range, f.locations[0].byte_range.?);
        var transport: RangeOpener = .{ .bytes = obj.bytes };
        var storage: [2]u8 = undefined;
        var sink: std.Io.Writer = .fixed(&storage);
        try std.testing.expectEqual(@as(u64, 2), try f.write(a, transport.opener(), &sink));
        try std.testing.expectEqualStrings("bb", sink.buffered());
        var last = (try cursor.next()).?;
        defer last.deinit();
        try std.testing.expect(last == .copy);
        try std.testing.expect(try cursor.next() == null);
    }
}

test "download cursor narrows the term before selecting a transport location" {
    const allocator = std.testing.allocator;
    const chunks = [_]xet.xorb.Chunk{
        .{ .data = "aa", .hash = xet.hash.data("aa") },
        .{ .data = "bb", .hash = xet.hash.data("bb") },
        .{ .data = "cc", .hash = xet.hash.data("cc") },
    };
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]xet.recon.Term{.{
        .hash = object.hash,
        .unpacked_length = 6,
        .range = .{ .start = 0, .end = 3 },
    }};
    const locations = [_]xet.recon.Location{
        .{
            .hash = object.hash,
            .range = .{ .start = 0, .end = 3 },
            .url = "memory://broad",
            .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
        },
        .{
            .hash = object.hash,
            .range = .{ .start = 1, .end = 2 },
            .url = "memory://tight",
            .byte_range = .{ .start = 10, .end = 19 },
        },
    };
    var plan = xet.recon.Plan{ .terms = &terms, .locations = &locations };
    const expected = [_]xet.recon.ExpectedChunk{
        .{ .hash = xet.hash.data("aa"), .size = 2 },
        .{ .hash = xet.hash.data("bb"), .size = 2 },
        .{ .hash = xet.hash.data("cc"), .size = 2 },
    };
    var base = MemoryBase{ .bytes = "aaxxcc" };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &plan,
        &expected,
        .{ .context = &base, .match_fn = MemoryBase.match },
    );
    defer cursor.deinit();
    var sources = RangeOpener{ .bytes = object.bytes };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    var copies: usize = 0;
    var fetches: usize = 0;
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        defer operation.deinit();
        switch (operation) {
            .copy => |copy| {
                const bytes: [*]const u8 = @ptrCast(copy.source.context);
                try output.writer.writeAll(bytes[0..copy.target.size]);
                copies += 1;
            },
            .fetch => |*fetch| {
                try std.testing.expectEqualStrings("memory://tight", fetch.locations[0].url);
                try std.testing.expectEqual(@as(u64, 10), fetch.locations[0].byte_range.?.start);
                try std.testing.expectEqual(@as(u32, 1), fetch.terms[0].range.start);
                try std.testing.expectEqual(@as(u32, 2), fetch.terms[0].range.end);
                try fetchWith(allocator, fetch, &sources, &output.writer);
                fetches += 1;
            },
        }
    }
    try std.testing.expectEqual(@as(usize, 2), copies);
    try std.testing.expectEqual(@as(usize, 1), fetches);
    try std.testing.expectEqual(@as(usize, 1), sources.opens);
    try std.testing.expectEqualStrings("aabbcc", output.written());
}

test "download cursor picks a packed range over a whole-object fallback" {
    const allocator = std.testing.allocator;
    const chunks = [_]xet.xorb.Chunk{
        .{ .data = "aa", .hash = xet.hash.data("aa") },
        .{ .data = "bb", .hash = xet.hash.data("bb") },
        .{ .data = "cc", .hash = xet.hash.data("cc") },
    };
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]xet.recon.Term{.{
        .hash = object.hash,
        .unpacked_length = 6,
        .range = .{ .start = 0, .end = 3 },
    }};
    const whole = xet.recon.Location{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 2 },
        .url = "memory://whole",
        .byte_range = null,
    };
    const bounded = xet.recon.Location{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 3 },
        .url = "memory://broad",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    };
    const orders = [_][2]xet.recon.Location{
        .{ bounded, whole },
        .{ whole, bounded },
    };
    for (orders) |locations| {
        var plan = xet.recon.Plan{ .terms = &terms, .locations = &locations };
        const expected = [_]xet.recon.ExpectedChunk{
            .{ .hash = xet.hash.data("aa"), .size = 2 },
            .{ .hash = xet.hash.data("bb"), .size = 2 },
            .{ .hash = xet.hash.data("cc"), .size = 2 },
        };
        var base = MemoryBase{ .bytes = "aaxxcc" };
        var cursor = try xet.delta.Cursor.init(
            allocator,
            &plan,
            &expected,
            .{ .context = &base, .match_fn = MemoryBase.match },
        );
        defer cursor.deinit();
        var sources = RangeOpener{ .bytes = object.bytes };
        var output: std.Io.Writer.Allocating = .init(allocator);
        defer output.deinit();
        var copies: usize = 0;
        var fetches: usize = 0;
        while (try cursor.next()) |operation_value| {
            var operation = operation_value;
            defer operation.deinit();
            switch (operation) {
                .copy => |copy| {
                    const bytes: [*]const u8 = @ptrCast(copy.source.context);
                    try output.writer.writeAll(bytes[0..copy.target.size]);
                    copies += 1;
                },
                .fetch => |*fetch| {
                    try std.testing.expectEqualStrings("memory://broad", fetch.locations[0].url);
                    try std.testing.expectEqual(@as(u32, 1), fetch.terms[0].range.start);
                    try std.testing.expectEqual(@as(u32, 2), fetch.terms[0].range.end);
                    try fetchWith(allocator, fetch, &sources, &output.writer);
                    fetches += 1;
                },
            }
        }
        try std.testing.expectEqual(@as(usize, 2), copies);
        try std.testing.expectEqual(@as(usize, 1), fetches);
        try std.testing.expectEqual(@as(usize, 1), sources.opens);
        try std.testing.expectEqualStrings("aabbcc", output.written());
    }
}

test "download cursor tracks the term as it advances through later terms" {
    const allocator = std.testing.allocator;
    const chunks = [_]xet.xorb.Chunk{
        .{ .data = "aa", .hash = xet.hash.data("aa") },
        .{ .data = "bb", .hash = xet.hash.data("bb") },
        .{ .data = "cc", .hash = xet.hash.data("cc") },
        .{ .data = "dd", .hash = xet.hash.data("dd") },
    };
    var object = try xet.xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]xet.recon.Term{
        .{ .hash = object.hash, .unpacked_length = 2, .range = .{ .start = 0, .end = 1 } },
        .{ .hash = object.hash, .unpacked_length = 6, .range = .{ .start = 1, .end = 4 } },
    };
    const locations = [_]xet.recon.Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 4 },
        .url = "memory://object",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var plan = xet.recon.Plan{ .terms = &terms, .locations = &locations };
    const expected = [_]xet.recon.ExpectedChunk{
        .{ .hash = xet.hash.data("aa"), .size = 2 },
        .{ .hash = xet.hash.data("bb"), .size = 2 },
        .{ .hash = xet.hash.data("cc"), .size = 2 },
        .{ .hash = xet.hash.data("dd"), .size = 2 },
    };
    var base = MemoryBase{ .bytes = "aaxxccyy" };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &plan,
        &expected,
        .{ .context = &base, .match_fn = MemoryBase.match },
    );
    defer cursor.deinit();
    var ranges: [2]xet.recon.Range = undefined;
    var fetches: usize = 0;
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        defer operation.deinit();
        if (operation != .fetch) continue;
        ranges[fetches] = operation.fetch.terms[0].range;
        fetches += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), fetches);
    try std.testing.expectEqual(@as(u32, 1), ranges[0].start);
    try std.testing.expectEqual(@as(u32, 2), ranges[0].end);
    try std.testing.expectEqual(@as(u32, 3), ranges[1].start);
    try std.testing.expectEqual(@as(u32, 4), ranges[1].end);
}

test "download fetch operations can write a positional file" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "first", "-second", "-third" });
    defer fixture.deinit(allocator);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(std.testing.io, "output", .{ .read = true });
    defer file.close(std.testing.io);
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &fixture.manifest.plan,
        fixture.manifest.chunks,
        null,
    );
    defer cursor.deinit();
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        defer operation.deinit();
        try std.testing.expect(operation == .fetch);
        var bytes: std.Io.Writer.Allocating = .init(allocator);
        defer bytes.deinit();
        try decodeFetch(allocator, &fixture, &operation.fetch, &bytes.writer);
        try file.writePositionalAll(std.testing.io, bytes.written(), operation.fetch.offset);
    }
    try file.setLength(std.testing.io, fixture.manifest.size);
    var bytes: [64]u8 = undefined;
    const count = try file.readPositional(std.testing.io, &.{&bytes}, 0);
    try std.testing.expectEqualStrings("first-second-third", bytes[0..count]);
}

const Handle = struct {
    released: *usize,
};

const OwnedBase = struct {
    matches: []const bool,
    created: usize = 0,
    releases: usize = 0,

    fn base(self: *OwnedBase) xet.delta.Base {
        return .{ .context = self, .match_fn = match };
    }

    fn match(raw: *anyopaque, target: xet.delta.TargetChunk) !?xet.delta.BaseMatch {
        const self: *OwnedBase = @ptrCast(@alignCast(raw));
        if (!self.matches[target.index]) return null;
        const handle = try std.testing.allocator.create(Handle);
        handle.* = .{ .released = &self.releases };
        self.created += 1;
        return .{ .context = handle, .release_fn = release };
    }

    fn release(raw: *anyopaque) void {
        const handle: *Handle = @ptrCast(@alignCast(raw));
        handle.released.* += 1;
        std.testing.allocator.destroy(handle);
    }
};

test "download operations retain base handles after cursor destruction" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "aa", "bbb", "cc" });
    defer fixture.deinit(allocator);
    var base = OwnedBase{ .matches = &.{ true, false, true } };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &fixture.manifest.plan,
        fixture.manifest.chunks,
        base.base(),
    );
    var issued = (try cursor.next()).?;
    var pending = true;
    defer if (pending) issued.deinit();
    try std.testing.expect(issued == .copy);
    var fetch = (try cursor.next()).?;
    try std.testing.expect(fetch == .fetch);
    try std.testing.expectEqual(@as(usize, 2), base.created);

    cursor.deinit();
    try std.testing.expectEqual(@as(usize, 1), base.releases);
    issued.deinit();
    pending = false;
    try std.testing.expectEqual(@as(usize, 2), base.releases);
    fetch.deinit();
    try std.testing.expectEqual(@as(usize, 2), base.releases);
}

/// Fails the first lookup of chunk 1, optionally matching chunk 0
const FlakyBase = struct {
    fail: bool = true,
    match_zero: bool = false,
    created: usize = 0,
    released: usize = 0,

    fn base(self: *FlakyBase) xet.delta.Base {
        return .{ .context = self, .match_fn = match };
    }

    fn match(raw: *anyopaque, target: xet.delta.TargetChunk) !?xet.delta.BaseMatch {
        const self: *FlakyBase = @ptrCast(@alignCast(raw));
        if (target.index == 0 and !self.match_zero) return null;
        if (self.fail and target.index == 1) {
            self.fail = false;
            return error.InjectedFailure;
        }
        const handle = try std.testing.allocator.create(Handle);
        handle.* = .{ .released = &self.released };
        self.created += 1;
        return .{ .context = handle, .release_fn = release };
    }

    fn release(raw: *anyopaque) void {
        const handle: *Handle = @ptrCast(@alignCast(raw));
        handle.released.* += 1;
        std.testing.allocator.destroy(handle);
    }
};

test "cursor retries a failed lookahead without skipping chunks" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "aa", "bb", "cc" });
    defer fixture.deinit(allocator);
    var base = FlakyBase{};
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &fixture.manifest.plan,
        fixture.manifest.chunks,
        base.base(),
    );
    defer cursor.deinit();
    var covered: u64 = 0;
    var copies: usize = 0;
    var fetches: usize = 0;
    var failed = false;
    while (true) {
        const value = cursor.next() catch |err| {
            try std.testing.expect(!failed);
            try std.testing.expectEqual(error.InjectedFailure, err);
            failed = true;
            continue;
        };
        const operation = value orelse break;
        var owned = operation;
        defer owned.deinit();
        switch (owned) {
            .copy => |copy| {
                try std.testing.expectEqual(covered, copy.target.offset);
                try std.testing.expect(copy.source.release_fn != null);
                covered += copy.target.size;
                copies += 1;
            },
            .fetch => |fetch| {
                try std.testing.expectEqual(covered, fetch.offset);
                var len: u64 = 0;
                for (fetch.expected_chunks) |chunk| len += chunk.size;
                try std.testing.expectEqual(len, fetch.terms[0].unpacked_length);
                covered += len;
                fetches += 1;
            },
        }
    }
    try std.testing.expect(failed);
    try std.testing.expectEqual(fixture.manifest.size, covered);
    try std.testing.expectEqual(@as(usize, 1), fetches);
    try std.testing.expectEqual(@as(usize, 2), copies);
    try std.testing.expectEqual(@as(usize, 2), base.created);
    try std.testing.expectEqual(@as(usize, 2), base.released);
}

test "cursor deinit after a failed lookahead keeps handles single-owner" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "aa", "bb", "cc" });
    defer fixture.deinit(allocator);
    var base = FlakyBase{ .match_zero = true };
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &fixture.manifest.plan,
        fixture.manifest.chunks,
        base.base(),
    );
    var operation = (try cursor.next()).?;
    try std.testing.expect(operation == .copy);
    try std.testing.expectEqual(@as(u64, 0), operation.copy.target.offset);
    try std.testing.expectEqual(@as(u32, 2), operation.copy.target.size);
    try std.testing.expectError(error.InjectedFailure, cursor.next());
    cursor.deinit();
    try std.testing.expectEqual(@as(usize, 1), base.created);
    try std.testing.expectEqual(@as(usize, 0), base.released);
    operation.deinit();
    try std.testing.expectEqual(@as(usize, 1), base.released);
}

test "cursor deinit after a failed first probe releases nothing" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "aa", "bb" });
    defer fixture.deinit(allocator);
    var base = FlakyBase{};
    var cursor = try xet.delta.Cursor.init(
        allocator,
        &fixture.manifest.plan,
        fixture.manifest.chunks,
        base.base(),
    );
    try std.testing.expectError(error.InjectedFailure, cursor.next());
    cursor.deinit();
    try std.testing.expectEqual(@as(usize, 0), base.created);
    try std.testing.expectEqual(@as(usize, 0), base.released);
}

/// One term of two one-byte chunks with a whole-object location
const TwoChunkPlan = struct {
    owned: xet.recon.OwnedPlan,
    chunks: [2]xet.recon.ExpectedChunk,

    fn init(allocator: std.mem.Allocator) !TwoChunkPlan {
        const hash = xet.hash.data("object");
        const terms = [_]xet.recon.Term{.{
            .hash = hash,
            .unpacked_length = 2,
            .range = .{ .start = 0, .end = 2 },
        }};
        const location: xet.recon.Location = .{
            .hash = hash,
            .range = .{ .start = 0, .end = 2 },
            .url = "memory://object",
            .byte_range = null,
        };
        var mirror = location;
        mirror.url = "memory://mirror";
        return .{
            .owned = try (xet.recon.Plan{ .terms = &terms, .locations = &.{ location, mirror } }).dupe(allocator),
            .chunks = .{
                .{ .hash = xet.hash.data("a"), .size = 1 },
                .{ .hash = xet.hash.data("b"), .size = 1 },
            },
        };
    }

    fn deinit(self: *TwoChunkPlan, allocator: std.mem.Allocator) void {
        self.owned.deinit(allocator);
    }
};

test "cursor deinit releases a pending match when the locator allocation fails" {
    const allocator = std.testing.allocator;
    var fixture = try TwoChunkPlan.init(allocator);
    defer fixture.deinit(allocator);
    var base = OwnedBase{ .matches = &.{ false, true } };
    var tracker = support.TrackingAllocator{ .backing = allocator, .fail_at = 0 };
    defer tracker.deinit();
    var cursor = try xet.delta.Cursor.init(
        tracker.allocator(),
        &fixture.owned.plan,
        &fixture.chunks,
        base.base(),
    );
    // Cache the full term so the partial fetch needs a second lookup.
    _ = try cursor.locator.select(fixture.owned.plan.terms[0]);
    try std.testing.expectError(error.OutOfMemory, cursor.next());
    try std.testing.expectEqual(@as(usize, 1), base.created);
    try std.testing.expectEqual(@as(usize, 1), base.releases);
    cursor.deinit();
    try std.testing.expectEqual(@as(usize, 1), base.releases);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "cursor retries after a locator allocation failure and releases each handle once" {
    const allocator = std.testing.allocator;
    var fixture = try TwoChunkPlan.init(allocator);
    defer fixture.deinit(allocator);
    var base = OwnedBase{ .matches = &.{ false, true } };
    var tracker = support.TrackingAllocator{ .backing = allocator, .fail_at = 1 };
    defer tracker.deinit();
    var cursor = try xet.delta.Cursor.init(
        tracker.allocator(),
        &fixture.owned.plan,
        &fixture.chunks,
        base.base(),
    );
    // Cache the full term so the partial fetch needs a second lookup.
    _ = try cursor.locator.select(fixture.owned.plan.terms[0]);
    try std.testing.expectError(error.OutOfMemory, cursor.next());
    try std.testing.expectEqual(@as(usize, 1), base.created);
    try std.testing.expectEqual(@as(usize, 1), base.releases);

    tracker.fail_at = null;
    var covered: u64 = 0;
    var operations: usize = 0;
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        defer operation.deinit();
        switch (operation) {
            .fetch => |fetch| {
                try std.testing.expectEqual(@as(u64, 0), fetch.offset);
                try std.testing.expectEqual(covered, fetch.offset);
                try std.testing.expectEqual(@as(u32, 0), fetch.terms[0].range.start);
                try std.testing.expectEqual(@as(u32, 1), fetch.terms[0].range.end);
                covered += fetch.terms[0].unpacked_length;
            },
            .copy => |copy| {
                try std.testing.expectEqual(@as(u64, 1), copy.target.offset);
                try std.testing.expectEqual(covered, copy.target.offset);
                try std.testing.expectEqual(@as(u32, 1), copy.target.size);
                covered += copy.target.size;
            },
        }
        operations += 1;
    }
    try std.testing.expectEqual(@as(usize, 2), operations);
    try std.testing.expectEqual(@as(u64, 2), covered);
    cursor.deinit();
    try std.testing.expectEqual(@as(usize, 2), base.created);
    try std.testing.expectEqual(@as(usize, 2), base.releases);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "delta target validation rejects inverted term ranges" {
    var terms = [_]xet.recon.Term{.{
        .hash = xet.hash.zero,
        .unpacked_length = 2,
        .range = .{ .start = 2, .end = 1 },
    }};
    var plan = xet.recon.Plan{ .terms = &terms, .locations = &.{} };
    const chunks = [_]xet.recon.ExpectedChunk{.{
        .hash = xet.hash.data("AA"),
        .size = 2,
    }};
    try std.testing.expectError(error.InvalidRange, plan.validateChunks(&chunks));
}

test "download collected plan releases matches on allocation failure" {
    const allocator = std.testing.allocator;
    var fixture = try Fixture.init(allocator, &.{ "aa", "bb" });
    defer fixture.deinit(allocator);
    var base = OwnedBase{ .matches = &.{ true, true } };
    var tracker = support.TrackingAllocator{ .backing = allocator, .fail_at = 0 };
    defer tracker.deinit();
    {
        const m = &fixture.manifest;
        var cursor = try xet.Download.File.fromManifest(allocator, m, base.base());
        defer cursor.deinit();
        var op = (try cursor.next()).?;
        defer op.deinit();
        var pending: std.ArrayList(xet.Download.File.Operation) = .empty;
        try std.testing.expectError(error.OutOfMemory, pending.append(tracker.allocator(), op));
    }
    try std.testing.expectEqual(@as(usize, 1), base.releases);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "manifest runs share chunk metadata between scheduled upload and download" {
    const a = std.testing.allocator;
    var objects = support.MemoryStore{ .allocator = a };
    defer objects.deinit();
    var first = xet.upload.Session.init(a, objects.store(), .{});
    defer first.deinit();
    var data: [600000]u8 = undefined;
    var rng = std.Random.DefaultPrng.init(772);
    rng.random().bytes(&data);
    var reader: std.Io.Reader = .fixed(&data);
    const original = try first.add(1, .{ .reader = &reader }, .{ .max_xorb_chunks = 1 });
    try uploadAll(&first, &objects);
    try first.finish();
    const count = objects.count(.xorb);
    try std.testing.expect(count > 1);
    var manifest = try xet.Manifest.fromShard(a, objects.objects.items[objects.objects.items.len - 1].data, original.file_hash);
    defer manifest.deinit(a);
    var cursor = try xet.Download.File.fromManifest(a, &manifest, null);
    defer cursor.deinit();
    var second = xet.upload.Session.init(a, objects.store(), .{});
    defer second.deinit();
    var file: xet.upload.File = undefined;
    try second.beginFile(&file, 2, .{});
    defer file.deinit();
    var runs = manifest.runs();
    while (runs.next()) |run| {
        var op = (try cursor.next()).?;
        defer op.deinit();
        try std.testing.expectEqual(run.xorb_hash, op.fetch.terms[0].hash);
        try std.testing.expectEqual(run.chunk_index_start, op.fetch.terms[0].range.start);
        try std.testing.expect(run.nodes.ptr == op.fetch.expected_chunks.ptr);
        try file.reuse(run);
    }
    try std.testing.expect(try cursor.next() == null);
    const repeated = try file.finish();
    try uploadAll(&second, &objects);
    try second.finish();
    try std.testing.expectEqual(original.file_hash, repeated.file_hash);
    try std.testing.expectEqual(count, objects.count(.xorb));
}

test "poll drains manual writes out of order before yielding the shard" {
    const t = std.testing;
    var store = support.MemoryStore{ .allocator = t.allocator };
    defer store.deinit();
    var upload = xet.Upload.init(t.allocator, store.store(), .{});
    defer upload.deinit();

    try t.expect(try upload.poll() == .pending);
    const opts: xet.Upload.FileOptions = .{ .max_xorb_chunks = 1 };
    _ = try upload.add(0, .{ .bytes = "a" }, opts);
    var a = upload.next().?;
    _ = try upload.add(1, .{ .bytes = "b" }, opts);
    try upload.close();
    var b = (try upload.poll()).ready;
    try t.expect(try upload.poll() == .pending);
    try b.run();
    try t.expect(try upload.poll() == .pending);
    try store.store().put(a.work.store);
    a.complete();
    var metadata = (try upload.poll()).ready;
    try t.expect(metadata.work.store.kind == .shard);
    try t.expectEqual(0, store.count(.shard));
    try t.expect(try upload.poll() == .pending);
    const reader = try xet.shard.Reader.init(metadata.work.store.data);
    try t.expectEqual(2, reader.footer.file_count);
    try t.expectEqual(2, reader.footer.xorb_count);
    try metadata.run();
    try t.expect(try upload.poll() == .done);
    try t.expect(try upload.poll() == .done);
    try t.expectEqual(1, store.count(.shard));
}

test "poll preserves the first upload failure until all operations are released" {
    const t = std.testing;
    var store = support.MemoryStore{ .allocator = t.allocator };
    defer store.deinit();
    for (0..3) |case| {
        var upload = xet.Upload.init(t.allocator, store.store(), .{});
        defer upload.deinit();
        const opts: xet.Upload.FileOptions = .{ .max_xorb_chunks = 1 };
        _ = try upload.add(0, .{ .bytes = "a" }, opts);
        _ = try upload.add(1, .{ .bytes = "b" }, opts);
        try upload.close();
        var a = (try upload.poll()).ready;
        var b = (try upload.poll()).ready;
        if (case == 0) {
            b.fail(error.Injected);
            try t.expect(try upload.poll() == .pending);
            a.cancel();
            try t.expectError(error.Injected, upload.poll());
            try t.expectError(error.Injected, upload.finish());
        } else {
            try a.run();
            try b.run();
            var metadata = (try upload.poll()).ready;
            if (case == 1) {
                metadata.cancel();
                try t.expectError(error.Canceled, upload.poll());
            } else {
                store.fail_on_put = store.puts;
                try t.expectError(error.InjectedStoreFailure, metadata.run());
                try t.expectError(error.InjectedStoreFailure, upload.poll());
            }
        }
        try t.expectEqual(0, store.count(.shard));
    }
}

test "poll distinguishes an empty batch from failed synchronous publication" {
    const t = std.testing;
    var store = support.MemoryStore{ .allocator = t.allocator, .fail_on_put = 0 };
    defer store.deinit();
    var empty = xet.Upload.init(t.allocator, store.store(), .{});
    defer empty.deinit();
    try empty.close();
    try t.expect(try empty.poll() == .done);

    var upload = xet.Upload.init(t.allocator, store.store(), .{});
    defer upload.deinit();
    _ = try upload.add(0, .{ .bytes = "" }, .{});
    try upload.close();
    try t.expectError(error.InjectedStoreFailure, upload.finish());
    try t.expectError(error.AlreadyFinished, upload.poll());
    try t.expectEqual(1, store.puts);
}

fn checkUploadExit(mode: enum { abandon, cancel, finish, flush }) !void {
    const t = std.testing;
    const io = t.io;
    const Sink = struct {
        const timeout: std.Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } };
        started: std.Io.Event = .unset,
        stopped: std.Io.Event = .unset,
        shards: usize = 0,

        fn put(raw: *anyopaque, item: xet.store.Object) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (item.kind == .shard) {
                self.shards += 1;
                return;
            }
            if (item.raw_size != 1) return error.InjectedStoreFailure;
            self.started.set(io);
            var blocked: std.Io.Event = .unset;
            blocked.waitTimeout(io, timeout) catch |err| {
                // Even on cancellation the callback can read its payload until it returns.
                if (err == error.Canceled and item.data[8] == 'a') self.stopped.set(io);
                return err;
            };
        }
    };
    const opts: xet.Upload.FileOptions = .{ .max_xorb_chunks = 1, .compression = .none };
    var budget: xet.Budget = .{};
    var store = support.MemoryStore{ .allocator = t.allocator };
    defer store.deinit();
    var peer = try xet.Upload.initConcurrent(t.allocator, io, store.store(), .{});
    defer peer.deinit();
    peer.core.writes.?.budget = &budget;
    var reserved: usize = undefined;

    var sink: Sink = .{};
    {
        var upload = try xet.Upload.initConcurrent(t.allocator, io, .{
            .context = &sink,
            .put_fn = Sink.put,
        }, .{ .max_requests = 2 });
        defer upload.deinit();
        upload.core.writes.?.budget = &budget;
        _ = try upload.add(0, .{ .bytes = "a" }, opts);
        try sink.started.waitTimeout(io, Sink.timeout);

        // Overlap two publishers. Only the failed queue should give up its bytes.
        const held = budget.staged;
        _ = try peer.add(0, .{ .bytes = "peer" }, opts);
        reserved = budget.staged - held;
        try t.expect(held != 0 and reserved != 0);
        switch (mode) {
            .abandon => {},
            .cancel => {
                var job = try io.concurrent(xet.Upload.finish, .{&upload});
                try t.expectError(error.Canceled, job.cancel(io));
            },
            .finish, .flush => {
                _ = try upload.add(1, .{ .bytes = "bb" }, opts);
                // Sealing the tail needs a free slot and observes the second write's error.
                _ = try upload.add(2, .{ .bytes = "tail" }, .{});
                try t.expectError(error.InjectedStoreFailure, if (mode == .finish) upload.finish() else upload.flushBatch());
            },
        }
        if (mode != .abandon) {
            try t.expect(sink.stopped.isSet());
            try t.expectEqual(reserved, budget.staged);
            if (mode == .cancel) try t.expectError(error.Canceled, upload.finish());
        }
    }
    try t.expect(sink.stopped.isSet());
    try t.expectEqual(0, sink.shards);
    try t.expectEqual(reserved, budget.staged);
    try peer.finish();
    try t.expectEqual(0, budget.staged);
    try t.expectEqual(1, store.count(.shard));
}

test "queued upload joins its store on deinit" {
    try checkUploadExit(.abandon);
}

test "queued upload joins its store when finish is canceled" {
    try checkUploadExit(.cancel);
}

test "queued upload joins its store when finish observes a failed write while sealing" {
    try checkUploadExit(.finish);
}

test "queued upload joins its store when flushBatch observes a failed write while sealing" {
    try checkUploadExit(.flush);
}

test "queued upload holds a dedup reference across cancellation and rollback" {
    const t = std.testing;
    var store = support.MemoryStore{ .allocator = t.allocator };
    defer store.deinit();
    var upload = xet.Upload.init(t.allocator, store.store(), .{});
    defer upload.deinit();
    const opts: xet.Upload.FileOptions = .{ .max_xorb_chunks = 1 };
    _ = try upload.add(1, .{ .bytes = "keep" }, opts);
    var first = (try upload.poll()).ready;
    try first.run();
    try upload.flushBatch();

    var ref = blk: {
        var file: xet.Upload.File = undefined;
        try upload.beginFile(&file, 2, opts);
        defer file.deinit();
        try file.publisher.writePrepared(&.{
            .{ .hash = xet.hash.data("keep"), .data = "keep" },
            .{ .hash = xet.hash.data("drop"), .data = "drop" },
        });
        try t.expectEqual(2, upload.pending());
        break :blk (try upload.poll()).ready;
    };
    // Rollback drops the unissued Xorb. Its bytes must be packed anew.
    try t.expectEqual(1, upload.pending());
    _ = try upload.add(3, .{ .bytes = "drop" }, opts);
    var data = (try upload.poll()).ready;
    _ = try upload.add(4, .{ .bytes = "queued" }, opts);
    try upload.close();

    try t.expect(data.work == .store);
    data.cancel();
    try t.expect(try upload.poll() == .pending);
    try t.expectEqual(2, upload.pending());
    try t.expectEqual(2, ref.work.reference.file_id);
    try t.expectEqual(xet.hash.data("keep"), ref.work.reference.nodes[0].hash);
    ref.fail(error.LateFailure);
    try t.expectError(error.Canceled, upload.poll());
    try t.expectError(error.Canceled, upload.flushBatch());
    try t.expectError(error.Canceled, upload.finish());
    try t.expectEqual(1, store.count(.xorb));
    try t.expectEqual(1, store.count(.shard));
}
