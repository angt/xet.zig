//! Send encoded Xorbs and shard metadata to a storage callback.
//! Keep the destination alive through the last outstanding operation.

const std = @import("std");
const Compute = @import("compute.zig");
const metrics = @import("stats.zig");
const constants = @import("constants.zig");
const chunker = @import("chunker.zig");
const hashing = @import("hash.zig");
const xorb = @import("xorb.zig");
const shard = @import("shard.zig");
const dedup = @import("dedup.zig");

/// Finder of chunks that an earlier upload already stored
pub const DedupSource = dedup.Source;

/// Kind of object a store receives
pub const ObjectKind = enum { xorb, shard };

/// One object handed to a `Store`
pub const Object = struct {
    /// Whether the bytes are a Xorb or a shard
    kind: ObjectKind,
    /// Content hash of the object
    hash: hashing.Hash,
    /// The encoded bytes
    data: []const u8,
    /// Decoded size of the object
    raw_size: u64,
};

/// Receives Xorbs and shards. Keep the callback context alive through the last write.
pub const Store = struct {
    /// One object handed to a `Store`
    pub const Item = Object;
    /// Object type reported by `Item.kind`
    pub const Kind = ObjectKind;

    /// State shared by the storage callbacks.
    context: *anyopaque,
    /// Stores an object synchronously. Copy any bytes needed after the call returns.
    put_fn: *const fn (context: *anyopaque, object: Object) anyerror!void,
    /// Optional ownership transfer for a completed Xorb. On success the store must
    /// free `object.data` with the supplied allocator. On error the caller keeps
    /// ownership.
    take_fn: ?*const fn (context: *anyopaque, object: Object, allocator: std.mem.Allocator) anyerror!void = null,

    /// Calls `put_fn` with `object.data` borrowed for this call only.
    pub fn put(self: Store, object: Object) !void {
        return self.put_fn(self.context, object);
    }
};

/// Limits and compression for packing one file
pub const PackOptions = struct {
    /// Include the optional whole-file SHA-256 in shard metadata
    sha256: bool = true,
    /// Append nodes in file order using the transfer allocator. Discard newly appended
    /// entries if the file fails. Keep any nodes passed to `reuse` separate from this
    /// list.
    chunks: ?*std.ArrayList(hashing.Node) = null,
    /// Per-chunk compression policy
    compression: xorb.Compression = .auto,
    /// Target decoded bytes per Xorb. A single chunk can exceed this target.
    max_xorb_size: u64 = constants.target_xorb_size,
    /// Maximum chunks per Xorb.
    max_xorb_chunks: u32 = constants.max_xorb_chunks,
    /// Caller chunk boundaries, or null for the canonical boundaries
    strategy: ?chunker.Strategy = null,

    /// Checks the limits.
    /// Returns `error.InvalidOptions` when a limit is zero or out of range.
    pub fn validate(self: PackOptions) !void {
        if (self.max_xorb_size == 0 or self.max_xorb_size > constants.max_xorb_size or
            self.max_xorb_chunks == 0 or self.max_xorb_chunks > constants.max_xorb_chunks)
            return error.InvalidOptions;
    }
};

/// Returns a store that drops Xorbs and rejects shards.
/// Useful when a listener takes over storage.
pub fn noStore() Store {
    return .{ .context = undefined, .put_fn = discard };
}

fn discard(_: *anyopaque, object: Object) !void {
    if (object.kind == .shard) return error.InvalidOperation;
}

/// Called with every Xorb this writer closes.
/// Segments with a placeholder hash can resolve once the hash is known.
pub const NewXorbListener = struct {
    /// Caller state passed to `callback`
    context: *anyopaque,
    /// Receives one closed Xorb
    callback: *const fn (context: *anyopaque, object: shard.Xorb) anyerror!void,
};

/// One storage step reported to an operation listener
pub const Operation = union(enum) {
    /// A run that already exists
    reference: dedup.Run,
    /// A new object to store
    store: struct { item: Object, allocator: std.mem.Allocator },
};

/// What a listener does with a reported object
pub const OperationDisposition = enum { release, retain };

/// Called after a flush resolves the hash of the open Xorb
pub const FlushListener = struct {
    /// Caller state passed to `callback`
    context: *anyopaque,
    /// Receives the hash of the Xorb that just closed
    callback: *const fn (context: *anyopaque, hash: hashing.Hash) anyerror!void,
};

/// Observer of every storage step a writer takes
pub const OperationListener = struct {
    /// Caller state passed to `callback`
    context: *anyopaque,
    /// Returning `.retain` for a store transfers its bytes to the listener.
    /// The listener then frees `item.data` with the supplied allocator.
    /// On `.release` or error the writer frees the bytes.
    /// Reference nodes stay borrowed and their disposition is ignored.
    callback: *const fn (
        context: *anyopaque,
        operation: Operation,
    ) anyerror!OperationDisposition,
};

/// One open Xorb that outlives the files that fill it
pub const XorbWriter = struct {
    /// Allocator for the object and its metadata
    allocator: std.mem.Allocator,
    /// Receives every Xorb this writer flushes
    destination: Store,
    /// Observer of every storage step
    op_listener: ?OperationListener = null,
    /// Called with every Xorb this writer closes
    new_xorb_listener: ?NewXorbListener = null,
    /// Called after a flush resolves the open Xorb's hash
    flush_listener: ?FlushListener = null,
    /// The Xorb being filled
    serializer: xorb.Serializer,
    /// Metadata of the Xorbs stored so far
    xorbs: std.ArrayList(shard.Xorb) = .empty,
    /// Position in `xorbs` of every stored hash
    stored: hashing.Map(usize) = .empty,
    /// Position of every chunk in the open Xorb, so a repeat can reference the first copy
    open: hashing.Map(u32) = .empty,
    /// State a rollback returns to
    marked: Checkpoint = .{},
    /// True when the latest flush also carried committed chunks
    carries_committed: bool = false,
    /// True when a failed flush dropped chunks that committed files may reference
    lost: bool = false,
    /// Metadata count that survives abandonment because committed files need it
    retained: usize = 0,
    /// Only one file may extend the open Xorb at a time
    claimed: bool = false,
    /// True while an aborting file still owns the writer
    discarding: bool = false,

    /// State a rollback returns to
    pub const Checkpoint = struct {
        output: usize = 0,
        chunks: usize = 0,
        raw_size: u64 = 0,
    };

    /// Creates a writer that sends its Xorbs to `destination`
    pub fn init(
        allocator: std.mem.Allocator,
        destination: Store,
        compression: xorb.Compression,
    ) XorbWriter {
        return .{
            .allocator = allocator,
            .destination = destination,
            .serializer = .init(compression),
        };
    }

    fn clearXorbs(self: *XorbWriter) void {
        for (self.xorbs.items) |object| object.deinit(self.allocator);
        self.xorbs.clearAndFree(self.allocator);
        self.stored.clearAndFree(self.allocator);
        self.retained = 0;
    }

    /// Releases the open Xorb and every stored metadata record
    pub fn deinit(self: *XorbWriter) void {
        self.serializer.deinit(self.allocator);
        self.clearXorbs();
        self.open.deinit(self.allocator);
        self.* = undefined;
    }

    /// Number of chunks in the open Xorb
    pub fn count(self: *const XorbWriter) u32 {
        return @intCast(self.serializer.chunks.len);
    }

    /// Decoded size of the open Xorb
    pub fn rawSize(self: *const XorbWriter) u64 {
        return self.serializer.raw_size;
    }

    /// Returns the position of a chunk already buffered in the open Xorb
    pub fn find(self: *const XorbWriter, hash: hashing.Hash) ?u32 {
        return self.open.get(hash);
    }

    fn checkpoint(self: *const XorbWriter) Checkpoint {
        return .{
            .output = self.serializer.output.items.len,
            .chunks = self.serializer.chunks.len,
            .raw_size = self.serializer.raw_size,
        };
    }

    /// Remembers the state a later rollback returns to.
    /// Returns `error.ActivePublisher` while a file owns the Xorb.
    pub fn mark(self: *XorbWriter) !void {
        try self.requireIdle();
        self.advanceFloor();
    }

    fn release(self: *XorbWriter) void {
        std.debug.assert(self.claimed);
        self.op_listener = null;
        self.claimed = false;
    }

    fn advanceFloor(self: *XorbWriter) void {
        self.marked = self.checkpoint();
        self.retained = self.xorbs.items.len;
        self.carries_committed = false;
    }

    /// Drops the abandoned file's chunks and its new Xorb metadata.
    /// Returns `error.ActivePublisher` while a file owns the Xorb.
    pub fn rollback(self: *XorbWriter) !void {
        try self.requireIdle();
        self.rollbackWith(false);
    }

    /// Drops the abandoned file's chunks but keeps stored Xorbs reusable.
    /// Returns `error.ActivePublisher` while a file owns the Xorb.
    pub fn discardBuffered(self: *XorbWriter) !void {
        try self.requireIdle();
        self.rollbackWith(true);
    }

    fn rollbackWith(self: *XorbWriter, keep_stored: bool) void {
        self.discarding = false;
        const point = self.marked;
        self.serializer.output.shrinkRetainingCapacity(point.output);
        self.serializer.chunks.shrinkRetainingCapacity(point.chunks);
        self.serializer.raw_size = point.raw_size;
        if (!keep_stored) {
            for (self.xorbs.items[self.retained..]) |object| {
                _ = self.stored.remove(object.hash);
                object.deinit(self.allocator);
            }
            self.xorbs.shrinkRetainingCapacity(self.retained);
        }
        self.reindex();
    }

    fn reindex(self: *XorbWriter) void {
        self.open.clearRetainingCapacity();
        for (self.serializer.chunks.items(.node), 0..) |chunk, index| {
            self.open.putAssumeCapacity(chunk.hash, @intCast(index));
        }
    }

    /// Rejects mutation while a file owns the open Xorb
    fn requireIdle(self: *const XorbWriter) !void {
        if (self.claimed) return error.ActivePublisher;
    }

    /// Encodes one chunk into the open Xorb.
    /// Returns `error.ActivePublisher` while a file owns the Xorb.
    pub fn add(self: *XorbWriter, chunk: chunker.Chunk) !void {
        try self.requireIdle();
        return self.addActive(chunk, null);
    }

    /// The claiming publisher adds chunks its own segment covers
    fn addActive(self: *XorbWriter, chunk: chunker.Chunk, frames: ?*xorb.FrameBatch) !void {
        const index = self.count();
        const entry = try self.open.getOrPut(self.allocator, chunk.hash);
        errdefer if (!entry.found_existing) self.open.removeByPtr(entry.key_ptr);
        try self.serializer.addFrame(self.allocator, chunk, frames);
        entry.value_ptr.* = index;
    }

    /// Closes the open Xorb and returns its hash.
    /// Returns `error.ActivePublisher` while a file owns the Xorb.
    pub fn flush(self: *XorbWriter) !hashing.Hash {
        try self.requireIdle();
        return self.flushActive();
    }

    fn borrowsOutput(self: *const XorbWriter) bool {
        return self.claimed and self.op_listener == null and self.destination.take_fn == null;
    }

    /// The claiming publisher closes the Xorb it is filling
    fn flushActive(self: *XorbWriter) !hashing.Hash {
        const carries = self.marked.chunks != 0;
        var object = try self.serializer.finishForStore(self.allocator, self.borrowsOutput());
        defer object.deinit(self.allocator);
        self.open.clearRetainingCapacity();
        self.carries_committed = carries;
        self.marked = self.checkpoint();
        return self.deliver(&object) catch |err| {
            if (carries) self.lost = true;
            return err;
        };
    }

    fn deliver(self: *XorbWriter, object: *xorb.Serialized) !hashing.Hash {
        if (self.stored.get(object.hash)) |index| {
            if (self.carries_committed) self.retained = self.xorbs.items.len;
            try self.notifyXorb(index);
            if (self.op_listener) |listener| _ = try listener.callback(listener.context, .{
                .reference = .{
                    .xorb_hash = object.hash,
                    .chunk_index_start = 0,
                    .nodes = object.nodes,
                },
            });
            return self.flushed(object.hash);
        }
        try self.stored.ensureUnusedCapacity(self.allocator, 1);
        const item: Object = .{
            .kind = .xorb,
            .hash = object.hash,
            .data = object.bytes,
            .raw_size = object.raw_size,
        };
        const take = if (self.op_listener == null) self.destination.take_fn else null;
        if (take) |accept| {
            try accept(self.destination.context, item, self.allocator);
            object.bytes = &.{};
        } else try self.destination.put(item);
        // The writer keeps the nodes even when the store takes the bytes.
        try self.xorbs.append(self.allocator, object.record());
        object.nodes = &.{};
        if (self.carries_committed) self.retained = self.xorbs.items.len;
        const index = self.xorbs.items.len - 1;
        self.stored.putAssumeCapacity(object.hash, index);
        if (take == null) if (self.op_listener) |listener| {
            const disposition = try listener.callback(listener.context, .{ .store = .{
                .item = item,
                .allocator = self.allocator,
            } });
            if (disposition == .retain) object.bytes = &.{};
        };
        try self.notifyXorb(index);
        return self.flushed(object.hash);
    }

    fn notifyXorb(self: *XorbWriter, index: usize) !void {
        const listener = self.new_xorb_listener orelse return;
        if (!self.discarding and index < self.xorbs.items.len)
            try listener.callback(listener.context, self.xorbs.items[index]);
    }

    fn flushed(self: *XorbWriter, id: hashing.Hash) !hashing.Hash {
        if (self.flush_listener) |listener| try listener.callback(listener.context, id);
        return id;
    }
};

/// Limits, compression and listeners for one file publisher
pub const PublisherOptions = struct {
    /// Optional runtime for parallel chunking and hashing.
    compute: ?Compute = null,
    /// Include the optional whole-file SHA-256 in shard metadata
    sha256: bool = true,
    /// Append nodes in file order using the transfer allocator. Discard newly appended
    /// entries if the file fails. Keep any nodes passed to `reuse` separate from this
    /// list.
    chunks: ?*std.ArrayList(hashing.Node) = null,
    /// Per-chunk compression policy
    compression: xorb.Compression = .auto,
    /// Target decoded bytes per Xorb. A single chunk can exceed this target.
    max_xorb_size: u64 = constants.target_xorb_size,
    /// Maximum chunks per Xorb.
    max_xorb_chunks: u32 = constants.max_xorb_chunks,
    /// Caller chunk boundaries, or null for the canonical boundaries
    strategy: ?chunker.Strategy = null,
    /// Finder of chunks an earlier upload already stored
    dedup_source: ?DedupSource = null,
    /// Observer of every storage step
    operation_listener: ?OperationListener = null,

    /// Copies packing options without callbacks or a compute runtime.
    pub fn fromPack(opts: PackOptions) PublisherOptions {
        return .{
            .chunks = opts.chunks,
            .sha256 = opts.sha256,
            .compression = opts.compression,
            .max_xorb_size = opts.max_xorb_size,
            .max_xorb_chunks = opts.max_xorb_chunks,
            .strategy = opts.strategy,
        };
    }

    fn validate(self: PublisherOptions) !void {
        return PackOptions.validate(.{
            .compression = self.compression,
            .max_xorb_size = self.max_xorb_size,
            .max_xorb_chunks = self.max_xorb_chunks,
            .strategy = self.strategy,
        });
    }
};

/// Every object of one packed file
pub const Package = struct {
    /// File ID
    file_hash: hashing.Hash,
    /// File size in bytes
    size: u64,
    /// Xorbs in file order
    objects: []xorb.Serialized,
    /// The shard that describes the file
    shard_bytes: []u8,

    /// Releases the Xorbs and the shard
    pub fn deinit(self: *Package, allocator: std.mem.Allocator) void {
        for (self.objects) |*object| object.deinit(allocator);
        allocator.free(self.objects);
        allocator.free(self.shard_bytes);
        self.* = undefined;
    }
};

/// Packs one complete file into Xorbs and a shard.
/// An empty input produces only a shard.
pub fn pack(
    allocator: std.mem.Allocator,
    input: []const u8,
    opts: PackOptions,
) !Package {
    try opts.validate();
    const chunks = try chunker.chunkWith(allocator, input, opts.strategy);
    defer allocator.free(chunks);
    var file_nodes: hashing.Aggregator = .{};
    if (opts.chunks) |list| try list.ensureUnusedCapacity(allocator, chunks.len);
    for (chunks) |chunk| {
        const node = chunk.node();
        try file_nodes.add(node);
        if (opts.chunks) |list| list.appendAssumeCapacity(node);
    }
    const file_hash = try file_nodes.fileHash();
    const sha256 = if (opts.sha256) digest: {
        var bytes: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(input, &bytes, .{});
        break :digest hashing.fromStandard(bytes);
    } else null;

    var objects: std.ArrayList(xorb.Serialized) = .empty;
    errdefer {
        for (objects.items) |*object| object.deinit(allocator);
        objects.deinit(allocator);
    }
    var segments: std.ArrayList(shard.Segment) = .empty;
    defer segments.deinit(allocator);
    var checks: std.ArrayList(hashing.Hash) = .empty;
    defer checks.deinit(allocator);
    var shard_xorbs: std.ArrayList(shard.Xorb) = .empty;
    defer shard_xorbs.deinit(allocator);

    var first: usize = 0;
    while (first < chunks.len) {
        var end = first;
        var bytes: u64 = 0;
        while (end < chunks.len and end - first < opts.max_xorb_chunks) {
            const next_size = bytes + chunks[end].data.len;
            if (end != first and next_size > opts.max_xorb_size) break;
            bytes = next_size;
            end += 1;
        }
        const object = try xorb.serialize(allocator, chunks[first..end], opts.compression);
        objects.append(allocator, object) catch |err| {
            var owned = object;
            owned.deinit(allocator);
            return err;
        };
        try segments.append(allocator, .{
            .xorb_hash = object.hash,
            .unpacked_segment_bytes = @intCast(bytes),
            .chunk_index_start = 0,
            .chunk_index_end = @intCast(end - first),
        });
        try checks.append(allocator, object.verificationHash());
        try shard_xorbs.append(allocator, object.record());
        first = end;
    }

    const shard_bytes = try shard.serialize(allocator, &.{.{
        .hash = file_hash,
        .segments = segments.items,
        .verification = checks.items,
        .sha256 = sha256,
    }}, shard_xorbs.items);
    errdefer allocator.free(shard_bytes);

    return .{
        .file_hash = file_hash,
        .size = input.len,
        .objects = try objects.toOwnedSlice(allocator),
        .shard_bytes = shard_bytes,
    };
}

/// Stores the Xorbs of a package before its shard
pub fn publish(allocator: std.mem.Allocator, package: *const Package, store: Store) !void {
    var seen: hashing.Map(void) = .empty;
    defer seen.deinit(allocator);
    for (package.objects) |object| {
        if (package.objects.len > 1 and (try seen.getOrPut(allocator, object.hash)).found_existing)
            continue;
        try store.put(.{
            .kind = .xorb,
            .hash = object.hash,
            .data = object.bytes,
            .raw_size = object.raw_size,
        });
    }
    try publishShard(allocator, package.shard_bytes, package.size, store);
}

/// Largest shard this module publishes in one call
pub const max_shard_size = 64 * 1024 * 1024;
const empty_shard_size = shard.header_size + 2 * shard.entry_size;

fn shardCapacity(limit: usize) !usize {
    if (limit < empty_shard_size) return error.ShardTooLarge;
    return (limit - empty_shard_size) / shard.entry_size;
}

/// Stores one shard, splitting it when it is larger than the limit
pub fn publishShard(
    allocator: std.mem.Allocator,
    bytes: []const u8,
    raw_size: u64,
    destination: Store,
) !void {
    return publishShardLimited(allocator, bytes, raw_size, destination, max_shard_size);
}

fn publishShardLimited(
    allocator: std.mem.Allocator,
    bytes: []const u8,
    raw_size: u64,
    destination: Store,
    limit: usize,
) !void {
    const capacity = try shardCapacity(limit);
    if (bytes.len <= limit) return putShard(destination, bytes, raw_size);

    const reader = try shard.Reader.init(bytes);
    if (reader.footer.file_lookup_offset <= limit) return putShard(destination, bytes, raw_size);
    inline for (.{ shard.Xorb, shard.File }) |Record| {
        const files = Record == shard.File;
        var remaining = if (files) reader.footer.file_count else reader.footer.xorb_count;
        var index: u32 = 0;
        var records: std.ArrayList(Record) = .empty;
        defer records.deinit(allocator);
        while (remaining != 0) {
            defer {
                for (records.items) |record| record.deinit(allocator);
                records.clearRetainingCapacity();
            }
            var room = capacity;
            while (remaining != 0) : (remaining -= 1) {
                const info = if (files) try reader.fileAt(index) else try reader.xorbAt(index);
                const count = if (files) (info.end - info.offset) / shard.entry_size else @as(usize, info.count) + 1;
                if (count > room) break;
                try records.ensureUnusedCapacity(allocator, 1);
                records.appendAssumeCapacity(try info.decode(allocator));
                room -= count;
                index = std.math.cast(u32, @as(u64, index) + count) orelse return error.InvalidCounts;
            }
            if (records.items.len == 0) return error.ShardTooLarge;
            const part = if (files)
                try shard.serialize(allocator, records.items, &.{})
            else
                try shard.serialize(allocator, &.{}, records.items);
            defer allocator.free(part);
            if (try wireShardSize(part) > limit) return error.ShardTooLarge;
            try putShard(destination, part, if (files) shard.materializedSize(part) else 0);
        }
    }
}

/// Returns the size of the shard without its lookup tables
pub fn wireShardSize(bytes: []const u8) !usize {
    const reader = try shard.Reader.init(bytes);
    return reader.footer.file_lookup_offset;
}

fn putShard(destination: Store, bytes: []const u8, raw_size: u64) !void {
    return destination.put(shardObject(bytes, raw_size));
}

fn shardObject(bytes: []const u8, raw_size: u64) Object {
    return .{
        .kind = .shard,
        .hash = hashing.data(bytes),
        .data = bytes,
        .raw_size = raw_size,
    };
}

/// File metadata computed during packing. Publication may still be pending.
pub const PublishResult = struct {
    /// File ID
    file_hash: hashing.Hash,
    /// File size in bytes
    size: u64,
    /// Segment count. Several segments can refer to the same Xorb.
    xorb_count: u64,
};

/// Owned reconstruction metadata for one file, ready to publish.
pub const Plan = struct {
    /// Writer that still holds the open Xorb the segments may name
    origin: ?*const XorbWriter = null,
    /// The file record
    file: shard.File = .{ .hash = hashing.zero, .segments = &.{} },
    /// Single-segment records held in the batch pool
    pooled: bool = false,
    /// File size in bytes
    size: u64 = 0,

    /// Releases the file record unless the batch owns its storage
    pub fn deinit(self: *Plan, allocator: std.mem.Allocator) void {
        if (!self.pooled) self.file.deinit(allocator);
        self.* = undefined;
    }

    fn result(self: *const Plan) PublishResult {
        return .{
            .file_hash = self.file.hash,
            .size = self.size,
            .xorb_count = self.file.segments.len,
        };
    }
};

/// Collects file records for publication with the writer's Xorb metadata.
pub const BatchPublisher = struct {
    /// Allocator for the collected plans
    allocator: std.mem.Allocator,
    /// Receives the shards
    destination: Store,
    /// The first plan for each file hash, in insertion order.
    plans: std.array_hash_map.Custom(Plan, void, FileContext, false) = .empty,
    /// Segments that still await the hash of an open Xorb
    waiting: std.ArrayList(*shard.Segment) = .empty,
    /// Writer that owns the segments in `waiting`
    waiting_writer: ?*const XorbWriter = null,
    /// True once the batch has been published
    finished: bool = false,

    const FileContext = struct {
        pub fn hash(_: @This(), plan: Plan) u32 {
            return @truncate(hashing.truncated(plan.file.hash));
        }

        pub fn eql(_: @This(), a: Plan, b: Plan, _: usize) bool {
            return hashing.eql(a.file.hash, b.file.hash);
        }
    };

    /// Creates an empty batch
    pub fn init(allocator: std.mem.Allocator, destination: Store) BatchPublisher {
        return .{ .allocator = allocator, .destination = destination };
    }

    /// Releases every collected plan
    pub fn deinit(self: *BatchPublisher) void {
        for (self.plans.keys()) |*plan| plan.deinit(self.allocator);
        self.plans.deinit(self.allocator);
        self.waiting.deinit(self.allocator);
        self.* = undefined;
    }

    /// Adds one plan to the batch.
    /// Success transfers the plan and empties the caller's value.
    /// Failure leaves the plan owned by the caller.
    pub fn append(self: *BatchPublisher, plan: *Plan) !void {
        if (self.finished) return error.AlreadyFinished;
        var count: usize = 0;
        for (plan.file.segments) |segment| {
            if (hashing.eql(segment.xorb_hash, hashing.zero)) count += 1;
        }
        if (count != 0 and self.waiting.items.len != 0 and self.waiting_writer != plan.origin)
            return error.WrongWriter;
        try self.waiting.ensureUnusedCapacity(self.allocator, count);
        const entry = try self.plans.getOrPut(self.allocator, plan.*);
        if (entry.found_existing) {
            plan.deinit(self.allocator);
        } else if (count != 0) {
            self.waiting_writer = plan.origin;
            for (@constCast(plan.file.segments)) |*segment| {
                if (hashing.eql(segment.xorb_hash, hashing.zero))
                    self.waiting.appendAssumeCapacity(segment);
            }
        }
        plan.* = .{};
    }

    /// Replaces the placeholder hash of the segments awaiting an open Xorb
    pub fn resolveOpenXorb(
        self: *BatchPublisher,
        origin: ?*const XorbWriter,
        hash: hashing.Hash,
    ) void {
        if (origin != self.waiting_writer) return;
        for (self.waiting.items) |segment| segment.xorb_hash = hash;
        self.waiting.clearRetainingCapacity();
        self.waiting_writer = null;
    }

    /// Publishes the batch with borrowed Xorb metadata once all segments are resolved.
    pub fn finish(self: *BatchPublisher, xorbs: []const shard.Xorb) !void {
        var it = try self.shards(xorbs);
        defer it.deinit(self.allocator);
        try it.write(self.allocator, self.destination);
    }

    /// Borrow the batch and Xorbs until the last shard is encoded.
    pub fn shards(self: *BatchPublisher, xorbs: []const shard.Xorb) !Shards {
        if (self.finished) return error.AlreadyFinished;
        if (self.waiting.items.len != 0) return error.XorbLeftOpen;
        self.finished = true;

        var it: Shards = .{};
        errdefer it.deinit(self.allocator);
        const plans = self.plans.keys();
        if (plans.len == 0) return it;
        it.objects = try self.allocator.alloc(*const shard.Xorb, xorbs.len);
        for (it.objects, xorbs) |*ptr, *object| ptr.* = object;

        if (plans.len == 1) {
            it.files = (&plans[0].file)[0..1];
            it.raw_size = plans[0].size;
        } else {
            it.files = try self.allocator.alloc(shard.File, plans.len);
            for (it.files, plans) |*file, plan| {
                file.* = plan.file;
                it.raw_size = std.math.add(u64, it.raw_size, plan.size) catch return error.FileTooLarge;
            }
        }
        try it.prepare(max_shard_size);
        return it;
    }
};

/// Validate the entire batch before emitting anything. A split batch publishes
/// all Xorb records before file records. Only one encoded shard is needed.
pub const Shards = struct {
    files: []shard.File = &.{},
    objects: []*const shard.Xorb = &.{},
    raw_size: u64 = 0,
    remaining_files: []const shard.File = &.{},
    remaining_xorbs: []const *const shard.Xorb = &.{},
    split: ?usize = null,

    pub fn deinit(it: *Shards, a: std.mem.Allocator) void {
        if (it.files.len > 1) a.free(it.files);
        a.free(it.objects);
        it.* = undefined;
    }

    fn prepare(it: *Shards, limit: usize) !void {
        const capacity = try shardCapacity(limit);
        it.remaining_xorbs = try shard.prepareRecords(it.files, it.objects);
        it.remaining_files = it.files;
        var total: usize = 0;
        inline for (.{ it.remaining_xorbs, it.remaining_files }) |records| {
            for (records) |record| {
                const count = record.entryCount();
                if (count > capacity) return error.ShardTooLarge;
                total +|= count;
            }
        }
        if (total > capacity) it.split = capacity;
    }

    fn prefix(records: anytype, capacity: usize) @TypeOf(records) {
        var room = capacity;
        for (records, 0..) |record, i| {
            const size = record.entryCount();
            if (size > room) return records[0..i];
            room -= size;
        }
        return records;
    }

    /// The caller owns the returned bytes.
    pub fn next(it: *Shards, a: std.mem.Allocator) !?Object {
        var files = it.remaining_files;
        var xorbs = it.remaining_xorbs;
        if (files.len == 0 and xorbs.len == 0) return null;
        if (it.split) |capacity| {
            if (xorbs.len != 0) {
                xorbs = prefix(xorbs, capacity);
                files = &.{};
            } else files = prefix(files, capacity);
        }
        const bytes = try shard.serializePrepared(a, files, xorbs);
        it.remaining_files = it.remaining_files[files.len..];
        it.remaining_xorbs = it.remaining_xorbs[xorbs.len..];
        return shardObject(bytes, if (it.split == null) it.raw_size else if (files.len == 0) 0 else shard.materializedSize(bytes));
    }

    fn write(it: *Shards, a: std.mem.Allocator, destination: Store) !void {
        while (try it.next(a)) |item| {
            defer a.free(item.data);
            try destination.put(item);
        }
    }
};

/// Shares one open Xorb across files. Keep this value at a stable address from `begin`
/// or `beginInto` until the last file handle has been released.
pub const Packing = struct {
    /// The shared open Xorb
    writer: XorbWriter,
    /// Metadata of the files accepted so far
    batch: BatchPublisher,
    /// Single-segment records stay at stable addresses until publication
    records: std.heap.MemoryPool(Record) = .empty,
    /// First segment and verification buffers reused by the next file
    segments: std.ArrayList(shard.Segment) = .empty,
    checks: std.ArrayList(hashing.Hash) = .empty,

    const Record = struct {
        segment: [1]shard.Segment,
        check: [1]hashing.Hash,
    };

    /// Creates a packer over a data store and a metadata store
    pub fn init(
        allocator: std.mem.Allocator,
        data: Store,
        metadata: Store,
        compression: xorb.Compression,
    ) Packing {
        return .{ .writer = .init(
            allocator,
            data,
            compression,
        ), .batch = .init(allocator, metadata) };
    }

    /// Releases the batch and the writer
    pub fn deinit(self: *Packing) void {
        self.segments.deinit(self.batch.allocator);
        self.checks.deinit(self.batch.allocator);
        self.records.deinit(self.batch.allocator);
        self.batch.deinit();
        self.writer.deinit();
    }

    /// Creates a publisher that fills the shared writer
    pub fn begin(self: *Packing, options: PublisherOptions) !Publisher {
        var file: Publisher = undefined;
        try self.beginInto(&file, options);
        return file;
    }

    /// Creates the per-file state directly in the caller's storage
    pub fn beginInto(
        self: *Packing,
        file: *Publisher,
        options: PublisherOptions,
    ) !void {
        try file.initInto(self.batch.allocator, &self.writer, options);
        self.writer.flush_listener = .{ .context = self, .callback = resolve };
        file.segments = self.segments;
        file.checks = self.checks;
        self.segments = .empty;
        self.checks = .empty;
    }

    /// Finishes one file and adds its plan to the batch
    pub fn endFile(self: *Packing, file: *Publisher) !PublishResult {
        if (file.writer != &self.writer) return error.WrongWriter;
        var plan = try file.finishPlan();
        errdefer plan.deinit(self.batch.allocator);
        const result = plan.result();
        if (plan.file.segments.len == 1 and self.batch.plans.count() != 0 and self.segments.capacity == 0) {
            const record = try self.records.create(self.batch.allocator);
            errdefer self.records.destroy(record);
            record.* = .{ .segment = .{plan.file.segments[0]}, .check = .{plan.file.verification[0]} };
            self.segments = .fromOwnedSlice(@constCast(plan.file.segments));
            self.checks = .fromOwnedSlice(@constCast(plan.file.verification));
            self.segments.clearRetainingCapacity();
            self.checks.clearRetainingCapacity();
            plan.file.segments = &record.segment;
            plan.file.verification = &record.check;
            plan.pooled = true;
            try self.batch.append(&plan);
        } else try self.batch.append(&plan);
        try file.acceptPlan();
        if (file.progress.stats) |s| {
            if (file.progress.reused != 0) metrics.add(&s.deduplicated, file.progress.reused);
        }
        return result;
    }

    /// One independent chunk per pending reference, in packing order.
    pub fn independentChunks(self: *const Packing) []const hashing.Node {
        const waiting = self.batch.waiting.items;
        if (waiting.len == 0 or waiting.len != self.writer.count()) return &.{};
        for (waiting, 0..) |seg, i| {
            if (seg.chunk_index_start != i or seg.chunk_index_end != i + 1) return &.{};
        }
        return self.writer.serializer.chunks.items(.node);
    }

    /// A later probe can cover earlier files. Recheck independent chunks before
    /// sealing, leaving shared or multi-chunk segments untouched.
    pub fn reuseBuffered(self: *Packing, index: *const dedup.ShardIndex, limit: u32) void {
        std.debug.assert(!self.writer.claimed);
        if (self.independentChunks().len == 0) return;
        const buf = &self.writer.serializer;
        const waiting = self.batch.waiting.items;
        var chunks = buf.chunks.slice();
        var count: u32 = 0;
        var start: u32 = 0;
        var packed_end: u32 = 0;
        var raw: u64 = 0;
        for (waiting, chunks.items(.node), chunks.items(.end), 0..) |seg, chunk, end, i| {
            defer start = end;
            if (i < limit) if (index.findChunk(chunk)) |hit| {
                seg.* = hit;
                continue;
            };
            const frame = buf.output.items[start..end];
            if (start != packed_end) std.mem.copyForwards(u8, buf.output.items[packed_end..], frame);
            packed_end += end - start;
            chunks.set(count, .{ .node = chunk, .end = packed_end });
            raw += chunk.size;
            seg.chunk_index_start = count;
            seg.chunk_index_end = count + 1;
            waiting[count] = seg;
            count += 1;
        }
        if (count == waiting.len) return;
        self.batch.waiting.shrinkRetainingCapacity(count);
        buf.chunks.shrinkRetainingCapacity(count);
        buf.output.shrinkRetainingCapacity(packed_end);
        buf.raw_size = raw;
        if (count == 0) self.batch.waiting_writer = null;
        self.writer.reindex();
        self.writer.advanceFloor();
    }

    /// Closes the open Xorb when it holds chunks
    pub fn seal(self: *Packing) !void {
        if (self.writer.count() != 0) _ = try self.writer.flush();
    }

    /// Publishes the batch and the shared Xorb metadata
    pub fn publish(self: *Packing) !void {
        if (self.writer.lost) return error.OperationFailed;
        return self.batch.finish(self.writer.xorbs.items);
    }

    /// Releases per-batch metadata while keeping the writer
    pub fn nextBatch(self: *Packing) void {
        std.debug.assert(self.batch.finished and self.writer.count() == 0);
        const next = BatchPublisher.init(self.batch.allocator, self.batch.destination);
        self.batch.deinit();
        self.batch = next;
        _ = self.records.reset(self.batch.allocator, .free_all);
        self.writer.clearXorbs();
    }

    fn resolve(raw: *anyopaque, hash: hashing.Hash) !void {
        const self: *Packing = @ptrCast(@alignCast(raw));
        self.batch.resolveOpenXorb(&self.writer, hash);
    }
};

/// Maximum number of chunks held while looking for a matching run.
pub const dedup_window = 64;

/// Only chunks that must outlive a write count against this limit.
const dedup_buffer_size = 1024 * 1024;

/// Packs a file into one or more Xorbs and builds its shard record. Holds the chunker,
/// file metadata and up to `dedup_window` chunks for deduplication.
pub const Publisher = struct {
    const empty_sha256 = blk: {
        @setEvalBranchQuota(10000);
        var sha = std.crypto.hash.sha2.Sha256.init(.{});
        break :blk hashing.fromStandard(sha.finalResult());
    };
    /// Allocator for chunk tails and metadata
    allocator: std.mem.Allocator,
    /// Borrowed until the session accepts the plan or the file rolls back
    writer: *XorbWriter,
    /// Limits, compression and listeners
    opts: PublisherOptions,
    /// Splits the file into chunks
    chunker: chunker.Chunker,
    /// Accepted and aborted files must never release a later file's claim.
    state: enum { open, finishing, ready, accepted, failed, aborted } = .open,
    // Borrows only the active write. Never retain a caller slice across writes.
    frames: ?*xorb.FrameBatch = null,
    // Set by file read-ahead when the runtime ran the next read inline.
    inline_frames: bool = false,
    // Borrowed only while the next file block is in flight.
    frame_overlap: ?*xorb.FrameBatch.Overlap = null,
    /// Nesting depth of calls that may run callbacks
    depth: u32 = 0,
    /// Keep stored Xorbs when rolling back a direct upload
    keep_stored: bool = false,
    /// Segment that newly added chunks still extend
    open_index: ?usize = null,
    /// Segment that repeated chunks still extend
    held_index: ?usize = null,
    /// First segment waiting for the open Xorb. Stored runs may follow it.
    first_unresolved: ?usize = null,
    /// Segments inspected while closing a Xorb
    resolve_visits: usize = 0,
    /// Verification hash of the segment being filled
    segment_verification: hashing.Verification = undefined,
    /// Chunks of the file, used for the file ID
    file_nodes: hashing.Aggregator = undefined,
    /// Whole-file SHA-256 of the bytes written
    file_sha256: std.crypto.hash.sha2.Sha256 = .init(.{}),
    /// Segments in file order
    segments: std.ArrayList(shard.Segment) = .empty,
    /// Verification hash per segment
    checks: std.ArrayList(hashing.Hash) = .empty,
    /// File size in bytes
    size: u64 = 0,
    progress: metrics.Progress = .{},
    /// True while computing a complete whole-file SHA-256
    has_complete_sha256: bool = true,
    /// Index of the last segment extended by a reused run.
    reuse_index: ?usize = null,
    /// Keep nodes contiguous for lookup. Only data pointers and ownership flags wrap.
    pending_nodes: [dedup_window]hashing.Node = undefined,
    pending_data: [dedup_window][*]const u8 = undefined,
    /// True when a waiting chunk borrows the caller's buffer
    pending_borrowed: [dedup_window]bool = undefined,
    /// Bytes copied across writes for deduplication
    pending_bytes: usize = 0,
    /// Oldest waiting chunk
    pending_head: usize = 0,
    /// Number of waiting chunks
    pending_len: usize = 0,

    /// Borrows the writer, dedup source and callbacks for one file.
    pub fn init(allocator: std.mem.Allocator, writer: *XorbWriter, opts: PublisherOptions) !Publisher {
        var file: Publisher = undefined;
        try file.initInto(allocator, writer, opts);
        return file;
    }

    fn initInto(
        self: *Publisher,
        allocator: std.mem.Allocator,
        writer: *XorbWriter,
        opts: PublisherOptions,
    ) !void {
        try opts.validate();
        // Claim the writer before invoking a caller-supplied chunker.
        try writer.mark();
        writer.claimed = true;
        writer.op_listener = opts.operation_listener;
        writer.serializer.compression = opts.compression;
        self.* = .{
            .allocator = allocator,
            .writer = writer,
            .opts = opts,
            .has_complete_sha256 = opts.sha256,
            .chunker = .init(),
        };
        self.file_nodes.reset();
        if (opts.strategy) |strategy| self.chunker = .initWith(strategy);
    }

    /// Releases the chunker and metadata and aborts an unfinished file
    pub fn deinit(self: *Publisher) void {
        self.abort();
        self.chunker.deinit(self.allocator);
        self.segments.deinit(self.allocator);
        self.checks.deinit(self.allocator);
        self.dropPending(self.pending_len);
    }

    /// Adds the next bytes of the file.
    /// An error makes the publisher terminal, so later calls fail.
    pub fn write(self: *Publisher, input: []const u8) !void {
        return self.writeInput(input, .stream);
    }

    /// Adds the last bytes of the file
    pub fn writeLast(self: *Publisher, input: []const u8) !void {
        return self.writeInput(input, .last);
    }

    /// Accepts trusted, complete chunks of one file, borrowing their bytes only during this call.
    /// The caller guarantees matching hashes and boundaries for the chosen chunking strategy.
    /// A preceding byte-stream write must end on a chunk boundary.
    pub fn writePrepared(self: *Publisher, chunks: []const chunker.Chunk) !void {
        return self.writeInput(chunks, .prepared);
    }

    /// The indexed reader already queried these chunks against the current index.
    pub fn writeMisses(self: *Publisher, chunks: []const chunker.Chunk) !void {
        return self.writeInput(chunks, .misses);
    }

    const Sha256 = std.crypto.hash.sha2.Sha256;

    fn hashPrepared(sha: *Sha256, chunks: []const chunker.Chunk) void {
        for (chunks) |chunk| sha.update(chunk.data);
    }

    fn writeInput(self: *Publisher, input: anytype, comptime mode: enum { stream, last, prepared, misses }) !void {
        try self.requireOpen();
        const misses = mode == .misses;
        const prepared = mode == .prepared or misses;
        if (prepared and self.chunker.pending.items.len != 0 and !self.chunker.returned_pending)
            return error.InvalidChunkBoundary;
        self.enter();
        defer self.leave();
        errdefer self.abort();

        const size = if (prepared) size: {
            var n: usize = 0;
            for (input) |chunk| {
                if (chunk.data.len == 0 or chunk.data.len > constants.max_chunk_size) return error.InvalidChunkSize;
                n +|= chunk.data.len;
            }
            break :size n;
        } else input.len;

        const compute = self.opts.compute;
        var next_sha: Sha256 = undefined;
        var job: ?std.Io.Future(void) = null;
        if (self.has_complete_sha256) {
            const update = if (prepared) hashPrepared else Sha256.update;
            if (compute != null and (prepared or self.opts.strategy == null) and compute.?.width(size) > 1) {
                next_sha = self.file_sha256;
                job = compute.?.io.async(update, .{ &next_sha, input });
            } else update(&self.file_sha256, input);
        }
        defer if (job) |*sha| {
            sha.await(compute.?.io);
            self.file_sha256 = next_sha;
        };

        var batch: xorb.FrameBatch = undefined;
        const previous = self.frames;
        if (previous != null) {
            try self.encodeFrames();
            self.frames = null;
        }
        if (!self.inline_frames and compute != null and compute.?.width(size) > 1 and
            (self.opts.compression == .auto or self.opts.compression == .bg4_lz4))
        {
            batch = .{ .compute = compute.?, .overlap = self.frame_overlap };
            self.frames = &batch;
        }
        defer self.frames = previous;
        if (!prepared) {
            try self.writeChunks(input, compute, mode == .last and self.opts.strategy == null);
        } else {
            if (misses) std.debug.assert(self.pending_len == 0);
            for (input) |chunk| {
                if (misses) try self.addNew(chunk, true) else try self.queueChunk(chunk, true);
                try self.requireLive();
            }
            if (!misses) try self.processPending();
            try self.requireLive();
        }
        try self.encodeFrames();
    }

    fn encodeFrames(self: *Publisher) !void {
        if (self.frames) |batch| try batch.flush(&self.writer.serializer, self.writer.allocator);
    }

    /// Drops this file's buffered chunks.
    /// Does nothing after a newer file claims the shared writer.
    pub fn abort(self: *Publisher) void {
        self.drop(false);
    }

    /// Drops this file's buffered chunks but keeps stored Xorbs reusable
    pub fn discardBuffered(self: *Publisher) void {
        self.drop(true);
    }

    /// Callbacks run while this file still owns the writer, so they may cancel it
    fn enter(self: *Publisher) void {
        self.depth += 1;
    }

    /// Performs deferred rollback once the canceled callback has stopped reading.
    fn leave(self: *Publisher) void {
        self.depth -= 1;
        if (self.state == .aborted) {
            if (self.depth == 0) self.rollback();
        } else if (self.state != .failed) self.progress.update(self.size);
    }

    fn drop(self: *Publisher, keep_stored: bool) void {
        if (self.state == .accepted or self.state == .aborted) return;
        self.state = .aborted;
        self.keep_stored = keep_stored;
        if (self.depth == 0) return self.rollback();
        if (!keep_stored) self.writer.discarding = true;
    }

    fn rollback(self: *Publisher) void {
        self.progress.rollback();
        self.writer.rollbackWith(self.keep_stored);
        self.writer.release();
    }

    /// A callback may abort this file, which must end the calling operation
    fn requireLive(self: *const Publisher) !void {
        if (self.state == .aborted or self.state == .failed) return error.WriteFailed;
    }

    fn requireOpen(self: *const Publisher) !void {
        try self.requireLive();
        if (self.state != .open) return error.AlreadyFinished;
    }

    /// Commits this file's chunks after the session accepts its plan.
    pub fn acceptPlan(self: *Publisher) !void {
        try self.requireLive();
        if (self.state == .accepted) return;
        if (self.state != .ready) return error.PlanNotFinished;
        self.state = .accepted;
        self.writer.advanceFloor();
        self.writer.release();
    }

    fn addNode(self: *Publisher, node: hashing.Node) !void {
        try self.file_nodes.add(node);
        if (self.opts.chunks) |list| try list.append(self.allocator, node);
    }

    fn collectNext(
        dst: *chunker.Batch,
        compute: Compute,
        input: []const u8,
        previous: []const chunker.Chunk,
        wide: bool,
    ) []const chunker.Chunk {
        for (previous, 0..) |first, start| {
            const end = first.data.len;
            if (input.len < end or !std.mem.eql(u8, input[0..16], first.data[0..16]) or
                !std.mem.eql(u8, input[end - 16 ..][0..16], first.data[end - 16 ..])) continue;
            const chunks = chunker.reuse(&dst.chunks, input, previous[start..]);
            if (chunks.len != 0) return chunks;
            break;
        }
        // Keep hashing and compression overlapped while packing new data.
        return if (wide) dst.collectMore(compute, input) else dst.collect(compute, input);
    }

    // Keep both scan batches off the stack for small writes.
    noinline fn packBatches(self: *Publisher, compute: Compute, input: []const u8) ![]const u8 {
        const io = compute.io;
        var rest = input;
        const c = &self.chunker;
        if (c.pending.items.len != 0 and !c.returned_pending) {
            const head = try c.next(self.allocator, rest, false);
            try self.queueChunk(head.chunk.?, false);
            try self.requireLive();
            rest = rest[head.consumed..];
        }
        var buf: [2]chunker.Batch = undefined;
        var slot: u1 = 0;
        var chunks = buf[slot].collect(compute, rest);
        var overlap: xorb.FrameBatch.Overlap = .{};
        defer if (self.frames) |batch| {
            batch.overlap = null;
        };
        while (chunks.len != 0) {
            const last = chunks[chunks.len - 1].data;
            rest = rest[@intFromPtr(last.ptr) - @intFromPtr(rest.ptr) + last.len ..];
            slot ^= 1;
            var job = if (compute.width(rest.len) > 1 and rest.len != 0)
                io.async(collectNext, .{ &buf[slot], compute, rest, chunks, self.open_index == null })
            else
                null;
            defer chunks = if (job) |*f| f.await(io) else &.{};
            if (self.frames) |batch| batch.overlap = overlap.next(job != null and job.?.any_future != null);
            for (chunks) |chunk| {
                try self.queueChunk(chunk, true);
                try self.requireLive();
            }
        }
        return rest;
    }

    fn writeChunks(self: *Publisher, input: []const u8, compute: ?Compute, final: bool) !void {
        if (final and input.len < constants.min_chunk_size and self.chunker.pending.items.len == 0) {
            if (input.len != 0) try self.queueChunk(.{ .hash = hashing.data(input), .data = input }, true);
            return self.processPending();
        }
        const borrow = final or input.len >= 512 << 10;
        const rest = if (compute != null and self.chunker.strategy == null and input.len >= 4 << 20 and compute.?.width(input.len) > 1)
            try self.packBatches(compute.?, input)
        else
            input;
        var it = chunker.Iterator{ .compute = compute, .input = rest, .final = final };
        while (try it.next(&self.chunker, self.allocator)) |chunk| {
            try self.requireLive();
            try self.queueChunk(chunk, borrow and it.from_input);
            try self.requireLive();
        }
        if (borrow) try self.processPending();
        try self.requireLive();
    }

    /// Builds the file record. The writer stays claimed until acceptance or rollback.
    pub fn finishPlan(self: *Publisher) !Plan {
        try self.requireOpen();
        self.state = .finishing;
        self.enter();
        defer self.leave();
        errdefer if (self.state == .finishing) {
            self.state = .failed;
        };
        const final = try self.chunker.finish(self.allocator);
        try self.requireLive();
        if (final.chunk) |chunk| try self.queueChunk(chunk, true);
        try self.requireLive();
        try self.processPending();
        try self.requireLive();
        const file_hash = try self.file_nodes.fileHash();
        const sha256: ?hashing.Hash = if (!self.has_complete_sha256)
            null
        else if (self.size == 0)
            empty_sha256
        else
            hashing.fromStandard(self.file_sha256.finalResult());
        self.finishSegment();
        const segments = try takePlanSlice(shard.Segment, &self.segments, self.allocator);
        errdefer self.allocator.free(segments);
        const checks = try takePlanSlice(hashing.Hash, &self.checks, self.allocator);
        self.state = .ready;
        return .{
            .origin = self.writer,
            .file = .{
                .hash = file_hash,
                .segments = segments,
                .verification = checks,
                .sha256 = sha256,
            },
            .size = self.size,
        };
    }

    fn takePlanSlice(comptime T: type, list: *std.ArrayList(T), allocator: std.mem.Allocator) ![]T {
        if (list.items.len == list.capacity) return list.toOwnedSliceAssert();
        return list.toOwnedSlice(allocator);
    }

    /// Appends a stored run. The caller guarantees that the destination holds the Xorb
    /// and that its nodes match the stored range. Splice only at chunk boundaries of
    /// the new file. Computes the Xet ID and omits the optional whole-file SHA-256.
    pub fn reuse(self: *Publisher, run: dedup.Run) !void {
        try self.requireOpen();
        const byte_total = try run.unpackedBytes();
        const tail = if (self.chunker.returned_pending) 0 else self.chunker.pending.items.len;
        var accepted = std.math.add(u64, self.size, tail) catch return error.FileTooLarge;
        for (self.pending_nodes[0..self.pending_len]) |node|
            accepted = std.math.add(u64, accepted, node.size) catch return error.FileTooLarge;
        accepted = std.math.add(u64, accepted, byte_total) catch return error.FileTooLarge;
        const continues = self.reuseContinues(run);
        const buffered_new = self.open_index != null or tail != 0;
        if (self.pending_len == 0) {
            if (continues and !buffered_new) {
                const last = self.segments.items[self.segments.items.len - 1];
                if (last.unpacked_segment_bytes > std.math.maxInt(u32) - byte_total) {
                    return error.InvalidDedupMatch;
                }
            } else {
                try self.reserveReuseSegments(1 + @as(usize, @intFromBool(buffered_new)));
            }
        }
        self.enter();
        defer self.leave();
        errdefer self.abort();
        const final = try self.chunker.finish(self.allocator);
        try self.requireLive();
        if (final.chunk) |chunk| try self.queueChunk(chunk, true);
        try self.requireLive();
        try self.processPending();
        try self.requireLive();
        self.has_complete_sha256 = false;
        try self.appendReuse(run, byte_total);
    }

    fn reuseContinues(self: *const Publisher, run: dedup.Run) bool {
        const index = self.reuse_index orelse return false;
        const segment = &self.segments.items[index];
        return segment.chunk_index_end == run.chunk_index_start and hashing.eql(segment.xorb_hash, run.xorb_hash);
    }

    fn appendReuse(self: *Publisher, run: dedup.Run, byte_total: u32) !void {
        if (self.size > std.math.maxInt(u64) - @as(u64, byte_total)) return error.FileTooLarge;
        const continues = self.reuseContinues(run);
        if (continues and
            self.segments.items[self.reuse_index.?].unpacked_segment_bytes > std.math.maxInt(u32) - byte_total)
            return error.InvalidDedupMatch;
        if (!continues) {
            if (self.open_index != null) try self.flushXorb();
            try self.reserveReuseSegments(1);
            self.segments.appendAssumeCapacity(.{
                .xorb_hash = run.xorb_hash,
                .unpacked_segment_bytes = 0,
                .chunk_index_start = run.chunk_index_start,
                .chunk_index_end = run.chunk_index_start,
            });
            self.beginSegment();
            self.reuse_index = self.segments.items.len - 1;
        }
        const last = self.reuse_index.?;
        self.size += byte_total;
        self.progress.reused += byte_total;
        self.held_index = null;
        self.open_index = null;
        self.segments.items[last].unpacked_segment_bytes += byte_total;
        self.segments.items[last].chunk_index_end += @intCast(run.nodes.len);
        self.segment_verification.update(run.nodes);
        for (run.nodes) |node| try self.addNode(node);
        if (self.opts.operation_listener) |listener| {
            _ = try listener.callback(listener.context, .{ .reference = run });
            try self.requireLive();
        }
    }

    fn reserveReuseSegments(self: *Publisher, count: usize) !void {
        if (self.segments.items.len == 0) {
            try self.segments.ensureTotalCapacityPrecise(self.allocator, count);
            try self.checks.ensureTotalCapacityPrecise(self.allocator, count);
            return;
        }
        try self.segments.ensureUnusedCapacity(self.allocator, count);
        try self.checks.ensureUnusedCapacity(self.allocator, count);
    }

    fn beginSegment(self: *Publisher) void {
        self.finishSegment();
        self.segment_verification = .{};
        self.checks.appendAssumeCapacity(undefined);
    }

    fn finishSegment(self: *Publisher) void {
        if (self.checks.items.len != 0)
            self.checks.items[self.checks.items.len - 1] = self.segment_verification.final();
    }

    fn queueChunk(self: *Publisher, chunk: chunker.Chunk, borrow: bool) !void {
        const source = self.opts.dedup_source orelse return self.addNew(chunk, borrow);
        while (self.pending_len == dedup_window or
            (!borrow and self.pending_bytes + chunk.data.len > dedup_buffer_size))
        {
            try self.processOne(source);
        }
        if (self.pending_len == 0 and !try self.mayContain(source, chunk.hash)) return self.addNew(chunk, borrow);
        const index = (self.pending_head + self.pending_len) % dedup_window;
        const data = if (borrow) chunk.data else try self.allocator.dupe(u8, chunk.data);
        self.pending_data[index] = data.ptr;
        self.pending_nodes[self.pending_len] = chunk.node();
        if (!borrow) self.pending_bytes += chunk.data.len;
        self.pending_borrowed[index] = borrow;
        self.pending_len += 1;
    }

    fn pendingChunk(self: *const Publisher, index: usize) chunker.Chunk {
        const slot = (self.pending_head + index) % dedup_window;
        const node = self.pending_nodes[index];
        return .{ .data = self.pending_data[slot][0..@intCast(node.size)], .hash = node.hash };
    }

    fn dropPending(self: *Publisher, count: usize) void {
        for (0..count) |index| {
            const slot = (self.pending_head + index) % dedup_window;
            if (!self.pending_borrowed[slot]) {
                const bytes = self.pendingChunk(index).data;
                self.pending_bytes -= bytes.len;
                self.allocator.free(bytes);
            }
        }
        self.pending_head = (self.pending_head + count) % dedup_window;
        self.pending_len -= count;
        if (self.pending_len == 0) return;
        @memmove(self.pending_nodes[0..self.pending_len], self.pending_nodes[count..][0..self.pending_len]);
    }

    fn processPending(self: *Publisher) !void {
        const source = self.opts.dedup_source orelse return;
        while (self.pending_len != 0) try self.processOne(source);
    }

    fn mayContain(self: *Publisher, source: DedupSource, hash: hashing.Hash) !bool {
        const check = source.may_contain_fn orelse return true;
        const possible = check(source.context, hash);
        try self.requireLive();
        return possible;
    }

    fn processOne(self: *Publisher, source: DedupSource) !void {
        const hit = try source.query(self.pending_nodes[0..self.pending_len]);
        try self.requireLive();
        var count: usize = 0;
        if (hit) |run| {
            try self.appendReuse(run, try run.unpackedBytes());
            count = run.nodes.len;
        }
        // Consume a miss and any following known misses before shifting the window.
        while (count < self.pending_len) : (count += 1) {
            const chunk = self.pendingChunk(count);
            if (count != 0 and try self.mayContain(source, chunk.hash)) break;
            try self.addNew(chunk, self.pending_borrowed[(self.pending_head + count) % dedup_window]);
        }
        self.dropPending(count);
    }

    fn addNew(self: *Publisher, chunk: chunker.Chunk, borrow: bool) !void {
        const writer = self.writer;
        if (self.opts.dedup_source != null) {
            if (writer.find(chunk.hash)) |position| return self.referenceOpen(chunk, position);
        }
        self.reuse_index = null;
        const flush = writer.count() >= self.opts.max_xorb_chunks or
            (writer.rawSize() != 0 and writer.rawSize() + chunk.data.len > self.opts.max_xorb_size);
        if (flush) {
            try self.flushXorb();
            try self.requireLive();
        }
        self.held_index = null;
        self.size = std.math.add(u64, self.size, chunk.data.len) catch return error.FileTooLarge;
        const start = writer.count();
        // A chunker tail or owned pending copy may expire before the next chunk.
        if (!borrow) try self.encodeFrames();
        try writer.serializer.reserveFrame(
            writer.allocator,
            chunk.data.len,
            self.opts.max_xorb_size,
            self.opts.max_xorb_chunks,
            writer.borrowsOutput(),
        );
        try writer.addActive(chunk, if (borrow) self.frames else null);
        if (self.open_index) |index| {
            self.segments.items[index].unpacked_segment_bytes += @intCast(chunk.data.len);
            self.segments.items[index].chunk_index_end += 1;
        } else {
            try self.reserveReuseSegments(1);
            const index = self.segments.items.len;
            self.segments.appendAssumeCapacity(.{
                .xorb_hash = hashing.zero,
                .unpacked_segment_bytes = @intCast(chunk.data.len),
                .chunk_index_start = start,
                .chunk_index_end = start + 1,
            });
            self.beginSegment();
            if (self.first_unresolved == null) self.first_unresolved = index;
            self.open_index = index;
        }
        self.segment_verification.add(chunk.hash);
        try self.addNode(chunk.node());
        if (writer.count() >= self.opts.max_xorb_chunks or
            writer.rawSize() >= self.opts.max_xorb_size)
        {
            try self.flushXorb();
            try self.requireLive();
        }
    }

    /// A segment naming chunks the open Xorb holds resolves when that Xorb closes
    fn referenceOpen(self: *Publisher, chunk: chunker.Chunk, position: u32) !void {
        if (self.held_index) |index| {
            if (self.segments.items[index].chunk_index_end == position)
                return self.referenceHold(index, chunk, position);
        }
        try self.reserveReuseSegments(1);
        self.reuse_index = null;
        try self.referenceHold(self.segments.items.len, chunk, position);
    }

    /// `index` is either the open segment or a segment about to be appended
    fn referenceHold(self: *Publisher, index: usize, chunk: chunker.Chunk, position: u32) !void {
        const node = chunk.node();
        const size = std.math.add(u64, self.size, chunk.data.len) catch return error.FileTooLarge;
        const bytes = if (index < self.segments.items.len)
            std.math.add(
                u64,
                self.segments.items[index].unpacked_segment_bytes,
                chunk.data.len,
            ) catch
                return error.FileTooLarge
        else
            chunk.data.len;
        if (bytes > std.math.maxInt(u32)) return error.FileTooLarge;
        if (index == self.segments.items.len) {
            self.segments.appendAssumeCapacity(.{
                .xorb_hash = hashing.zero,
                .unpacked_segment_bytes = 0,
                .chunk_index_start = position,
                .chunk_index_end = position,
            });
            self.beginSegment();
            if (self.first_unresolved == null) self.first_unresolved = index;
            self.open_index = null;
        }
        self.size = size;
        self.progress.reused += chunk.data.len;
        self.segment_verification.add(node.hash);
        self.segments.items[index].unpacked_segment_bytes = @intCast(bytes);
        self.segments.items[index].chunk_index_end = position + 1;
        try self.addNode(node);
        self.held_index = index;
    }

    /// Closes the open Xorb and resolves every segment awaiting its hash
    fn flushXorb(self: *Publisher) !void {
        self.open_index = null;
        self.held_index = null;
        const writer = self.writer;
        if (writer.count() == 0) return;
        self.progress.update(self.size);
        try self.encodeFrames();
        const hash = try writer.flushActive();
        try self.requireLive();
        const first = self.first_unresolved orelse return;
        for (self.segments.items[first..]) |*segment| {
            self.resolve_visits += 1;
            if (hashing.eql(segment.xorb_hash, hashing.zero)) segment.xorb_hash = hash;
        }
        self.first_unresolved = null;
    }
};

const test_publisher_input = @as([128 * 1024]u8, @splat('x'));

fn testPublisherFailure(
    stage: enum { chunk, metadata, store },
    fail_at: ?usize,
) anyerror!struct { failed: bool, allocations: usize, store_allocations: ?usize } {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator, .fail_at = fail_at };
    defer tracker.deinit();
    var destination = support.MemoryStore{
        .allocator = std.testing.allocator,
        .allocation_count = &tracker.allocation_count,
    };
    defer destination.deinit();
    if (stage == .store) destination.fail_on_put = 0;
    var failed = false;
    {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{ .compression = .none });
        defer publisher.deinit();
        publisher.write(&test_publisher_input) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            failed = true;
        };
        if (stage == .chunk) {
            if (!failed) try std.testing.expectEqual(1, packing.writer.count());
        } else if (!failed) {
            _ = support.publishFile(&packing, &publisher) catch |err| {
                const expected = if (stage == .store) error.InjectedStoreFailure else error.OutOfMemory;
                try std.testing.expectEqual(expected, err);
                failed = true;
            };
        }
        if (stage == .store) {
            try std.testing.expectEqual(@as(usize, 1), destination.puts);
            try std.testing.expectEqual(ObjectKind.xorb, destination.last_attempted_kind.?);
            try std.testing.expectEqual(@as(u32, 0), packing.writer.count());
        }
    }
    if (stage != .store)
        try std.testing.expectEqual(
            fail_at != null and fail_at.? == tracker.allocation_count,
            failed,
        );
    if (tracker.duplicate_frees != 0) return error.PublisherDuplicateFree;
    if (tracker.invalid_frees != 0) return error.PublisherInvalidFree;
    if (tracker.outstanding() != 0) return error.PublisherOutstandingAllocation;
    return .{
        .failed = failed,
        .allocations = tracker.allocation_count,
        .store_allocations = destination.put_allocation_count,
    };
}

fn testPublisherMetadataFailureAfterStore(offset: usize) !void {
    const baseline = try testPublisherFailure(.metadata, null);
    const store_allocations = baseline.store_allocations orelse return error.TestNeverReachedXorbStore;
    const fail_at = store_allocations + offset;
    const result = try testPublisherFailure(.metadata, fail_at);
    try std.testing.expect(result.failed);
    try std.testing.expectEqual(fail_at, result.allocations);
}

fn testRingFailure(fail_at: ?usize) !usize {
    const support = @import("test_support");
    const Context = struct {
        fn query(_: *anyopaque, _: []const hashing.Node) !?dedup.Run {
            return null;
        }
    };
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator, .fail_at = fail_at };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = std.testing.allocator };
    defer destination.deinit();
    var dummy: u8 = 0;
    var failed = false;
    _ = blk: {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{
            .compression = .none,
            .dedup_source = .{ .context = &dummy, .query_fn = Context.query },
        });
        defer publisher.deinit();
        for (0..100) |index| {
            publisher.queueChunk(.{
                .data = "x",
                .hash = support.syntheticHash(1, index),
            }, false) catch |err| {
                try std.testing.expectEqual(error.OutOfMemory, err);
                failed = true;
                break :blk;
            };
        }
        _ = support.publishFile(&packing, &publisher) catch |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            failed = true;
        };
    };
    try std.testing.expectEqual(fail_at != null, failed);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    return tracker.allocation_count;
}

fn testBatchFailure(fail_at: ?usize) !usize {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator, .fail_at = fail_at };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = std.testing.allocator };
    defer destination.deinit();
    const Batch = struct {
        fn run(packing: *Packing) !void {
            for ([_][]const u8{ "AAA", "BBB" }) |input| {
                var publisher = try packing.begin(.{ .compression = .none });
                defer publisher.deinit();
                try publisher.write(input);
                _ = try packing.endFile(&publisher);
                try packing.seal();
            }
            try packing.publish();
        }
    };
    {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        if (fail_at != null) {
            try std.testing.expectError(error.OutOfMemory, Batch.run(&packing));
        } else {
            try Batch.run(&packing);
            try std.testing.expectEqual(@as(usize, 1), destination.count(.shard));
        }
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    return tracker.allocation_count;
}

test "XorbWriter rollback after a mid-file flush keeps committed chunks" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var writer = XorbWriter.init(allocator, destination.store(), .none);
    defer writer.deinit();
    const first = chunker.Chunk{ .data = "shared", .hash = hashing.data("shared") };
    try writer.add(first);
    try writer.mark();
    _ = try writer.flush();
    try std.testing.expect(writer.carries_committed);
    const second = chunker.Chunk{ .data = "later", .hash = hashing.data("later") };
    try writer.add(second);
    try std.testing.expectEqual(@as(u32, 1), writer.count());

    try writer.rollback();
    try std.testing.expectEqual(@as(u32, 0), writer.count());
    try std.testing.expectEqual(@as(u64, 0), writer.rawSize());
    try std.testing.expectEqual(@as(usize, 1), writer.xorbs.items.len);
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
}

test "XorbWriter discardBuffered keeps stored Xorbs for reuse" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var writer = XorbWriter.init(allocator, destination.store(), .none);
    defer writer.deinit();
    try writer.mark();
    try writer.add(.{ .data = "abandoned", .hash = hashing.data("abandoned") });
    _ = try writer.flush();
    try writer.add(.{ .data = "later", .hash = hashing.data("later") });

    try writer.discardBuffered();
    try std.testing.expectEqual(@as(u32, 0), writer.count());
    try std.testing.expectEqual(@as(u64, 0), writer.rawSize());
    try std.testing.expectEqual(@as(usize, 1), writer.xorbs.items.len);
    try std.testing.expectEqual(@as(usize, 1), destination.count(.xorb));
}

test "Publisher flushes a shared Xorb that already exceeds its chunk limit" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var writer = XorbWriter.init(allocator, destination.store(), .none);
    defer writer.deinit();
    for (0..10) |index| {
        const data = try std.fmt.allocPrint(allocator, "chunk {d}", .{index});
        defer allocator.free(data);
        try writer.add(.{ .data = data, .hash = hashing.data(data) });
    }
    var publisher = try Publisher.init(allocator, &writer, .{
        .compression = .none,
        .max_xorb_chunks = 4,
    });
    defer publisher.deinit();
    try publisher.write("overflow");
    var plan = try publisher.finishPlan();
    defer plan.deinit(allocator);
    try std.testing.expectEqual(@as(u32, 1), writer.count());
    try std.testing.expectEqual(@as(usize, 1), writer.xorbs.items.len);
    try std.testing.expectEqual(@as(usize, 10), writer.xorbs.items[0].chunks.len);
}

test "accepting an old file again cannot release the current writer" {
    var packing = Packing.init(std.testing.allocator, noStore(), noStore(), .none);
    defer packing.deinit();
    var first = try packing.begin(.{});
    defer first.deinit();
    try first.write("first");
    _ = try packing.endFile(&first);

    var next = try packing.begin(.{});
    defer next.deinit();
    try next.writeLast("second");
    try first.acceptPlan();
    first.abort();
    try std.testing.expectError(error.ActivePublisher, packing.begin(.{}));
    next.abort();
    try std.testing.expectEqual(1, packing.writer.count());
}

test "BatchPublisher rejects appends after completion" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var batch = BatchPublisher.init(allocator, destination.store());
    defer batch.deinit();
    try batch.finish(&.{});

    const segments = try allocator.alloc(shard.Segment, 1);
    segments[0] = .{
        .xorb_hash = hashing.data("xorb"),
        .unpacked_segment_bytes = 0,
        .chunk_index_start = 0,
        .chunk_index_end = 0,
    };
    var plan = Plan{
        .file = .{
            .hash = hashing.data("file"),
            .segments = segments,
        },
    };
    defer plan.deinit(allocator);
    try std.testing.expectError(error.AlreadyFinished, batch.append(&plan));
    try std.testing.expectEqual(@as(usize, 1), plan.file.segments.len);
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

test "BatchPublisher allocation failures preserve ownership and clean up" {
    const allocations = try testBatchFailure(null);
    for (0..allocations) |fail_at| _ = try testBatchFailure(fail_at);
}

test "Publisher ring allocation failures are clean" {
    const allocations = try testRingFailure(null);
    for (0..allocations) |fail_at| _ = try testRingFailure(fail_at);
}

test "Publisher streaming serialization allocation failures are clean" {
    const baseline = try testPublisherFailure(.chunk, null);
    try std.testing.expect(!baseline.failed);
    for (0..baseline.allocations) |fail_at| {
        const result = try testPublisherFailure(.chunk, fail_at);
        try std.testing.expect(result.failed);
    }
}

test "Publisher metadata list append failure after xorb store is clean" {
    try testPublisherMetadataFailureAfterStore(0);
}

test "Publisher xorb metadata append failure after xorb store is clean" {
    try testPublisherMetadataFailureAfterStore(1);
}

test "Publisher deinit is clean after an immediate store failure" {
    const result = try testPublisherFailure(.store, null);
    try std.testing.expect(result.failed);
}

const ReuseAllocationFailure = enum { segment, verification };

fn exerciseReuseAllocationFailure(comptime failure: ReuseAllocationFailure) !void {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = std.testing.allocator };
    defer destination.deinit();
    {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{});
        defer publisher.deinit();
        const a_hash = hashing.data("xorb A");
        const b_hash = hashing.data("xorb B");
        const a_nodes = [_]hashing.Node{.{ .hash = hashing.data("A0"), .size = 3 }};
        const b_nodes = [_]hashing.Node{
            .{ .hash = hashing.data("B0"), .size = 3 },
            .{ .hash = hashing.data("B1"), .size = 3 },
        };
        try publisher.segments.ensureTotalCapacityPrecise(tracker.allocator(), 4);
        try publisher.checks.ensureTotalCapacityPrecise(tracker.allocator(), 4);
        try publisher.reuse(.{ .xorb_hash = a_hash, .chunk_index_start = 0, .nodes = &a_nodes });
        while (publisher.segments.items.len < publisher.segments.capacity) {
            try publisher.reuse(.{ .xorb_hash = a_hash, .chunk_index_start = 0, .nodes = &a_nodes });
        }
        try std.testing.expectEqual(publisher.segments.items.len, publisher.checks.items.len);
        try std.testing.expectEqual(publisher.segments.capacity, publisher.checks.capacity);
        if (failure == .verification) {
            try publisher.segments.ensureTotalCapacityPrecise(
                tracker.allocator(),
                publisher.segments.items.len + 1,
            );
        }
        const segment_count = publisher.segments.items.len;

        tracker.fail_at = tracker.allocation_count;
        try std.testing.expectError(error.OutOfMemory, publisher.reuse(.{ .xorb_hash = b_hash, .chunk_index_start = 1, .nodes = b_nodes[1..] }));
        tracker.fail_at = null;
        try publisher.reuse(.{ .xorb_hash = b_hash, .chunk_index_start = 1, .nodes = b_nodes[1..] });

        _ = try packing.endFile(&publisher);
        try packing.seal();
        const plan = packing.batch.plans.keys()[0];
        try std.testing.expectEqual(segment_count + 1, plan.file.segments.len);
        try std.testing.expectEqual(plan.file.segments.len, plan.file.verification.len);
        for (
            plan.file.segments[0..segment_count],
            plan.file.verification[0..segment_count],
        ) |segment, check| {
            try std.testing.expectEqual(a_hash, segment.xorb_hash);
            try std.testing.expectEqual(@as(u32, 0), segment.chunk_index_start);
            try std.testing.expectEqual(@as(u32, 1), segment.chunk_index_end);
            try std.testing.expectEqual(@as(u32, 3), segment.unpacked_segment_bytes);
            try std.testing.expectEqual(hashing.verificationNodes(&a_nodes), check);
        }
        const segment = plan.file.segments[segment_count];
        try std.testing.expectEqual(b_hash, segment.xorb_hash);
        try std.testing.expectEqual(@as(u32, 1), segment.chunk_index_start);
        try std.testing.expectEqual(@as(u32, 2), segment.chunk_index_end);
        try std.testing.expectEqual(@as(u32, 3), segment.unpacked_segment_bytes);
        try std.testing.expectEqual(
            hashing.verificationNodes(b_nodes[1..]),
            plan.file.verification[segment_count],
        );
        try std.testing.expectEqual(@as(u64, @intCast(segment_count + 1)) * 3, plan.size);
        try std.testing.expectEqual(@as(usize, 0), packing.writer.xorbs.items.len);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "reuse segment reservation failure preserves the active Xorb" {
    try exerciseReuseAllocationFailure(.segment);
}

test "reuse verification reservation failure preserves the active Xorb" {
    try exerciseReuseAllocationFailure(.verification);
}

test "reuse preflights a fresh segment before flushing pending input" {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = std.testing.allocator };
    defer destination.deinit();
    {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{});
        defer publisher.deinit();
        const object_hash = hashing.data("existing xorb");
        const node = hashing.Node{ .hash = hashing.data("AAA"), .size = 3 };
        try publisher.segments.ensureTotalCapacityPrecise(tracker.allocator(), 1);
        try publisher.checks.ensureTotalCapacityPrecise(tracker.allocator(), 1);
        try publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 0, .nodes = &.{node} });
        try publisher.write("BBB");

        tracker.fail_at = tracker.allocation_count;
        try std.testing.expectError(error.OutOfMemory, publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 1, .nodes = &.{node} }));
        tracker.fail_at = null;
        try publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 1, .nodes = &.{node} });

        var plan = try publisher.finishPlan();
        defer plan.deinit(tracker.allocator());
        try std.testing.expectEqual(@as(usize, 3), plan.file.segments.len);
        try std.testing.expectEqual(object_hash, plan.file.segments[0].xorb_hash);
        try std.testing.expectEqual(@as(u32, 0), plan.file.segments[0].chunk_index_start);
        try std.testing.expectEqual(@as(u32, 1), plan.file.segments[0].chunk_index_end);
        try std.testing.expectEqual(object_hash, plan.file.segments[2].xorb_hash);
        try std.testing.expectEqual(@as(u32, 1), plan.file.segments[2].chunk_index_start);
        try std.testing.expectEqual(@as(u32, 2), plan.file.segments[2].chunk_index_end);
        try std.testing.expectEqual(hashing.verificationNodes(&.{node}), plan.file.verification[0]);
        try std.testing.expectEqual(hashing.verificationNodes(&.{node}), plan.file.verification[2]);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "continued reuse rejects segment byte overflow without mutation" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{ .compression = .none });
    defer publisher.deinit();
    const object_hash = hashing.data("existing xorb");
    const chunk_size = 128 * 1024;
    const node_count = std.math.maxInt(u32) / chunk_size;
    for (0..node_count) |index| {
        const node = hashing.Node{
            .hash = support.syntheticHash(7, index),
            .size = chunk_size,
        };
        try publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = @intCast(index), .nodes = &.{node} });
    }
    const extra = hashing.Node{
        .hash = support.syntheticHash(7, node_count),
        .size = chunk_size,
    };
    try std.testing.expectError(error.InvalidDedupMatch, publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = node_count, .nodes = &.{extra} }));

    var plan = try publisher.finishPlan();
    defer plan.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 1), plan.file.segments.len);
    try std.testing.expectEqual(
        node_count * chunk_size,
        plan.file.segments[0].unpacked_segment_bytes,
    );
    try std.testing.expectEqual(node_count, plan.file.segments[0].chunk_index_end);
    try std.testing.expectEqual(@as(u64, node_count) * chunk_size, plan.size);
}

test "reuse preflight preserves a fragmented dedup hit on segment overflow" {
    const a = std.testing.allocator;
    var destination = @import("test_support").MemoryStore{ .allocator = a };
    defer destination.deinit();
    const id = hashing.data("stored");
    const hash = hashing.data("ab");
    var index = dedup.SessionIndex.init(a);
    defer index.deinit();
    try index.addXorb(.{
        .hash = id,
        .chunks = &.{
            .{ .hash = hash, .size = 2 },
            .{ .hash = hashing.data("cd"), .size = 2 },
        },
        .raw_size = 4,
        .serialized_size = 0,
    });
    var fixed = try chunker.Fixed.init(2);
    var packing = destination.packing(a);
    defer packing.deinit();
    var p = try packing.begin(.{
        .strategy = fixed.strategy(),
        .dedup_source = index.source(),
    });
    defer p.deinit();
    try p.write("a");
    try p.write("b");
    try p.writePrepared(&.{}); // Resolve the dedup hit without advancing the chunker.
    try std.testing.expect(p.chunker.returned_pending);
    try std.testing.expectEqual(0, p.pending_len);

    // The run fits in u32 on its own, but not after the two reused bytes.
    const extra = try a.alloc(hashing.Node, 1 + std.math.maxInt(u32) / constants.max_chunk_size);
    defer a.free(extra);
    @memset(extra, .{ .hash = hash, .size = constants.max_chunk_size });
    extra[0].size -= 1;
    try std.testing.expectError(error.InvalidDedupMatch, p.reuse(.{ .xorb_hash = id, .chunk_index_start = 1, .nodes = extra }));
    try std.testing.expect(p.state == .open);
    try std.testing.expect(p.chunker.returned_pending);
    try p.reuse(.{
        .xorb_hash = id,
        .chunk_index_start = 1,
        .nodes = &.{.{ .hash = hashing.data("cd"), .size = 2 }},
    });
    try std.testing.expectEqual(4, p.size);
    try std.testing.expectEqual(1, p.segments.items.len);
}

test "reuse rejects file size overflow without mutation" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{ .compression = .none });
    defer publisher.deinit();
    const object_hash = hashing.data("existing xorb");
    const node = hashing.Node{ .hash = hashing.data("AAA"), .size = 3 };
    try publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 0, .nodes = &.{node} });
    publisher.size = std.math.maxInt(u64) - 2;
    const before = publisher.segments.items[0];

    try std.testing.expectError(error.FileTooLarge, publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 1, .nodes = &.{node} }));
    try std.testing.expectEqual(std.math.maxInt(u64) - 2, publisher.size);
    try std.testing.expectEqual(@as(usize, 1), publisher.segments.items.len);
    try std.testing.expectEqual(before, publisher.segments.items[0]);
}

fn checkReusePendingOverflow(
    publisher: *Publisher,
    destination: *const @import("test_support").MemoryStore,
) !void {
    publisher.size = std.math.maxInt(u64) - 4;
    const size_before = publisher.size;
    const puts_before = destination.puts;
    const segment_count_before = publisher.segments.items.len;
    const pending_len_before = publisher.pending_len;
    const pending_head_before = publisher.pending_head;
    const returned_before = publisher.chunker.returned_pending;
    const buffered_before = try std.testing.allocator.dupe(u8, publisher.chunker.pending.items);
    defer std.testing.allocator.free(buffered_before);
    const queued_before = try std.testing.allocator.alloc([]u8, pending_len_before);
    var initialized: usize = 0;
    defer {
        for (queued_before[0..initialized]) |bytes| std.testing.allocator.free(bytes);
        std.testing.allocator.free(queued_before);
    }
    for (queued_before, 0..) |*copy, index| {
        const chunk = publisher.pendingChunk(index);
        copy.* = try std.testing.allocator.dupe(u8, chunk.data);
        initialized += 1;
    }
    const node = hashing.Node{ .hash = hashing.data("abc"), .size = 3 };

    try std.testing.expectError(error.FileTooLarge, publisher.reuse(.{
        .xorb_hash = hashing.data("existing xorb"),
        .chunk_index_start = 0,
        .nodes = &.{node},
    }));
    try std.testing.expectEqual(size_before, publisher.size);
    try std.testing.expectEqual(puts_before, destination.puts);
    try std.testing.expectEqual(segment_count_before, publisher.segments.items.len);
    try std.testing.expectEqual(pending_len_before, publisher.pending_len);
    try std.testing.expectEqual(pending_head_before, publisher.pending_head);
    try std.testing.expectEqual(returned_before, publisher.chunker.returned_pending);
    try std.testing.expectEqualSlices(u8, buffered_before, publisher.chunker.pending.items);
    try std.testing.expect(publisher.has_complete_sha256);
    for (queued_before, 0..) |expected, index| {
        const chunk = publisher.pendingChunk(index);
        try std.testing.expectEqualSlices(u8, expected, chunk.data);
    }
}

test "prepared chunks cannot overtake a partial stream write" {
    const a = std.testing.allocator;
    var destination = @import("test_support").MemoryStore{ .allocator = a };
    defer destination.deinit();
    var packing = destination.packing(a);
    defer packing.deinit();
    var publisher = try packing.begin(.{});
    defer publisher.deinit();
    try publisher.write("ab");
    try std.testing.expectError(error.InvalidChunkBoundary, publisher.writePrepared(&.{
        .{ .data = "cd", .hash = hashing.data("cd") },
    }));
    try publisher.write("cd");
    const actual = try packing.endFile(&publisher);
    var whole = try packing.begin(.{});
    defer whole.deinit();
    try whole.writeLast("abcd");
    try std.testing.expectEqual(try packing.endFile(&whole), actual);
}

test "reuse preflight preserves a short buffered tail" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{
        .compression = .none,
        .max_xorb_size = 3,
    });
    defer publisher.deinit();
    try publisher.write("abc");
    try std.testing.expectEqualStrings("abc", publisher.chunker.pending.items);
    try checkReusePendingOverflow(&publisher, &destination);
}

test "reuse preflight excludes an already counted returned chunk view" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{
        .compression = .none,
        .max_xorb_size = 256 * 1024,
    });
    defer publisher.deinit();
    const block = @as([128 * 1024]u8, @splat('x'));
    try publisher.write(block[0 .. block.len - 1]);
    try publisher.write(block[block.len - 1 ..]);
    try std.testing.expect(publisher.chunker.returned_pending);
    try std.testing.expectEqual(block.len, publisher.chunker.pending.items.len);
    try std.testing.expectEqual(@as(u64, block.len), publisher.size);
    publisher.size = std.math.maxInt(u64) - 4;
    const node = hashing.Node{ .hash = hashing.data("abc"), .size = 3 };
    try publisher.reuse(.{
        .xorb_hash = hashing.data("existing xorb"),
        .chunk_index_start = 0,
        .nodes = &.{node},
    });
    try std.testing.expectEqual(std.math.maxInt(u64) - 1, publisher.size);
    try std.testing.expect(!publisher.has_complete_sha256);
    try std.testing.expect(!publisher.chunker.returned_pending);
    try std.testing.expectEqual(@as(usize, 0), publisher.chunker.pending.items.len);
    var plan = try publisher.finishPlan();
    defer plan.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 2), plan.file.segments.len);
    try std.testing.expectEqual(@as(u32, block.len), plan.file.segments[0].unpacked_segment_bytes);
    try std.testing.expectEqual(@as(u32, 3), plan.file.segments[1].unpacked_segment_bytes);
}

test "reuse preflight preserves pending dedup chunks" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    const Context = struct {
        fn query(_: *anyopaque, _: []const hashing.Node) !?dedup.Run {
            return null;
        }
    };
    var dummy: u8 = 0;
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{
        .compression = .none,
        .max_xorb_size = 3,
        .dedup_source = .{ .context = &dummy, .query_fn = Context.query },
    });
    defer publisher.deinit();
    const block = @as([128 * 1024]u8, @splat('x'));
    try publisher.write(&block);
    try std.testing.expectEqual(@as(usize, 1), publisher.pending_len);
    try std.testing.expectEqualSlices(
        u8,
        &block,
        publisher.pendingChunk(0).data,
    );
    try checkReusePendingOverflow(&publisher, &destination);
}

test "Publisher write-time xorb flush failure has clean ownership" {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer tracker.deinit();
    var destination = support.MemoryStore{
        .allocator = std.testing.allocator,
        .fail_on_put = 0,
    };
    defer destination.deinit();
    const one_chunk = blk: {
        const input = @as([128 * 1024]u8, @splat('x'));
        const chunks = try chunker.chunkBuffer(std.testing.allocator, &input);
        defer std.testing.allocator.free(chunks);
        try std.testing.expectEqual(@as(usize, 1), chunks.len);
        break :blk chunks[0].data;
    };
    var packing = destination.packing(tracker.allocator());
    var publisher = try packing.begin(.{
        .compression = .none,
        .max_xorb_size = @intCast(one_chunk.len),
    });
    try std.testing.expectError(error.InjectedStoreFailure, publisher.write(one_chunk));
    try std.testing.expectEqual(@as(usize, 1), destination.puts);
    try std.testing.expectEqual(ObjectKind.xorb, destination.last_attempted_kind.?);
    publisher.deinit();
    packing.deinit();
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "Publisher rejects every operation after a failed write" {
    const support = @import("test_support");
    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = std.testing.allocator };
    defer destination.deinit();
    {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{});
        defer publisher.deinit();
        tracker.fail_at = tracker.allocation_count;
        try std.testing.expectError(error.OutOfMemory, publisher.write("AAA"));
        tracker.fail_at = null;
        try std.testing.expectError(error.WriteFailed, publisher.write("AAA"));
        const node = hashing.Node{ .hash = hashing.data("AAA"), .size = 3 };
        try std.testing.expectError(error.WriteFailed, publisher.reuse(.{ .xorb_hash = hashing.data("existing"), .chunk_index_start = 0, .nodes = &.{node} }));
        try std.testing.expectError(error.WriteFailed, publisher.finishPlan());
        try std.testing.expectError(error.WriteFailed, publisher.acceptPlan());
        try std.testing.expectEqual(@as(usize, 0), destination.puts);
    }
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "writes after reuse skip whole-file SHA-256 and honor the chunk strategy" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var fixed = try chunker.Fixed.init(3);
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{ .strategy = fixed.strategy() });
    defer publisher.deinit();

    const nodes = [_]hashing.Node{
        .{ .hash = hashing.data("AAA"), .size = 3 },
        .{ .hash = hashing.data("BBB"), .size = 3 },
        .{ .hash = hashing.data("CCC"), .size = 3 },
    };
    try publisher.write("AAA");
    try publisher.reuse(.{
        .xorb_hash = hashing.data("existing xorb"),
        .chunk_index_start = 0,
        .nodes = nodes[1..2],
    });
    const prefix_hash = publisher.file_sha256.peek();
    try publisher.write("C");
    try publisher.writeLast("CC");
    try std.testing.expectEqual(prefix_hash, publisher.file_sha256.peek());

    var plan = try publisher.finishPlan();
    defer plan.deinit(allocator);
    try std.testing.expectEqual(try hashing.file(allocator, &nodes), plan.file.hash);
    try std.testing.expect(plan.file.sha256 == null);
}

test "direct reuse flushes pending input before the reused segment" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const nodes = [_]hashing.Node{.{ .hash = hashing.data("AAA"), .size = 3 }};
    const file_hash = try hashing.file(allocator, &.{
        .{ .hash = hashing.data("BBB"), .size = 3 },
        nodes[0],
    });
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{ .compression = .none });
    defer publisher.deinit();
    try publisher.write("BBB");
    try publisher.reuse(.{
        .xorb_hash = hashing.data("existing xorb"),
        .chunk_index_start = 0,
        .nodes = &nodes,
    });
    _ = try packing.endFile(&publisher);
    try packing.seal();
    const plan = packing.batch.plans.keys()[0];
    try std.testing.expectEqual(file_hash, plan.file.hash);
    try std.testing.expectEqual(@as(usize, 2), plan.file.segments.len);
    try std.testing.expectEqual(@as(u64, 6), plan.size);
    try std.testing.expectEqual(@as(usize, 1), packing.writer.xorbs.items.len);
    try std.testing.expectEqual(hashing.data("BBB"), packing.writer.xorbs.items[0].chunks[0].hash);
    try std.testing.expectEqual(@as(u32, 3), packing.writer.xorbs.items[0].chunks[0].size);
}

test "adjacent reuse ranges continue from a nonzero chunk offset" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{ .compression = .none });
    defer publisher.deinit();
    const object_hash = hashing.data("existing xorb");
    const nodes = [_]hashing.Node{
        .{ .hash = hashing.data("CCC"), .size = 3 },
        .{ .hash = hashing.data("BBB"), .size = 3 },
    };
    try publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 2, .nodes = nodes[0..1] });
    try publisher.reuse(.{ .xorb_hash = object_hash, .chunk_index_start = 3, .nodes = nodes[1..2] });
    var plan = try publisher.finishPlan();
    defer plan.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 1), plan.file.segments.len);
    try std.testing.expectEqual(@as(u32, 2), plan.file.segments[0].chunk_index_start);
    try std.testing.expectEqual(@as(u32, 4), plan.file.segments[0].chunk_index_end);
    try std.testing.expectEqual(@as(u32, 6), plan.file.segments[0].unpacked_segment_bytes);
    try std.testing.expectEqual(hashing.verificationNodes(&nodes), plan.file.verification[0]);
}

test "Publisher releases BG4 scratch after multiple successful xorbs" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    var tracker: support.TrackingAllocator = .{ .backing = allocator };
    defer tracker.deinit();
    var destination: support.MemoryStore = .{ .allocator = allocator };
    defer destination.deinit();
    var data: [400_000]u8 = undefined;
    for (&data, 0..) |*byte, index| byte.* = @truncate(index *% 31 +% index / 97);

    _ = {
        var packing = destination.packing(tracker.allocator());
        defer packing.deinit();
        var publisher = try packing.begin(.{
            .compression = .bg4_lz4,
            .max_xorb_size = 128 * 1024,
        });
        defer publisher.deinit();
        try publisher.write(&data);
        const result = try support.publishFile(&packing, &publisher);
        try std.testing.expect(result.xorb_count > 1);
        try std.testing.expect(destination.count(.xorb) > 1);
    };
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
}

test "Publisher borrows chunk input only while compressing" {
    const allocator = std.testing.allocator;
    const input = @as([128 * 1024]u8, @splat('x'));
    const chunks = try chunker.chunkBuffer(allocator, &input);
    defer allocator.free(chunks);
    try std.testing.expectEqual(@as(usize, 1), chunks.len);
    var expected = try xorb.serialize(allocator, &.{.{
        .data = chunks[0].data,
        .hash = chunks[0].hash,
    }}, .none);
    defer expected.deinit(allocator);

    var destination = @import("test_support").MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var packing = destination.packing(allocator);
    defer packing.deinit();
    var publisher = try packing.begin(.{
        .compression = .none,
        .max_xorb_size = chunks[0].data.len,
    });
    defer publisher.deinit();
    const scratch = try allocator.dupe(u8, chunks[0].data);
    defer allocator.free(scratch);
    try publisher.write(scratch);
    @memset(scratch, 0);
    _ = try packing.endFile(&publisher);
    try packing.seal();
    for (destination.objects.items) |object| {
        if (object.kind == .xorb) {
            try std.testing.expectEqualSlices(u8, expected.bytes, object.data);
            return;
        }
    }
    return error.TestMissingPublishedXorb;
}

test "oversized shard publication uses the package allocator" {
    const support = @import("test_support");
    const files = [_]shard.File{
        .{ .hash = support.syntheticHash(0, 0), .segments = &.{} },
        .{ .hash = support.syntheticHash(0, 1), .segments = &.{} },
    };
    const chunk = hashing.Node{
        .hash = support.syntheticHash(1, 0),
        .size = 1,
    };
    const objects = [_]shard.Xorb{
        .{
            .hash = support.syntheticHash(2, 0),
            .chunks = &.{chunk},
            .raw_size = 1,
            .serialized_size = 9,
        },
        .{
            .hash = support.syntheticHash(2, 1),
            .chunks = &.{chunk},
            .raw_size = 1,
            .serialized_size = 9,
        },
    };
    const bytes = try shard.serialize(std.testing.allocator, &files, &objects);
    defer std.testing.allocator.free(bytes);

    var tracker = support.TrackingAllocator{ .backing = std.testing.allocator };
    defer tracker.deinit();
    var destination = support.MemoryStore{ .allocator = std.testing.allocator };
    defer destination.deinit();
    try publishShardLimited(tracker.allocator(), bytes, 2, destination.store(), 240);
    try std.testing.expect(tracker.allocation_count != 0);
    try std.testing.expectEqual(@as(usize, 3), destination.count(.shard));
    try std.testing.expectEqual(@as(usize, 0), tracker.duplicate_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.invalid_frees);
    try std.testing.expectEqual(@as(usize, 0), tracker.outstanding());
}

test "record-based splitting matches serialized shards and preflights the last record" {
    const a = std.testing.allocator;
    const MemoryStore = @import("test_support").MemoryStore;
    const h = hashing.data("A");
    const chunks = [_]hashing.Node{.{ .hash = h, .size = 1 }};
    const first = shard.Xorb{ .hash = h, .chunks = &chunks, .raw_size = 1, .serialized_size = 9 };
    var second = first;
    second.hash = hashing.data("B");
    var objects = [_]*const shard.Xorb{ &second, &first, &second };
    const term = [_]shard.Segment{.{ .xorb_hash = h, .chunk_index_start = 0, .chunk_index_end = 1, .unpacked_segment_bytes = 1 }};
    var files = [_]shard.File{ .{ .hash = second.hash, .segments = &term }, .{ .hash = h, .segments = &term } };
    const bytes = try shard.serialize(a, &files, &.{ second, first, second });
    defer a.free(bytes);
    const limit = empty_shard_size + 2 * shard.entry_size;
    var expected = MemoryStore{ .allocator = a };
    defer expected.deinit();
    try publishShardLimited(a, bytes, 2, expected.store(), limit);
    var actual = MemoryStore{ .allocator = a };
    defer actual.deinit();
    var it: Shards = .{ .files = &files, .objects = &objects, .raw_size = 2 };
    try it.prepare(limit);
    try it.write(a, actual.store());
    try std.testing.expectEqual(@as(usize, 4), actual.objects.items.len);
    for (expected.objects.items, actual.objects.items, 0..) |left, right, i| {
        try std.testing.expectEqual(@as(u64, @intFromBool(i >= 2)), left.raw_size);
        try std.testing.expectEqualSlices(u8, left.data, right.data);
        try std.testing.expectEqual(left.raw_size, right.raw_size);
    }
    files[1].sha256 = h;
    try std.testing.expectError(error.ShardTooLarge, it.prepare(limit));
    files[1].sha256 = null;
    files[1].verification = &.{ h, h };
    try std.testing.expectError(error.InvalidCounts, it.prepare(limit));
}

test "a batch cannot resolve two independent writers' outstanding file terms" {
    const gpa = std.testing.allocator;
    var left = Packing.init(gpa, noStore(), noStore(), .none);
    defer left.deinit();
    var right = Packing.init(gpa, noStore(), noStore(), .none);
    defer right.deinit();
    var a = try left.begin(.{});
    defer a.deinit();
    var b = try right.begin(.{});
    defer b.deinit();
    try a.write("alpha");
    try b.write("bravo");
    try std.testing.expectError(error.WrongWriter, left.endFile(&b));
    _ = try left.endFile(&a);
    var second = try b.finishPlan();
    defer second.deinit(gpa);
    try std.testing.expectError(error.WrongWriter, left.batch.append(&second));
    try right.batch.append(&second);
    try b.acceptPlan();
    try left.seal();
    try std.testing.expectEqual(
        hashing.zero,
        right.batch.plans.keys()[0].file.segments[0].xorb_hash,
    );
    try right.seal();
    try std.testing.expect(!hashing.eql(
        left.writer.xorbs.items[0].hash,
        right.writer.xorbs.items[0].hash,
    ));
    try std.testing.expectEqual(
        right.writer.xorbs.items[0].hash,
        right.batch.plans.keys()[0].file.segments[0].xorb_hash,
    );
}

test "a shard whose wire records fit is published with its original lookup tables" {
    const a = std.testing.allocator;
    const h = hashing.data("x");
    const bytes = try shard.serialize(a, &.{.{
        .hash = h,
        .segments = &.{.{ .xorb_hash = h, .unpacked_segment_bytes = 1, .chunk_index_start = 0, .chunk_index_end = 1 }},
    }}, &.{.{
        .hash = h,
        .chunks = &.{.{ .hash = h, .size = 1 }},
        .raw_size = 1,
        .serialized_size = 9,
    }});
    defer a.free(bytes);
    var destination = @import("test_support").MemoryStore{ .allocator = a };
    defer destination.deinit();
    try publishShardLimited(a, bytes, 1, destination.store(), try wireShardSize(bytes));
    try std.testing.expectEqual(@as(usize, 1), destination.objects.items.len);
    try std.testing.expectEqualSlices(u8, bytes, destination.objects.items[0].data);
}

test "batch reuse borrows the new bytes and checks the middle of a candidate" {
    const a = std.testing.allocator;
    const src = try a.alloc(u8, 512 * 1024);
    defer a.free(src);
    var rng = std.Random.DefaultPrng.init(16);
    rng.random().bytes(src);
    const dup = try a.dupe(u8, src);
    defer a.free(dup);
    var old: chunker.Batch = undefined;
    var new: chunker.Batch = undefined;
    const prev = old.collect(.{ .io = std.testing.io }, src);
    const hit = Publisher.collectNext(&new, .{ .io = std.testing.io }, dup, prev, true);
    try std.testing.expectEqual(prev.len, hit.len);
    try std.testing.expectEqual(dup.ptr, hit[0].data.ptr);
    for (prev, hit) |x, y| try std.testing.expectEqual(x.hash, y.hash);
    const last = prev[prev.len - 1];
    const tile = last.data;
    const copies = try a.alloc(u8, 3 * tile.len);
    defer a.free(copies);
    for (0..3) |i| @memcpy(copies[i * tile.len ..][0..tile.len], tile);
    copies[2 * tile.len + tile.len / 2] ^= 1;
    const run = Publisher.collectNext(&new, .{ .io = std.testing.io }, copies, prev, true);
    try std.testing.expectEqual(2, run.len);
    try std.testing.expectEqual(copies[tile.len..].ptr, run[1].data.ptr);
    try std.testing.expectEqual(last.hash, run[1].hash);

    dup[prev[0].data.len / 2] ^= 1;
    const fresh = Publisher.collectNext(&new, .{ .io = std.testing.io }, dup, prev, true);
    for (fresh) |c| try std.testing.expectEqual(hashing.data(c.data), c.hash);
}

test "late shard reuse compacts encoded frames and preserves pending references" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const remote = &@as([2560]u8, @splat('k'));
    var obj = try xorb.serialize(a, &.{.{ .hash = hashing.data(remote), .data = remote }}, .none);
    defer obj.deinit(a);
    var index = dedup.ShardIndex.init(0);
    defer index.deinit(a);
    try std.testing.expect(try index.addOwned(a, try support.makeGlobalDedupShard(a, &obj, hashing.data("key")), 0));
    var store = support.MemoryStore{ .allocator = a };
    defer store.deinit();
    var packing = Packing.init(a, store.store(), store.store(), .lz4);
    defer packing.deinit();
    const before = &@as([1024]u8, @splat('a'));
    const after = &@as([2520]u8, @splat('b'));
    for ([_][]const u8{ before, remote, after }) |data| {
        var file = try packing.begin(.{});
        defer file.deinit();
        try file.write(data);
        _ = try packing.endFile(&file);
    }
    packing.reuseBuffered(&index, 2);
    try std.testing.expectEqual(2, packing.writer.count());
    try std.testing.expectEqual(before.len + after.len, packing.writer.rawSize());
    try std.testing.expectEqual(null, packing.writer.find(hashing.data(remote)));
    try std.testing.expectEqual(1, packing.writer.find(hashing.data(after)).?);
    try packing.writer.rollback();
    try packing.seal();
    try packing.publish();
    try std.testing.expectEqual(1, store.count(.xorb));
    try xorb.verify(a, store.objects.items[0].data);
    var decoded = try xorb.decodeRange(a, store.objects.items[0].data, 0, 2);
    defer decoded.deinit(a);
    try std.testing.expectEqualSlices(u8, before ++ after, decoded.bytes);
    const plans = packing.batch.plans.keys();
    try std.testing.expectEqual(obj.hash, plans[1].file.segments[0].xorb_hash);
    try std.testing.expectEqual(plans[0].file.segments[0].xorb_hash, plans[2].file.segments[0].xorb_hash);
    try std.testing.expectEqual(1, plans[2].file.segments[0].chunk_index_start);
    packing.nextBatch();
    var file = try packing.begin(.{});
    defer file.deinit();
    try file.write(remote);
    _ = try packing.endFile(&file);
    packing.reuseBuffered(&index, 1);
    try std.testing.expectEqual(0, packing.writer.count());
    try packing.seal();
    try packing.publish();
    try std.testing.expectEqual(1, store.count(.xorb));
    try std.testing.expectEqual(2, store.count(.shard));
}

test "parallel grouping preserves mixed frames, open references and shard bytes" {
    const t = std.testing;
    const support = @import("test_support");
    const a = t.allocator;
    var stores: [4]support.MemoryStore = @splat(.{ .allocator = a });
    defer for (&stores) |*s| s.deinit();
    var chunks: [46]chunker.Chunk = undefined;
    const input = try a.alloc(u8, chunks.len * (16384 + chunks.len));
    defer a.free(input);
    for (&stores, 0..) |*s, run| {
        var rng = std.Random.DefaultPrng.init(4356);
        for (&chunks, 0..) |*chunk, i| {
            const bytes = input[i * (16384 + chunks.len) ..][0 .. 16384 + i];
            rng.random().bytes(bytes);
            if (i != 35) {
                for (bytes, 0..) |*v, j| if (j % 2 == 1) {
                    v.* = 0x40;
                };
            }
            chunk.* = .{ .data = bytes, .hash = hashing.data(bytes) };
        }
        chunks[4] = chunks[0];
        var index = dedup.SessionIndex.init(a);
        defer index.deinit();
        var packing = s.packing(a);
        defer packing.deinit();
        var p = try packing.begin(.{
            .compression = .auto,
            .compute = if (run == 0) null else .{ .io = if (run == 2) .failing else t.io, .lanes = 4, .min_bytes = 1 },
            .dedup_source = index.source(),
            .max_xorb_chunks = 37,
        });
        defer p.deinit();
        if (run == 3) {
            // Inline with a probed prefix, then resume batching across a duplicate.
            p.inline_frames = true;
            try p.writeMisses(chunks[0..2]);
            try p.writePrepared(chunks[2..4]);
            try t.expect(p.writer.serializer.scratch != null);
            p.inline_frames = false;
            try p.writePrepared(chunks[4..]);
        } else if (run == 2) {
            // The failing runtime completes every encoder helper inline.
            var overlap: xorb.FrameBatch.Overlap = .{};
            p.frame_overlap = overlap.next(true);
            defer p.frame_overlap = null;
            try p.writePrepared(chunks[0..34]);
            try t.expect(overlap.share_next);
            p.frame_overlap = overlap.next(true);
            try t.expect(overlap.shared);
            try p.writePrepared(chunks[34..]);
        } else try p.writePrepared(&chunks);
        @memset(input, 0);
        _ = try support.publishFile(&packing, &p);
        try t.expectEqual(3, s.objects.items.len);
        for (stores[0].objects.items, s.objects.items) |expected, actual| {
            try t.expectEqual(expected.kind, actual.kind);
            try t.expectEqual(expected.hash, actual.hash);
            try t.expectEqualSlices(u8, expected.data, actual.data);
        }
    }
}

test "parallel grouping rolls back the writer when a full Xorb fails" {
    const t = std.testing;
    var s = @import("test_support").MemoryStore{ .allocator = t.allocator, .fail_on_put = 0 };
    defer s.deinit();
    var packing = s.packing(t.allocator);
    defer packing.deinit();
    var p = try packing.begin(.{
        .compression = .auto,
        .max_xorb_chunks = 2,
        .compute = .{ .io = t.io, .lanes = 2, .min_bytes = 1 },
    });
    defer p.deinit();
    var bytes: [8192]u8 = undefined;
    var rng = std.Random.DefaultPrng.init(17);
    rng.random().bytes(&bytes);
    for (&bytes, 0..) |*v, i| if (i % 2 == 1) {
        v.* = 0x40;
    };
    const chunk = chunker.Chunk{ .data = &bytes, .hash = hashing.data(&bytes) };
    try t.expectError(error.InjectedStoreFailure, p.writeMisses(&.{ chunk, chunk }));
    try t.expectEqual(0, p.writer.count());
}

test "Xorb listeners observe stored and repeated chunks in order without taking bytes twice" {
    const Trace = struct {
        events: [8]u8 = undefined,
        n: usize = 0,

        fn note(raw: *anyopaque, event: u8) void {
            const trace: *@This() = @ptrCast(@alignCast(raw));
            trace.events[trace.n] = event;
            trace.n += 1;
        }
        fn put(raw: *anyopaque, _: Object) !void {
            note(raw, 'p');
        }
        fn take(raw: *anyopaque, obj: Object, a: std.mem.Allocator) !void {
            note(raw, 't');
            a.free(obj.data);
        }
        fn operation(raw: *anyopaque, op: Operation) !OperationDisposition {
            note(raw, if (op == .store) 's' else 'r');
            return .release;
        }
        fn closed(raw: *anyopaque, _: shard.Xorb) !void {
            note(raw, 'c');
        }
        fn flushed(raw: *anyopaque, _: hashing.Hash) !void {
            note(raw, 'f');
        }
    };
    for ([_]bool{ false, true }) |observe| {
        var trace: Trace = .{};
        var w = XorbWriter.init(std.testing.allocator, .{
            .context = &trace,
            .put_fn = Trace.put,
            .take_fn = Trace.take,
        }, .none);
        defer w.deinit();
        if (observe) w.op_listener = .{ .context = &trace, .callback = Trace.operation };
        w.new_xorb_listener = .{ .context = &trace, .callback = Trace.closed };
        w.flush_listener = .{ .context = &trace, .callback = Trace.flushed };
        for (0..2) |_| {
            try w.add(.{ .data = "abc", .hash = hashing.data("abc") });
            _ = try w.flush();
        }
        try std.testing.expectEqualStrings(if (observe) "pscfcrf" else "tcfcf", trace.events[0..trace.n]);
    }
}
