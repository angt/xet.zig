//! Packs files into shared Xorbs. Use `initConcurrent` for bounded storage writes or
//! `init` to dispatch each operation yourself.

const std = @import("std");
const Compute = @import("compute.zig");
const Stats = @import("stats.zig").Stats;
const constants = @import("constants.zig");
const module = @This();
const builtin = @import("builtin");
const chunker = @import("chunker.zig");
const dedup = @import("dedup.zig");
const hashing = @import("hash.zig");
const shard = @import("shard.zig");
const storage = @import("store.zig");
const concurrent = @import("concurrent.zig");

/// Caller identifier for one file in a session
pub const FileId = usize;

/// Options for caller-managed uploads.
pub const Options = struct {
    /// Report deduplication hits through `next`. Set to false to skip notifications
    /// and node copies without changing the published objects.
    report_references: bool = true,
    /// Caller-owned index consulted after the session index. Keep it alive during use.
    dedup_source: ?dedup.Source = null,
    /// Optional runtime for parallel chunking, hashing and frame encoding of large writes.
    compute: ?Compute = null,
};

const Work = union(enum) {
    store: storage.Object,
    reference: struct {
        file_id: FileId,
        xorb_hash: hashing.Hash,
        chunk_index_start: u32,
        nodes: []const hashing.Node,
    },

    fn deinit(self: Work, allocator: std.mem.Allocator) void {
        switch (self) {
            .store => |object| allocator.free(object.data),
            .reference => |ref| allocator.free(ref.nodes),
        }
    }
};

/// An issued storage write or reference to existing chunks. Keep the session alive
/// until the operation is consumed. A failure prevents subsequent publication.
pub const Operation = struct {
    /// A `store` payload must be written before completion. A `reference` only reports
    /// an existing run. Both borrow their data until the operation is consumed.
    work: Work,
    /// Session the operation belongs to
    session: *Session,

    /// Write to the session destination. References need no write.
    /// Consumes the operation even on error.
    pub fn run(self: *Operation) !void {
        if (self.work == .store) {
            self.session.core.packing.batch.destination.put(self.work.store) catch |err| {
                self.fail(err);
                return err;
            };
        }
        self.complete();
    }

    /// Report a successful write and release the payload.
    pub fn complete(self: *Operation) void {
        const session = self.session;
        self.work.deinit(session.core.allocator);
        self.* = undefined;
        const previous = session.in_flight.fetchSub(1, .acq_rel);
        std.debug.assert(previous != 0);
    }

    /// Report the first failure and release the payload.
    pub fn fail(self: *Operation, err: anyerror) void {
        self.session.fail(err);
        self.complete();
    }

    /// Cancel only after the backend has stopped using the payload.
    pub fn cancel(self: *Operation) void {
        self.fail(error.Canceled);
    }

    /// Abandon an operation without a specific error.
    pub fn deinit(self: *Operation) void {
        self.fail(error.OperationFailed);
    }
};

const QueueNode = struct {
    gen: ?u64,
    work: Work,
};

/// Interleaves a completion between the two publication checks in a test
const test_hook = if (builtin.is_test) struct {
    const Hook = struct {
        context: *anyopaque,
        callback: *const fn (context: *anyopaque) void,
    };

    var finish: ?Hook = null;
} else struct {};

/// State shared by HTTP and caller-managed uploads. The adapter supplies the
/// destination and lookup strategy. No HTTP types are needed here.
pub const Core = struct {
    // Only one file can own the writer. Queued work can be withdrawn
    // on rollback. Direct stores can optionally retain file results.
    const State = union(enum) {
        open,
        queued: *Session,
        direct: ?*std.ArrayList(storage.PublishResult),
        closed,
        publishing,
        published,
    };

    allocator: std.mem.Allocator,
    packing: storage.Packing,
    index: dedup.SessionIndex,
    read_buffer: []u8 = &.{},
    writes: ?concurrent.UploadStore = null,
    state: State = .open,
    generation: u64 = 0,
    // Only chunks buffered before the latest index update can benefit.
    recheck: u32 = 0,

    pub fn init(a: std.mem.Allocator, destination: storage.Store, io: ?std.Io) Core {
        return .{
            .allocator = a,
            .packing = .init(a, storage.noStore(), destination, .auto),
            .index = .{ .allocator = a, .global = .{ .io = io } },
        };
    }

    pub fn deinit(self: *Core) void {
        std.debug.assert(self.state != .queued and self.state != .direct);
        if (self.writes) |*writes| writes.deinit();
        self.allocator.free(self.read_buffer);
        self.packing.deinit();
        self.index.deinit();
    }

    pub fn checkOpen(self: *const Core) !void {
        switch (self.state) {
            .open => {},
            .queued, .direct => return error.ActiveFile,
            .closed => return error.InputClosed,
            .publishing, .published => return error.AlreadyFinished,
        }
        if (self.packing.writer.lost) return error.OperationFailed;
    }

    pub fn begin(self: *Core, file: *File, opts: storage.PublisherOptions, stats: ?*Stats, output: State) !void {
        try self.checkOpen();
        // A caller-supplied chunker can reenter the session from reset.
        self.state = output;
        errdefer self.state = .open;
        self.packing.writer.new_xorb_listener = .{ .context = self, .callback = addXorb };
        file.* = .{ .session = self, .point = self.index.checkpoint() };
        try self.packing.beginInto(&file.publisher, opts);
        file.publisher.progress.stats = stats;
    }

    fn release(self: *Core) void {
        self.state = .open;
        self.generation +%= 1;
    }

    fn addXorb(raw: *anyopaque, object: shard.Xorb) !void {
        const self: *Core = @ptrCast(@alignCast(raw));
        try self.index.addXorb(object);
        self.recheck = 0;
    }

    /// Reuse a completed upload's buffer only while packing more data.
    /// The packing writer and queue share the session allocator.
    pub fn enqueue(self: *Core, item: storage.Object, owner: ?std.mem.Allocator) !void {
        const queue = &self.writes.?;
        if (owner != null and (self.state == .direct or self.state == .queued))
            return queue.enqueueXorb(item, &self.packing.writer.serializer.output);
        try queue.enqueue(item, owner);
    }

    fn seal(self: *Core) !void {
        // A failed seal skips the normal drain. Keep the queue alive only
        // when close can retry with the original Xorb still intact.
        self.packing.seal() catch |err| {
            if (self.state == .publishing or self.packing.writer.lost) {
                if (self.writes) |*writes| writes.cancel(err);
            }
            return err;
        };
    }

    /// The caller has either drained manual operations or arranged direct
    /// delivery. Never publish metadata until all data writes have succeeded.
    pub fn publish(self: *Core, final: bool) !void {
        const sealed = self.state == .closed;
        self.state = .publishing;
        if (!sealed) try self.seal();
        if (self.writes) |*writes| writes.finish() catch |err| {
            writes.cancel(err);
            // A closed queue can be drained again, including its first error.
            if (sealed) self.state = .closed;
            return err;
        };
        try self.packing.publish();
        if (!final) self.packing.nextBatch();
        self.state = if (final) .published else .open;
    }
};

/// One producer plans files and calls `next` or `poll`. Workers may complete issued operations
/// concurrently. Keep the session at a stable address while in use.
pub const Session = struct {
    /// One file of this session
    pub const File = module.File;
    /// One unit of work for the caller
    pub const Operation = module.Operation;
    /// Options for caller-managed uploads.
    pub const Options = module.Options;
    /// Request and memory limits for concurrent uploads.
    pub const Limits = concurrent.UploadStore.Limits;
    /// Packing limits and compression for one file
    pub const FileOptions = storage.PackOptions;
    /// Per-chunk policy selected by `FileOptions.compression`
    pub const Compression = @import("xorb.zig").Compression;
    /// The file ID, size and segment count. File completion alone does not publish a
    /// shard.
    pub const Result = storage.PublishResult;
    /// Finder of chunks an earlier upload already stored
    pub const Source = dedup.Source;
    /// A stored run. Both source lookups and direct reuse borrow the nodes.
    pub const Run = dedup.Run;

    /// Optional packing and deduplication counters. Set before the first file.
    stats: ?*Stats = null,
    core: Core,
    /// Caller-owned index consulted after the session index. Keep it alive during use.
    external_source: ?dedup.Source,
    /// Whether dedup hits are queued as reference operations
    report_references: bool,
    /// Optional runtime for parallel chunking, hashing and frame encoding. Storage writes keep their
    /// own runtime.
    compute: ?Compute,
    /// Work waiting for `next`
    queue: std.ArrayList(QueueNode) = .empty,
    /// First entry of `queue` that was not issued
    queue_head: usize = 0,
    /// Issued operations that are not completed yet
    in_flight: std.atomic.Value(usize) = .init(0),
    /// First worker error, or zero while all writes have succeeded.
    first_error: std.atomic.Value(@Int(.unsigned, @bitSizeOf(anyerror))) = .init(0),
    shards: ?storage.Shards = null,
    /// Caller identifier for the active file
    file_id: FileId = undefined,

    /// Queues Xorb writes and optional references for the caller. Drain `next` during
    /// ingestion to bound memory, call `close`, then drain again before `finish`. The
    /// destination receives the shards.
    pub fn init(
        allocator: std.mem.Allocator,
        destination: storage.Store,
        opts: module.Options,
    ) Session {
        return .{
            .core = .init(allocator, destination, if (opts.compute) |c| c.io else null),
            .external_source = opts.dedup_source,
            .report_references = opts.report_references,
            .compute = opts.compute,
        };
    }

    /// Writes Xorbs concurrently within the request and byte limits.
    /// The destination and allocator must be thread-safe. Keep the session at a
    /// stable address. `finish` and `flushBatch` drain the writes before publishing.
    pub fn initConcurrent(
        allocator: std.mem.Allocator,
        io: std.Io,
        destination: storage.Store,
        limits: Limits,
    ) !Session {
        var session = init(allocator, destination, .{ .compute = .{ .io = io }, .report_references = false });
        session.core.writes = try .init(allocator, io, destination, limits);
        return session;
    }

    /// Releases queued work and cancels internal writes. Release the active file and
    /// consume every operation issued to the caller first.
    pub fn deinit(self: *Session) void {
        std.debug.assert(self.in_flight.load(.acquire) == 0);
        const a = self.core.allocator;
        for (self.queue.items[self.queue_head..]) |node| node.work.deinit(a);
        self.queue.deinit(a);
        if (self.shards) |*it| it.deinit(a);
        self.core.deinit();
        self.* = undefined;
    }

    // With no staging space, every write completes before packing resumes.
    // Send it through put so the serializer can keep its output allocation.
    fn route(self: *Session, final: bool) ?storage.OperationListener {
        const writer = &self.core.packing.writer;
        if (self.core.writes) |*writes| {
            if (writes.max_bytes == 0 and !self.report_references) {
                writer.destination = writes.store();
                return null;
            }
        }
        writer.destination = storage.noStore();
        return .{ .context = self, .callback = if (final) enqueueFinal else enqueue };
    }

    /// Initializes `file` in place. Only one file can be active. Always call
    /// `file.deinit()` before releasing the session.
    pub fn beginFile(
        self: *Session,
        file: *module.File,
        file_id: FileId,
        opts: storage.PackOptions,
    ) !void {
        if (self.failure()) |err| return err;
        var options = storage.PublisherOptions.fromPack(opts);
        options.dedup_source = self.source();
        options.compute = self.compute;
        options.operation_listener = self.route(false);
        try self.core.begin(file, options, self.stats, .{ .queued = self });
        self.file_id = file_id;
    }

    /// Consume the reader from its current position to EOF and queue one file.
    pub fn addReader(
        self: *Session,
        file_id: FileId,
        reader: *std.Io.Reader,
        opts: storage.PackOptions,
    ) !storage.PublishResult {
        return self.addPrefixed(file_id, reader, &.{}, &.{}, opts);
    }

    /// The reader starts after the trusted chunks and the unfinished tail.
    /// The chunks follow the same contract as addChunks. All slices are borrowed.
    pub fn addPrefixed(
        self: *Session,
        file_id: FileId,
        reader: *std.Io.Reader,
        chunks: []const chunker.Chunk,
        tail: []const u8,
        opts: storage.PackOptions,
    ) !storage.PublishResult {
        var file: module.File = undefined;
        try self.beginFile(&file, file_id, opts);
        defer file.deinit();
        return finishPrefixed(&file, reader, chunks, tail);
    }

    /// Adds a whole in-memory file and queues its plan for publication.
    pub fn addBytes(
        self: *Session,
        file_id: FileId,
        input: []const u8,
        opts: storage.PackOptions,
    ) !storage.PublishResult {
        var file: module.File = undefined;
        try self.beginFile(&file, file_id, opts);
        defer file.deinit();
        return finishBytes(&file, input);
    }

    /// Adds one complete file chunked by the caller, preserving session packing and deduplication.
    /// Each hash must match its bytes. The chunks must follow the configured file boundaries.
    /// The caller may release the slices on return. An empty slice adds an empty file.
    pub fn addChunks(
        self: *Session,
        file_id: FileId,
        chunks: []const chunker.Chunk,
        opts: storage.PackOptions,
    ) !storage.PublishResult {
        var file: module.File = undefined;
        try self.beginFile(&file, file_id, opts);
        defer file.deinit();
        try file.publisher.writePrepared(chunks);
        return file.finish();
    }

    /// Issues one operation or returns null if the queue is empty. More work can
    /// arrive until `close`. Sessions created with `initConcurrent` dispatch their own
    /// writes.
    pub fn next(self: *Session) ?module.Operation {
        if (self.queue_head == self.queue.items.len) return null;
        const node = self.queue.items[self.queue_head];
        self.queue_head += 1;
        self.compact();
        return self.issue(node.work);
    }

    fn issue(self: *Session, work: Work) module.Operation {
        _ = self.in_flight.fetchAdd(1, .acq_rel);
        return .{ .work = work, .session = self };
    }

    pub const Poll = union(enum) { ready: module.Operation, pending, done };

    /// Like next, but after close also issue the shards, one at a time.
    /// No store callback runs here. Done replaces finish. Only for manual sessions.
    pub fn poll(self: *Session) !Poll {
        if (self.core.writes != null) return error.ConcurrentUpload;
        const active = self.in_flight.load(.acquire);
        if (self.failure()) |err| return if (active == 0) err else .pending;
        if (self.next()) |op| return .{ .ready = op };
        if (active != 0) return .pending;
        // A synchronous finish can be in progress or have failed.
        if (self.core.state == .publishing and self.shards == null) return error.AlreadyFinished;
        return self.pollShard() catch |err| {
            self.fail(err);
            return err;
        };
    }

    fn pollShard(self: *Session) !Poll {
        switch (self.core.state) {
            .closed => {
                if (self.core.packing.writer.lost) return error.OperationFailed;
                self.core.state = .publishing;
                self.shards = try self.core.packing.batch.shards(self.core.packing.writer.xorbs.items);
            },
            .publishing => {},
            .published => return .done,
            else => return .pending,
        }
        if (try self.shards.?.next(self.core.allocator)) |item|
            return .{ .ready = self.issue(.{ .store = item }) };
        self.shards.?.deinit(self.core.allocator);
        self.shards = null;
        self.core.state = .published;
        return .done;
    }

    /// Closes input and queues the final Xorb. Drain any remaining operations.
    pub fn close(self: *Session) !void {
        if (self.core.state == .closed or self.core.state == .published) return;
        try self.core.checkOpen();
        if (self.failure()) |err| return err;
        if (self.core.packing.writer.count() != 0) {
            self.core.packing.writer.op_listener = self.route(true);
            try self.core.seal();
        }
        self.core.state = .closed;
    }

    /// Publishes the shard metadata. Manual dispatch requires `close` and returns
    /// `error.PendingOperations` for queued or unfinished work. Concurrent sessions
    /// close input and drain internal writes automatically.
    pub fn finish(self: *Session) !void {
        return self.publish(true);
    }

    fn publish(self: *Session, final: bool) !void {
        switch (self.core.state) {
            .queued, .direct => return error.ActiveFile,
            .publishing, .published => return error.AlreadyFinished,
            .open, .closed => {},
        }
        if (self.core.packing.writer.lost) return error.OperationFailed;
        if (self.failure()) |err| return err;
        if (builtin.is_test) {
            if (test_hook.finish) |hook| {
                test_hook.finish = null;
                hook.callback(hook.context);
            }
        }
        if (self.pending() != 0) return error.PendingOperations;
        // The last operation can fail just before pending() reaches zero.
        if (self.failure()) |err| return err;
        if (self.core.state == .open) {
            if (self.core.writes == null) return error.InputOpen;
            try self.close();
        }
        try self.core.publish(final);
    }

    /// Closes and publishes this batch, then reopens input with the same deduplication
    /// index. On `error.PendingOperations`, drain `next`, complete the issued
    /// operations and retry.
    pub fn flushBatch(self: *Session) !void {
        try self.close();
        try self.publish(false);
    }

    /// Returns the number of queued and issued operations for the caller
    pub fn pending(self: *const Session) usize {
        return self.queue.items.len - self.queue_head + self.in_flight.load(.acquire);
    }

    fn source(self: *Session) dedup.Source {
        const external = self.external_source orelse return self.core.index.source();
        return .{
            .context = self,
            .query_fn = query,
            .may_contain_fn = if (external.may_contain_fn != null) mayContain else null,
        };
    }

    fn mayContain(raw: *anyopaque, hash: hashing.Hash) bool {
        const self: *Session = @ptrCast(@alignCast(raw));
        return self.core.index.mayContain(hash) or
            if (self.external_source) |external| external.mayContain(hash) else false;
    }

    // Source.query checks the result once, whichever index supplies it.
    fn query(raw: *anyopaque, nodes: []const hashing.Node) !?dedup.Run {
        const self: *Session = @ptrCast(@alignCast(raw));
        if (try self.core.index.find(nodes)) |found| return found;
        if (self.external_source) |external| return external.query_fn(external.context, nodes);
        return null;
    }

    fn enqueue(raw: *anyopaque, operation: storage.Operation) !storage.OperationDisposition {
        const self: *Session = @ptrCast(@alignCast(raw));
        return self.push(self.core.generation, self.file_id, operation);
    }

    /// The final Xorb belongs to the session even when its chunks span files
    fn enqueueFinal(raw: *anyopaque, operation: storage.Operation) !storage.OperationDisposition {
        const self: *Session = @ptrCast(@alignCast(raw));
        if (operation == .reference) return .release;
        return self.push(null, null, operation);
    }

    fn push(
        self: *Session,
        gen: ?u64,
        file_id: ?FileId,
        operation: storage.Operation,
    ) !storage.OperationDisposition {
        if (operation == .reference and !self.report_references) return .release;
        if (operation == .store and self.core.writes != null) {
            try self.core.enqueue(operation.store.item, operation.store.allocator);
            return .retain;
        }
        try self.queue.ensureUnusedCapacity(self.core.allocator, 1);
        const work: Work = switch (operation) {
            .store => |owned| .{ .store = owned.item },
            .reference => |ref| .{ .reference = .{
                .file_id = file_id orelse return error.MissingFile,
                .xorb_hash = ref.xorb_hash,
                .chunk_index_start = ref.chunk_index_start,
                .nodes = try self.core.allocator.dupe(hashing.Node, ref.nodes),
            } },
        };
        const owner = if (work == .store and self.core.packing.writer.carries_committed) null else gen;
        self.queue.appendAssumeCapacity(.{ .gen = owner, .work = work });
        return if (operation == .store) .retain else .release;
    }

    /// Amortized compaction keeps storage proportional to outstanding work
    fn compact(self: *Session) void {
        if (self.queue_head == self.queue.items.len) {
            self.queue.clearRetainingCapacity();
            self.queue_head = 0;
            return;
        }
        if (self.queue_head < 4 or self.queue_head < self.queue.items.len - self.queue_head) return;
        std.mem.copyForwards(QueueNode, self.queue.items, self.queue.items[self.queue_head..]);
        self.queue.shrinkRetainingCapacity(self.queue.items.len - self.queue_head);
        self.queue_head = 0;
    }

    /// Discards unissued work for one generation while callers keep issued operations
    fn discard(self: *Session, id: u64) void {
        var keep = self.queue_head;
        for (self.queue.items[self.queue_head..]) |node| {
            if (node.gen == id) {
                node.work.deinit(self.core.allocator);
            } else {
                self.queue.items[keep] = node;
                keep += 1;
            }
        }
        self.queue.shrinkRetainingCapacity(keep);
        if (self.queue_head == self.queue.items.len) {
            self.queue.clearAndFree(self.core.allocator);
            self.queue_head = 0;
        }
    }

    fn fail(self: *Session, err: anyerror) void {
        _ = self.first_error.cmpxchgStrong(0, @intFromError(err), .release, .monotonic);
    }

    fn failure(self: *const Session) ?anyerror {
        const code = self.first_error.load(.acquire);
        return if (code == 0) null else @errorFromInt(code);
    }
};

const IndexedMode = enum { prefix, after_miss, all };

/// The HTTP backend probes the leading runs before fetching a base plan.
/// Its first remaining gap starts with a known miss.
pub fn indexed(
    file: *File,
    io: std.Io,
    source: std.Io.File,
    nodes: []const hashing.Node,
    mode: IndexedMode,
) !usize {
    return file.writeRange(io, source, file.publisher.size, nodes, mode);
}

/// An incremental file on either backend. Release it even after finish.
pub const File = struct {
    session: *Core,
    point: dedup.SessionIndex.Checkpoint,
    /// Scratch borrowed only while reading this file.
    scratch: []u8 = &.{},
    /// Packs the file bytes
    publisher: storage.Publisher = undefined,
    /// Standard writer that forwards to `write` and keeps the first error
    interface: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
    /// First error raised through the writer interface
    err: ?anyerror = null,
    /// Lifecycle state of the file
    state: enum { active, finished, failed } = .active,

    /// Releases the file and rolls back uncommitted work. Storage writes already
    /// issued can still finish.
    pub fn deinit(self: *File) void {
        if (self.state == .active) self.fail();
        self.publisher.deinit();
        self.* = undefined;
    }

    fn rollback(self: *File) void {
        const session = self.session;
        self.state = .failed;
        session.index.rollback(self.point);
        if (session.state == .queued) session.state.queued.discard(session.generation);
        session.release();
    }

    fn requireActive(self: *const File) !void {
        if (self.state == .failed) return error.WriteFailed;
        if (self.state == .finished) return error.AlreadyFinished;
    }

    fn fail(self: *File) void {
        self.publisher.abort();
        self.rollback();
    }

    /// Appends bytes. A failed write ends the file and rolls back its plan.
    pub fn write(self: *File, input: []const u8) !void {
        try self.requireActive();
        errdefer self.fail();
        try self.publisher.write(input);
    }

    /// Appends a previously scanned range. The caller supplies its chunk
    /// boundaries and hashes in order, separate from the output chunk list.
    /// Reads and verifies only missing chunks. As with reuse, a stored run
    /// omits the optional whole-file SHA-256.
    pub fn writeIndexed(self: *File, io: std.Io, file: std.Io.File, offset: u64, nodes: []const hashing.Node) !void {
        _ = try self.writeRange(io, file, offset, nodes, .all);
    }

    fn writeRange(self: *File, io: std.Io, file: std.Io.File, offset: u64, nodes: []const hashing.Node, mode: IndexedMode) !usize {
        try self.requireActive();
        errdefer self.fail();
        if (nodes.len == 0) return 0;
        const c = &self.publisher.chunker;
        if (self.publisher.pending_len != 0 and (c.pending.items.len == 0 or c.returned_pending))
            try self.publisher.writePrepared(&.{});
        const session = self.session;
        const index = self.publisher.opts.dedup_source.?;
        const writer = &session.packing.writer;
        const opts = &self.publisher.opts;
        var at = offset;
        var remaining = nodes;
        while (remaining.len != 0) {
            // A flush makes new matches visible. Stop looking ahead at that point.
            const room = opts.max_xorb_size -| writer.rawSize();
            const limit = @min(remaining.len, storage.dedup_window, @max(1, opts.max_xorb_chunks -| writer.count()));
            var len: usize = 0;
            var count: usize = 0;
            var hit: ?dedup.Run = null;
            for (remaining[0..limit]) |node| {
                const known_miss = mode == .after_miss and count == 0 and remaining.len == nodes.len;
                if (!known_miss and index.mayContain(node.hash)) {
                    // Each candidate gets a full window, including after a run of misses.
                    const end = @min(remaining.len, count + storage.dedup_window);
                    hit = try index.query(remaining[count..end]);
                    if (hit != null) break;
                }
                if (mode == .prefix) return nodes.len - remaining.len;
                if (node.size == 0 or node.size > constants.max_chunk_size) return error.InvalidChunkSize;
                len += @intCast(node.size);
                count += 1;
                if (len >= room) break;
            }
            if (count != 0) {
                const next = std.math.add(u64, at, len) catch return error.FileTooLarge;
                try self.readMisses(io, file, at, remaining[0..count], len);
                at = next;
                remaining = remaining[count..];
            }
            if (hit) |run| {
                try self.publisher.reuse(run);
                at = std.math.add(u64, at, try run.unpackedBytes()) catch return error.FileTooLarge;
                remaining = remaining[run.nodes.len..];
            }
        }
        return nodes.len;
    }

    fn readMisses(self: *File, io: std.Io, file: std.Io.File, at: u64, nodes: []const hashing.Node, len: usize) !void {
        const buf = try readBuffer(self, len, constants.target_xorb_size);
        if (len > buf.len) return error.InvalidChunkSize;
        const compute = self.publisher.opts.compute orelse Compute{ .io = io };
        var batch: [storage.dedup_window]chunker.Chunk = undefined;
        const chunks = batch[0..nodes.len];
        // Keep reads on the file runtime when hashing uses a separate pool.
        const lanes = compute.width(len);
        if (lanes > 1 and len >= lanes * constants.max_chunk_size and std.meta.eql(io, compute.io)) {
            var tasks: [Compute.max_lanes - 1]std.Io.Future(anyerror!void) = undefined;
            const jobs = tasks[0 .. lanes - 1];
            var start: usize = 0;
            var offset: usize = 0;
            for (jobs, 1..) |*job, i| {
                // Balance bytes without splitting a chunk.
                var end = start;
                var next = offset;
                while (next < i * len / lanes) : (end += 1) next += @intCast(nodes[end].size);
                job.* = io.async(readChunks, .{ io, file, at + offset, buf[offset..next], nodes[start..end], chunks[start..end], null });
                offset = next;
                start = end;
            }
            var result = readChunks(io, file, at + offset, buf[offset..len], nodes[start..], chunks[start..], null);
            // Join every reader. Cancellation takes precedence over a stale range.
            var it = std.mem.reverseIterator(jobs);
            while (it.nextPtr()) |job| job.await(io) catch |err| {
                result catch |prev| if (prev == error.Canceled) continue;
                result = err;
            };
            try result;
        } else try readChunks(io, file, at, buf[0..len], nodes, chunks, compute);
        try self.publisher.writeMisses(chunks);
    }

    fn readChunks(
        io: std.Io,
        file: std.Io.File,
        at: u64,
        buf: []u8,
        nodes: []const hashing.Node,
        chunks: []chunker.Chunk,
        compute: ?Compute,
    ) anyerror!void {
        if (try file.readPositionalAll(io, buf, at) != buf.len) return error.SizeMismatch;
        var pos: usize = 0;
        for (chunks, nodes) |*chunk, node| {
            chunk.data = buf[pos..][0..@intCast(node.size)];
            pos += chunk.data.len;
        }
        const c = compute orelse Compute{ .io = io, .lanes = 1 };
        chunker.hashBatch(c.io, chunks, c.width(buf.len));
        for (chunks, nodes) |chunk, expected| {
            if (!hashing.eql(chunk.hash, expected.hash)) return error.HashMismatch;
        }
    }

    /// Appends a run already present at the destination. The caller guarantees
    /// that the nodes match the stored Xorb and the splice respects the new file's
    /// chunk boundaries. Reuse computes the Xet ID and skips the optional
    /// whole-file SHA-256.
    pub fn reuse(self: *File, run: Session.Run) !void {
        try self.requireActive();
        errdefer self.fail();
        try self.publisher.reuse(run);
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *File = @alignCast(@fieldParentPtr("interface", w));
        for (data[0 .. data.len - 1]) |part| self.write(part) catch |err| {
            self.err = err;
            return error.WriteFailed;
        };
        for (0..splat) |_| self.write(data[data.len - 1]) catch |err| {
            self.err = err;
            return error.WriteFailed;
        };
        return std.Io.Writer.countSplat(data, splat);
    }

    /// Queues the file for `flushBatch` or session `finish`. The file still needs
    /// `deinit`.
    pub fn finish(self: *File) !storage.PublishResult {
        try self.requireActive();
        // The last chunk boundary can invoke caller code.
        self.state = .finished;
        const session = self.session;
        const results = if (session.state == .direct) session.state.direct else null;
        errdefer {
            if (session.state == .direct) self.publisher.discardBuffered() else self.publisher.abort();
            self.rollback();
        }
        if (results) |list| try list.ensureUnusedCapacity(session.allocator, 1);
        const result = try session.packing.endFile(&self.publisher);
        if (results) |list| list.appendAssumeCapacity(result);
        session.release();
        return result;
    }
};

fn readBuffer(file: *File, min: usize, size: usize) ![]u8 {
    if (file.scratch.len >= min) return file.scratch[0..@min(file.scratch.len, constants.target_xorb_size)];
    const session = file.session;
    if (session.read_buffer.len < size) {
        // The previous read was consumed. No bytes need copying on growth.
        session.allocator.free(session.read_buffer);
        session.read_buffer = &.{};
        session.read_buffer = try session.allocator.alloc(u8, size);
    }
    return session.read_buffer;
}

// A local upload reads exactly the advertised extent, even if the file grows.
pub fn readFile(reader: *std.Io.File.Reader, buffer: []u8) ![]u8 {
    const left = (try reader.getSize()) - reader.logicalPos();
    const dst = buffer[0..@min(left, buffer.len)];
    const n = reader.interface.readSliceShort(dst) catch |err| return reader.err orelse err;
    if (n != dst.len) return error.UnexpectedEndOfFile;
    return dst;
}

// Cut the next block while packing the previous one. Only the unfinished
// suffix crosses buffers, so every prepared chunk borrows contiguous data.
const Block = struct {
    buffer: []u8,
    batch: chunker.Batch = undefined,
    chunks: []const chunker.Chunk = &.{},
    tail: []const u8 = &.{},

    fn read(b: *Block, reader: *std.Io.File.Reader, tail: []const u8, compute: Compute) !void {
        // The probe can borrow the beginning of this same buffer.
        @memmove(b.buffer[0..tail.len], tail);
        const bytes = try readFile(reader, b.buffer[tail.len..]);
        b.tail = b.buffer[0 .. tail.len + bytes.len];
        b.chunks = if (b.tail.len == b.buffer.len) b.batch.collectMore(compute, b.tail) else &.{};
        for (b.chunks) |chunk| b.tail = b.tail[chunk.data.len..];
    }
};

// On a missing plan the first sampled lookup can recover the entire
// shifted prefix. Return null on a hit, otherwise the number of known misses.
fn probeBlock(file: *File, chunks: []const chunker.Chunk) !?usize {
    const opts = &file.publisher.opts;
    const source = opts.dedup_source.?;
    const writer = &file.session.packing.writer;
    var size = writer.rawSize();
    for (chunks, 0..) |chunk, i| {
        size += chunk.data.len;
        // A flush would change the index. Don't look past it.
        if (size > opts.max_xorb_size or writer.count() + i >= opts.max_xorb_chunks) break;
        if (!source.mayContain(chunk.hash)) continue;
        if (!dedup.eligible(chunk.hash)) break;
        if (try source.query(&.{chunk.node()}) == null) return i + 1;
        return null;
    }
    return 0;
}

pub fn finishFile(file: *File, reader: *std.Io.File.Reader, prefix: []const u8, probe: bool) !storage.PublishResult {
    if (file.publisher.opts.strategy != null or try reader.getSize() < constants.target_xorb_size)
        return finishReader(file, reader, prefix);
    return readAhead(file, reader, prefix, probe);
}

// Only large files need two batches of chunk descriptors.
noinline fn readAhead(file: *File, reader: *std.Io.File.Reader, prefix: []const u8, probe: bool) !storage.PublishResult {
    const io = reader.io;
    const compute = file.publisher.opts.compute orelse Compute{ .io = io };
    const buffer = try readBuffer(file, 2 * constants.max_chunk_size, constants.target_xorb_size);
    const block = buffer.len / 2;
    var blocks = [2]Block{ .{ .buffer = buffer[0..block] }, .{ .buffer = buffer[block..][0..block] } };
    var slot: u1 = 0;
    if (prefix.len >= block) return finishReader(file, reader, prefix);
    try blocks[0].read(reader, prefix, compute);
    var misses = if (probe) try probeBlock(file, blocks[0].chunks) orelse {
        // The shard can cover the rest. Use the full buffer for matching.
        try file.publisher.writePrepared(blocks[0].chunks);
        return finishReader(file, reader, blocks[0].tail);
    } else 0;
    const shared_runtime = io.vtable == compute.io.vtable and io.userdata == compute.io.userdata;
    var overlap: @import("xorb.zig").FrameBatch.Overlap = .{};
    defer file.publisher.inline_frames = false;
    while (blocks[slot].chunks.len != 0) {
        const cur = &blocks[slot];
        slot ^= 1;
        var next = io.async(Block.read, .{ &blocks[slot], reader, cur.tail, compute });
        errdefer _ = next.cancel(io) catch {};
        // An inline read needed no future. Skip frame slots on that runtime
        // for this block and its tail. Each read makes a fresh decision.
        file.publisher.inline_frames = shared_runtime and next.any_future == null;
        file.publisher.frame_overlap = overlap.next(next.any_future != null);
        defer file.publisher.frame_overlap = null;
        if (misses != 0) try file.publisher.writeMisses(cur.chunks[0..misses]);
        try file.publisher.writePrepared(cur.chunks[misses..]);
        misses = 0;
        try next.await(io);
    }
    const tail = blocks[slot].tail;
    // A full block without a cut needs the ordinary chunker.
    if (tail.len == block) return finishReader(file, reader, tail);
    return finishBytes(file, tail);
}

/// Uses the caller's buffered bytes directly and reuses one large read buffer per session.
pub fn finishPrefixed(file: *File, source: *std.Io.Reader, chunks: []const chunker.Chunk, tail: []const u8) !storage.PublishResult {
    if (chunks.len != 0) try file.publisher.writePrepared(chunks);
    if (tail.len != 0) try file.write(tail);
    return finishReader(file, source, source.buffered());
}

pub fn finishBytes(file: *File, bytes: []const u8) !storage.PublishResult {
    if (bytes.len != 0) try file.publisher.writeLast(bytes);
    return file.finish();
}

// Spare first chunk for readers without scratch. Never wait for another
// upload or a reader callback. Contending readers use session storage.
const FirstRead = struct {
    var mutex: std.atomic.Mutex = .unlocked;
    // Keep the input offset from page-aligned output during batching.
    var bytes: [2048 + constants.max_chunk_size]u8 align(4096) = @splat(0);
    const buffer = bytes[2048..];
};

fn finishReader(file: *File, source: anytype, prefix: []const u8) !storage.PublishResult {
    const stream = @TypeOf(source) == *std.Io.Reader;
    if (prefix.len != 0) {
        try file.write(prefix);
        if (stream) source.toss(prefix.len);
    }
    const min = if (stream)
        constants.max_chunk_size
    else
        @min(constants.max_chunk_size, try source.getSize() - source.logicalPos());
    var first = true;
    var extra: [1]u8 = undefined;
    var carry: usize = 0;
    while (true) : (first = false) {
        const size: usize = if (stream or first) min else constants.target_xorb_size;
        const borrow = size == min and file.scratch.len < min and
            file.session.read_buffer.len == 0 and FirstRead.mutex.tryLock();
        defer if (borrow) FirstRead.mutex.unlock();
        const buffer: []u8 = if (borrow) FirstRead.buffer else try readBuffer(file, min, size);
        const part = if (stream) blk: {
            if (carry != 0) buffer[0] = extra[0];
            const n = carry + try source.readSliceShort(buffer[carry..]);
            carry = 0;
            break :blk buffer[0..n];
        } else try readFile(source, buffer);
        if (part.len < buffer.len or (!stream and source.logicalPos() == try source.getSize()))
            return finishBytes(file, part);
        // Check for EOF before growing the session buffer. Any byte read
        // belongs at the start of the next block.
        const grow = stream and first and file.scratch.len < min and buffer.len < constants.target_xorb_size;
        if (grow and source.bufferedLen() == 0) {
            carry = try source.readSliceShort(&extra);
            if (carry == 0) return finishBytes(file, part);
        }
        try file.write(part);
        if (grow) {
            // Large reads enable parallel packing. Keep the smaller buffer
            // if the session can't afford a full Xorb.
            const session = file.session;
            const large = session.allocator.alloc(u8, constants.target_xorb_size) catch continue;
            session.allocator.free(session.read_buffer);
            session.read_buffer = large;
        }
    }
}

test "default uploads mix BG4, LZ4 and raw chunks in one Xorb" {
    const t = std.testing;
    const a = t.allocator;
    var destination = @import("test_support").MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = try Session.initConcurrent(a, t.io, destination.store(), .{ .max_requests = 1 });
    defer session.deinit();

    const opts: Session.FileOptions = .{};
    try t.expectEqual(8 << 20, opts.max_xorb_size);
    var random = std.Random.DefaultPrng.init(4356);
    var weights: [4096]u8 = undefined;
    random.random().bytes(&weights);
    for (&weights, 0..) |*b, i| {
        if (i % 2 == 1) b.* = 0x40;
    }
    const zeros: [weights.len]u8 = @splat(0);
    _ = try session.addBytes(0, &weights, opts);
    _ = try session.addBytes(1, &zeros, opts);
    _ = try session.addBytes(2, "tail", opts);
    try session.finish();

    try t.expectEqual(1, destination.count(.xorb));
    const obj = destination.objects.items[0];
    const xorb = @import("xorb.zig");
    try xorb.verifyHash(a, obj.data, obj.hash);
    const frames = try xorb.Frames.init(obj.data);
    for ([_]u8{ 2, 1, 0 }, 0..) |tag, i| {
        const range = try frames.range(@intCast(i), @intCast(i + 1));
        try t.expectEqual(tag, obj.data[range.start + 4]);
    }
}

test "finish refuses to publish when a worker fails while it drains" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const Hook = struct {
        operation: *Operation,
        fired: bool = false,

        fn cancel(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.operation.deinit();
            self.fired = true;
        }
    };
    var destination = support.MemoryStore{ .allocator = allocator };
    defer destination.deinit();
    var session = Session.init(allocator, destination.store(), .{});
    defer session.deinit();
    _ = try session.addBytes(1, "alpha", .{ .compression = .none, .max_xorb_chunks = 1 });
    var operation = session.next().?;
    var hook = Hook{ .operation = &operation };
    test_hook.finish = .{ .context = &hook, .callback = Hook.cancel };
    defer test_hook.finish = null;

    try std.testing.expectError(error.OperationFailed, session.finish());
    try std.testing.expect(hook.fired);
    try std.testing.expectEqual(@as(usize, 0), destination.count(.shard));
}

test "invalid prepared chunks release the file and an empty manifest is valid" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    var destination = support.MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = Session.init(a, destination.store(), .{});
    defer session.deinit();
    try std.testing.expectError(error.InvalidChunkSize, session.addChunks(0, &.{
        .{ .hash = hashing.data("abc"), .data = "abc" },
        .{ .hash = hashing.data(""), .data = "" },
    }, .{}));
    const empty = try session.addChunks(1, &.{}, .{});
    const streamed = try session.addBytes(2, "", .{});
    try std.testing.expectEqual(streamed, empty);
}

test "aborting one upload rolls back only its own progress" {
    const a = std.testing.allocator;
    var stats: Stats = .{};
    var first = Session.init(a, storage.noStore(), .{});
    defer first.deinit();
    var second = Session.init(a, storage.noStore(), .{});
    defer second.deinit();
    first.stats = &stats;
    second.stats = &stats;

    var file: File = undefined;
    try first.beginFile(&file, 0, .{});
    {
        defer file.deinit();
        const node = hashing.Node{ .hash = hashing.data("abc"), .size = 3 };
        try file.reuse(.{ .xorb_hash = hashing.data("xorb"), .chunk_index_start = 0, .nodes = &.{node} });
        try std.testing.expectEqual(3, stats.snapshot().logical);
        _ = try second.addBytes(0, "data", .{});
        try std.testing.expectEqual(7, stats.snapshot().logical);
    }
    const totals = stats.snapshot();
    try std.testing.expectEqual(4, totals.logical);
    try std.testing.expectEqual(0, totals.deduplicated);
    try std.testing.expectEqual(0, totals.sent);
}

test "indexed writes only read gaps and reject changed source bytes" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var destination = support.MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = try Session.initConcurrent(a, io, destination.store(), .{ .max_requests = 1 });
    defer session.deinit();
    var stats: Stats = .{};
    session.stats = &stats;
    _ = try session.addBytes(0, "abc", .{});
    try session.flushBatch();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "data", .data = "__---def" });
    const data = try tmp.dir.openFile(io, "data", .{});
    defer data.close(io);
    const stored: hashing.Node = .{ .hash = hashing.data("abc"), .size = 3 };
    const gap: hashing.Node = .{ .hash = hashing.data("def"), .size = 3 };
    const nodes = [_]hashing.Node{ stored, gap, stored };

    var fixed = try chunker.Fixed.init(3);
    const opts: storage.PackOptions = .{ .strategy = fixed.strategy() };
    var invalid: File = undefined;
    try session.beginFile(&invalid, 1, opts);
    defer invalid.deinit();
    try std.testing.expectError(error.HashMismatch, invalid.writeIndexed(io, data, 0, &nodes));
    try std.testing.expectError(error.WriteFailed, invalid.finish());

    var short: File = undefined;
    try session.beginFile(&short, 2, opts);
    defer short.deinit();
    try std.testing.expectError(error.SizeMismatch, short.writeIndexed(io, data, 3, &nodes));

    try std.testing.expectEqual(3, stats.snapshot().logical);
    try std.testing.expectEqual(0, stats.snapshot().deduplicated);
    var file: File = undefined;
    try session.beginFile(&file, 3, opts);
    defer file.deinit();
    try file.writeIndexed(io, data, 2, &nodes);
    try std.testing.expectEqual(try hashing.file(a, &nodes), (try file.finish()).file_hash);
    const checks = session.core.packing.batch.plans.keys()[0].file.verification;
    try std.testing.expectEqual(nodes.len, checks.len);
    for (checks, nodes) |check, node| try std.testing.expectEqual(hashing.verificationNodes(&.{node}), check);
    try session.finish();
    try std.testing.expectEqual(12, stats.snapshot().logical);
    try std.testing.expectEqual(6, stats.snapshot().deduplicated);
    try std.testing.expectEqual(2, destination.count(.xorb));
}

test "indexed gaps query each miss once and respect newly closed Xorbs" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Counter = struct {
        queries: usize = 0,
        reads: usize = 0,
        fn read(raw: ?*anyopaque, file: std.Io.File, data: []const []u8, offset: u64) std.Io.File.ReadPositionalError!usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reads += 1;
            return file.readPositional(std.testing.io, data, offset);
        }
        fn miss(raw: *anyopaque, _: []const hashing.Node) !?dedup.Run {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.queries += 1;
            return null;
        }
    };
    var counter = Counter{};
    var dst = @import("test_support").MemoryStore{ .allocator = a };
    defer dst.deinit();
    var session = try Session.initConcurrent(a, io, dst.store(), .{ .max_requests = 1 });
    defer session.deinit();
    session.external_source = .{ .context = &counter, .query_fn = Counter.miss };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "data", .data = "abc" });
    const data = try tmp.dir.openFile(io, "data", .{});
    defer data.close(io);
    var file: File = undefined;
    try session.beginFile(&file, 0, .{ .max_xorb_chunks = 3 });
    defer file.deinit();
    var nodes: [6]hashing.Node = undefined;
    for (&nodes, 0..) |*node, i| node.* = .{ .hash = hashing.data("abc"[i % 3 ..][0..1]), .size = 1 };
    var vtable = io.vtable.*;
    vtable.fileReadPositional = Counter.read;
    try file.writeIndexed(.{ .userdata = &counter, .vtable = &vtable }, data, 0, &nodes);
    try std.testing.expectEqual(1, counter.reads);
    try std.testing.expectEqual(3, counter.queries);
    try std.testing.expectEqual(try hashing.file(a, &nodes), (try file.finish()).file_hash);
    const checks = session.core.packing.batch.plans.keys()[0].file.verification;
    try std.testing.expectEqual(2, checks.len);
    for (checks) |check| try std.testing.expectEqual(hashing.verificationNodes(nodes[0..3]), check);
    try session.finish();
    try std.testing.expectEqual(1, dst.count(.xorb));
}

test "parallel indexed reads verify every slice before publishing" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var destination = @import("test_support").MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = try Session.initConcurrent(a, io, destination.store(), .{ .max_requests = 1 });
    defer session.deinit();
    const bytes = try a.alloc(u8, 2 * 1024 * 1024 + 19);
    defer a.free(bytes);
    var rng = std.Random.DefaultPrng.init(12);
    rng.random().bytes(bytes);
    const chunks = try chunker.chunkBuffer(a, bytes[19..]);
    defer a.free(chunks);
    const nodes = try a.alloc(hashing.Node, chunks.len);
    defer a.free(nodes);
    for (chunks, nodes) |chunk, *node| node.* = .{ .hash = chunk.hash, .size = chunk.data.len };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const src = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer src.close(io);
    try src.writePositionalAll(io, bytes, 0);
    for (0..8) |i| {
        var file: File = undefined;
        try session.beginFile(&file, i, .{});
        defer file.deinit();
        const pos = 19 + i * (256 << 10) + 128 * 1024;
        try src.writePositionalAll(io, &.{bytes[pos] ^ 1}, pos);
        try std.testing.expectError(error.HashMismatch, file.writeIndexed(io, src, 19, nodes));
        try src.writePositionalAll(io, bytes[pos..][0..1], pos);
    }
    var short: File = undefined;
    try session.beginFile(&short, 8, .{});
    defer short.deinit();
    try src.setLength(io, bytes.len - 1);
    try std.testing.expectError(error.SizeMismatch, short.writeIndexed(io, src, 19, nodes));
    try std.testing.expectEqual(0, destination.count(.xorb));

    try src.writePositionalAll(io, bytes[bytes.len - 1 ..], bytes.len - 1);
    var file: File = undefined;
    try session.beginFile(&file, 9, .{});
    defer file.deinit();
    try file.writeIndexed(io, src, 19, nodes);
    try std.testing.expectEqual(try hashing.file(a, nodes), (try file.finish()).file_hash);
    try session.finish();
}

test "indexed reads split only above the compute threshold on the file runtime" {
    const Io = std.Io;
    const Counter = struct {
        fn read(raw: ?*anyopaque, _: Io.File, data: []const []u8, _: u64) Io.File.ReadPositionalError!usize {
            const count: *usize = @ptrCast(@alignCast(raw));
            count.* += 1;
            @memset(data[0], 0);
            return data[0].len;
        }
    };
    const a = std.testing.allocator;
    var count: usize = 0;
    var vtable = Io.failing.vtable.*;
    vtable.fileReadPositional = Counter.read;
    const io: Io = .{ .userdata = &count, .vtable = &vtable };
    const size = constants.max_chunk_size;
    const zeros: [size]u8 = @splat(0);
    const nodes: [9]hashing.Node = @splat(.{ .hash = hashing.data(&zeros), .size = size });
    const cases = [_]Compute{
        .{ .io = io, .lanes = 3 },
        .{ .io = io, .lanes = 1 },
        .{ .io = io, .min_bytes = nodes.len * size + 1 },
        .{ .io = .failing },
    };
    for (cases, [_]usize{ 3, 1, 1, 1 }) |compute, expected| {
        count = 0;
        var session = Session.init(a, storage.noStore(), .{ .compute = compute });
        defer session.deinit();
        var file: File = undefined;
        try session.beginFile(&file, 0, .{ .sha256 = false });
        defer file.deinit();
        try file.writeIndexed(io, Io.File.stdin(), 0, &nodes);
        try std.testing.expectEqual(expected, count);
        try std.testing.expectEqual(try hashing.file(a, &nodes), (try file.finish()).file_hash);
    }
}

test "a canceled indexed read takes precedence over other read errors" {
    const Fault = struct {
        fn read(_: ?*anyopaque, _: std.Io.File, _: []const []u8, offset: u64) std.Io.File.ReadPositionalError!usize {
            if (offset >= 512 << 10) return error.Canceled;
            return 0;
        }
    };
    var vtable = std.testing.io.vtable.*;
    vtable.fileReadPositional = Fault.read;
    var io = std.testing.io;
    io.vtable = &vtable;
    const a = std.testing.allocator;
    var destination = @import("test_support").MemoryStore{ .allocator = a };
    defer destination.deinit();
    var session = Session.init(a, destination.store(), .{ .compute = .{ .io = io } });
    defer session.deinit();
    var file: File = undefined;
    try session.beginFile(&file, 0, .{});
    defer file.deinit();
    const nodes: [8]hashing.Node = @splat(.{ .hash = hashing.zero, .size = 128 << 10 });
    try std.testing.expectError(error.Canceled, file.writeIndexed(io, std.Io.File.stdin(), 0, &nodes));
}

test "reader boundary and continued reads fit a small upload allocator" {
    const t = std.testing;
    const n = constants.max_chunk_size;
    const bytes = try t.allocator.alloc(u8, 2 * n + 1);
    defer t.allocator.free(bytes);
    var random = std.Random.DefaultPrng.init(91);
    random.random().bytes(bytes);
    const space = try t.allocator.alloc(u8, 2 << 20);
    defer t.allocator.free(space);
    for ([_]usize{ n, n + 1, bytes.len }) |len| {
        var reference = Session.init(t.allocator, storage.noStore(), .{});
        defer reference.deinit();
        const expected = try reference.addBytes(0, bytes[0..len], .{});
        for ([_]bool{ false, true }) |busy| {
            if (busy) try t.expect(FirstRead.mutex.tryLock());
            defer if (busy) FirstRead.mutex.unlock();
            var fixed = std.heap.FixedBufferAllocator.init(space);
            var dst = @import("test_support").MemoryStore{ .allocator = t.allocator };
            defer dst.deinit();
            var session = Session.init(fixed.allocator(), dst.store(), .{});
            defer session.deinit();
            var src = std.Io.Reader.fixed(bytes[0..len]);
            var reader = src.limited(.unlimited, &.{});
            const result = try session.addReader(0, &reader.interface, .{});
            try t.expectEqual(len, result.size);
            try t.expectEqual(expected.file_hash, result.file_hash);
            try t.expectEqual(if (busy) @as(usize, n) else 0, session.core.read_buffer.len);
            try session.close();
            while (session.next()) |op| {
                var pending = op;
                try pending.run();
            }
            try session.finish();
            try t.expectEqual(1, dst.count(.xorb));
            try t.expectEqual(1, dst.count(.shard));
        }
    }
}

test "reader boundary preserves short reads and rolls back a failed read" {
    const t = std.testing;
    const Reader = struct {
        interface: std.Io.Reader = .{ .vtable = &.{ .stream = stream }, .buffer = &.{}, .seek = 0, .end = 0 },
        rest: []const u8,
        fail: bool = false,

        fn stream(r: *std.Io.Reader, w: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
            const self: *@This() = @fieldParentPtr("interface", r);
            if (self.rest.len == 0) return if (self.fail) error.ReadFailed else error.EndOfStream;
            const n = try w.write(self.rest[0..limit.minInt(@min(997, self.rest.len))]);
            self.rest = self.rest[n..];
            return n;
        }
    };
    const n = constants.max_chunk_size;
    const bytes = try t.allocator.alloc(u8, 2 * n + 3);
    defer t.allocator.free(bytes);
    var random = std.Random.DefaultPrng.init(17);
    random.random().bytes(bytes);
    for ([_]usize{ n - 1, n, n + 1, bytes.len }) |len| {
        var retry = Session.init(t.allocator, storage.noStore(), .{});
        defer retry.deinit();
        var bad = Reader{ .rest = bytes[0..len], .fail = true };
        try t.expectError(error.ReadFailed, retry.addReader(0, &bad.interface, .{}));
        try t.expectEqual(0, retry.core.packing.writer.count());
        if (len <= n) try t.expectEqual(0, retry.core.read_buffer.len);
        const expected = try retry.addBytes(0, bytes[0..len], .{});

        var session = Session.init(t.allocator, storage.noStore(), .{});
        defer session.deinit();
        var good = Reader{ .rest = bytes[0..len] };
        const result = try session.addReader(0, &good.interface, .{});
        try t.expectEqual(len, result.size);
        try t.expectEqual(expected.file_hash, result.file_hash);
    }
}

test "reader scratch is released on error and busy readers reuse session storage" {
    const t = std.testing;
    var a = t.FailingAllocator.init(t.allocator, .{});
    var session = Session.init(a.allocator(), storage.noStore(), .{});
    defer session.deinit();

    var bad = std.Io.Reader.failing;
    try t.expectError(error.ReadFailed, session.addReader(0, &bad, .{}));
    try t.expect(FirstRead.mutex.tryLock());
    defer FirstRead.mutex.unlock();

    const expected = try session.addBytes(0, "data", .{});
    var bytes = std.Io.Reader.fixed("data");
    var first = bytes.limited(.limited(4), &.{});
    const result = try session.addReader(1, &first.interface, .{});
    try t.expectEqual(expected.file_hash, result.file_hash);
    const buf = session.core.read_buffer;
    try t.expectEqual(constants.max_chunk_size, buf.len);
    var second = std.Io.Reader.fixed("data");
    try t.expectEqual(expected.file_hash, (try session.addReader(2, &second, .{})).file_hash);
    try t.expectEqual(buf.ptr, session.core.read_buffer.ptr);

    var file: File = undefined;
    try session.beginFile(&file, 3, .{});
    defer file.deinit();
    a.fail_index = a.alloc_index;
    try t.expectError(error.OutOfMemory, readBuffer(&file, buf.len, constants.target_xorb_size));
    try t.expectEqual(0, session.core.read_buffer.len);
}

test "small files reuse exact caller scratch and reject early EOF" {
    const t = std.testing;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const src = try tmp.dir.createFile(io, "small", .{ .read = true });
    defer src.close(io);
    try src.writePositionalAll(io, "data", 0);
    var session = Session.init(t.allocator, storage.noStore(), .{});
    defer session.deinit();
    var scratch: [4]u8 = undefined;
    for ([_]usize{ 5, 4 }) |len| {
        var file: File = undefined;
        try session.beginFile(&file, 0, .{});
        defer file.deinit();
        file.scratch = &scratch;
        var reader = std.Io.File.Reader.initSize(src, io, &.{}, len);
        const result = finishFile(&file, &reader, &.{}, false);
        if (len == 5) {
            try t.expectError(error.UnexpectedEndOfFile, result);
        } else {
            try t.expectEqual(4, (try result).size);
            try t.expectEqualStrings("data", &scratch);
        }
    }
    try t.expectEqual(0, session.core.read_buffer.len);
}

test "file read-ahead preserves canonical boundaries across buffers and dense cuts" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const src = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer src.close(io);
    var dst = @import("test_support").MemoryStore{ .allocator = a };
    defer dst.deinit();
    var session = try Session.initConcurrent(a, io, dst.store(), .{ .max_requests = 1 });
    defer session.deinit();
    const block = constants.target_xorb_size / 2;
    const bytes = try a.alloc(u8, 3 * block + 37);
    defer a.free(bytes);
    var rng = std.Random.DefaultPrng.init(37);
    rng.random().bytes(bytes);
    const scratch = try a.alloc(u8, 2 * block);
    defer a.free(scratch);
    for ([_]usize{ constants.max_chunk_size, 3 * block - 1, 3 * block, 3 * block + 1, bytes.len }, 0..) |len, i| {
        if (i == 4) {
            // Many rolling hash hits in one lane force the scalar fallback.
            var c = chunker.Chunker.init();
            defer c.deinit(a);
            const first = (try c.next(a, bytes, true)).chunk.?.data;
            try std.testing.expect(first.len < constants.max_chunk_size);
            const suffix = first[first.len - 64 ..][0..64].*;
            for (0..4096) |j| @memcpy(bytes[j * 64 ..][0..64], &suffix);
            var batch: chunker.Batch = undefined;
            try std.testing.expectEqual(0, batch.collectMore(.{ .io = io }, bytes[0..block]).len);
        }
        try src.writePositionalAll(io, bytes[0..len], 0);
        const chunks = try chunker.chunkBuffer(a, bytes[0..len]);
        defer a.free(chunks);
        var tree: hashing.Aggregator = .{};
        for (chunks) |chunk| try tree.add(.{ .hash = chunk.hash, .size = chunk.data.len });
        var file: File = undefined;
        try session.beginFile(&file, i, .{ .sha256 = false });
        defer file.deinit();
        var reader = std.Io.File.Reader.initSize(src, io, &.{}, len);
        const overlap = i == 3;
        file.scratch = if (i == 0) &.{} else scratch;
        const prefix = if (overlap) try readFile(&reader, scratch[17..4096]) else &.{};
        const result = try finishFile(&file, &reader, prefix, false);
        try std.testing.expectEqual(0, session.core.read_buffer.len);
        try std.testing.expectEqual(len, result.size);
        try std.testing.expectEqual(try tree.fileHash(), result.file_hash);
    }
    try session.finish();
}

test "duplicate indexed nodes still verify every source byte" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const src = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer src.close(io);
    const n = constants.max_chunk_size;
    const zeros = try a.alloc(u8, n);
    defer a.free(zeros);
    @memset(zeros, 0);
    const nodes: [16]hashing.Node = @splat(.{ .hash = hashing.data(zeros), .size = n });
    try src.setLength(io, nodes.len * n);
    try src.writePositionalAll(io, &.{1}, 2 * n - 1);
    var dst = @import("test_support").MemoryStore{ .allocator = a };
    defer dst.deinit();
    var session = try Session.initConcurrent(a, io, dst.store(), .{ .max_requests = 1 });
    defer session.deinit();
    var file: File = undefined;
    try session.beginFile(&file, 0, .{});
    defer file.deinit();
    try std.testing.expectError(error.HashMismatch, file.writeIndexed(io, src, 0, &nodes));
    try std.testing.expectEqual(0, dst.count(.xorb));
}
