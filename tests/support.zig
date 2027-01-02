//! Integration fixtures, including an in-memory store, a fault-injecting allocator and
//! a loopback CAS.

const std = @import("std");
const xet = @import("xet");

const AllocEvent = struct {
    bytes: []u8,
    alignment: std.mem.Alignment,
    live: bool = true,
};

/// Records ownership operations and optionally retains freed storage
pub const TrackingAllocator = struct {
    /// Allocator that owns the tracked memory.
    backing: std.mem.Allocator,
    /// Index of the allocation that fails, or null to serve every call
    fail_at: ?usize = null,
    /// Number of successful allocations so far
    allocation_count: usize = 0,
    /// Every allocation this tracker handed out
    events: std.ArrayList(AllocEvent) = .empty,
    /// Address of each live allocation and its index in `events`
    event_indices: std.AutoHashMapUnmanaged(usize, usize) = .empty,
    /// Frees of memory that was already freed
    duplicate_frees: usize = 0,
    /// Frees of memory this tracker never handed out
    invalid_frees: usize = 0,
    /// Storage remap replaced, kept when `retain_freed` is set
    old_storage: std.ArrayList(struct { bytes: []u8, alignment: std.mem.Alignment }) = .empty,
    /// Keeps replaced storage instead of freeing it, so tests can inspect it
    retain_freed: bool = false,

    /// Returns this tracker as an allocator
    pub fn allocator(self: *TrackingAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = remap,
            .free = free,
        } };
    }

    /// Releases every recorded allocation
    pub fn deinit(self: *TrackingAllocator) void {
        for (self.events.items) |event| {
            if (self.retain_freed or event.live) self.backing.rawFree(
                event.bytes,
                event.alignment,
                0,
            );
        }
        if (self.retain_freed) for (self.old_storage.items) |event| self.backing.rawFree(
            event.bytes,
            event.alignment,
            0,
        );
        self.events.deinit(self.backing);
        self.event_indices.deinit(self.backing);
        self.old_storage.deinit(self.backing);
    }

    /// Returns the number of allocations that were never freed
    pub fn outstanding(self: *const TrackingAllocator) usize {
        var count: usize = 0;
        for (self.events.items) |event| count += @intFromBool(event.live);
        return count;
    }

    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *TrackingAllocator = @ptrCast(@alignCast(raw));
        if (self.fail_at == self.allocation_count) return null;
        const index = self.allocation_count;
        const bytes = self.backing.rawAlloc(len, alignment, ra) orelse return null;
        self.events.append(
            self.backing,
            .{ .bytes = bytes[0..len], .alignment = alignment },
        ) catch {
            self.backing.rawFree(bytes[0..len], alignment, ra);
            return null;
        };
        self.event_indices.put(
            self.backing,
            @intFromPtr(bytes),
            self.events.items.len - 1,
        ) catch return null;
        self.allocation_count = index + 1;
        return bytes;
    }

    fn resize(
        raw: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ra: usize,
    ) bool {
        const self: *TrackingAllocator = @ptrCast(@alignCast(raw));
        const event = self.findLive(memory, alignment) orelse return false;
        if (!self.backing.rawResize(memory, alignment, new_len, ra)) return false;
        event.bytes = memory.ptr[0..new_len];
        return true;
    }

    fn remap(
        raw: *anyopaque,
        memory: []u8,
        alignment: std.mem.Alignment,
        new_len: usize,
        ra: usize,
    ) ?[*]u8 {
        const self: *TrackingAllocator = @ptrCast(@alignCast(raw));
        if (self.fail_at == self.allocation_count) return null;
        const index = self.allocation_count;
        const event = self.findLive(memory, alignment) orelse return null;
        const replacement = self.backing.rawAlloc(new_len, alignment, ra) orelse return null;
        @memcpy(replacement[0..@min(memory.len, new_len)], memory[0..@min(memory.len, new_len)]);
        if (self.retain_freed) {
            self.old_storage.append(
                self.backing,
                .{ .bytes = event.bytes, .alignment = alignment },
            ) catch {
                self.backing.rawFree(replacement[0..new_len], alignment, ra);
                return null;
            };
        } else {
            self.backing.rawFree(memory, alignment, ra);
        }
        event.bytes = replacement[0..new_len];
        const event_index = @intFromPtr(event) - @intFromPtr(self.events.items.ptr);
        self.event_indices.put(
            self.backing,
            @intFromPtr(replacement),
            event_index / @sizeOf(AllocEvent),
        ) catch return null;
        self.allocation_count = index + 1;
        return replacement;
    }

    fn free(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *TrackingAllocator = @ptrCast(@alignCast(raw));
        if (self.findLive(memory, alignment)) |event| {
            event.live = false;
            if (!self.retain_freed) self.backing.rawFree(memory, alignment, ra);
            return;
        }
        if (self.event_indices.get(@intFromPtr(memory.ptr))) |index| {
            const event = &self.events.items[index];
            if (event.bytes.ptr == memory.ptr and event.alignment == alignment) {
                if (self.retain_freed) {
                    for (self.events.items, 0..) |other, other_index| {
                        if (other_index != index and other.bytes.ptr == memory.ptr and
                            other.alignment == alignment and other.live) break;
                    } else {
                        self.duplicate_frees += 1;
                        return;
                    }
                } else {
                    self.duplicate_frees += 1;
                    return;
                }
            }
        }
        self.invalid_frees += 1;
    }

    fn findLive(self: *TrackingAllocator, memory: []u8, alignment: std.mem.Alignment) ?*AllocEvent {
        const index = self.event_indices.get(@intFromPtr(memory.ptr)) orelse return null;
        const event = &self.events.items[index];
        if (event.live and event.alignment == alignment) return event;
        return null;
    }
};

/// One object a `MemoryStore` received
pub const CapturedObject = struct {
    /// Whether the object is a Xorb or a shard
    kind: xet.store.ObjectKind,
    /// Content hash of the object
    hash: xet.Hash,
    /// A copy of the encoded bytes
    data: []u8,
    /// Decoded size of the object
    raw_size: u64,
};

pub fn publishFile(packing: *xet.store.Packing, file: *xet.store.Publisher) !xet.store.PublishResult {
    const result = try packing.endFile(file);
    try packing.seal();
    try packing.publish();
    return result;
}

/// Store that copies every object into memory
pub const MemoryStore = struct {
    /// Allocator for the copies
    allocator: std.mem.Allocator,
    /// Objects received so far
    objects: std.ArrayList(CapturedObject) = .empty,
    /// Index of the call that fails, or null to accept every call
    fail_on_put: ?usize = null,
    /// Number of calls received
    puts: usize = 0,
    /// Kind of the last call, even when it failed
    last_attempted_kind: ?xet.store.ObjectKind = null,
    /// Optional allocator counter read on each call
    allocation_count: ?*const usize = null,
    /// Allocator count when the first call happened
    put_allocation_count: ?usize = null,

    /// Returns this memory store as a `Store`
    pub fn store(self: *MemoryStore) xet.store.Store {
        return .{ .context = self, .put_fn = put };
    }

    pub fn packing(self: *MemoryStore, allocator: std.mem.Allocator) xet.store.Packing {
        return .init(allocator, self.store(), self.store(), .none);
    }

    /// Releases every copy
    pub fn deinit(self: *MemoryStore) void {
        for (self.objects.items) |object| self.allocator.free(object.data);
        self.objects.deinit(self.allocator);
    }

    /// Returns how many objects of `kind` were stored
    pub fn count(self: *const MemoryStore, kind: xet.store.ObjectKind) usize {
        var result: usize = 0;
        for (self.objects.items) |object| result += @intFromBool(object.kind == kind);
        return result;
    }

    fn put(raw: *anyopaque, object: xet.store.Object) !void {
        const self: *MemoryStore = @ptrCast(@alignCast(raw));
        self.last_attempted_kind = object.kind;
        if (self.put_allocation_count == null) {
            if (self.allocation_count) |allocation_count| self.put_allocation_count = allocation_count.*;
        }
        const index = self.puts;
        self.puts += 1;
        if (self.fail_on_put == index) return error.InjectedStoreFailure;
        const copy = try self.allocator.dupe(u8, object.data);
        errdefer self.allocator.free(copy);
        try self.objects.append(self.allocator, .{
            .kind = object.kind,
            .hash = object.hash,
            .data = copy,
            .raw_size = object.raw_size,
        });
    }
};

/// One canned response of the loopback server
pub const HttpResponse = struct {
    /// Send these wire bytes verbatim, e.g. for an interrupted response.
    raw: ?[]const u8 = null,
    /// Keep the connection open after sending a partial response.
    stall_ms: u32 = 0,
    /// Status the server answers with
    status: std.http.Status = .ok,
    /// Response body
    body: []const u8 = "",
    /// Content-Range header, when the response carries one
    content_range: ?[]const u8 = null,
    /// Content-Encoding header, when the response carries one
    content_encoding: ?[]const u8 = null,
};

/// Zig delivers a cancel request once, so only one read or write observes it
var cancel_at_read: ?usize = null;
var reads_seen: usize = 0;
var bytes_before_cancel: ?usize = null;
var cancel_at_write: ?usize = null;
var writes_seen: usize = 0;

fn cancelOneOperation(
    userdata: ?*anyopaque,
    operation: std.Io.Operation,
) std.Io.Cancelable!std.Io.Operation.Result {
    switch (std.meta.activeTag(operation)) {
        .net_read => {
            defer reads_seen += 1;
            if (cancel_at_read == reads_seen) return error.Canceled;
            if (bytes_before_cancel) |left| {
                if (left == 0) {
                    bytes_before_cancel = null;
                    return error.Canceled;
                }
                var read = operation.net_read;
                for (read.data) |buf| {
                    if (buf.len == 0) continue;
                    var parts = [_][]u8{buf[0..@min(buf.len, left)]};
                    read.data = &parts;
                    const result = try std.testing.io.vtable.operate(
                        userdata,
                        .{ .net_read = read },
                    );
                    if (result.net_read) |got| bytes_before_cancel = left - got.data_len else |_| {}
                    return result;
                }
            }
        },
        .net_write => {
            defer writes_seen += 1;
            if (cancel_at_write == writes_seen) return error.Canceled;
        },
        else => {},
    }
    return std.testing.io.vtable.operate(userdata, operation);
}

const cancel_vtable: std.Io.VTable = cancel: {
    var vtable = std.testing.io.vtable.*;
    vtable.operate = cancelOneOperation;
    // Drive timed socket reads through the instrumented operate callback.
    vtable.batchAwaitConcurrent = struct {
        fn unavailable(_: ?*anyopaque, _: *std.Io.Batch, _: std.Io.Timeout) std.Io.Batch.AwaitConcurrentError!void {
            return error.ConcurrencyUnavailable;
        }
    }.unavailable;
    break :cancel vtable;
};

/// Cancels the read numbered `fail_at` while later reads succeed
pub fn cancelAtRead(fail_at: usize) std.Io {
    cancel_at_read = fail_at;
    reads_seen = 0;
    return .{ .userdata = std.testing.io.userdata, .vtable = &cancel_vtable };
}

/// Cancels the read that passes `limit` bytes
pub fn cancelAfterReadBytes(limit: usize) std.Io {
    bytes_before_cancel = limit;
    return .{ .userdata = std.testing.io.userdata, .vtable = &cancel_vtable };
}

/// Cancels the write numbered `fail_at` while later writes succeed
pub fn cancelAtWrite(fail_at: usize) std.Io {
    cancel_at_write = fail_at;
    writes_seen = 0;
    return .{ .userdata = std.testing.io.userdata, .vtable = &cancel_vtable };
}

/// Disarms every cancel rule
pub fn stopCanceling() void {
    cancel_at_read = null;
    cancel_at_write = null;
    bytes_before_cancel = null;
}

/// Records whether a close reaches a parked accept
pub const PausedAccept = struct {
    /// Set while the serve task is parked in the gated accept
    parked: std.atomic.Value(bool) = .init(false),
    /// Counts closes that reached a still-parked accept
    closes_while_serving: std.atomic.Value(usize) = .init(0),

    /// Waits until the serve task is parked in the gated accept
    pub fn awaitParked(self: *PausedAccept) void {
        while (!self.parked.load(.acquire)) std.Thread.yield() catch {};
    }
};

var paused: ?*PausedAccept = null;
/// Arms the next accept, since only that call may park
var pause_pending: bool = false;

fn pauseNextAccept() std.Io.Cancelable!void {
    if (pause_pending) {
        pause_pending = false;
        const state = paused.?;
        state.parked.store(true, .release);
        defer state.parked.store(false, .release);
        var word: u32 = 0;
        std.testing.io.vtable.futexWait(std.testing.io.userdata, &word, 0, .none) catch
            return error.Canceled;
        return error.Canceled;
    }
}

fn pausedOperation(userdata: ?*anyopaque, op: std.Io.Operation) std.Io.Cancelable!std.Io.Operation.Result {
    if (op == .net_accept) try pauseNextAccept();
    return std.testing.io.vtable.operate(userdata, op);
}

fn pausedAccept(
    userdata: ?*anyopaque,
    server: std.Io.net.Socket.Handle,
    options: std.Io.net.Server.AcceptOptions,
) std.Io.net.Server.AcceptError!std.Io.net.Socket {
    try pauseNextAccept();
    return std.testing.io.vtable.netAccept(userdata, server, options);
}

fn watchedClose(userdata: ?*anyopaque, sockets: []const std.Io.net.Socket) void {
    if (paused) |state| {
        if (state.parked.load(.acquire)) _ = state.closes_while_serving.fetchAdd(1, .acq_rel);
    }
    return std.testing.io.vtable.netClose(userdata, sockets);
}

var paused_vtable: std.Io.VTable = undefined;

/// Parks the next accept on this runtime until cancellation.
pub fn pauseAccepts(state: *PausedAccept) std.Io {
    paused = state;
    pause_pending = true;
    paused_vtable = std.testing.io.vtable.*;
    if (@hasField(std.Io.VTable, "netAccept")) {
        paused_vtable.netAccept = pausedAccept;
    } else {
        paused_vtable.operate = pausedOperation;
    }
    paused_vtable.netClose = watchedClose;
    return .{ .userdata = std.testing.io.userdata, .vtable = &paused_vtable };
}

/// One request the loopback server received
pub const HttpExchange = struct {
    /// Request target
    target: []u8,
    /// Range header, when the request carried one
    range: ?[]u8,
    /// Accept-Encoding header, when the request carried one
    accept_encoding: ?[]u8,
    /// Request body
    body: []u8,
};

/// Loopback HTTP server that answers with canned responses.
/// Each connection is independent, so a failed request does not disturb the next.
pub const Loopback = struct {
    /// Allocator for the server state
    allocator: std.mem.Allocator,
    /// Runtime for the listener and requests.
    io: std.Io,
    /// The listening socket
    server: std.Io.net.Server,
    /// Origin the test client should connect to
    origin: []u8,
    /// Responses to serve, in order
    responses: []const HttpResponse,
    /// Shard served as a global dedup lookup, when set
    global_dedup_shard: ?[]const u8 = null,
    /// True when the server stops once it served the shard
    stop_after_shard: bool = false,
    /// Status for chunk lookups, when the test overrides it
    lookup_status: ?std.http.Status = null,
    /// Status for Xorb uploads, when the test overrides it
    xorb_status: ?std.http.Status = null,
    /// Requests received so far
    exchanges: std.ArrayList(HttpExchange) = .empty,
    /// Guards `exchanges`
    exchange_mutex: std.Io.Mutex = .init,
    /// Serve tasks that are still running
    futures: std.ArrayList(std.Io.Future(void)) = .empty,

    /// Starts a listener on a free loopback port
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        responses: []const HttpResponse,
    ) !Loopback {
        var address = std.Io.net.IpAddress{ .ip4 = .loopback(0) };
        var server = try address.listen(io, .{});
        errdefer server.deinit(io);
        address.setPort(server.socket.address.getPort());
        const origin = try std.fmt.allocPrint(allocator, "http://{f}", .{address});
        return .{
            .allocator = allocator,
            .io = io,
            .server = server,
            .origin = origin,
            .responses = responses,
        };
    }

    /// Starts the serve task
    pub fn start(self: *Loopback) !void {
        if (self.futures.items.len != 0) return error.TestServerAlreadyStarted;
        const future = try self.io.concurrent(serve, .{self});
        try self.futures.append(self.allocator, future);
    }

    /// Serves one global dedup shard and then stops
    pub fn startGlobalDedup(self: *Loopback, shard_bytes: ?[]const u8) !void {
        self.global_dedup_shard = shard_bytes;
        self.stop_after_shard = true;
        try self.start();
    }

    /// Waits for the serve task
    pub fn finish(self: *Loopback) !void {
        try std.testing.expectEqual(@as(usize, 1), self.futures.items.len);
        self.futures.items[0].await(self.io);
    }

    /// Stops serving and releases the recorded requests
    pub fn deinit(self: *Loopback) void {
        for (self.futures.items) |*future| future.cancel(self.io);
        self.server.deinit(self.io);
        self.futures.deinit(self.allocator);
        for (self.exchanges.items) |exchange| {
            self.allocator.free(exchange.target);
            if (exchange.range) |range| self.allocator.free(range);
            if (exchange.accept_encoding) |value| self.allocator.free(value);
            self.allocator.free(exchange.body);
        }
        self.exchanges.deinit(self.allocator);
        self.allocator.free(self.origin);
    }

    /// Returns a signed object URL on this server
    pub fn objectUrl(self: *const Loopback, allocator: std.mem.Allocator) ![]u8 {
        return std.fmt.allocPrint(allocator, "{s}/object", .{self.origin});
    }

    fn serve(self: *Loopback) void {
        if (self.stop_after_shard) {
            while (true) {
                const shard = self.handleOne(.{}) catch return;
                if (shard) return;
            }
        }
        for (self.responses) |response| _ = self.handleOne(response) catch return;
    }

    /// Reports whether the request was a shard upload
    fn handleOne(self: *Loopback, response: HttpResponse) !bool {
        var connection = try self.server.accept(self.io);
        defer connection.close(self.io);
        var read_buffer: [16 * 1024]u8 = undefined;
        var write_buffer: [16 * 1024]u8 = undefined;
        var reader = connection.reader(self.io, &read_buffer);
        var writer = connection.writer(self.io, &write_buffer);
        var http_server = std.http.Server.init(&reader.interface, &writer.interface);
        var request = try http_server.receiveHead();
        const target = try self.allocator.dupe(u8, request.head.target);
        var range: ?[]u8 = null;
        var accept_encoding: ?[]u8 = null;
        var body: ?[]u8 = null;
        var owned = true;
        defer if (owned) {
            self.allocator.free(target);
            if (range) |value| self.allocator.free(value);
            if (accept_encoding) |value| self.allocator.free(value);
            if (body) |value| self.allocator.free(value);
        };
        var iterator = request.iterateHeaders();
        while (iterator.next()) |header| {
            if (std.ascii.eqlIgnoreCase(header.name, "range")) {
                range = try self.allocator.dupe(u8, header.value);
            }
            if (std.ascii.eqlIgnoreCase(header.name, "accept-encoding")) {
                accept_encoding = try self.allocator.dupe(u8, header.value);
            }
        }
        var body_buffer: [4096]u8 = undefined;
        const body_reader = request.readerExpectNone(&body_buffer);
        body = try body_reader.allocRemaining(self.allocator, .limited(96 * 1024 * 1024));
        self.exchange_mutex.lockUncancelable(self.io);
        self.exchanges.append(self.allocator, .{
            .target = target,
            .range = range,
            .accept_encoding = accept_encoding,
            .body = body.?,
        }) catch |err| {
            self.exchange_mutex.unlock(self.io);
            return err;
        };
        self.exchange_mutex.unlock(self.io);
        owned = false;
        if (response.raw) |raw| {
            try writer.interface.writeAll(raw);
            try writer.interface.flush();
            if (response.stall_ms != 0) try std.Io.sleep(self.io, .fromMilliseconds(response.stall_ms), .awake);
            return false;
        }
        var headers: [2]std.http.Header = undefined;
        var header_count: usize = 0;
        if (response.content_range) |value| {
            headers[header_count] = .{ .name = "Content-Range", .value = value };
            header_count += 1;
        }
        if (response.content_encoding) |value| {
            headers[header_count] = .{ .name = "Content-Encoding", .value = value };
            header_count += 1;
        }
        var actual_response = response;
        if (self.lookup_status != null and std.mem.startsWith(u8, target, "/v1/chunks/")) {
            actual_response.status = self.lookup_status.?;
        } else if (self.global_dedup_shard != null and std.mem.startsWith(
            u8,
            target,
            "/v1/chunks/",
        )) {
            actual_response.body = self.global_dedup_shard.?;
        } else if (self.stop_after_shard and std.mem.startsWith(u8, target, "/v1/chunks/")) {
            actual_response.status = .not_found;
        } else if (self.stop_after_shard and std.mem.endsWith(u8, target, "/shards")) {
            actual_response.body =
                \\{"type":"result"}
            ;
        }
        if (self.xorb_status) |status| {
            if (std.mem.startsWith(u8, target, "/v1/xorbs/")) actual_response.status = status;
        }
        try request.respond(actual_response.body, .{
            .status = actual_response.status,
            .keep_alive = false,
            .extra_headers = headers[0..header_count],
        });
        return std.mem.endsWith(u8, target, "/shards");
    }
};

/// One record of an uncompressed Xorb
pub const XorbChunk = struct {
    /// Decoded bytes of the chunk
    bytes: []const u8,
    /// Start of the record in the object
    record_start: usize,
    /// End of the record in the object
    record_end: usize,
};

/// Reads every record of a complete or footerless uncompressed Xorb
pub fn readUncompressedXorb(allocator: std.mem.Allocator, bytes: []const u8) ![]XorbChunk {
    if (bytes.len < 4) return error.TestInvalidXorb;
    const footer_length = std.mem.readInt(u32, bytes[bytes.len - 4 ..][0..4], .little);
    const footer_start = if (footer_length <= bytes.len - 4 and
        footer_length >= 60 and bytes.len - 4 - footer_length >= 8 and
        std.mem.eql(u8, bytes[bytes.len - 4 - footer_length ..][0..8], "XETBLOB\x01"))
        bytes.len - 4 - footer_length
    else
        bytes.len;
    var chunks: std.ArrayList(XorbChunk) = .empty;
    errdefer chunks.deinit(allocator);
    var position: usize = 0;
    while (position + 8 <= footer_start) {
        const start = position;
        const header = bytes[position..][0..8];
        if (header[0] != 0) return error.TestInvalidXorb;
        const compressed_size = std.mem.readInt(u24, header[1..4], .little);
        const raw_size = std.mem.readInt(u24, header[5..8], .little);
        position += 8;
        if (header[4] != 0 or compressed_size != raw_size or position + raw_size > footer_start)
            return error.TestInvalidXorb;
        try chunks.append(allocator, .{
            .bytes = bytes[position..][0..raw_size],
            .record_start = start,
            .record_end = position + raw_size,
        });
        position += raw_size;
        if (position == footer_start) break;
    }
    if (position != footer_start) return error.TestInvalidXorb;
    return chunks.toOwnedSlice(allocator);
}

/// Builds a repeatable test hash from a domain and an index
pub fn syntheticHash(domain: u8, index: usize) xet.Hash {
    var digest: xet.Hash = @splat(0);
    digest[0] = domain;
    std.mem.writeInt(u64, digest[24..32], index, .little);
    return digest;
}

/// Builds a shard that a global dedup lookup can serve
pub fn makeGlobalDedupShard(
    allocator: std.mem.Allocator,
    object: *const xet.xorb.Serialized,
    key: ?xet.Hash,
) ![]u8 {
    const chunks = try allocator.dupe(xet.hash.Node, object.nodes);
    defer allocator.free(chunks);
    if (key) |hmac_key| {
        for (chunks) |*chunk| chunk.hash = xet.hash.keyed(hmac_key, &chunk.hash);
    }
    var metadata = object.record();
    metadata.chunks = chunks;
    const bytes = try xet.shard.serialize(allocator, &.{}, &.{metadata});
    if (key) |hmac_key| @memcpy(bytes[bytes.len - xet.shard.footer_size + 72 ..][0..32], &hmac_key);
    return bytes;
}

/// Returns 600,000 bytes of repeatable test data.
pub fn deterministicData(allocator: std.mem.Allocator) ![]u8 {
    const data = try allocator.alloc(u8, 600_000);
    for (data, 0..) |*byte, index| byte.* = @truncate(index *% 73 +% index / 131);
    return data;
}

/// A recon result frame
pub const result_json =
    \\{"type":"result"}
;
/// A recon frame for one validating file
pub const validating_frame =
    \\{"type":"validating","verified":1,"total":1}
;
/// A recon error frame
pub const upload_error_frame =
    \\{"type":"error","message":"rejected","retryable":false}
;

/// Checks the bytes the server should receive for a fixture Xorb
pub fn checkXorbBody(body: []const u8) !void {
    const golden = [_]u8{ 0, 3, 0, 0, 0, 3, 0, 0, 'A', 'A', 'A' };
    try std.testing.expectEqualSlices(u8, &golden, body);
}

/// Checks the bytes the server should receive for a fixture shard
pub fn checkShardBody(shard_bytes: []const u8) !void {
    const cas_bookend = @as([32]u8, @splat(0xff)) ++ @as([16]u8, @splat(0));
    const cas_end = std.mem.lastIndexOf(u8, shard_bytes, &cas_bookend) orelse
        return error.TestMissingCasBookend;
    const footer_offset = std.mem.readInt(u64, shard_bytes[40..48], .little);
    try std.testing.expectEqual(@as(u64, 0), footer_offset);
    try std.testing.expectEqual(cas_end + cas_bookend.len, shard_bytes.len);
    if (cas_end < 96) return error.TestTruncatedCasSection;
    const xorb_record = cas_end - 96;
    try std.testing.expectEqual(@as(u32, 11), std.mem.readInt(
        u32,
        shard_bytes[xorb_record + 44 ..][0..4],
        .little,
    ));
}

/// Uploads one buffer with a one-shot client call
pub fn uploadBytes(
    client: *xet.Client,
    bytes: []const u8,
    options: xet.store.PackOptions,
) !xet.store.PublishResult {
    var source: std.Io.Reader = .fixed(bytes);
    return client.upload(.{ .reader = &source }, .{ .pack = options });
}

/// Adds one buffer to a session
pub fn addBytes(session: *xet.Client.UploadSession, bytes: []const u8) !void {
    var source: std.Io.Reader = .fixed(bytes);
    _ = try session.add(.{ .reader = &source });
}
