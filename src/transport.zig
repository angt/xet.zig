//! Send CAS and Hub requests using the connection pool's I/O runtime.
//! Keep the transport alive while the pool can reuse its connections.

const std = @import("std");
const Io = std.Io;
const Client = std.http.Client;
const Transport = @This();

io: Io,
/// Connect and socket read timeout. Uploads check progress once per interval.
/// Zero runs synchronously on runtimes without concurrent tasks.
timeout_ms: u32 = 60_000,

fn timeout(t: *const Transport) Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(t.timeout_ms), .clock = .awake } };
}

/// Use an idle connection for ordinary GETs without scheduling a task.
/// Leave proxy setup, DNS, TCP and TLS negotiation to std.http.Client.
fn cached(t: *const Transport, client: *Client, uri: std.Uri, options: Client.RequestOptions) !?Client.Request {
    if (client.http_proxy != null or client.https_proxy != null) return null;
    const protocol = Client.Protocol.fromUri(uri) orelse return null;
    var buf: [Io.net.HostName.max_len]u8 = undefined;
    const conn = try client.connection_pool.findConnection(t.io, .{
        .host = Io.net.HostName.fromUri(uri, &buf) catch return null,
        .port = uri.port orelse if (protocol == .tls) @as(u16, 443) else 80,
        .protocol = protocol,
    }) orelse return null;
    var opts = options;
    opts.connection = conn;
    errdefer client.connection_pool.release(conn, t.io);
    return try client.request(.GET, uri, opts);
}

/// Send one request. The caller decides which operations are safe to replay.
pub fn send(
    t: *const Transport,
    client: *Client,
    method: std.http.Method,
    uri: std.Uri,
    options: Client.RequestOptions,
    body: ?[]const u8,
) !Client.Request {
    return t.sendQueued(client, method, uri, options, body, null);
}

/// Optionally bound queued starts for timed sends. A permit is returned
/// as soon as the task starts, before DNS, TCP or TLS. Pool hits skip it.
pub fn sendQueued(
    t: *const Transport,
    client: *Client,
    method: std.http.Method,
    uri: std.Uri,
    options: Client.RequestOptions,
    body: ?[]const u8,
    start: ?*Io.Semaphore,
) !Client.Request {
    std.debug.assert(options.connection == null and options.redirect_behavior == .unhandled);
    var state: Send = .{};
    if (t.timeout_ms == 0) return transmit(try client.request(method, uri, options), body, &state);
    const timed: Io = .{ .userdata = @constCast(t), .vtable = &socket_vtable };
    if (method == .GET and body == null) {
        if (try t.cached(client, uri, options)) |req| {
            const conn = req.connection.?;
            conn.stream_reader.io = timed;
            conn.stream_writer.io = timed;
            const sent = try transmit(req, null, &state);
            conn.stream_writer.io = t.io;
            return sent;
        }
    }

    // A connect includes DNS and the TLS handshake. A blocking send can
    // stall even after a socket is writable, so cancel the whole operation.
    var deadline = t.timeout().toDeadline(t.io);
    if (start) |sem| sem.waitTimeout(t.io, deadline) catch |err| switch (err) {
        error.Canceled => return error.Canceled,
        error.Timeout => return error.ConnectionTimedOut,
    };
    var task = t.io.concurrent(Send.run, .{ &state, client, method, uri, options, body, start }) catch |err| {
        if (start) |sem| sem.post(t.io);
        return err;
    };
    while (true) : (deadline = t.timeout().toDeadline(t.io)) {
        state.done.waitTimeout(t.io, deadline) catch |err| {
            if (err == error.Timeout and state.progress.swap(false, .monotonic)) continue;
            if (task.cancel(t.io)) |sent| {
                var req = sent;
                req.connection.?.closing = true;
                req.deinit();
            } else |_| {}
            return if (err == error.Canceled) error.Canceled else error.ConnectionTimedOut;
        };
        const req = try task.await(t.io);
        req.connection.?.stream_reader.io = timed;
        return req;
    }
}

const Send = struct {
    done: Io.Event = .unset,
    progress: std.atomic.Value(bool) = .init(false),

    fn run(
        s: *Send,
        client: *Client,
        method: std.http.Method,
        uri: std.Uri,
        opts: Client.RequestOptions,
        body: ?[]const u8,
        start: ?*Io.Semaphore,
    ) anyerror!Client.Request {
        if (start) |sem| sem.post(client.io);
        defer s.done.set(client.io);
        return transmit(try client.request(method, uri, opts), body, s);
    }

    fn upload(s: *Send, req: *Client.Request, data: []const u8) !void {
        req.transfer_encoding = .{ .content_length = data.len };
        var bw = try req.sendBodyUnflushed(&.{});
        var left = data;
        while (left.len != 0) {
            const n = @min(left.len, 1024 * 1024);
            try bw.writer.writeAll(left[0..n]);
            left = left[n..];
            s.progress.store(true, .monotonic);
        }
        try bw.end();
        try req.connection.?.flush();
    }
};

fn transmit(request: Client.Request, body: ?[]const u8, state: *Send) !Client.Request {
    var req = request;
    errdefer {
        req.connection.?.closing = true;
        req.deinit();
    }
    const encoding = req.headers.accept_encoding;
    if (encoding == .override and std.mem.eql(u8, encoding.override, "identity")) {
        req.accept_encoding = @splat(false);
        req.accept_encoding[@backingInt(std.http.ContentEncoding.identity)] = true;
    }
    const result = if (body) |bytes| state.upload(&req, bytes) else req.sendBodiless();
    result catch |err| return req.connection.?.stream_writer.err orelse err;
    req.extra_headers = &.{};
    return req;
}

// Limit socket reads underneath TLS and HTTP, including response cleanup.
const socket_vtable: Io.VTable = blk: {
    var v = Io.failing.vtable.*;
    v.operate = operate;
    break :blk v;
};

fn operate(raw: ?*anyopaque, op: Io.Operation) Io.Cancelable!Io.Operation.Result {
    const t: *const Transport = @ptrCast(@alignCast(raw));
    const result = t.timedOperation(op) catch |err| switch (err) {
        error.ConcurrencyUnavailable => t.runTask(op),
        else => err,
    };
    return result catch |err| {
        if (err == error.Canceled) return error.Canceled;
        const failure = if (err == error.Timeout) error.ConnectionTimedOut else error.SystemResources;
        return switch (op) {
            .net_read => .{ .net_read = failure },
            .net_write => .{ .net_write = failure },
            else => unreachable,
        };
    };
}

fn timedOperation(t: *const Transport, op: Io.Operation) !Io.Operation.Result {
    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(t.io);
    batch.addAt(0, op);
    try batch.awaitConcurrent(t.io, t.timeout());
    return batch.next().?.result;
}

// Some backends support concurrent tasks but cannot batch socket operations.
fn runTask(t: *const Transport, op: Io.Operation) !Io.Operation.Result {
    const Task = struct {
        fn run(io: Io, operation: Io.Operation, done: *Io.Event) Io.Cancelable!Io.Operation.Result {
            defer done.set(io);
            return io.operate(operation);
        }
    };
    var done: Io.Event = .unset;
    var task = try t.io.concurrent(Task.run, .{ t.io, op, &done });
    done.waitTimeout(t.io, t.timeout().toDeadline(t.io)) catch |err| {
        _ = task.cancel(t.io) catch {};
        return err;
    };
    return task.await(t.io);
}

/// Read the response head and map transport failures to request errors.
pub fn receive(req: *Client.Request) !Client.Response {
    return req.receiveHead(&.{}) catch |err| {
        if (req.connection) |conn| {
            conn.closing = true;
            if (err == error.ReadFailed) return conn.getReadError() orelse err;
        }
        return err;
    };
}

/// Only for ReadFailed from the HTTP reader. A decoder can fail independently.
pub fn bodyError(req: *const Client.Request, fallback: anyerror) anyerror {
    if (req.reader.body_err) |err| return err;
    const conn = req.connection orelse return fallback;
    return conn.getReadError() orelse fallback;
}

/// Zig's fixed-length body reader can return EOF with bytes outstanding.
pub fn checkBody(res: *const Client.Response) !void {
    if (res.request.reader.state == .body_remaining_content_length) return error.HttpRequestTruncated;
}

/// One budget per logical operation, including streamed shard errors.
pub const Retry = struct {
    attempts: usize = 0,
    after_ms: u32 = 0,
    const delays = [_]u32{ 250, 1000 };
    const max_delay = 60;
    /// A retry budget with no retries remaining.
    pub const none: Retry = .{ .attempts = delays.len };

    /// Whether another delay and request are permitted.
    pub fn available(r: Retry) bool {
        return r.attempts < delays.len;
    }

    /// Map a retryable status to an error and honor the server delay if present.
    pub fn status(r: *Retry, res: *const Client.Response) !void {
        const err: anyerror = switch (res.head.status) {
            .too_many_requests => error.RateLimited,
            .request_timeout, .internal_server_error, .bad_gateway, .service_unavailable, .gateway_timeout => error.ServerError,
            else => return,
        };
        if (res.request.connection) |conn| conn.closing = true;
        var headers = res.head.iterateHeaders();
        while (headers.next()) |header| {
            if (std.ascii.eqlIgnoreCase(header.name, "retry-after")) {
                // Don't retry earlier than a long or date-based Retry-After.
                const value = std.mem.trim(u8, header.value, " \t");
                const seconds = std.fmt.parseUnsigned(u32, value, 10) catch max_delay + 1;
                if (seconds > max_delay) {
                    r.* = .none;
                    return err;
                }
                r.after_ms = seconds * 1000;
                break;
            }
        }
        return err;
    }

    /// Wait before replaying a transient failure or return the original error.
    pub fn wait(r: *Retry, io: Io, err: anyerror) !void {
        switch (err) {
            error.RateLimited, error.ServerError, error.RetryShard => {},
            error.Timeout, error.ConnectionTimedOut, error.ConnectionResetByPeer, error.ConnectionRefused => {},
            error.SocketUnconnected, error.BrokenPipe, error.TlsConnectionTruncated => {},
            error.NetworkDown, error.NetworkUnreachable, error.HostUnreachable => {},
            error.NameServerFailure, error.TemporaryNameServerFailure => {},
            error.HttpConnectionClosing, error.HttpRequestTruncated, error.HttpChunkTruncated => {},
            else => return err,
        }
        if (!r.available()) return err;
        // Spread retries from concurrent transfers over a quarter of the delay.
        var random: u8 = undefined;
        io.random(std.mem.asBytes(&random));
        const base = delays[r.attempts];
        const ms = @min(max_delay * 1000, @max(r.after_ms, base) + base * random / 1024);
        r.attempts += 1;
        r.after_ms = 0;
        try Io.sleep(io, .fromMilliseconds(ms), .awake);
    }
};
