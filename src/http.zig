//! HTTP adapter for CAS publication, reconstruction and remote deduplication.
//! Obtain the endpoint and token from the application. Keep each shared client
//! in one authorization scope and configure its resources before the first call.

const constants = @import("constants.zig");
const std = @import("std");
const Compute = @import("compute.zig");
const Scan = @import("scan.zig");
const metrics = @import("stats.zig");
const budgets = @import("budget.zig");
const module = @This();
const chunker = @import("chunker.zig");
const hashing = @import("hash.zig");
const recon = @import("recon.zig");
const shard = @import("shard.zig");
const xorb = @import("xorb.zig");
const storage = @import("store.zig");
const stream = @import("stream.zig");
const concurrent = @import("concurrent.zig");
const dedup = @import("dedup.zig");
const uploading = @import("upload.zig");
const Download = @import("download.zig");
const Output = Download.Output;
const Producer = @import("fill.zig").Producer;
const Cache = @import("cache.zig");
const Pack = @import("pack.zig");
const verify = @import("verify.zig");

const transfer_buffer_size = stream.scratch_buffer_size;

/// Errors the store can report for a request
pub const Error = error{
    BadRequest,
    Unauthorized,
    Forbidden,
    NotFound,
    NotImplemented,
    ShardUploadFailed,
    RangeNotSatisfiable,
    RateLimited,
    ServerError,
    InvalidResponse,
    ResponseTooLarge,
};

/// One CAS endpoint and its connection pool. Configure the client before sharing it.
/// Keep it at a stable address while any session, store, opener or source refers to
/// it.
pub const Client = struct {
    /// HTTP request helper shared with applications that also access a Hub.
    pub const Transport = @import("transport.zig");
    /// One producer can pack several files and share deduplication metadata.
    pub const UploadSession = module.UploadSession;
    /// Optional remote chunk lookups. Local indexes and explicitly supplied
    /// base IDs remain usable with every policy.
    pub const Probes = struct {
        /// How often to try the first chunk, independent of sampling.
        first: enum { auto, per_file, per_session, adaptive, never } = .auto,
        /// Auto backs off below this file size. Streams of unknown size probe per file.
        per_file_min: u64 = 256 << 10,
        /// Also look up chunks eligible for the global index.
        sample: bool = true,
        /// Multiply the adaptive interval after each miss. Zero or one keeps it constant.
        backoff: u16 = 16,

        /// Disable remote first-chunk and sampled lookups. Local reuse stays enabled.
        pub const none: Probes = .{ .first = .never, .sample = false };

        fn canPrefetch(p: Probes) bool {
            return p.first == .auto or p.first == .per_file;
        }

        // Inspect only the metadata needed to decide whether to back off.
        fn extent(p: Probes, parts: anytype) u64 {
            if (p.first != .auto) return 0;
            var n: u64 = 0;
            for (parts) |part| {
                n +|= if (@TypeOf(part) == hashing.Node) part.size else part.data.len;
                if (n >= p.per_file_min) break;
            }
            return n;
        }
    };

    /// Packing and scheduling are independent for each upload.
    pub const UploadOptions = struct {
        pack: storage.PackOptions = .{},
        /// Optional session cap. Defaults to the shared request count or two.
        limits: ?uploading.Session.Limits = null,
        /// Start queuing Xorbs once the raw or encoded size reaches this many bytes.
        queue_threshold: u32 = 4 << 20,
        probes: Probes = .{},
    };
    /// A whole-file transfer verifies the requested ID. A byte range can end at EOF
    /// and carries no independent whole-file guarantee.
    pub const DownloadOptions = struct {
        /// Inclusive offsets. An inverted interval or a length above u64 fails with
        /// error.InvalidRange before any request. Null selects the whole file.
        range: ?stream.ByteRange = null,
        /// Reuse matching ranges for a complete file with canonical boundaries.
        base: ?Download.Base = null,
        /// Optional exclusive scratch for local reuse with a non-rewindable
        /// writer. Used only on a match and only if the whole result fits.
        reuse_buffer: []u8 = &.{},
        /// Override stored Xorb boundaries for a source that splits chunks
        /// differently from the upload. A custom strategy bypasses the decoded cache.
        strategy: ?chunker.Strategy = null,
        /// Appends whole-file chunks in order with the client allocator. Discard new
        /// entries on error. Incompatible with `range`.
        chunks: ?*std.ArrayList(hashing.Node) = null,
        /// Maximum concurrent reconstruction terms. One keeps requests serial.
        /// Verification can still use multiple compute lanes.
        /// Large terms and staging limits can reduce the active count.
        /// Zero is invalid.
        window: usize = concurrent.default_window,

        fn cacheOptions(opts: DownloadOptions, client: *const Client) Cache.ReadOptions {
            return .{ .window = client.requestLimit(opts.window), .chunks = opts.chunks, .compute = client.compute() };
        }

        fn validate(opts: DownloadOptions, client: *const Client) !void {
            if (opts.base != null and (opts.range != null or opts.strategy != null)) return error.InvalidOptions;
            if (client.requestLimit(opts.window) == 0) return error.InvalidConcurrency;
            if (opts.chunks != null and opts.range != null) return error.InvalidOptions;
            if (opts.range) |r| _ = try stream.rangeLength(r);
        }
    };

    /// Use a thread-safe allocator for concurrent requests or parallel transfers.
    allocator: std.mem.Allocator,
    /// Store origin without a version suffix
    endpoint: []u8,
    /// Authorization header value
    bearer: []u8,
    /// Borrowed private directory for upload deduplication hints. Keep it open for the
    /// lifetime of the client.
    shard_cache: ?std.Io.Dir = null,
    /// Borrowed decoded data for one authorization scope. Cache hits may bypass HTTP.
    cache: ?*Cache = null,
    /// Optional local files for verified whole-file downloads.
    files: ?Download.Files = null,
    /// Optional shared limits. Set before the first request and keep alive through deinit.
    budget: ?*budgets.Budget = null,
    /// Optional caller-owned counters. Configure before sharing the client.
    stats: ?*metrics.Stats = null,
    /// Per-file target for decoded read-ahead outside the cache. Zero streams
    /// one term at a time. Reuse, transport and verification use separate memory.
    prefetch_bytes: usize = 2 * constants.max_xorb_size,
    /// The HTTP connection pool
    http_client: std.http.Client,
    /// HTTP timeouts shared by all requests made by this client.
    transport: Transport,
    // Only the launch of a cold Xorb request needs this permit.
    xorb_starts: std.Io.Semaphore = .{ .permits = 1 },
    /// Confirmed reconstruction version. Zero probes v2 first.
    recon_version: std.atomic.Value(u8) = .init(0),
    /// Learned reconstruction POST limit. Zero selects GET.
    post_limit: std.atomic.Value(u8) = .init(DownloadBatch.limit),
    /// Shard API version, lowered to 1 when the server answers 404 or 501
    shard_version: std.atomic.Value(u8) = .init(2),

    /// Copies the endpoint and token. Pass the origin with an optional `/v1` or `/v2`
    /// suffix and the token without the Bearer scheme.
    pub fn init(
        allocator: std.mem.Allocator,
        io: std.Io,
        endpoint: []const u8,
        access_token: []const u8,
    ) !Client {
        const trimmed = std.mem.trimEnd(u8, endpoint, "/");
        const origin = std.mem.cutSuffix(u8, trimmed, "/v1") orelse std.mem.cutSuffix(u8, trimmed, "/v2") orelse trimmed;
        const owned_endpoint = try allocator.dupe(u8, origin);
        errdefer allocator.free(owned_endpoint);
        return .{
            .allocator = allocator,
            .endpoint = owned_endpoint,
            .bearer = try std.fmt.allocPrint(allocator, "Bearer {s}", .{access_token}),
            .transport = .{ .io = io },
            .http_client = .{
                .allocator = allocator,
                .io = io,
                .read_buffer_size = 64 * 1024,
                .write_buffer_size = 8 * 1024,
            },
        };
    }

    /// Releases the pool and credentials. Finish all requests and sessions first.
    pub fn deinit(self: *Client) void {
        self.http_client.deinit();
        self.allocator.free(self.endpoint);
        self.allocator.free(self.bearer);
        self.* = undefined;
    }

    fn compute(self: *const Client) ?Compute {
        return if (self.budget) |b| b.compute else null;
    }

    fn requestLimit(self: *const Client, limit: usize) usize {
        return if (self.budget) |b| @min(limit, b.requests) else limit;
    }

    /// Returns a store that borrows this client.
    pub fn store(self: *Client) storage.Store {
        return .{ .context = self, .put_fn = putObject };
    }

    /// Opens object URLs through this client. Close each reader through the same
    /// opener.
    pub fn opener(self: *Client) stream.Opener {
        return .{
            .context = self,
            .open_fn = openObject,
            .open_verified_fn = openVerifiedObject,
            .close_fn = closeObject,
            .read_error_fn = readObjectError,
        };
    }

    /// Shares Xorbs and deduplication metadata across files. Keep the session at a
    /// stable address while in use. Call `finish` to publish and `deinit` to free
    /// resources.
    pub fn uploadSession(
        self: *Client,
        allocator: std.mem.Allocator,
        opts: UploadOptions,
    ) !Client.UploadSession {
        try opts.pack.validate();
        var limits = opts.limits orelse uploading.Session.Limits{};
        if (self.budget) |b| {
            limits.max_requests = if (opts.limits == null) b.requests else @min(limits.max_requests, b.requests);
            limits.max_bytes = @min(limits.max_bytes, b.staging_bytes);
        }
        if (limits.max_requests == 0) return error.InvalidConcurrency;
        const io = self.http_client.io;
        var core = uploading.Core.init(allocator, self.store(), io);
        errdefer core.deinit();
        if (self.shard_cache) |dir| try loadHints(dir, io, self.endpoint, &core.index);
        return .{
            .client = self,
            .opts = opts.pack,
            .probes = opts.probes,
            .queue_threshold = opts.queue_threshold,
            .limits = limits,
            .global = .{ .client = self, .allocator = allocator },
            .core = core,
        };
    }

    /// Consume input in order and publish all required objects before returning.
    /// The reader stays open. Use uploadSession to pack multiple files together.
    pub fn upload(
        self: *Client,
        input: uploading.Session.Input,
        opts: UploadOptions,
    ) !storage.PublishResult {
        var session = try self.uploadSession(self.allocator, opts);
        defer session.deinit();
        session.retain_results = false;
        const result = try session.add(input);
        try session.finish();
        return result;
    }

    /// Return the number of bytes delivered. Flush on success. A failure can leave
    /// partial bytes, including when the final file ID fails verification. Pass the
    /// original file writer interface to enable eligible positional writes.
    pub fn download(self: *Client, id: hashing.Hash, writer: *std.Io.Writer, opts: DownloadOptions) !u64 {
        return self.downloadInto(&.{ .id = id, .writer = writer }, opts, null);
    }

    /// Run once on a task independent of readers. Flush the file and wake readers
    /// on completion. Bytes returned before success are provisional.
    pub fn fill(self: *Client, id: hashing.Hash, f: *Download.Fill, buffer: []u8, opts: DownloadOptions) !u64 {
        // A retry can replace speculative bytes. Only publish them after verification.
        var out = Producer.init(f, buffer, opts.base == null and self.files == null);
        const result = self.fillFile(id, &out.writer, opts);
        out.finish(result);
        return result;
    }

    fn fillFile(self: *Client, id: hashing.Hash, w: *std.Io.File.Writer, opts: DownloadOptions) !u64 {
        if (opts.range != null) return error.InvalidOptions;
        const saved = if (opts.chunks) |list| list.items.len else 0;
        errdefer if (opts.chunks) |list| list.shrinkRetainingCapacity(saved);
        const n = self.download(id, &w.interface, opts) catch |err| return w.err orelse err;
        try w.flush();
        return n;
    }

    fn downloadInto(
        self: *Client,
        out: *const Output,
        opts: DownloadOptions,
        spare: ?*DownloadBatch.Budget,
    ) !u64 {
        try opts.validate(self);
        if (self.cache) |cache| {
            if (opts.strategy == null and opts.chunks == null) {
                if (try cache.borrow(out.id, opts.range)) |hit| return self.deliver(out, hit);
            }
        }
        var read: recon.Prepared = undefined;
        var owned = try self.fetchPlan(out.id, opts.range, .download, &read);
        defer owned.deinit(self.allocator);
        defer read.deinit();
        const plan = &owned.plan;
        var effective = opts;
        const extra = if (spare) |b| b.borrow(plan.terms.len, &effective) else 0;
        defer if (spare) |b| b.release(extra);
        return self.restore(&read, out, effective, if (spare) |b| b.flights else null);
    }

    fn restore(self: *Client, read: *recon.Prepared, out: *const Output, opts: DownloadOptions, flights: ?*concurrent.Flights) !u64 {
        const sink = out.writer;
        const plan = &read.plan;
        if (opts.base != null or (self.files != null and opts.range == null and opts.strategy == null and plan.terms.len > 1)) reuse: {
            const mark = try Checkpoint.save(sink, read.length);
            if (mark == null and read.length > opts.reuse_buffer.len) break :reuse;
            const local = try self.reusable(opts.base, plan) orelse break :reuse;
            defer self.allocator.free(local.offsets);
            defer self.allocator.free(local.files);
            const count = if (opts.chunks) |list| list.items.len else 0;
            const scratch: []u8 = if (mark == null) opts.reuse_buffer else &.{};
            return self.downloadPlan(read, out, opts, local, null, scratch) catch |err| {
                if (opts.chunks) |list| list.shrinkRetainingCapacity(count);
                if (err != error.HashMismatch and err != error.InvalidBase) return err;
                if (mark) |saved| try saved.restore(sink);
                break :reuse;
            };
        }
        return self.downloadPlan(read, out, opts, null, flights, &.{});
    }

    fn baseOffsets(self: *Client, base: Download.Base, plan: *const recon.Plan) !?[]?u64 {
        const a = self.allocator;
        const terms = plan.terms;
        var offsets: ?[]?u64 = null;
        errdefer if (offsets) |items| a.free(items);
        if (base.id) |id| {
            if (hashing.eql(id, plan.file_hash.?)) return recon.reuseOffsets(a, terms, terms);
            if (try self.previousPlan(id)) |owned| {
                var old = owned;
                defer old.deinit(a);
                offsets = try recon.reuseOffsets(a, old.plan.terms, terms);
            }
        }
        if (base.nodes.len != 0)
            try recon.reuseScanned(a, self.http_client.io, base.file, base.nodes, terms, &offsets);
        return offsets;
    }

    fn reusable(self: *Client, base: ?Download.Base, plan: *const recon.Plan) !?concurrent.Local {
        const a = self.allocator;
        const terms = plan.terms;
        var offsets = if (base) |b| try self.baseOffsets(b, plan) else null;
        errdefer if (offsets) |items| a.free(items);
        var files: []?std.Io.File = &.{};
        errdefer a.free(files);
        if (self.files) |local| for (terms, 0..) |term, i| {
            if (term.range.start != 0 or (offsets != null and offsets.?[i] != null)) continue;
            // A whole Xorb and the file containing those chunks have the same Merkle root.
            const id = hashing.fileFromRoot(term.hash);
            const file = try local.find_fn(local.context, id, term.unpacked_length) orelse continue;
            if (files.len == 0) {
                files = try a.alloc(?std.Io.File, terms.len);
                @memset(files, null);
            }
            files[i] = file;
            try recon.setOffset(a, &offsets, terms.len, i, 0);
        };
        return .{ .file = if (base) |b| b.file else null, .offsets = offsets orelse return null, .files = files };
    }

    /// Borrows decoded data, fetching missing runs as needed. Release the result after
    /// the last consumer finishes. Null indicates that the caller should stream via
    /// `download`, including whole-file misses with local sources. Check `Read.verified` before
    /// relying on whole-file verification.
    pub fn borrow(self: *Client, id: hashing.Hash, opts: DownloadOptions) !?Cache.Read {
        try opts.validate(self);
        const cache = self.cache orelse return null;
        if (opts.strategy != null) return null;
        if (opts.chunks == null) {
            if (try cache.borrow(id, opts.range)) |hit| {
                metrics.download(self.stats, hit.len, hit.len, true);
                return hit;
            }
        }
        if (opts.base != null or (self.files != null and opts.range == null)) return null;
        var read: recon.Prepared = undefined;
        var owned = try self.fetchPlan(id, opts.range, .download, &read);
        defer owned.deinit(self.allocator);
        defer read.deinit();
        var response: ResponseStream = undefined;
        const opener_ = self.planOpener(&read.plan, &response);
        const hit = try cache.borrowPrepared(&read, opener_, opts.cacheOptions(self)) orelse return null;
        metrics.download(self.stats, hit.len, hit.reused, hit.verified);
        return hit;
    }

    /// Shares in-flight reads between callers using this client's credentials.
    /// Keep the client alive at the same address until the session is released.
    pub fn downloadSession(self: *Client, allocator: std.mem.Allocator, opts: Download.Options) !Download {
        var effective = opts;
        effective.max_requests = self.requestLimit(opts.max_requests);
        return Download.init(allocator, self.http_client.io, self.source(), effective);
    }

    /// Returns a range source that borrows this client. Each call checks the byte
    /// count.
    pub fn source(self: *Client) Download.Source {
        return .{ .context = self, .read_fn = readRange };
    }

    fn readRange(raw: *anyopaque, id: hashing.Hash, range: stream.ByteRange, sink: *std.Io.Writer) !void {
        const self: *Client = @ptrCast(@alignCast(raw));
        const expected = try stream.rangeLength(range);
        if (try self.download(id, sink, .{ .range = range, .window = 1 }) != expected)
            return error.SizeMismatch;
    }

    /// Fills disjoint destinations in any order. Overlapping and adjacent ranges of
    /// the same file share a request. Empty destinations are skipped. Pass a positive
    /// concurrency limit and a thread-safe allocator for parallel reads. Output may be
    /// partial on error.
    pub fn readRanges(self: *Client, ranges: []const Download.Range, concurrency: usize) !void {
        return self.source().readRanges(self.allocator, self.http_client.io, ranges, self.requestLimit(concurrency));
    }

    fn fileOptions(out: Output) DownloadOptions {
        return .{ .base = out.base, .reuse_buffer = out.reuse_buffer, .strategy = out.strategy, .chunks = out.chunks };
    }

    /// Downloads distinct file IDs into a temporary pack and verifies them before
    /// replacing `name`. Use one job for serial fills or a thread-safe allocator for
    /// parallel fills.
    pub fn createPack(self: *Client, dir: std.Io.Dir, name: []const u8, entries: []const Pack.Entry, jobs: usize) !void {
        const batch = DownloadBatch{ .client = self };
        try Pack.create(self.allocator, self.http_client.io, dir, name, entries, batch, self.requestLimit(jobs));
    }

    /// Downloads whole files in order. Neighboring ranges can share one request.
    /// The caller flushes each writer. An error can leave partial output.
    pub fn downloadMany(self: *Client, outputs: []const Output) !void {
        var budget: DownloadBatch.Budget = .{ .ordered = true };
        return DownloadBatch.runBatches(self, outputs, &budget);
    }

    /// Shares one request limit across files and their range reads for this call.
    /// One keeps output order and fetches one range at a time. Zero is invalid.
    /// With more than one, each window of up to 4096 outputs shares a verified stream
    /// per distinct canonical ID. Custom strategies are checked independently.
    /// Concurrent positional writes can share matching Xorb ranges. Keep
    /// output files open and exclusive until the call returns.
    /// Supply independent writers and chunk lists and a thread-safe allocator.
    /// Null uses the shared budget or eight requests without a budget.
    pub fn downloadManyConcurrent(self: *Client, outputs: []const Output, limit: ?usize) !void {
        const max_requests = if (self.budget) |b| @min(limit orelse b.requests, b.requests) else limit orelse concurrent.default_window;
        if (max_requests == 0) return error.InvalidConcurrency;
        if (outputs.len == 1) {
            var opts = fileOptions(outputs[0]);
            opts.window = max_requests;
            _ = try self.downloadInto(&outputs[0], opts, null);
            return;
        }
        if (max_requests == 1) {
            var budget: DownloadBatch.Budget = .{ .ordered = true, .window = 1 };
            return DownloadBatch.runBatches(self, outputs, &budget);
        }
        var rest = outputs;
        while (rest.len != 0) {
            const n = @min(rest.len, 4096);
            try self.downloadGroup(rest[0..n], max_requests);
            rest = rest[n..];
        }
    }

    fn downloadGroup(self: *Client, group: []const Output, max_requests: usize) !void {
        // Lend a warm prefix before building the ID map or starting workers.
        var outputs = group;
        while (self.cache != null and outputs[0].view != null) {
            const batch = outputs[0..@min(outputs.len, DownloadBatch.limit)];
            const hits = try DownloadBatch.writeCached(self, batch, .views);
            outputs = outputs[hits..];
            if (outputs.len == 0) return;
            if (hits < batch.len) break;
        }
        if (outputs.len <= 16) {
            var tags: u64 = 0;
            for (outputs) |out| {
                const bit = @as(u64, 1) << @as(u6, @truncate(out.id[0]));
                if (tags & bit != 0) break;
                tags |= bit;
            } else return self.downloadUnique(outputs, max_requests);
        }
        var ids: hashing.Map(usize) = .empty;
        defer ids.deinit(self.allocator);
        var custom: usize = 0;
        for (outputs) |out| {
            if (out.strategy != null) {
                custom += 1;
                continue;
            }
            const slot = try ids.getOrPut(self.allocator, out.id);
            if (!slot.found_existing) slot.value_ptr.* = ids.count() - 1;
        }
        if (ids.count() + custom == outputs.len) {
            ids.clearAndFree(self.allocator);
            return self.downloadUnique(outputs, max_requests);
        }

        const groups = try self.allocator.alloc(Fan, ids.count());
        defer self.allocator.free(groups);
        const links = try self.allocator.alloc(Fan.Link, outputs.len);
        defer self.allocator.free(links);
        const unique = try self.allocator.alloc(Output, groups.len + custom);
        defer self.allocator.free(unique);
        for (groups) |*g| g.* = .{ .outs = outputs, .links = links, .head = outputs.len };
        var i = outputs.len;
        while (i != 0) {
            i -= 1;
            // Equal IDs can still require different boundary checks.
            if (outputs[i].strategy != null) {
                custom -= 1;
                unique[groups.len + custom] = outputs[i];
                continue;
            }
            const index = ids.get(outputs[i].id).?;
            const g = &groups[index];
            const out = &unique[index];
            links[i].next = g.head;
            if (g.head == outputs.len) {
                out.* = outputs[i];
            } else {
                out.writer = &g.writer;
                out.view = null;
                out.size = outputs[i].size;
                out.base = outputs[i].base orelse out.base;
                out.chunks = outputs[i].chunks orelse out.chunks;
                if (outputs[i].reuse_buffer.len > out.reuse_buffer.len) out.reuse_buffer = outputs[i].reuse_buffer;
            }
            g.head = i;
            if (out.chunks) |list| g.start = list.items.len;
        }
        ids.clearAndFree(self.allocator);
        try self.downloadUnique(unique, max_requests);
        for (groups, unique[0..groups.len]) |*g, out| try g.finish(self, out.chunks);
    }

    fn downloadUnique(self: *Client, outputs: []const Output, max_requests: usize) !void {
        var remaining = outputs;
        var count: usize = 0;
        // Limit competing verification tasks for files that fit in one Xorb.
        // For larger files prefer independent reads across files.
        const workers = for (outputs) |out| {
            if ((out.size orelse 0) > constants.target_xorb_size) break max_requests;
        } else @max(2, @divCeil(max_requests, 2));
        // Keep up to four batches busy even if each gets a single shared range.
        // Independent reads within a batch can use the other request slots.
        const limit = @max(Download.batch_limit, self.post_limit.load(.monotonic));
        const width = std.math.clamp(@divCeil(outputs.len, @min(4, workers)), Download.batch_limit, limit);
        while (remaining.len != 0 and count < workers) : (count += 1) {
            remaining = remaining[DownloadBatch.nextBatchSize(remaining, width)..];
        }
        var spare = DownloadBatch.Budget.init(max_requests, count);
        if (count == 1) return DownloadBatch.run(self, outputs, &spare);
        var flights = concurrent.Flights{ .io = self.http_client.io, .allocator = self.allocator };
        defer flights.deinit();
        spare.flights = &flights;
        var next: DownloadBatch.Counter = .init(0);
        try concurrent.runWorkers(self.allocator, self.http_client.io, count, DownloadBatch.worker, .{
            self, outputs, &next, &spare, width,
        });
    }

    fn deliver(self: *Client, out: *const Output, result: Cache.Read) !u64 {
        var hit = result;
        const n = try hit.writeOrLend(out.writer, out.view);
        metrics.download(self.stats, n, result.reused, result.verified);
        return n;
    }

    fn downloadPlan(
        self: *Client,
        read: *recon.Prepared,
        out: *const Output,
        opts: DownloadOptions,
        local: ?concurrent.Local,
        flights: ?*concurrent.Flights,
        scratch: []u8,
    ) !u64 {
        const sink = out.writer;
        var response: ResponseStream = undefined;
        const opener_ = self.planOpener(&read.plan, &response);
        if (self.cache) |cache| {
            if (local == null and opts.strategy == null) {
                if (try cache.borrowPrepared(read, opener_, opts.cacheOptions(self))) |hit|
                    return self.deliver(out, hit);
            }
        }
        var progress: metrics.Progress = .{ .stats = self.stats };
        errdefer progress.rollback();
        var staged: std.Io.Writer = .fixed(scratch);
        const dest = if (scratch.len == 0) sink else &staged;
        const n = try concurrent.consumePrepared(read, self.http_client.io, opener_, dest, .{
            .window = self.requestLimit(opts.window),
            .progress = if (self.stats != null) &progress else null,
            .compute = self.compute(),
            .local = local,
            .flights = flights,
            .prefetch_bytes = self.prefetch_bytes,
            .budget = self.budget,
            .max_term_size = constants.max_xorb_size + 2 * constants.max_chunk_size,
            .strategy = opts.strategy,
            .chunks = opts.chunks,
        }, true);
        if (scratch.len != 0) try sink.writeAll(staged.buffered());
        progress.finish(n, read.plan.file_hash != null);
        return n;
    }

    // One term can open only one reader at a time. Its URL lives with the plan.
    fn planOpener(self: *Client, plan: *const recon.Plan, response: *ResponseStream) stream.Opener {
        const verify_file = plan.file_hash != null;
        if (plan.terms.len != 1) return if (verify_file) self.opener().verified() else self.opener();
        response.* = .{ .client = self, .verify_file = verify_file };
        return .{
            .context = response,
            .open_fn = ResponseStream.openBorrowed,
            .close_fn = ResponseStream.closeBorrowed,
            .read_error_fn = readObjectError,
        };
    }

    fn openObject(raw: *anyopaque, item: stream.Request) !*std.Io.Reader {
        const self: *Client = @ptrCast(@alignCast(raw));
        return ResponseStream.open(self, item, false);
    }

    fn openVerifiedObject(raw: *anyopaque, item: stream.Request) !*std.Io.Reader {
        const self: *Client = @ptrCast(@alignCast(raw));
        return ResponseStream.open(self, item, true);
    }

    fn closeObject(_: *anyopaque, reader: *std.Io.Reader) void {
        ResponseStream.close(reader);
    }

    fn readObjectError(_: *anyopaque, reader: *std.Io.Reader) ?anyerror {
        return ResponseStream.readError(reader);
    }

    fn putObject(raw: *anyopaque, item: storage.Object) !void {
        const self: *Client = @ptrCast(@alignCast(raw));
        switch (item.kind) {
            .xorb => try self.putXorb(item.hash, item.data),
            .shard => {
                try self.putShard(item.data);
                if (self.shard_cache) |dir|
                    saveHint(dir, self.http_client.io, self.endpoint, item) catch {};
            },
        }
    }

    fn url(self: *Client, comptime fmt: []const u8, args: anytype) ![]u8 {
        return std.fmt.allocPrint(self.allocator, "{s}" ++ fmt, .{self.endpoint} ++ args);
    }

    fn readResponse(
        allocator: std.mem.Allocator,
        response: *std.http.Client.Response,
        limit: usize,
    ) ![]u8 {
        var transfer_buffer: [transfer_buffer_size]u8 = undefined;
        const decompress_buffer: []u8 = if (response.head.content_encoding == .identity)
            &.{}
        else
            try allocator.alloc(u8, std.compress.flate.max_window_len);
        defer allocator.free(decompress_buffer);
        var decompress: std.http.Decompress = undefined;
        const reader = response.readerDecompressing(
            &transfer_buffer,
            &decompress,
            decompress_buffer,
        );
        const bytes = reader.allocRemaining(allocator, .limited(limit)) catch |err| switch (err) {
            error.StreamTooLong => return error.ResponseTooLarge,
            error.ReadFailed => {
                // A malformed frame can fail before the full HTTP body is read.
                // Only an early EOF with outstanding bytes proves truncation.
                if (response.head.content_encoding != .identity) {
                    const cause: anyerror = switch (decompress) {
                        inline .flate, .zstd => |*d| d.err orelse err,
                        .none => unreachable,
                    };
                    if (cause == error.EndOfStream) try Transport.checkBody(response);
                    if (cause != error.ReadFailed) return err;
                }
                return Transport.bodyError(response.request, err);
            },
            else => return err,
        };
        errdefer allocator.free(bytes);
        try Transport.checkBody(response);
        return bytes;
    }

    const Body = union(enum) { binary: []const u8, json: []const u8 };

    // The caller holds a slot from before send through request deinit, including
    // any response body still owned by an opener or a speculative lookup.
    fn request(
        self: *Client,
        target: []const u8,
        body: ?Body,
        target_kind: enum { cas, xorb },
        range: ?recon.ByteRange,
        identity_only: bool,
    ) !std.http.Client.Request {
        var headers: [1]std.http.Header = undefined;
        var range_buffer: [80]u8 = undefined;
        if (range) |byte_range| {
            _ = try rangeLength(byte_range);
            const value = try std.fmt.bufPrint(
                &range_buffer,
                "bytes={d}-{d}",
                .{ byte_range.start, byte_range.end },
            );
            headers[0] = .{ .name = "Range", .value = value };
        }
        const uri = try std.Uri.parse(target);
        const bytes: ?[]const u8 = if (body) |b| switch (b) {
            inline else => |data| data,
        } else null;
        const method: std.http.Method = if (body == null) .GET else .POST;
        if (self.stats) |s| metrics.add(&s.active_requests, 1);
        errdefer self.endRequest();
        const req = try self.transport.sendQueued(&self.http_client, method, uri, .{
            .extra_headers = if (range != null) &headers else &.{},
            .redirect_behavior = .unhandled,
            .headers = .{
                .authorization = if (target_kind == .cas) .{ .override = self.bearer } else .omit,
                .content_type = if (body) |b| .{ .override = switch (b) {
                    .binary => "application/octet-stream",
                    .json => "application/json",
                } } else .default,
                .accept_encoding = if (identity_only) .{ .override = "identity" } else .default,
            },
        }, bytes, if (target_kind == .xorb) &self.xorb_starts else null);
        if (self.stats) |s| {
            if (body != null and body.? == .binary) metrics.add(&s.sent, bytes.?.len);
        }
        return req;
    }

    fn endRequest(self: *Client) void {
        if (self.stats) |s| metrics.sub(&s.active_requests, 1);
    }

    fn closeRequest(self: *Client, req: *std.http.Client.Request) void {
        req.deinit();
        self.endRequest();
    }

    // Only replay complete, repeatable requests. Version negotiation belongs to
    // the caller and does not replenish the retry budget.
    const Exchange = struct {
        target: []const u8,
        body: ?Body = null,
        range: ?recon.ByteRange = null,
        shard_version: ?u8 = null,
        batch: bool = false,
    };

    fn exchange(self: *Client, retry: *Transport.Retry, op: Exchange) ![]u8 {
        while (true) {
            return self.attempt(retry, op) catch |err| {
                try retry.wait(self.http_client.io, err);
                continue;
            };
        }
    }

    fn attempt(self: *Client, retry: *Transport.Retry, op: Exchange) ![]u8 {
        try budgets.acquire(self.budget, self.http_client.io);
        defer budgets.release(self.budget, self.http_client.io);
        var req = try self.request(op.target, op.body, .cas, op.range, op.shard_version != null);
        defer self.closeRequest(&req);
        var res = try Transport.receive(&req);
        try retry.status(&res);
        if (res.head.status != .ok) {
            if (op.batch) switch (res.head.status) {
                .method_not_allowed => return error.MethodNotAllowed,
                .payload_too_large, .uri_too_long => return error.RequestTooLarge,
                else => {},
            };
            return statusError(res.head.status);
        }
        if (op.shard_version == 2) {
            if (try validateShardUpload(self.allocator, &res, retry.available()) == .retry)
                return error.RetryShard;
            return &.{};
        }
        const binary = op.body != null and op.body.? == .binary;
        return readResponse(self.allocator, &res, if (binary) 64 * 1024 else 32 * 1024 * 1024);
    }

    /// Fetch metadata without reading the file. Release with owned.deinit(client.allocator).
    /// A complete plan carries the requested ID for verification during reconstruction.
    pub fn getPlan(
        self: *Client,
        file_hash: hashing.Hash,
        range: ?recon.ByteRange,
    ) !recon.OwnedPlan {
        if (range) |r| _ = try stream.rangeLength(r);
        return self.fetchPlan(file_hash, range, .download, null);
    }

    fn previousPlan(self: *Client, id: hashing.Hash) !?recon.OwnedPlan {
        return self.fetchPlan(id, null, .reuse, null) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled, error.SystemResources => return err,
            else => null,
        };
    }

    fn fetchPlan(
        self: *Client,
        file_hash: hashing.Hash,
        range: ?recon.ByteRange,
        comptime purpose: enum { download, reuse },
        read: ?*recon.Prepared,
    ) !recon.OwnedPlan {
        var retry: Transport.Retry = if (purpose == .reuse) .none else .{};
        const hex = hashing.toHex(file_hash);
        const known = self.recon_version.load(.monotonic);
        var version: u8 = if (known == 1) 1 else 2;
        while (true) {
            const target = try self.url("/v{d}/reconstructions/{s}", .{ version, hex });
            defer self.allocator.free(target);
            const body = self.exchange(&retry, .{ .target = target, .range = range }) catch |err| {
                if (version == 2 and (err == error.NotImplemented or
                    (err == error.NotFound and self.recon_version.load(.monotonic) != 2)))
                {
                    version = 1;
                    continue;
                }
                return err;
            };
            defer self.allocator.free(body);
            var owned = if (purpose == .reuse)
                try parsePlan(self.allocator, body, null, .terms, null)
            else if (version == 2)
                try parsePlan(self.allocator, body, range, .v2, read)
            else
                try parsePlan(self.allocator, body, range, .v1, read);
            if (range == null) {
                owned.plan.file_hash = file_hash;
                if (read) |r| r.plan.file_hash = file_hash;
            }
            if (version != known) {
                if (version == 2) {
                    self.recon_version.store(2, .monotonic);
                } else {
                    _ = self.recon_version.cmpxchgStrong(known, 1, .monotonic, .monotonic);
                }
            }
            return owned;
        }
    }

    /// Uploads one Xorb without its footer
    pub fn putXorb(self: *Client, hash: hashing.Hash, bytes: []const u8) !void {
        const hex = hashing.toHex(hash);
        const target = try self.url("/v1/xorbs/default/{s}", .{hex});
        defer self.allocator.free(target);
        const upload_bytes = if (xorb.parseFooter(bytes)) |footer|
            bytes[0..footer.body_length]
        else |_|
            bytes;
        var retry: Transport.Retry = .{};
        const body = try self.exchange(&retry, .{ .target = target, .body = .{ .binary = upload_bytes } });
        self.allocator.free(body);
    }

    /// Uploads one shard without lookup tables. All attempts reuse its bytes.
    pub fn putShard(self: *Client, bytes: []const u8) !void {
        var owned_bytes: ?[]u8 = null;
        defer if (owned_bytes) |copy| self.allocator.free(copy);
        const upload_bytes = if (shard.Reader.init(bytes)) |reader| blk: {
            if (reader.footer.file_lookup_offset > storage.max_shard_size)
                return error.ResponseTooLarge;
            if (std.mem.readInt(u64, bytes[40..48], .little) == 0) break :blk bytes;
            const copy = try self.allocator.dupe(u8, bytes[0..reader.footer.file_lookup_offset]);
            std.mem.writeInt(u64, copy[40..48], 0, .little);
            owned_bytes = copy;
            break :blk copy;
        } else |_| bytes;

        var retry: Transport.Retry = .{};
        var version = self.shard_version.load(.monotonic);
        while (true) {
            const target = try self.url("/v{d}/shards", .{version});
            defer self.allocator.free(target);
            const body = self.exchange(&retry, .{
                .target = target,
                .body = .{ .binary = upload_bytes },
                .shard_version = version,
            }) catch |err| {
                if (version == 2 and (err == error.NotFound or err == error.NotImplemented)) {
                    version = 1;
                    continue;
                }
                return err;
            };
            self.allocator.free(body);
            self.shard_version.store(version, .release);
            return;
        }
    }
};

// Speculative bytes must fit in the writer's buffer or be safe to overwrite.
const Checkpoint = union(enum) {
    buffered: usize,
    file: struct { out: *std.Io.File.Writer, pos: u64 },
    fan: *Fan,

    fn save(w: *std.Io.Writer, size: u64) std.Io.File.StatError!?Checkpoint {
        if (concurrent.fileWriter(w)) |out| {
            if (!try concurrent.canOverwrite(out)) return null;
            return .{ .file = .{ .out = out, .pos = out.logicalPos() } };
        }
        if (size <= w.unusedCapacityLen()) return .{ .buffered = w.end };
        if (w.vtable.drain != Fan.drain) return null;
        std.debug.assert(w.buffer.len == 0);
        const f: *Fan = @alignCast(@fieldParentPtr("writer", w));
        var i = f.head;
        while (i < f.outs.len) : (i = f.links[i].next)
            f.links[i].mark = try save(f.outs[i].writer, size) orelse return null;
        return .{ .fan = f };
    }

    fn restore(mark: Checkpoint, w: *std.Io.Writer) std.Io.File.SeekError!void {
        switch (mark) {
            .buffered => |end| w.end = end,
            .file => |f| {
                // Keep any unflushed prefix. Never flush the speculative tail.
                if (f.out.pos <= f.pos and f.pos - f.out.pos <= w.end) {
                    w.end = @intCast(f.pos - f.out.pos);
                } else {
                    w.end = 0;
                    try f.out.seekToUnbuffered(f.pos);
                }
            },
            .fan => |f| {
                f.size = 0;
                var i = f.head;
                while (i < f.outs.len) : (i = f.links[i].next)
                    try f.links[i].mark.restore(f.outs[i].writer);
            },
        }
    }
};

const Fan = struct {
    const Link = struct { next: usize, mark: Checkpoint };

    outs: []const Output,
    links: []Link,
    head: usize,
    size: u64 = 0,
    start: usize = 0,
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *@This() = @alignCast(@fieldParentPtr("writer", w));
        var i = self.head;
        while (i < self.outs.len) : (i = self.links[i].next) {
            const dst = self.outs[i].writer;
            for (data[0 .. data.len - 1]) |part| try dst.writeAll(part);
            var tail = [_][]const u8{data[data.len - 1]};
            try dst.writeSplatAll(&tail, splat);
        }
        const n = std.Io.Writer.countSplat(data, splat);
        self.size += n;
        return n;
    }

    fn finish(self: *const @This(), client: *Client, manifest: ?*std.ArrayList(hashing.Node)) !void {
        if (manifest == null and client.stats == null) return;
        var i = self.head;
        while (i < self.outs.len) : (i = self.links[i].next) {
            if (manifest) |list| {
                if (self.outs[i].chunks) |other| {
                    if (other != list) try other.appendSlice(client.allocator, list.items[self.start..]);
                }
            }
            if (i != self.head) metrics.download(client.stats, self.size, self.size, true);
        }
    }
};

/// Requests at most `limit` file IDs at a time. Files covered by one grant can share
/// an object request. Each file is checked against its own ID.
pub const DownloadBatch = struct {
    pub const limit = 2 * Download.batch_limit;
    const max_bytes = 8 * 1024 * 1024;

    client: *Client,

    /// One worker may reorder independent outputs to share a covering Xorb range.
    pub fn downloadMany(self: DownloadBatch, outputs: []const Output) !void {
        std.debug.assert(outputs.len > 0 and outputs.len <= limit);
        var spare: Budget = .{};
        return runBatches(self.client, outputs, &spare);
    }

    fn runBatches(client: *Client, outputs: []const Output, spare: *Budget) !void {
        var remaining = outputs;
        while (remaining.len != 0) {
            const count = nextBatchSize(remaining, null);
            try run(client, remaining[0..count], spare);
            remaining = remaining[count..];
        }
    }

    const Counter = std.atomic.Value(usize);

    const Budget = struct {
        ordered: bool = false,
        flights: ?*concurrent.Flights = null,
        idle: Counter = .init(0),
        window: ?usize = null,

        fn init(slots: usize, workers: usize) Budget {
            return .{ .idle = .init(slots - workers), .window = @divCeil(slots, workers) };
        }

        // Each worker owns one slot. Share the rest evenly without waiting.
        // A single range can verify frames in parallel without extra reads.
        fn borrow(b: *Budget, terms: usize, opts: *Client.DownloadOptions) usize {
            const window = b.window orelse return 0;
            if (terms < 2) return 0;
            const n = b.take(@min(terms, window, opts.window) - 1);
            opts.window = n + 1;
            return n;
        }

        fn take(b: *Budget, wanted: usize) usize {
            var idle = b.idle.load(.monotonic);
            while (idle != 0 and wanted != 0) {
                const n = @min(idle, wanted);
                idle = b.idle.cmpxchgWeak(idle, idle - n, .monotonic, .monotonic) orelse return n;
            }
            return 0;
        }

        fn release(b: *Budget, n: usize) void {
            if (n != 0) _ = b.idle.fetchAdd(n, .monotonic);
        }
    };

    fn downloadOne(client: *Client, out: Output, spare: *Budget) !void {
        _ = try client.downloadInto(&out, Client.fileOptions(out), spare);
    }

    fn worker(client: *Client, outputs: []const Output, next: *Counter, spare: *Budget, width: usize) !void {
        defer spare.release(1);
        var i = next.load(.monotonic);
        while (i < outputs.len) {
            const end = i + nextBatchSize(outputs[i..], width);
            if (next.cmpxchgStrong(i, end, .monotonic, .monotonic)) |other| {
                i = other;
                continue;
            }
            try run(client, outputs[i..end], spare);
            i = next.load(.monotonic);
        }
    }

    fn nextBatchSize(outputs: []const Output, width: ?usize) usize {
        const batch = outputs[0..@min(outputs.len, width orelse limit)];
        // Keep small neighbors together without serializing large transfers.
        var bytes: u64 = 0;
        for (batch, 0..) |output, i| {
            bytes +|= output.size orelse max_bytes + 1;
            if (i >= Download.batch_limit and bytes > max_bytes) return i;
            if (output.base != null or output.strategy != null) return @max(i, 1);
            if (width != null and (output.size orelse 0) >= verify.parallel_threshold) {
                if (i != 0) return i;
                var n: usize = 1;
                while (n < batch.len and batch[n].base == null and batch[n].strategy == null and
                    hashing.eql(output.id, batch[n].id)) n += 1;
                return n;
            }
        }
        return batch.len;
    }

    const File = struct {
        out: *const Output,
        terms: []const recon.Term,
        locations: []const recon.Location,
        loc: ?*const recon.Location,
        length: u64,

        fn plan(f: File) recon.Plan {
            return .{ .terms = f.terms, .locations = f.locations, .file_hash = f.out.id };
        }

        fn download(f: *const File, client: *Client, out: *const Output, opts: Client.DownloadOptions, flights: ?*concurrent.Flights) !u64 {
            var read = recon.Prepared{ .plan = f.plan(), .locator = .init(client.allocator, f.locations), .length = f.length };
            defer read.deinit();
            return client.restore(&read, out, opts, flights);
        }

        fn less(_: void, a: File, b: File) bool {
            const left = a.loc orelse return b.loc == null and
                hashing.order(a.out.id, b.out.id) == .lt;
            const right = b.loc orelse return true;
            switch (hashing.order(left.hash, right.hash)) {
                .lt => return true,
                .gt => return false,
                .eq => {},
            }
            const order = std.mem.order(u8, left.url, right.url);
            if (order != .eq) return order == .lt;
            if (left.byte_range.?.start != right.byte_range.?.start)
                return left.byte_range.?.start < right.byte_range.?.start;
            const x = a.terms[0].range.start;
            const y = b.terms[0].range.start;
            if (x != y) return x < y;
            return hashing.order(a.out.id, b.out.id) == .lt;
        }
    };

    const Reply = union(enum) { ok: []const u8, unsupported, too_large };

    fn query(
        a: std.mem.Allocator,
        client: *Client,
        ids: []const hashing.Hash,
        post: bool,
        retry: *Client.Transport.Retry,
    ) !Reply {
        var target: std.Io.Writer.Allocating = .init(a);
        var json: std.Io.Writer.Allocating = .init(a);
        try target.writer.print("{s}/v1/reconstructions", .{client.endpoint});
        if (post) try json.writer.writeByte('[');
        for (ids, 0..) |id, i| {
            const hex = hashing.toHex(id);
            if (post) {
                if (i != 0) try json.writer.writeByte(',');
                try json.writer.print("{{\"prefix\":\"default\",\"hash\":\"{s}\"}}", .{hex});
            } else try target.writer.print(
                "{c}file_id={s}",
                .{ @as(u8, if (i == 0) '?' else '&'), hex },
            );
        }
        if (post) try json.writer.writeByte(']');
        const body: ?Client.Body = if (post) .{ .json = json.written() } else null;
        const bytes = client.exchange(retry, .{
            .target = target.written(),
            .body = body,
            .batch = true,
        }) catch |err| switch (err) {
            error.NotFound, error.MethodNotAllowed, error.NotImplemented => return .unsupported,
            error.RequestTooLarge => return .too_large,
            else => return err,
        };
        return .{ .ok = bytes };
    }

    fn writeCached(client: *Client, outputs: []const Output, mode: enum { prefix, suffix, views }) !usize {
        const reverse = mode == .suffix;
        const cache = client.cache.?;
        var ids: [limit]hashing.Hash = undefined;
        var n: usize = 0;
        while (n < outputs.len) : (n += 1) {
            const out = outputs[if (reverse) outputs.len - 1 - n else n];
            if (out.chunks != null) break;
            if (mode == .views and (out.view == null or out.base != null or out.strategy != null)) break;
            ids[n] = out.id;
        }
        var buf: [limit]Cache.View = undefined;
        const views = if (mode == .views)
            try cache.getReadyPrefix(ids[0..n], &buf)
        else
            try cache.getPrefix(ids[0..n], &buf);
        var pending = views;
        defer Cache.View.releaseAll(pending);
        for (views, 0..) |view, i| {
            const out = outputs[if (reverse) outputs.len - 1 - i else i];
            if (out.view) |slot| {
                std.debug.assert(slot.* == null);
                slot.* = view;
                // Keep all untransferred pins together, including on write failure.
                views[i] = pending[0];
                pending = pending[1..];
            } else try out.writer.writeAll(view.bytes);
            metrics.download(client.stats, view.bytes.len, view.bytes.len, true);
        }
        return views.len;
    }

    fn run(client: *Client, batch: []const Output, spare: *Budget) anyerror!void {
        var outputs = batch;
        if (batch.len > 1) {
            if (client.cache != null) {
                outputs = outputs[try writeCached(client, outputs, .prefix)..];
                if (outputs.len == 0) return;
                if (!spare.ordered and outputs.len > 1) {
                    const tail = try writeCached(client, outputs[1..], .suffix);
                    outputs = outputs[0 .. outputs.len - tail];
                }
            }
        }
        if (outputs.len == 1) return downloadOne(client, outputs[0], spare);
        var arena = std.heap.ArenaAllocator.init(client.allocator);
        defer arena.deinit();
        const allocator = arena.allocator();
        var ids: [limit]hashing.Hash = undefined;
        var n: usize = 0;
        // Concurrent groups already removed duplicates before splitting the work.
        unique: for (outputs) |out| {
            if (spare.ordered or spare.window == null) for (ids[0..n]) |id| {
                if (hashing.eql(id, out.id)) continue :unique;
            };
            ids[n] = out.id;
            n += 1;
        }
        const limit_ids = client.post_limit.load(.monotonic);
        const post = limit_ids != 0;
        var retry: Client.Transport.Retry = .{};
        // Keep GET URLs short and remember when a POST had to split.
        const wide = n > Download.batch_limit;
        var reply = if (wide and n > limit_ids) Reply.too_large else try query(allocator, client, ids[0..n], post, &retry);
        if (wide and n <= limit_ids and reply != .ok)
            _ = client.post_limit.fetchMin(Download.batch_limit, .monotonic);
        var split = wide or reply == .too_large;
        if (!wide and reply != .ok) {
            reply = try query(allocator, client, ids[0..n], !post, &retry);
            if (reply == .ok) client.post_limit.store(if (post) 0 else Download.batch_limit, .monotonic);
            split = split or reply == .too_large;
        }
        const body = if (reply == .ok) reply.ok else {
            if (split and n > 1 and outputs.len > 2) {
                const half = outputs.len / 2;
                try run(client, outputs[0..half], spare);
                return run(client, outputs[half..], spare);
            }
            for (outputs) |output| try downloadOne(client, output, spare);
            return;
        };
        defer client.allocator.free(body);
        // The response owns its bytes. Reuse the request buffers for the plan.
        _ = arena.reset(.retain_capacity);
        const response = try parseReconstruction(struct {
            files: std.json.ArrayHashMap([]const WireTerm),
            fetch_info: FetchInfo,
        }, allocator, body);
        const locations = try parseLocations(allocator, response.fetch_info);
        var locator = recon.Locator.init(client.allocator, locations);
        defer locator.deinit();
        var buf: [limit]File = undefined;
        const files = buf[0..outputs.len];
        for (outputs, files) |*out, *f| {
            const hex = hashing.toHex(out.id);
            const values = response.files.map.get(&hex) orelse return error.NotFound;
            const terms = try parseTerms(allocator, values);
            const loc = if (terms.len == 1) try locator.select(terms[0]) else null;
            f.* = .{
                .out = out,
                .terms = terms,
                .locations = if (loc) |l| l[0..1] else locations,
                .loc = if (loc != null and loc.?.byte_range != null) loc else null,
                .length = undefined,
            };
            f.length = if (loc != null) terms[0].unpacked_length else try f.plan().indexedLength(&locator);
        }
        if (!spare.ordered and !std.sort.isSorted(File, files, {}, File.less)) std.sort.heap(File, files, {}, File.less);
        try readFiles(client, files, spare);
    }

    /// One verified file (possibly with copies), a covering grant or adjacent grants.
    const Read = struct {
        files: []const File,
        kind: enum { file, shared, joined },

        fn next(rest: *[]const File) ?Read {
            const files = rest.*;
            if (files.len == 0) return null;
            const f = files[0];
            var n = if (f.length <= max_bytes) copies(files) else 1;
            defer rest.* = files[n..];
            const one = Read{ .kind = .file, .files = files[0..n] };
            if (n == files.len) return one;
            const first = f.loc orelse return one;

            // A covering grant can contain gaps. The locator returns the same
            // entry for identical grants, and decoding only moves forward.
            if (!std.meta.eql(first.range, f.terms[0].range)) {
                if (n > 1) return one;
                while (n < files.len and files[n].loc == first and
                    files[n].terms[0].range.start >= files[n - 1].terms[0].range.end) n += 1;
                return if (n == 1) one else .{ .kind = .shared, .files = files[0..n] };
            }

            // Separate grants can only be joined at exact byte boundaries.
            const range = first.byte_range.?;
            var end = range.end;
            while (n < files.len) {
                const next_file = files[n];
                const loc = next_file.loc orelse break;
                const bytes = loc.byte_range.?;
                if (end == std.math.maxInt(u64) or bytes.start != end + 1 or
                    bytes.end - range.start >= max_bytes or !std.meta.eql(loc.range, next_file.terms[0].range) or
                    !sameSource(first, loc)) break;
                end = bytes.end;
                n += if (next_file.length <= max_bytes) copies(files[n..]) else 1;
            }
            return if (n == one.files.len) one else .{ .kind = .joined, .files = files[0..n] };
        }

        fn sameSource(left: ?*const recon.Location, right: ?*const recon.Location) bool {
            const a = left orelse return false;
            const b = right orelse return false;
            return a == b or (hashing.eql(a.hash, b.hash) and std.mem.eql(u8, a.url, b.url));
        }

        fn copies(files: []const File) usize {
            var n: usize = 1;
            while (n < files.len and hashing.eql(files[0].out.id, files[n].out.id)) n += 1;
            return n;
        }

        fn run(r: Read, client: *Client, spare: *Budget) !void {
            var files = r.files;
            while (files.len != 0) {
                // One short term needs neither a second plan nor a parallel verifier.
                if (files.len == 1 and files[0].loc != null and client.cache == null and
                    files[0].length > 0 and files[0].length < verify.parallel_threshold)
                {
                    _ = try readRange(client, files, false);
                    return;
                }
                if (r.kind != .file and files.len > 1 and try readRange(client, files, r.kind == .joined)) return;

                // If the server refuses a join, use the original grant and retry the suffix.
                const f = files[0];
                var opts = Client.fileOptions(f.out.*);
                const extra = spare.borrow(f.terms.len, &opts);
                defer spare.release(extra);
                const n = if (r.kind == .file) files.len else copies(files);
                if (n > 1) {
                    try writeCopies(client, files[0..n], @intCast(f.length), null, opts.window);
                } else {
                    _ = try f.download(client, f.out, opts, spare.flights);
                }
                files = files[n..];
            }
        }
    };

    // Each offset starts a run of files with one signed source.
    const Queue = struct {
        files: []const File,
        offsets: [limit + 1]u8 = undefined,
        count: usize = 0,
        next: Counter = .init(0),
        step: u8 = 1,
        first: u8 = 0,

        fn group(q: *const Queue, i: usize) []const File {
            // Start the widest run first and keep the other sources in order.
            const j = if (i == 0) q.first else if (i <= q.first) i - 1 else i;
            return q.files[q.offsets[j]..q.offsets[j + q.step]];
        }

        fn work(q: *Queue, client: *Client, spare: *Budget, first: usize) anyerror!void {
            defer spare.release(1);
            errdefer q.next.store(q.count, .monotonic);
            var i = first;
            while (i < q.count) : (i = q.next.fetchAdd(q.step, .monotonic))
                try readGroup(client, q.group(i), spare);
        }
    };

    fn readFiles(client: *Client, files: []const File, spare: *Budget) !void {
        if (spare.ordered or spare.window == null or Read.sameSource(files[0].loc, files[files.len - 1].loc))
            return readGroup(client, files, spare);

        // Size the pool by file spans. Keep a signed Xorb URL on one worker.
        const workers = @max(2, spare.window.?);
        var width: usize = 1;
        var split = @divCeil(files.len, workers);
        var queue: Queue = .{ .files = files };
        queue.offsets[0] = 0;
        var uniform = files[0].length <= constants.max_chunk_size;
        for (files, 1..) |f, end| {
            if (f.loc == null or f.length != files[0].length) uniform = false;
            if (end < files.len and Read.sameSource(f.loc, files[end].loc)) continue;
            if (queue.count > 0 and end - queue.offsets[queue.count] > queue.offsets[queue.first + 1] - queue.offsets[queue.first])
                queue.first = @intCast(queue.count);
            queue.count += 1;
            queue.offsets[queue.count] = @intCast(end);
            if (end >= split and end < files.len) {
                split = end + @divCeil(files.len - end, workers - width);
                width += 1;
            }
        }

        // Pair small independent reads only when every worker can take
        // at least two pairs and there is no short final round.
        if (uniform and queue.count == files.len and files.len >= 4 * width and files.len % (2 * width) == 0)
            queue.step = 2;

        const Completion = union(enum) { done: anyerror!void };
        var slots: [limit - 1]Completion = undefined;
        var jobs = std.Io.Select(Completion).init(client.http_client.io, &slots);
        defer jobs.cancelDiscard();
        errdefer queue.next.store(queue.count, .monotonic);
        var pending: usize = 0;
        while (true) {
            const i = queue.next.fetchAdd(queue.step, .monotonic);
            if (i >= queue.count) break;
            // Keep working inline and retry if another batch returns a slot.
            if (pending + 1 == width or i + queue.step >= queue.count or spare.take(1) == 0) {
                try readGroup(client, queue.group(i), spare);
                continue;
            }
            const args = .{ &queue, client, spare, i };
            jobs.concurrent(.done, Queue.work, args) catch jobs.async(.done, Queue.work, args);
            pending += 1;
        }
        for (0..pending) |_| try (try jobs.await()).done;
    }

    fn readGroup(client: *Client, files: []const File, spare: *Budget) !void {
        var rest = files;
        while (Read.next(&rest)) |read| try read.run(client, spare);
    }

    fn writeCopies(
        client: *Client,
        files: []const File,
        size: usize,
        source: ?struct { decoder: *xorb.Decoder, response: *std.Io.Reader },
        window: usize,
    ) !void {
        const first = files[0];
        const bytes = try client.allocator.alloc(u8, size);
        defer client.allocator.free(bytes);
        var sink: std.Io.Writer = .fixed(bytes);
        var chunks: std.ArrayList(hashing.Node) = .empty;
        defer chunks.deinit(client.allocator);
        const capture = for (files) |f| {
            if (f.out.chunks != null) break &chunks;
        } else null;
        if (source) |src| {
            try readFileTerm(client, src.decoder, src.response, first.terms[0], first.loc.?.range.start, .{
                .writer = &sink,
                .id = first.out.id,
                .chunks = capture,
            });
        } else {
            _ = try first.download(client, &.{ .id = first.out.id, .writer = &sink }, .{ .chunks = capture, .window = window }, null);
        }
        for (files, 0..) |f, i| {
            if (f.out.chunks) |list| try list.appendSlice(client.allocator, chunks.items);
            try f.out.writer.writeAll(sink.buffered());
            if (i != 0) metrics.download(client.stats, sink.end, sink.end, true);
        }
    }

    fn readFileTerm(
        client: *Client,
        decoder: *xorb.Decoder,
        response: *std.Io.Reader,
        term: recon.Term,
        base: u32,
        output: Output,
    ) !void {
        if (client.cache) |cache| {
            var borrowed = cache.borrowOpened(output.id, term, base, decoder, output.chunks) catch |err|
                return if (err == error.ReadFailed) ResponseStream.readError(response) orelse err else err;
            if (borrowed) |*view| {
                if (output.view) |slot| {
                    std.debug.assert(slot.* == null);
                    slot.* = view.*;
                } else {
                    defer view.release();
                    try output.writer.writeAll(view.bytes);
                }
                metrics.download(client.stats, term.unpacked_length, 0, true);
                return;
            }
        }
        var verifier = verify.Verifier.initWith(client.allocator, output.writer, null);
        verifier.chunks = output.chunks;
        defer verifier.deinit();
        const sink = verifier.wholeWriter(term.unpacked_length);
        const result = decoder.decode(term.range.start - base, term.range.end - base, sink, .{ .verifier = &verifier }) catch |err| switch (err) {
            error.ReadFailed => return ResponseStream.readError(response) orelse err,
            else => return verifier.failure(err),
        };
        if (result.bytes != term.unpacked_length) return error.SizeMismatch;
        try verifier.finish(output.id);
        metrics.download(client.stats, result.bytes, 0, true);
    }

    fn readRange(client: *Client, files: []const File, joined: bool) !bool {
        const first = files[0].loc.?;
        var response: ResponseStream = .{ .client = client, .verify_file = true };
        const reader = ResponseStream.openBorrowed(&response, .{
            .hash = first.hash,
            .url = first.url,
            .byte_range = .{ .start = first.byte_range.?.start, .end = files[files.len - 1].loc.?.byte_range.?.end },
        }) catch |err| switch (err) {
            error.BadRequest, error.Forbidden, error.RangeNotSatisfiable, error.InvalidResponse => if (joined) return false else return err,
            else => return err,
        };
        defer ResponseStream.closeBorrowed(&response, reader);
        var decoder: xorb.Decoder = .{ .allocator = client.allocator, .source = reader };
        defer decoder.clearAndFree();
        if (!joined) {
            var cursor = first.range.start;
            for (files) |f| {
                const term = f.terms[0];
                try readFileTerm(client, &decoder, reader, term, cursor, f.out.*);
                cursor = term.range.end;
            }
            return true;
        }

        var buffer: [4096]u8 = undefined;
        var limited: std.Io.Reader.Limited = undefined;
        decoder.source = &limited.interface;
        var i: usize = 0;
        while (i < files.len) {
            const f = files[i];
            const term = f.terms[0];
            const loc = f.loc.?;
            const end = i + Read.copies(files[i..]);
            limited = .init(
                reader,
                .limited64(try rangeLength(loc.byte_range.?)),
                &buffer,
            );
            if (end == i + 1) {
                try readFileTerm(client, &decoder, reader, term, loc.range.start, f.out.*);
            } else {
                try writeCopies(client, files[i..end], term.unpacked_length, .{
                    .decoder = &decoder,
                    .response = reader,
                }, 1);
            }
            if (limited.remaining != .nothing or limited.interface.bufferedLen() != 0)
                return error.SizeMismatch;
            i = end;
        }
        return true;
    }
};

/// An incremental file. Release it before the session it borrows.
pub const UploadFile = uploading.File;

/// Packs files sequentially while Xorb uploads can overlap. Call `flushBatch` between
/// batches or `finish` to publish the final batch. Always call `deinit`.
pub const UploadSession = struct {
    /// An incremental file borrowed from this session.
    pub const File = UploadFile;

    /// Connection used for every request
    client: *Client,
    core: uploading.Core,
    /// Packing limits and compression
    opts: storage.PackOptions,
    /// Optional caller index of chunks present at this destination, consulted before network probes.
    dedup_source: ?storage.DedupSource = null,
    /// Change between files. Local matches take precedence.
    probes: Client.Probes,
    queue_threshold: u32,
    /// Optional first chunk of a later file. On the first auto or per-file miss,
    /// its shard may identify the unchanged suffix of the current file.
    fallback_chunk: ?hashing.Hash = null,
    /// Shared by Xorb writes and lookups.
    limits: uploading.Session.Limits,
    /// Optional check on the caller before each Xorb is sent or queued.
    /// The session borrows the context. An error stops the upload.
    before_upload: ?struct {
        context: *anyopaque,
        call: *const fn (*anyopaque) anyerror!void,
    } = null,
    pending_base: ?recon.OwnedPlan = null,
    global: GlobalDedup,
    /// Disable before the first file if the caller consumes each result directly.
    retain_results: bool = true,
    results_list: std.ArrayList(storage.PublishResult) = .empty,
    /// Overlaps larger Xorb posts with ingestion and keeps the upload queue bounded
    fn putData(raw: *anyopaque, item: storage.Object) !void {
        const self: *UploadSession = @ptrCast(@alignCast(raw));
        return self.sendData(item, null);
    }

    fn takeData(raw: *anyopaque, item: storage.Object, owner: std.mem.Allocator) !void {
        const self: *UploadSession = @ptrCast(@alignCast(raw));
        return self.sendData(item, owner);
    }

    // Only the producer starts requests. A speculative GET holds its slot until
    // consumed or canceled, even after its worker has sent the headers.
    fn requestSlot(self: *UploadSession) !void {
        const limit = self.limits.max_requests;
        const global = &self.global;
        if (global.probes.items.len == limit) global.cancelLast();
        if (self.core.writes) |*queue| try queue.waitBelow(limit - global.probes.items.len);
    }

    fn sendData(self: *UploadSession, item: storage.Object, owner: ?std.mem.Allocator) !void {
        if (self.before_upload) |check| try check.call(check.context);
        if (self.global.probes.items.len != 0) try self.requestSlot();
        if (self.core.writes == null) {
            // Compression can shrink a full Xorb below the threshold for concurrent uploads.
            const small = @max(item.raw_size, item.data.len) < self.queue_threshold;
            if (self.core.state == .publishing or self.limits.max_requests == 1 or small or item.data.len > self.limits.max_bytes) {
                try self.client.store().put(item);
                if (owner) |a| a.free(item.data);
                return;
            }
            self.core.writes = try concurrent.UploadStore.init(
                self.core.allocator,
                self.client.http_client.io,
                self.client.store(),
                self.limits,
            );
            self.core.writes.?.budget = self.client.budget;
        }
        try self.core.enqueue(item, owner);
    }

    /// Releases the session and cancels pending uploads. Finish publication first if
    /// the files should be visible.
    pub fn deinit(self: *UploadSession) void {
        if (self.pending_base) |*plan| plan.deinit(self.client.allocator);
        self.results_list.deinit(self.core.allocator);
        self.core.deinit();
        self.global.deinit();
        self.* = undefined;
    }

    /// Minimum response wait across synchronous misses in this session.
    /// Require two misses and pause speculation on a hit or a cached miss.
    pub fn probeWait(self: *const UploadSession) std.Io.Duration {
        const global = &self.global;
        if (!global.last_miss or global.missed_remote.count() < 2) return .zero;
        return global.min_wait;
    }

    /// Start distinct first-chunk lookups in auto or per-file mode. They share slots
    /// with writes. A limit of one disables prefetch.
    /// Call between files with a thread-safe client allocator. Replaces unused probes.
    /// Normal deduplication still decides whether to read each response.
    pub fn prefetchChunks(self: *UploadSession, hashes: []const hashing.Hash) !void {
        try self.core.checkOpen();
        const global = &self.global;
        global.cancelProbes();
        const window = self.limits.max_requests;
        if (window == 1 or !self.probes.canPrefetch()) return;
        try global.probes.ensureTotalCapacity(self.core.allocator, @min(window, hashes.len));
        for (hashes) |hash| {
            if (global.missed_remote.contains(hash) or self.core.index.contains(hash)) continue;
            if (self.dedup_source) |source| if (source.mayContain(hash)) continue;
            if (global.probeIndex(hash) != null) continue;
            try self.requestSlot();
            if (!budgets.tryProbe(self.client.budget, self.client.http_client.io)) break;
            global.probes.appendAssumeCapacity(.{
                .hash = hash,
                .task = self.client.http_client.io.async(GlobalDedup.start, .{ self.client, hash }),
            });
            if (global.probes.items.len == window) break;
        }
    }

    /// Initialize the only active file in place. Finish it to record the result
    /// and call file.deinit on every path before starting another file.
    pub fn beginFile(self: *UploadSession, file: *UploadFile) !void {
        return self.begin(file, null);
    }

    fn begin(self: *UploadSession, file: *UploadFile, size: ?u64) !void {
        var opts = storage.PublisherOptions.fromPack(self.opts);
        opts.compute = self.client.compute() orelse .{ .io = self.client.http_client.io };
        opts.dedup_source = .{ .context = self, .query_fn = GlobalDedup.query, .may_contain_fn = GlobalDedup.mayContain };
        self.core.packing.writer.destination = .{
            .context = self,
            .put_fn = putData,
            .take_fn = if (self.limits.max_requests == 1 or self.limits.max_bytes == 0) null else takeData,
        };
        try self.core.begin(file, opts, self.client.stats, .{ .direct = if (self.retain_results) &self.results_list else null });
        const global = &self.global;
        if (!self.probes.canPrefetch()) global.cancelProbes();
        global.first_query = self.probeFile(size);
    }

    fn firstBackoff(self: *const UploadSession) bool {
        const stride = self.global.probe_stride;
        return self.probes.first == .auto and stride > 1 and stride == self.probes.backoff;
    }

    fn probeFile(self: *const UploadSession, size: ?u64) bool {
        var stride = self.global.probe_stride;
        switch (self.probes.first) {
            .per_file => return true,
            .per_session => return self.global.first_query,
            .never => return false,
            .adaptive => {},
            .auto => {
                if (size == null or size.? >= self.probes.per_file_min) return true;
                // Space the first retry by buffered bytes. Bound the wait
                // by the next file interval even if the Xorb fills first.
                if (self.firstBackoff()) {
                    if (self.core.packing.writer.rawSize() >= @as(u64, stride) * constants.min_chunk_size) return true;
                    stride *|= stride;
                }
            },
        }
        return self.global.first_query or self.core.generation % stride == 0;
    }

    /// Pack prepared chunks, raw bytes and a reader in that order.
    pub fn add(self: *UploadSession, input: uploading.Session.Input) !storage.PublishResult {
        const size = if (input.reader != null) null else input.bytes.len +| self.probes.extent(input.chunks);
        var file: UploadFile = undefined;
        try self.begin(&file, size);
        defer file.deinit();
        return uploading.finishInput(&file, input);
    }

    /// Try streaming a stable replacement before scanning. Scratch is borrowed
    /// until return. On null, addFile can reuse the plan with scanned nodes.
    pub fn tryRewrite(self: *UploadSession, source: std.Io.File, size: u64, base: hashing.Hash, scratch: []u8) !?storage.PublishResult {
        if (self.opts.strategy != null or size <= constants.max_xorb_size or hashing.eql(base, hashing.zero)) return null;
        const io = self.client.http_client.io;
        var file: UploadFile = undefined;
        try self.begin(&file, size);
        defer file.deinit();
        file.scratch = scratch;
        const n = constants.max_chunk_size;
        const buf = if (scratch.len >= 2 * n) scratch[0 .. 2 * n] else try self.core.allocator.alloc(u8, 2 * n);
        defer if (scratch.len < 2 * n) self.core.allocator.free(buf);
        const warm = self.core.index.global.coversFile(base);
        var reader = std.Io.File.Reader.initSize(source, io, &.{}, size);
        const head = try uploading.readFile(&reader, if (warm) buf else buf[0..n]);
        var chunks = chunker.Iterator{ .input = head, .compute = null };
        const first = chunks.nextBorrowed().?;
        if (try file.publisher.opts.dedup_source.?.query(&.{first.node()}) != null) return null;
        var missing = false;
        if (warm) {
            // A prepend can miss the first chunk but hit the very next one.
            const next = chunks.nextBorrowed().?;
            if (self.core.index.contains(next.hash)) return null;
            try file.publisher.writeMisses(&.{first});
            try file.publisher.writePrepared(&.{next});
        } else {
            if (try self.basePlan(base)) |value| {
                var owned = value;
                errdefer owned.deinit(self.client.allocator);
                if (try recon.XorbMatches.possible(owned.plan.terms, io, source, size, buf[n..])) {
                    self.pending_base = owned;
                    return null;
                }
                owned.deinit(self.client.allocator);
            } else missing = true;
            // A missing plan also leaves only normal chunk deduplication.
            // The probe already hashed the first chunk.
            try file.publisher.writeMisses(&.{first});
        }
        return try uploading.finishFile(&file, &reader, chunks.input, missing and self.dedup_source == null);
    }

    /// Canonical scan and an optional lookup hint borrowed for one addPrepared call.
    pub const Prepared = struct {
        /// Keep the descriptors and their original input bytes alive and unchanged.
        prefix: *const Scan.Prefix,
        /// Optional first chunk of a later file. Applies to this call only.
        fallback: ?hashing.Hash = null,
    };

    /// Borrow the prefix until return. Pass null for a complete in-memory
    /// file, or resume at prefix.len and stop at the exact total file size.
    /// Extending a finalized scan reopens a chunk cut only by EOF.
    /// Scan.prefix is canonical. A custom strategy must see the original bytes.
    pub fn addPrepared(self: *UploadSession, input: Prepared, suffix: ?struct {
        file: std.Io.File,
        size: u64,
    }) !storage.PublishResult {
        const previous = self.fallback_chunk;
        self.fallback_chunk = input.fallback orelse previous;
        defer self.fallback_chunk = previous;
        var p = input.prefix.*;
        if (suffix) |rest| {
            if (p.len > rest.size) return error.UnexpectedEndOfFile;
            // An earlier EOF can have ended the last chunk before a real cut.
            if (p.len < rest.size and p.tail.len == 0 and p.chunks.len != 0) {
                const last = p.chunks[p.chunks.len - 1].data;
                if (last.len < constants.max_chunk_size and !chunker.isCompleteChunk(last)) {
                    p.chunks.len -= 1;
                    p.tail = last;
                }
            }
        }
        var file: UploadFile = undefined;
        try self.begin(&file, if (suffix == null) p.len else null);
        defer file.deinit();
        if (self.opts.strategy != null) {
            for (p.chunks) |chunk| try file.write(chunk.data);
        } else if (p.chunks.len != 0) try file.publisher.writePrepared(p.chunks);

        const rest = suffix orelse return uploading.finishInput(&file, .{ .bytes = p.tail });
        var reader = std.Io.File.Reader.initSize(rest.file, self.client.http_client.io, &.{}, rest.size);
        try reader.seekTo(p.len);
        return uploading.finishReader(&file, &reader, p.tail);
    }

    /// Select the file extent and any reusable scan. Keep the source stable
    /// from the scan through the end of addFile.
    pub const AddFileOptions = struct {
        /// Extent to read with .none. Defaults to the current file size.
        size: ?u64 = null,
        /// Borrow a scan until return. Keep it separate from scratch.
        data: Scan.Data = .none,
        /// Previous file ID for indexed reuse with .nodes.
        base: ?hashing.Hash = null,
        /// Borrowed for this call. Keep separate from nodes. Unused with .chunks.
        scratch: []u8 = &.{},
    };

    /// Read from offset zero. A retained scan determines the extent and must use
    /// the upload strategy. Retained chunks can avoid every file read.
    pub fn addFile(self: *UploadSession, source: std.Io.File, opts: AddFileOptions) !storage.PublishResult {
        const io = self.client.http_client.io;
        var reader = std.Io.File.Reader.initSize(source, io, &.{}, opts.size);
        const size: ?u64 = switch (opts.data) {
            .chunks => |chunks| return self.add(.{ .chunks = chunks }),
            .nodes => |nodes| self.probes.extent(nodes),
            .none => if (self.probes.first == .auto and self.opts.strategy == null) reader.getSize() catch null else opts.size,
        };
        var file: UploadFile = undefined;
        try self.begin(&file, size);
        defer file.deinit();
        file.scratch = opts.scratch;
        if (opts.data == .none) return uploading.finishFile(&file, &reader, &.{}, false);

        const nodes = opts.data.nodes;
        const id = opts.base orelse hashing.zero;
        if (hashing.eql(id, hashing.zero)) {
            try file.writeIndexed(io, source, 0, nodes);
            return file.finish();
        }
        const prefix = try uploading.indexed(&file, io, source, nodes, .prefix);
        if (prefix == nodes.len) return file.finish();
        var start = prefix;
        if (try self.basePlan(id)) |value| {
            var owned = value;
            defer owned.deinit(self.client.allocator);
            var matches = try recon.XorbMatches.init(owned.plan.terms, nodes);
            if (prefix == 0) matches.source = .{ .io = io, .file = source };
            while (try matches.next(self.core.allocator)) |match| {
                if (match.end <= start) continue;
                if (match.start > start) {
                    _ = try uploading.indexed(&file, io, source, nodes[start..match.start], if (start == prefix) .after_miss else .all);
                    start = match.start;
                }
                // A verified Xorb may straddle the end of the reused prefix.
                try file.reuse(.{
                    .xorb_hash = match.term.hash,
                    .chunk_index_start = @intCast(match.term.range.start + (start - match.start)),
                    .nodes = nodes[start..match.end],
                });
                start = match.end;
            }
        }
        _ = try uploading.indexed(&file, io, source, nodes[start..], if (start == prefix) .after_miss else .all);
        return file.finish();
    }

    fn basePlan(self: *UploadSession, id: hashing.Hash) !?recon.OwnedPlan {
        if (self.pending_base) |*owned| {
            defer self.pending_base = null;
            if (hashing.eql(owned.plan.file_hash.?, id)) return owned.*;
            owned.deinit(self.client.allocator);
        }
        if (self.core.index.global.coversFile(id)) return null;
        try self.requestSlot();
        return self.client.previousPlan(id);
    }

    fn publishBatch(self: *UploadSession, final: bool) !void {
        try self.core.checkOpen();
        if (final) self.global.cancelProbes();
        const packing = &self.core.packing;
        // A new prefix may have hidden a reusable shard. Try one more
        // independent chunk while earlier files can still be remapped.
        if (self.firstBackoff()) {
            const nodes = packing.independentChunks();
            const pending = nodes[@min(self.core.recheck, nodes.len)..];
            if (pending.len > 1) {
                const node = pending[pending.len / 2];
                if (!self.global.missed_remote.contains(node.hash))
                    _ = try GlobalDedup.remote(self, &.{node}, null);
            }
        }
        if (self.core.recheck != 0) {
            const before = packing.writer.rawSize();
            packing.reuseBuffered(&self.core.index.global, self.core.recheck);
            if (self.client.stats) |s| metrics.add(&s.deduplicated, before - packing.writer.rawSize());
            self.core.recheck = 0;
        }
        // Keep a request slot for the final Xorb or shard.
        if (self.global.probes.items.len == self.limits.max_requests) self.global.cancelLast();
        try self.core.publish(final);
    }

    /// Publishes completed files, releases batch plans and keeps the index and
    /// results. A successful flush survives failures in later batches.
    pub fn flushBatch(self: *UploadSession) !void {
        try self.publishBatch(false);
    }

    /// Waits for pending uploads and publishes remaining shards. Ends the session.
    pub fn finish(self: *UploadSession) !void {
        try self.publishBatch(true);
    }

    /// Borrow retained results in input order after finish succeeds. A batch flush
    /// alone leaves this slice empty. Deinit invalidates it.
    pub fn results(self: *const UploadSession) []const storage.PublishResult {
        return if (self.core.state == .published) self.results_list.items else &.{};
    }
};

const GlobalDedup = struct {
    const max_missed_remote = 16 * 1024;

    client: *Client,
    allocator: std.mem.Allocator,
    missed_remote: hashing.Map(void) = .empty,
    probes: std.ArrayList(Probe) = .empty,
    min_wait: std.Io.Duration = .max,
    last_miss: bool = false,
    probe_stride: u16 = 1,
    first_query: bool = true,

    fn deinit(self: *GlobalDedup) void {
        self.cancelProbes();
        self.probes.deinit(self.allocator);
        self.missed_remote.deinit(self.allocator);
    }

    fn shouldProbe(session: *const UploadSession, hash: hashing.Hash) bool {
        const global = &session.global;
        return global.first_query or (session.probes.sample and dedup.eligible(hash)) or
            (session.probes.first == .auto and global.probeIndex(hash) != null);
    }

    fn mayContain(raw: *anyopaque, hash: hashing.Hash) bool {
        const session: *UploadSession = @ptrCast(@alignCast(raw));
        if (shouldProbe(session, hash) or session.core.index.mayContain(hash)) return true;
        return if (session.dedup_source) |source| source.mayContain(hash) else false;
    }

    // Source.query checks the result once, whichever index supplies it.
    fn query(raw: *anyopaque, nodes: []const hashing.Node) !?dedup.Run {
        const session: *UploadSession = @ptrCast(@alignCast(raw));
        const self = &session.global;
        const hash = nodes[0].hash;
        const allow_remote = shouldProbe(session, hash);
        const fallback = if (self.first_query and session.probes.canPrefetch() and
            self.missed_remote.count() == 0) session.fallback_chunk else null;
        self.first_query = false;
        const local = &session.core.index;
        if (try local.find(nodes)) |match| return match;
        if (session.dedup_source) |source| {
            if (try source.query_fn(source.context, nodes)) |match| return match;
        }
        if (!allow_remote) return null;
        return remote(session, nodes, fallback);
    }

    fn remote(session: *UploadSession, nodes: []const hashing.Node, fallback: ?hashing.Hash) !?dedup.Run {
        const self = &session.global;
        const hash = nodes[0].hash;
        // Back off before I/O so failures also limit probes. A useful shard
        // restores probing for the next file the local index cannot resolve.
        self.probe_stride *|= @max(1, session.probes.backoff);
        // An existing probe already owns a slot. A fallback reuses the first
        // request's slot. Propagate write failures outside the optional lookup.
        if (!self.missed_remote.contains(hash) and self.probeIndex(hash) == null) try session.requestSlot();
        const bytes = self.fetchWithFallback(&session.core.index, hash, fallback) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled => return err,
            else => null,
        };
        const owned = bytes orelse return null;
        {
            const now = std.Io.Clock.real.now(self.client.http_client.io).nanoseconds;
            const seconds = @divFloor(now, std.time.ns_per_s);
            const added = session.core.index.addGlobalOwned(
                owned,
                @intCast(seconds),
            ) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => false,
            };
            if (!added) return null;
            if (session.probes.first == .adaptive or session.probes.first == .auto)
                session.core.recheck = session.core.packing.writer.count();
        }
        const found = session.core.index.find(nodes) catch |err| switch (err) {
            error.InvalidDedupMatch => return err,
            else => null,
        };
        if (found != null) self.probe_stride = 1;
        return found;
    }

    const Probe = struct {
        hash: hashing.Hash,
        task: std.Io.Future(anyerror!Lookup),
    };

    const Lookup = struct {
        client: *Client,
        target: []u8,
        request: std.http.Client.Request,

        fn deinit(self: *Lookup) void {
            self.client.closeRequest(&self.request);
            budgets.release(self.client.budget, self.client.http_client.io);
            self.client.allocator.free(self.target);
        }
    };

    // Only send the GET in the worker. The session reads one shard at a time
    // and owns all index updates, even when several requests are in flight.
    // Takes the slot reserved by prefetchChunks or fetch.
    fn start(client: *Client, hash: hashing.Hash) anyerror!Lookup {
        errdefer budgets.release(client.budget, client.http_client.io);
        const target = try client.url("/v1/chunks/default-merkledb/{s}", .{hashing.toHex(hash)});
        errdefer client.allocator.free(target);
        return .{
            .client = client,
            .target = target,
            .request = try client.request(target, null, .cas, null, true),
        };
    }

    fn probeIndex(self: *const GlobalDedup, hash: hashing.Hash) ?usize {
        for (self.probes.items, 0..) |probe, i| {
            if (hashing.eql(probe.hash, hash)) return i;
        }
        return null;
    }

    fn cancelLast(self: *GlobalDedup) void {
        var probe = self.probes.pop().?;
        var lookup = probe.task.cancel(self.client.http_client.io) catch return;
        // A connection with an unread response cannot return to the idle pool.
        lookup.request.connection.?.closing = true;
        lookup.deinit();
    }

    fn cancelProbes(self: *GlobalDedup) void {
        while (self.probes.items.len != 0) self.cancelLast();
    }

    fn fetchWithFallback(self: *GlobalDedup, index: *const dedup.SessionIndex, hash: hashing.Hash, fallback: ?hashing.Hash) !?[]u8 {
        if (try self.fetch(hash)) |bytes| return bytes;
        const next = fallback orelse return null;
        if (hashing.eql(hash, next) or index.contains(next)) return null;
        // A 404 is cached, so this just moves a later probe forward.
        return self.fetch(next);
    }

    fn fetch(self: *GlobalDedup, hash: hashing.Hash) !?[]u8 {
        const io = self.client.http_client.io;
        self.last_miss = false;
        if (self.missed_remote.contains(hash)) return null;
        const index = self.probeIndex(hash);
        var lookup = if (index) |i| blk: {
            var probe = self.probes.swapRemove(i);
            break :blk try probe.task.await(io);
        } else blk: {
            try budgets.acquire(self.client.budget, io);
            break :blk try start(self.client, hash);
        };
        defer lookup.deinit();
        const req = &lookup.request;
        const sent = if (index == null) std.Io.Timestamp.now(io, .awake) else null;
        var response = try Client.Transport.receive(req);
        if (response.head.status == .not_found) {
            if (sent) |time| {
                const elapsed = time.untilNow(io, .awake);
                if (elapsed.nanoseconds < self.min_wait.nanoseconds) self.min_wait = elapsed;
            }
            self.last_miss = self.min_wait.nanoseconds != std.Io.Duration.max.nanoseconds;
            if (self.missed_remote.count() < max_missed_remote)
                try self.missed_remote.put(self.allocator, hash, {});
            return null;
        }
        if (response.head.status != .ok) return statusError(response.head.status);
        const bytes = try Client.readResponse(self.allocator, &response, 80 * 1024 * 1024);
        if (self.client.stats) |s| metrics.add(&s.received, bytes.len);
        return bytes;
    }
};

fn validateShardUpload(
    allocator: std.mem.Allocator,
    response: *std.http.Client.Response,
    can_retry: bool,
) !enum { done, retry } {
    const max_line_size = 1024 * 1024;
    var transfer_buffer: [transfer_buffer_size]u8 = undefined;
    const reader = response.reader(&transfer_buffer);
    var line: std.Io.Writer.Allocating = .init(allocator);
    defer line.deinit();

    while (true) {
        line.clearRetainingCapacity();
        _ = reader.streamDelimiterLimit(
            &line.writer,
            '\n',
            .limited(max_line_size + 1),
        ) catch |err| switch (err) {
            error.ReadFailed => return Client.Transport.bodyError(response.request, error.InvalidResponse),
            error.WriteFailed => return error.OutOfMemory,
            error.StreamTooLong => return error.ResponseTooLarge,
        };
        const eof = if (reader.takeByte()) |byte|
            byte != '\n'
        else |err| switch (err) {
            error.EndOfStream => true,
            error.ReadFailed => return Client.Transport.bodyError(response.request, error.InvalidResponse),
        };

        if (eof) try Client.Transport.checkBody(response);
        const frame = std.mem.trim(u8, line.written(), " \t\r");
        if (frame.len != 0) {
            const parsed = std.json.parseFromSlice(std.json.Value, allocator, frame, .{}) catch |err|
                return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidResponse;
            defer parsed.deinit();
            const root = try object(parsed.value);
            const kind = try string(root, "type");
            if (std.mem.eql(u8, kind, "result")) return .done;
            if (std.mem.eql(u8, kind, "error")) {
                const flag = root.get("retryable") orelse std.json.Value.null;
                const retryable = flag == .bool and flag.bool;
                if (retryable and can_retry) return .retry;
                const msg = string(root, "message") catch "no server message";
                std.log.scoped(.xet).warn("CAS shard upload failed (retryable={}): {f}", .{
                    retryable, std.zig.fmtString(msg[0..@min(msg.len, 1024)]),
                });
                return error.ShardUploadFailed;
            }
        }
        if (eof) return error.InvalidResponse;
    }
}

fn rangeLength(range: recon.ByteRange) !u64 {
    return stream.rangeLength(range) catch error.InvalidResponse;
}

fn contentRange(response: *const std.http.Client.Response) !?recon.ByteRange {
    var result: ?recon.ByteRange = null;
    var headers = response.head.iterateHeaders();
    while (headers.next()) |header| {
        if (!std.ascii.eqlIgnoreCase(header.name, "Content-Range")) continue;
        if (result != null) return error.InvalidResponse;
        const value = std.mem.trim(u8, header.value, " \t");
        const space = std.mem.indexOfScalar(u8, value, ' ') orelse return error.InvalidResponse;
        if (!std.ascii.eqlIgnoreCase(value[0..space], "bytes")) return error.InvalidResponse;
        const specification = std.mem.trim(u8, value[space + 1 ..], " \t");
        const slash = std.mem.indexOfScalar(
            u8,
            specification,
            '/',
        ) orelse return error.InvalidResponse;
        if (slash + 1 == specification.len) return error.InvalidResponse;
        const interval = std.mem.trim(u8, specification[0..slash], " \t");
        const dash = std.mem.indexOfScalar(u8, interval, '-') orelse return error.InvalidResponse;
        const start = std.fmt.parseUnsigned(
            u64,
            interval[0..dash],
            10,
        ) catch return error.InvalidResponse;
        const end = std.fmt.parseUnsigned(
            u64,
            interval[dash + 1 ..],
            10,
        ) catch return error.InvalidResponse;
        result = .{ .start = start, .end = end };
    }
    return result;
}

fn responsePrefix(
    response: *const std.http.Client.Response,
    range: ?recon.ByteRange,
    verify_file: bool,
) !struct { skip: u64, remaining: u64 } {
    if (response.head.content_encoding != .identity) return error.InvalidResponse;
    const requested = range orelse {
        if (response.head.status != .ok) return statusError(response.head.status);
        return .{ .skip = 0, .remaining = std.math.maxInt(u64) };
    };
    const requested_length = try rangeLength(requested);
    return .{
        .remaining = requested_length,
        .skip = switch (response.head.status) {
            .ok => if (verify_file and response.head.content_length == requested_length) 0 else requested.start,
            .partial_content => skip: {
                if (try contentRange(response)) |actual| {
                    if (actual.start != requested.start or actual.end != requested.end) return error.InvalidResponse;
                } else {
                    const len = response.head.content_length orelse return error.InvalidResponse;
                    if (!verify_file or len != requested_length) return error.InvalidResponse;
                }
                break :skip 0;
            },
            else => return statusError(response.head.status),
        },
    };
}

const ResponseStream = struct {
    client: *Client,
    verify_file: bool,
    url: []const u8 = undefined,
    range: ?recon.ByteRange = undefined,
    request: std.http.Client.Request = undefined,
    body: *std.Io.Reader = undefined,
    reader: std.Io.Reader = undefined,
    retry: Client.Transport.Retry = .{},
    offset: u64 = 0,
    remaining: u64 = undefined,
    failure: ?anyerror = null,
    range_buffer: [1024]u8 = undefined,

    fn open(client: *Client, item: stream.Request, verify_file: bool) !*std.Io.Reader {
        const a = client.allocator;
        const self = try a.create(ResponseStream);
        errdefer a.destroy(self);
        self.* = .{ .client = client, .verify_file = verify_file };
        var owned = item;
        owned.url = try a.dupe(u8, item.url);
        errdefer a.free(owned.url);
        return openBorrowed(self, owned);
    }

    fn openBorrowed(raw: *anyopaque, item: stream.Request) !*std.Io.Reader {
        const self: *ResponseStream = @ptrCast(@alignCast(raw));
        self.* = .{
            .client = self.client,
            .verify_file = self.verify_file,
            .url = item.url,
            .range = item.byte_range,
        };
        try self.start(null);
        self.reader = .{ .vtable = &.{ .stream = read }, .buffer = &self.range_buffer, .seek = 0, .end = 0 };
        return &self.reader;
    }

    fn start(self: *ResponseStream, failure: ?anyerror) !void {
        if (failure) |err| try self.retry.wait(self.client.http_client.io, err);
        while (true) {
            self.connect() catch |err| {
                try self.retry.wait(self.client.http_client.io, err);
                continue;
            };
            return;
        }
    }

    fn disconnect(self: *ResponseStream) void {
        self.client.closeRequest(&self.request);
        budgets.release(self.client.budget, self.client.http_client.io);
    }

    fn connect(self: *ResponseStream) !void {
        try budgets.acquire(self.client.budget, self.client.http_client.io);
        errdefer budgets.release(self.client.budget, self.client.http_client.io);
        self.request = try self.client.request(self.url, null, .xorb, self.range, true);
        errdefer self.client.closeRequest(&self.request);
        var res = try Client.Transport.receive(&self.request);
        try self.retry.status(&res);
        const prefix = try responsePrefix(&res, self.range, self.verify_file);
        // The body only streams and discards. The range reader owns the buffer.
        self.body = res.reader(&.{});
        // Keep the original signed range. Skip exactly what this reader
        // already delivered, including bytes buffered by its caller.
        var skip = prefix.skip + self.offset;
        while (skip != 0) {
            const n = self.body.discard(.limited64(skip)) catch |err| switch (err) {
                error.ReadFailed => return Client.Transport.bodyError(res.request, err),
                error.EndOfStream => {
                    try Client.Transport.checkBody(&res);
                    return error.InvalidResponse;
                },
            };
            if (self.client.stats) |s| metrics.add(&s.received, n);
            skip -= n;
        }
        self.remaining = prefix.remaining - self.offset;
    }

    fn fromReader(reader: *std.Io.Reader) *ResponseStream {
        return @alignCast(@fieldParentPtr("reader", reader));
    }

    fn read(reader: *std.Io.Reader, out: *std.Io.Writer, limit: std.Io.Limit) std.Io.Reader.StreamError!usize {
        const self = fromReader(reader);
        if (self.failure != null) return error.ReadFailed;
        if (self.remaining == 0) return error.EndOfStream;
        while (true) {
            const n = self.body.stream(out, limit.min(.limited64(self.remaining))) catch |err| {
                const cause: anyerror = switch (err) {
                    error.WriteFailed => return error.WriteFailed,
                    error.EndOfStream => if (self.request.reader.state == .body_remaining_content_length)
                        error.HttpRequestTruncated
                    else
                        return error.EndOfStream,
                    error.ReadFailed => Client.Transport.bodyError(&self.request, err),
                };
                if (self.request.connection) |conn| conn.closing = true;
                self.disconnect();
                self.start(cause) catch |failure| {
                    self.failure = failure;
                    return error.ReadFailed;
                };
                continue;
            };
            if (self.client.stats) |s| metrics.add(&s.received, n);
            self.offset += n;
            self.remaining -= n;
            return n;
        }
    }

    fn readError(reader: *std.Io.Reader) ?anyerror {
        return fromReader(reader).failure;
    }

    fn closeBorrowed(_: *anyopaque, reader: *std.Io.Reader) void {
        const self = fromReader(reader);
        if (self.failure == null) self.disconnect();
    }

    fn close(reader: *std.Io.Reader) void {
        const self = fromReader(reader);
        closeBorrowed(self, reader);
        const a = self.client.allocator;
        a.free(self.url);
        a.destroy(self);
    }
};

fn statusError(status: std.http.Status) Error {
    return switch (status) {
        .bad_request => error.BadRequest,
        .unauthorized => error.Unauthorized,
        .forbidden => error.Forbidden,
        .not_found => error.NotFound,
        .not_implemented => error.NotImplemented,
        .range_not_satisfiable => error.RangeNotSatisfiable,
        .too_many_requests => error.RateLimited,
        .internal_server_error, .bad_gateway, .service_unavailable, .gateway_timeout => error.ServerError,
        else => error.InvalidResponse,
    };
}

fn object(value: std.json.Value) !std.json.ObjectMap {
    return switch (value) {
        .object => |item| item,
        else => error.InvalidResponse,
    };
}

fn string(parent: std.json.ObjectMap, name: []const u8) ![]const u8 {
    return switch (parent.get(name) orelse return error.InvalidResponse) {
        .string => |value| value,
        else => error.InvalidResponse,
    };
}

// The wire format requires JSON integers and strings, without coercion.
fn Scalar(comptime T: type) type {
    return struct {
        value: T,

        pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
            if (T == []const u8) return switch (try source.nextAllocMax(a, .alloc_if_needed, options.max_value_len.?)) {
                inline .string, .allocated_string => |s| .{ .value = s },
                else => error.UnexpectedToken,
            };
            const token = try source.next();
            if (token != .number) return error.UnexpectedToken;
            const n = try std.fmt.parseInt(i64, token.number, 10);
            return .{ .value = std.math.cast(T, n) orelse return error.Overflow };
        }
    };
}

const Text = Scalar([]const u8);
const Chunks = struct {
    start: Scalar(u32),
    end: Scalar(u32),

    fn decode(self: Chunks) !recon.Range {
        if (self.start.value >= self.end.value) return error.InvalidResponse;
        return .{ .start = self.start.value, .end = self.end.value };
    }
};
const Bytes = struct { start: Scalar(u64), end: Scalar(u64) };
const WireTerm = struct { hash: Text, range: Chunks, unpacked_length: Scalar(u32) };
const FetchInfo = std.json.ArrayHashMap([]const struct { url: Text, range: Chunks, url_range: Bytes });
const WireRange = struct { chunks: Chunks, bytes: Bytes };
const Xorbs = std.json.ArrayHashMap([]const struct { url: Text, ranges: []const WireRange });

fn parseReconstruction(comptime T: type, arena: std.mem.Allocator, body: []const u8) !T {
    return std.json.parseFromSliceLeaky(T, arena, body, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.MissingField, error.UnexpectedToken, error.Overflow, error.InvalidCharacter => error.InvalidResponse,
        else => err,
    };
}

fn parseTerms(allocator: std.mem.Allocator, terms: []const WireTerm) ![]recon.Term {
    const result = try allocator.alloc(recon.Term, terms.len);
    errdefer allocator.free(result);
    for (terms, result) |item, *term| term.* = .{
        .hash = hashing.fromHex(item.hash.value) catch return error.InvalidResponse,
        .unpacked_length = item.unpacked_length.value,
        .range = try item.range.decode(),
    };
    return result;
}

// Locations borrow URLs from the response until a plan is detached.
fn parseLocations(a: std.mem.Allocator, fetches: anytype) ![]recon.Location {
    var count: usize = 0;
    for (fetches.map.values()) |items| for (items) |item| {
        count += if (@TypeOf(fetches) == Xorbs) item.ranges.len else 1;
    };
    const locations = try a.alloc(recon.Location, count);
    errdefer a.free(locations);
    var i: usize = 0;
    var iter = fetches.map.iterator();
    while (iter.next()) |entry| {
        const hash = hashing.fromHex(entry.key_ptr.*) catch return error.InvalidResponse;
        for (entry.value_ptr.*) |item| {
            const ranges = if (@TypeOf(fetches) == Xorbs) item.ranges else &[_]WireRange{
                .{ .chunks = item.range, .bytes = item.url_range },
            };
            for (ranges) |r| {
                const bytes: recon.ByteRange = .{ .start = r.bytes.start.value, .end = r.bytes.end.value };
                _ = try rangeLength(bytes);
                locations[i] = .{ .hash = hash, .range = try r.chunks.decode(), .byte_range = bytes, .url = item.url.value };
                i += 1;
            }
        }
    }
    return locations;
}

fn parsePlan(
    allocator: std.mem.Allocator,
    body: []const u8,
    range: ?recon.ByteRange,
    comptime kind: enum { terms, v1, v2 },
    read: ?*recon.Prepared,
) !recon.OwnedPlan {
    // Previous files only supply reuse hints. Skip both versions' fetch metadata.
    const Offset = Scalar(u64);
    const Response = switch (kind) {
        .terms => struct { terms: []const WireTerm, offset_into_first_range: Offset = .{ .value = 0 } },
        .v1 => struct { terms: []const WireTerm, offset_into_first_range: Offset = .{ .value = 0 }, fetch_info: FetchInfo },
        .v2 => struct { terms: []const WireTerm, offset_into_first_range: Offset = .{ .value = 0 }, xorbs: Xorbs },
    };
    var owned = recon.OwnedPlan{ .plan = .{ .terms = &.{}, .locations = &.{} } };
    errdefer owned.deinit(allocator);
    const plan = &owned.plan;
    const offset = blk: {
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const response = try parseReconstruction(Response, arena.allocator(), body);
        plan.terms = try parseTerms(allocator, response.terms);
        if (kind == .terms) {
            if (response.offset_into_first_range.value != 0) return error.UnsupportedRange;
            return owned;
        }
        const locations = try parseLocations(allocator, if (kind == .v2) response.xorbs else response.fetch_info);
        plan.locations = locations;
        owned.urls = try recon.copyUrls(allocator, locations);
        break :blk response.offset_into_first_range.value;
    };
    var prepared = try recon.Prepared.init(allocator, plan);
    errdefer prepared.deinit();
    const total = prepared.length;
    if (offset > total) return error.InvalidResponse;
    if (range) |requested| {
        plan.offset_into_first_range = offset;
        plan.output_length = @min(try rangeLength(requested), total - offset);
    } else if (offset != 0) return error.UnsupportedRange;
    if (read) |out| {
        prepared.plan = plan.*;
        prepared.length = plan.output_length orelse total;
        out.* = prepared;
    } else prepared.deinit();
    return owned;
}

/// Number of hint files per CAS origin in the caller's private directory.
const hint_slots = 4;

fn hintName(origin: [64]u8, slot: usize) [70]u8 {
    return (origin ++ "-" ++ [1]u8{'0' + @as(u8, @intCast(slot))} ++ ".mdb").*;
}

/// Loads every usable origin-scoped hint, propagating cancellation and allocation failure
fn loadHints(dir: std.Io.Dir, io: std.Io, endpoint: []const u8, index: *dedup.SessionIndex) !void {
    const origin = hashing.toHex(hashing.data(endpoint));
    const now = @divFloor(std.Io.Clock.real.now(io).nanoseconds, std.time.ns_per_s);
    for (0..hint_slots) |slot| {
        readHint(dir, io, &hintName(origin, slot), index, @intCast(now)) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled => return err,
            else => continue,
        };
    }
}

/// Skips a hint whose size, digest or expiry makes it unusable
fn readHint(
    dir: std.Io.Dir,
    io: std.Io,
    path: []const u8,
    index: *dedup.SessionIndex,
    now: i64,
) !void {
    const file = try dir.openFile(io, path, .{});
    defer file.close(io);
    var buffer: [4096]u8 = undefined;
    var reader = file.readerStreaming(io, &buffer);
    var digest: hashing.Hash = undefined;
    reader.interface.readSliceAll(&digest) catch |err| return reader.err orelse err;
    const bytes = reader.interface.allocRemaining(
        index.allocator,
        .limited(storage.max_shard_size),
    ) catch |err|
        return reader.err orelse err;
    if (!hashing.eql(digest, hashing.data(bytes))) {
        index.allocator.free(bytes);
        return;
    }
    _ = try index.addGlobalOwned(bytes, now);
}

/// Atomically replaces one slot with the digest and MDB bytes, skipping empty Xorbs
fn saveHint(dir: std.Io.Dir, io: std.Io, endpoint: []const u8, item: storage.Object) !void {
    if (item.data.len > storage.max_shard_size) return;
    const reader = try shard.Reader.init(item.data);
    if (reader.footer.xorb_count == 0) return;
    const origin = hashing.toHex(hashing.data(endpoint));
    var path = hintName(origin, item.hash[0] % hint_slots);
    var tmp = try dir.createFileAtomic(io, &path, .{ .replace = true });
    defer tmp.deinit(io);
    try tmp.file.writeStreamingAll(io, &item.hash);
    try tmp.file.writeStreamingAll(io, item.data);

    // Probe before evicting. Claim a free slot atomically, refresh an existing
    // digest in place, or replace the oldest hint when every slot is occupied.
    var oldest = path;
    var time: i96 = std.math.maxInt(i96);
    for (0..hint_slots) |i| {
        path = hintName(origin, (item.hash[0] + i) % hint_slots);
        if (tmp.link(io)) return else |err| switch (err) {
            error.PathAlreadyExists => {},
            else => return err,
        }
        const file = try dir.openFile(io, &path, .{});
        defer file.close(io);
        var digest: hashing.Hash = undefined;
        if (try file.readPositionalAll(io, &digest, 0) != digest.len or hashing.eql(digest, item.hash)) {
            oldest = path;
            break;
        }
        const mtime = (try file.stat(io)).mtime.nanoseconds;
        if (mtime < time) {
            time = mtime;
            oldest = path;
        }
    }
    path = oldest;
    try tmp.replace(io);
}

test "detached grants survive the response and share their URL across ranges" {
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const json =
                \\{"terms":[{"hash":"1111111111111111111111111111111111111111111111111111111111111111",
                \\"range":{"start":1,"end":2},"unpacked_length":4}],"offset_into_first_range":1,
                \\"xorbs":{"1111111111111111111111111111111111111111111111111111111111111111":[
                \\{"url":"ignored","ranges":[]},{"url":"https:\/\/example.test\/a","ranges":[
                \\{"chunks":{"start":0,"end":1},"bytes":{"start":0,"end":7}},
                \\{"chunks":{"start":1,"end":2},"bytes":{"start":8,"end":19}}]}]}}
            ;
            var read: recon.Prepared = undefined;
            var owned = try parsePlan(a, json, .{ .start = 5, .end = 10 }, .v2, &read);
            defer owned.deinit(a);
            defer read.deinit();
            const locations = read.plan.locations;
            try std.testing.expectEqual(2, locations.len);
            try std.testing.expectEqualStrings("https://example.test/a", locations[0].url);
            try std.testing.expect(locations[0].url.ptr == locations[1].url.ptr);
            try std.testing.expectEqual(3, read.length);
            var copy = try read.plan.dupe(a);
            defer copy.deinit(a);
            try std.testing.expectEqualDeep(read.plan, copy.plan);
            try std.testing.expect(copy.plan.locations[0].url.ptr != locations[0].url.ptr);
            try std.testing.expectEqual(owned.urls.len, copy.urls.len);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "only downloads require a matching location" {
    const a = std.testing.allocator;
    const body =
        \\{"terms":[{"hash":"1111111111111111111111111111111111111111111111111111111111111111",
        \\           "unpacked_length":3,"range":{"start":0,"end":1}}],
        \\ "fetch_info":{"2222222222222222222222222222222222222222222222222222222222222222":[
        \\   {"url":"https://example.invalid/object","range":{"start":0,"end":1},"url_range":{"start":0,"end":10}}]}}
    ;
    var previous = try parsePlan(a, body, null, .terms, null);
    defer previous.deinit(a);
    try std.testing.expectEqual(1, previous.plan.terms.len);
    try std.testing.expectEqual(@as(hashing.Hash, @splat(0x11)), previous.plan.terms[0].hash);
    try std.testing.expectEqual(0, previous.plan.locations.len);
    try std.testing.expectError(error.MissingLocation, parsePlan(a, body, null, .v1, null));
}

test "reuse requires valid terms even when skipping Xorb URLs" {
    const prefix =
        \\{"xorbs":{},"terms":[{"hash":"1111111111111111111111111111111111111111111111111111111111111111",
        \\ "range":{"start":0,"end":1},"unpacked_length":
    ;
    inline for (.{ "\"3\"", "3.0", "-1", "4294967296" }) |bad| {
        const body = prefix ++ bad ++ "}]}";
        try std.testing.expectError(error.InvalidResponse, parsePlan(std.testing.allocator, body, null, .terms, null));
        try std.testing.expectError(error.InvalidResponse, parsePlan(std.testing.allocator, body, null, .v2, null));
    }
}

test "HTTP upload files can reuse a run and release the claim on invalid input" {
    const a = std.testing.allocator;
    var client = try Client.init(a, std.testing.io, "http://localhost", "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    const nodes = [_]hashing.Node{.{ .hash = hashing.data("abc"), .size = 3 }};
    const run: dedup.Run = .{ .xorb_hash = hashing.data("object"), .chunk_index_start = 1, .nodes = &nodes };
    var bad: UploadFile = undefined;
    try session.beginFile(&bad);
    defer bad.deinit();
    var invalid = run;
    invalid.nodes = &.{};
    try std.testing.expectError(error.InvalidDedupMatch, bad.reuse(invalid));
    var file: UploadFile = undefined;
    try session.beginFile(&file);
    defer file.deinit();
    try std.testing.expectError(error.WriteFailed, bad.reuse(run));
    try file.reuse(run);
    try std.testing.expectEqual(try hashing.file(a, &nodes), (try file.finish()).file_hash);
    try std.testing.expectError(error.AlreadyFinished, file.reuse(run));
}

test "upload check can stop both direct and queued Xorbs" {
    const Check = struct {
        fn reject(_: *anyopaque) !void {
            return error.Rejected;
        }
    };
    const a = std.testing.allocator;
    var client = try Client.init(a, std.testing.io, "http://localhost", "");
    defer client.deinit();
    for ([_]usize{ 1, 2 }) |window| {
        var session = try client.uploadSession(a, .{ .limits = .{ .max_requests = window } });
        defer session.deinit();
        session.before_upload = .{ .context = &client, .call = Check.reject };
        try std.testing.expectError(error.Rejected, session.sendData(.{
            .kind = .xorb,
            .hash = hashing.data("object"),
            .data = "packed",
            .raw_size = constants.target_xorb_size,
        }, null));
        try std.testing.expect(session.core.writes == null);
    }
}

test "serial uploads reuse a completed Xorb and propagate write errors" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{ .{}, .{}, .{ .status = .forbidden } });
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{
        .limits = .{ .max_requests = 1 },
        .pack = .{ .max_xorb_chunks = 1 },
        .probes = .none,
    });
    defer session.deinit();

    const output = &session.core.packing.writer.serializer.output;
    _ = try session.add(.{ .bytes = "a" });
    try std.testing.expect(output.capacity != 0);
    const ptr = output.items.ptr;
    _ = try session.add(.{ .bytes = "b" });
    try std.testing.expectEqual(ptr, output.items.ptr);
    try std.testing.expectEqual(0, output.items.len);
    try std.testing.expectError(error.Forbidden, session.add(.{ .bytes = "c" }));
    try std.testing.expectEqual(0, output.items.len);
    try server.finish();
}

test "the HTTP queue charges compressed bytes and honors both limits" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const responses: [5]support.HttpResponse = @splat(.{ .status = .forbidden });
    var server = try support.Loopback.init(a, io, &responses);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var budget: budgets.Budget = .{};
    client.budget = &budget;
    const item: storage.Object = .{
        .kind = .xorb,
        .hash = hashing.data("object"),
        .data = "packed",
        .raw_size = constants.target_xorb_size,
    };

    var serial = try client.uploadSession(a, .{ .limits = .{ .max_requests = 1 } });
    defer serial.deinit();
    try serial.prefetchChunks(&.{item.hash});
    try std.testing.expectEqual(0, serial.global.probes.items.len);
    try std.testing.expectError(error.Forbidden, serial.sendData(item, null));

    var small = try client.uploadSession(a, .{ .limits = .{ .max_bytes = item.data.len - 1 } });
    defer small.deinit();
    try std.testing.expectError(error.Forbidden, small.sendData(item, null));
    try std.testing.expect(small.core.writes == null);

    var below = try client.uploadSession(a, .{ .queue_threshold = constants.target_xorb_size + 1 });
    defer below.deinit();
    try std.testing.expectError(error.Forbidden, below.sendData(item, null));
    try std.testing.expect(below.core.writes == null);

    var early = try client.uploadSession(a, .{ .queue_threshold = 0 });
    defer early.deinit();
    var tiny = item;
    tiny.raw_size = tiny.data.len;
    try early.sendData(tiny, null);
    try std.testing.expect(early.core.writes != null);
    try std.testing.expectError(error.Forbidden, early.finish());
    try std.testing.expectEqual(0, budget.staged);

    var session = try client.uploadSession(a, .{ .limits = .{ .max_bytes = item.data.len } });
    defer session.deinit();
    try session.sendData(item, null);
    try std.testing.expectEqual(item.data.len, budget.staged);
    try std.testing.expectError(error.Forbidden, session.finish());
    try std.testing.expectEqual(0, budget.staged);
    try std.testing.expectEqual(0, budget.active);
    try server.finish();
}

test "reject a zero request limit before reading upload data" {
    const a = std.testing.allocator;
    var client = try Client.init(a, std.testing.io, "http://localhost", "");
    defer client.deinit();
    var reader = std.Io.Reader.fixed("unchanged");
    const opts: Client.UploadOptions = .{ .limits = .{ .max_requests = 0 } };
    try std.testing.expectError(error.InvalidConcurrency, client.upload(.{ .reader = &reader }, opts));
    try std.testing.expectError(error.InvalidConcurrency, client.uploadSession(a, opts));
    try std.testing.expectEqualStrings("unchanged", reader.buffered());
}

test "a full probe window yields a slot for a required request" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var client = try Client.init(a, io, "http://localhost", "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    const probes = &session.global.probes;
    for ([_][]const u8{ "first", "later" }) |key| try probes.append(a, .{
        .hash = hashing.data(key),
        .task = .{ .any_future = null, .result = error.Canceled },
    });
    try session.requestSlot();
    try std.testing.expectEqual(1, probes.items.len);
    try std.testing.expectEqual(hashing.data("first"), probes.items[0].hash);

    session.core.writes = try .init(a, io, storage.noStore(), session.limits);
    const queue = &session.core.writes.?;
    try queue.store().put(.{ .kind = .xorb, .hash = hashing.zero, .data = "abc", .raw_size = 3 });
    try session.requestSlot();
    try std.testing.expectEqual(0, queue.in_flight);
    try std.testing.expectEqual(1, probes.items.len);
}

const empty_plan_json =
    \\{"terms":[],"fetch_info":{}}
;

fn checkCasEndpoints(allocator: std.mem.Allocator, io: std.Io, suffix: []const u8) !void {
    const support = @import("test_support");
    const responses = [_]support.HttpResponse{
        .{},
        .{ .status = .not_found },
        .{},
        .{ .status = .not_found },
        .{ .body = empty_plan_json },
    };
    var server = try support.Loopback.init(allocator, io, &responses);
    defer server.deinit();
    try server.start();
    const origin = try std.fmt.allocPrint(allocator, "{s}{s}", .{ server.origin, suffix });
    defer allocator.free(origin);
    const file_hash = hashing.data("file");
    const xorb_hash = hashing.data("xorb");
    const expected_file = hashing.toHex(file_hash);
    const expected_xorb = hashing.toHex(xorb_hash);
    const get_path = try std.fmt.allocPrint(allocator, "/v1/reconstructions/{s}", .{expected_file});
    defer allocator.free(get_path);
    const xorb_path = try std.fmt.allocPrint(allocator, "/v1/xorbs/default/{s}", .{expected_xorb});
    defer allocator.free(xorb_path);

    var client = try Client.init(allocator, io, origin, "");
    defer client.deinit();
    try client.putXorb(xorb_hash, "xorb");
    try client.putShard("shard");
    var plan = try client.getPlan(file_hash, null);
    plan.deinit(allocator);
    try server.finish();
    try std.testing.expectEqual(@as(usize, 5), server.exchanges.items.len);
    try std.testing.expectEqualStrings(get_path, server.exchanges.items[4].target);
    try std.testing.expectEqualStrings(xorb_path, server.exchanges.items[0].target);
    try std.testing.expectEqualStrings("/v2/shards", server.exchanges.items[1].target);
    try std.testing.expectEqualStrings("/v1/shards", server.exchanges.items[2].target);
    for (server.exchanges.items) |exchange| {
        try std.testing.expect(std.mem.indexOf(u8, exchange.target, "/v1/v1/") == null);
    }
}

test "shard validation streams oversized frames and accepts the result" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const padding = try allocator.alloc(u8, 32 * 1024);
    defer allocator.free(padding);
    @memset(padding, ' ');
    var body: std.Io.Writer.Allocating = .init(allocator);
    defer body.deinit();
    try body.writer.writeAll(padding);
    try body.writer.writeAll(
        \\
        \\{"type":"progress"}
        \\{"type":"result"}
        \\
    );
    const responses = [_]support.HttpResponse{.{ .body = body.written() }};
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    var client = try Client.init(allocator, std.testing.io, server.origin, "");
    defer client.deinit();
    try client.putShard("shard");
    try server.finish();
    try std.testing.expectEqual(@as(usize, 1), server.exchanges.items.len);
}

test "CAS endpoints add v1 to a bare loopback origin" {
    try checkCasEndpoints(std.testing.allocator, std.testing.io, "");
}

test "CAS endpoints preserve exactly one v1 for a versioned origin" {
    try checkCasEndpoints(std.testing.allocator, std.testing.io, "/v1");
}

test "parse a CAS recon plan strictly" {
    const a = std.testing.allocator;
    const body =
        \\{"offset_into_first_range":2,
        \\ "terms":[{"hash":"1111111111111111111111111111111111111111111111111111111111111111",
        \\           "unpacked_length":9,"range":{"start":1,"end":3}}],
        \\ "fetch_info":{"1111111111111111111111111111111111111111111111111111111111111111":[
        \\   {"url":"https://example.invalid/object","range":{"start":0,"end":3},"url_range":{"start":10,"end":99}}]}}
    ;
    try std.testing.expectError(error.UnsupportedRange, parsePlan(a, body, null, .terms, null));
    try std.testing.expectError(error.UnsupportedRange, parsePlan(a, body, null, .v1, null));
    var result = try parsePlan(a, body, .{ .start = 2, .end = 6 }, .v1, null);
    defer result.deinit(a);
    const plan = result.plan;
    try std.testing.expectEqual(@as(u64, 2), plan.offset_into_first_range);
    try std.testing.expectEqual(@as(?u64, 5), plan.output_length);
    try std.testing.expectEqual(@as(u64, 99), plan.locations[0].byte_range.?.end);
}

test "recon ranges reject inclusive length overflow" {
    try std.testing.expectError(error.InvalidResponse, rangeLength(.{
        .start = 0,
        .end = std.math.maxInt(u64),
    }));
    try std.testing.expectError(error.InvalidResponse, parsePlan(std.testing.allocator, empty_plan_json, .{ .start = 0, .end = std.math.maxInt(u64) }, .v1, null));
}

test "a later first chunk locates the unchanged suffix after a miss" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const tail = hashing.data("tail");
    const next = hashing.data("next");
    const bytes = try shard.serialize(a, &.{}, &.{.{
        .hash = hashing.data("object"),
        .raw_size = 8,
        .serialized_size = 24,
        .chunks = &.{
            .{ .hash = tail, .size = 4 },
            .{ .hash = next, .size = 4 },
        },
    }});
    defer a.free(bytes);
    var server = try support.Loopback.init(a, io, &.{ .{ .status = .not_found }, .{ .body = bytes }, .{} });
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    session.fallback_chunk = next;
    _ = try session.add(.{ .chunks = &.{
        .{ .data = "edit", .hash = hashing.data("edit") },
        .{ .data = "tail", .hash = tail },
    } });
    try std.testing.expectEqual(0, session.core.packing.writer.rawSize());
    _ = try session.add(.{ .bytes = "next" });
    try std.testing.expectEqual(0, session.core.packing.writer.rawSize());
    try server.finish();
    try std.testing.expectEqual(3, server.exchanges.items.len);
    try std.testing.expectEqualStrings("edit", server.exchanges.items[2].body[8..]);
    try std.testing.expect(std.mem.endsWith(u8, server.exchanges.items[1].target, &hashing.toHex(next)));
}

test "prefetched chunk probes honor the window and deduplicate by hash" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const replies: [2]support.HttpResponse = @splat(.{ .status = .not_found });
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    const local = hashing.data("a");
    const first = hashing.data("b");
    const second = hashing.data("c");
    const later = hashing.data("d");
    try session.core.index.addXorb(.{
        .hash = hashing.data("stored"),
        .chunks = &.{.{ .hash = local, .size = 1 }},
        .raw_size = 1,
        .serialized_size = 9,
    });
    session.probes.first = .per_session;
    try session.prefetchChunks(&.{first});
    try std.testing.expectEqual(0, session.global.probes.items.len);
    session.probes.first = .auto;
    try session.prefetchChunks(&.{ local, first, first, second, later });
    try std.testing.expectEqual(2, session.global.probes.items.len);
    try std.testing.expect(session.global.probeIndex(first) != null);
    try std.testing.expect(session.global.probeIndex(second) != null);
    // Consume in reverse order. A miss belongs to the hash, not the queue position.
    _ = try session.add(.{ .bytes = "c" });
    try std.testing.expect(session.global.missed_remote.contains(second));
    try std.testing.expect(!session.global.missed_remote.contains(first));
    _ = try session.add(.{ .bytes = "b" });
    try std.testing.expect(session.global.missed_remote.contains(first));
    try session.prefetchChunks(&.{ first, second });
    try std.testing.expectEqual(0, session.global.probes.items.len);
    try std.testing.expectEqual(std.Io.Duration.zero, session.probeWait());
    try server.finish();
    try std.testing.expectEqual(2, server.exchanges.items.len);
}

test "unused probes are released and failed probes are not cached as misses" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const replies = [_]support.HttpResponse{
        .{ .status = .internal_server_error },
        .{ .status = .not_found },
        .{ .status = .not_found },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    const hash = hashing.data("a");
    try session.prefetchChunks(&.{hash});
    try std.testing.expectError(error.ServerError, session.global.fetch(hash));
    try std.testing.expect(!session.global.missed_remote.contains(hash));
    try session.prefetchChunks(&.{hash});
    try std.testing.expect(try session.global.fetch(hash) == null);
    try std.testing.expect(session.global.missed_remote.contains(hash));

    try session.prefetchChunks(&.{hashing.data("unused")});
    _ = try session.global.probes.items[0].task.await(io);
    try server.finish();
    session.probes = .none;
    var file: UploadFile = undefined;
    try session.beginFile(&file);
    file.deinit();
    try std.testing.expectEqual(0, session.global.probes.items.len);
    try std.testing.expectEqual(1, session.global.missed_remote.count());
    try session.finish();
    try std.testing.expectError(error.AlreadyFinished, session.prefetchChunks(&.{hash}));
}

test "GlobalDedup caches remote misses but retries errors for the same hash" {
    const support = @import("test_support");
    const allocator = std.testing.allocator;
    const responses = [_]support.HttpResponse{
        .{ .status = .not_found },
        .{ .status = .internal_server_error },
        .{ .status = .internal_server_error },
    };
    var server = try support.Loopback.init(allocator, std.testing.io, &responses);
    defer server.deinit();
    try server.start();
    var client = try Client.init(allocator, std.testing.io, server.origin, "");
    defer client.deinit();
    var global = GlobalDedup{ .client = &client, .allocator = allocator };
    defer global.deinit();

    const missed_hash = hashing.data("missed");
    const failed_hash = hashing.data("failed");
    try std.testing.expect((try global.fetch(missed_hash)) == null);
    try std.testing.expect(global.missed_remote.contains(missed_hash));
    try std.testing.expect((try global.fetch(missed_hash)) == null);
    try std.testing.expectError(error.ServerError, global.fetch(failed_hash));
    try std.testing.expect(!global.missed_remote.contains(failed_hash));
    try std.testing.expectError(error.ServerError, global.fetch(failed_hash));
    try server.finish();
    try std.testing.expectEqual(@as(usize, 3), server.exchanges.items.len);
}

test "CAS recon plan rejects missing fields" {
    try std.testing.expectError(error.InvalidResponse, parsePlan(std.testing.allocator, "{}", null, .v1, null));
    try std.testing.expectError(error.InvalidResponse, parsePlan(std.testing.allocator, "{}", null, .terms, null));
}

test "CAS recon plan rejects malformed JSON" {
    try std.testing.expectError(error.SyntaxError, parsePlan(std.testing.allocator, "not json", null, .v1, null));
}

test "colliding shard hints use free slots and repeated saves refresh in place" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var count: usize = 0;
    for (0..256) |i| {
        const chunk = hashing.data(&.{@intCast(i)});
        const bytes = try shard.serialize(a, &.{}, &.{.{
            .hash = chunk,
            .raw_size = 1,
            .serialized_size = 9,
            .chunks = &.{.{ .hash = chunk, .size = 1 }},
        }});
        defer a.free(bytes);
        const hash = hashing.data(bytes);
        if (hash[0] % hint_slots != hint_slots - 1) continue;
        const item = storage.Object{ .kind = .shard, .hash = hash, .data = bytes, .raw_size = 1 };
        try saveHint(tmp.dir, io, "cas", item);
        try saveHint(tmp.dir, io, "cas", item);
        count += 1;
        var index = dedup.SessionIndex.init(a);
        defer index.deinit();
        try loadHints(tmp.dir, io, "cas", &index);
        try std.testing.expectEqual(@min(count, hint_slots), index.global.shards.items.len);
        if (count > hint_slots) return;
    }
    return error.MissingCollision;
}

test "cached shards are scoped to an origin and corrupt hints are skipped" {
    const allocator = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const chunk = hashing.data("a");
    const bytes = try shard.serialize(allocator, &.{}, &.{.{
        .hash = chunk,
        .raw_size = 1,
        .serialized_size = 9,
        .chunks = &.{.{ .hash = chunk, .size = 1 }},
    }});
    defer allocator.free(bytes);
    const shard_object: storage.Object = .{
        .kind = .shard,
        .hash = hashing.data(bytes),
        .data = bytes,
        .raw_size = 1,
    };
    try saveHint(tmp.dir, io, "cas-a", shard_object);
    var index = dedup.SessionIndex.init(allocator);
    defer index.deinit();
    try loadHints(tmp.dir, io, "cas-b", &index);
    try std.testing.expect(index.global.shards.items.len == 0);
    try loadHints(tmp.dir, io, "cas-a", &index);
    try std.testing.expectEqual(@as(usize, 1), index.global.shards.items.len);
    const path = hintName(hashing.toHex(hashing.data("cas-a")), shard_object.hash[0] % hint_slots);
    try tmp.dir.writeFile(io, .{ .sub_path = &path, .data = &hashing.zero });
    try loadHints(tmp.dir, io, "cas-a", &index);
    try std.testing.expectEqual(@as(usize, 1), index.global.shards.items.len);
}

test "size hints keep small outputs batched and duplicate large files together" {
    const small: Output = .{ .id = hashing.data("small"), .writer = undefined };
    const a: Output = .{ .id = hashing.data("a"), .writer = undefined, .size = verify.parallel_threshold };
    const b: Output = .{ .id = hashing.data("b"), .writer = undefined, .size = verify.parallel_threshold };
    try std.testing.expectEqual(@as(usize, 2), DownloadBatch.nextBatchSize(&.{ small, small, a }, DownloadBatch.limit));
    try std.testing.expectEqual(@as(usize, 2), DownloadBatch.nextBatchSize(&.{ a, a, b }, DownloadBatch.limit));
    try std.testing.expectEqual(@as(usize, 1), DownloadBatch.nextBatchSize(&.{ a, b }, DownloadBatch.limit));
    var local = a;
    local.base = .{ .id = b.id, .file = undefined };
    try std.testing.expectEqual(1, DownloadBatch.nextBatchSize(&.{ a, local }, DownloadBatch.limit));
    try std.testing.expectEqual(1, DownloadBatch.nextBatchSize(&.{ local, a }, DownloadBatch.limit));
    try std.testing.expectEqual(2, DownloadBatch.nextBatchSize(&.{ a, b, local }, null));
    var many: [DownloadBatch.limit + 1]Output = @splat(small);
    try std.testing.expectEqual(Download.batch_limit, DownloadBatch.nextBatchSize(&many, DownloadBatch.limit));
    for (&many) |*out| out.size = 4096;
    try std.testing.expectEqual(DownloadBatch.limit, DownloadBatch.nextBatchSize(&many, DownloadBatch.limit));
    try std.testing.expectEqual(Download.batch_limit, DownloadBatch.nextBatchSize(&many, Download.batch_limit));
    many[Download.batch_limit] = local;
    try std.testing.expectEqual(Download.batch_limit, DownloadBatch.nextBatchSize(&many, null));
    many[Download.batch_limit] = small;
    for (&many) |*out| out.size = std.math.maxInt(u64);
    try std.testing.expectEqual(Download.batch_limit, DownloadBatch.nextBatchSize(&many, null));
}

test "ordered downloads can disable parallel range reads" {
    var opts: Client.DownloadOptions = .{};
    var ordered: DownloadBatch.Budget = .{ .ordered = true };
    try std.testing.expectEqual(0, ordered.borrow(8, &opts));
    try std.testing.expectEqual((Client.DownloadOptions{}).window, opts.window);
    var serial: DownloadBatch.Budget = .{ .ordered = true, .window = 1 };
    try std.testing.expectEqual(0, serial.borrow(8, &opts));
    try std.testing.expectEqual(1, opts.window);
}

test "range windows share spare slots without waiting" {
    var budget = DownloadBatch.Budget.init(7, 3);
    var opts: Client.DownloadOptions = .{};
    const first = budget.borrow(8, &opts);
    try std.testing.expectEqual(3, opts.window);
    try std.testing.expectEqual(2, budget.idle.load(.monotonic));

    opts = .{};
    try std.testing.expectEqual(1, budget.borrow(2, &opts));
    try std.testing.expectEqual(2, opts.window);
    opts = .{};
    try std.testing.expectEqual(1, budget.borrow(8, &opts));
    try std.testing.expectEqual(0, budget.idle.load(.monotonic));
    opts = .{};
    try std.testing.expectEqual(0, budget.borrow(8, &opts));
    try std.testing.expectEqual(1, opts.window);

    budget.release(first);
    opts = .{};
    try std.testing.expectEqual(0, budget.borrow(1, &opts));
    try std.testing.expectEqual((Client.DownloadOptions{}).window, opts.window);
    try std.testing.expectEqual(2, budget.idle.load(.monotonic));
}

test "failed plans return their range slots" {
    var client = try Client.init(std.testing.allocator, std.testing.io, "http://127.0.0.1:1", "");
    defer client.deinit();
    var budget = DownloadBatch.Budget.init(4, 1);
    var writer = std.Io.Writer.fixed(&.{});
    const term: recon.Term = .{ .hash = hashing.zero, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    var terms = [_]recon.Term{ term, term, term };
    const file: DownloadBatch.File = .{
        .out = &.{ .id = hashing.zero, .writer = &writer },
        .terms = &terms,
        .locations = &.{},
        .loc = null,
        .length = terms.len,
    };
    try std.testing.expectError(error.MissingLocation, DownloadBatch.readFiles(&client, &.{file}, &budget));
    try std.testing.expectEqual(3, budget.idle.load(.monotonic));

    // Force inline dispatch. The caller must see the worker's error without
    // starting the next file, which would fail its hash check.
    var serial = try Client.init(std.testing.allocator, .failing, "http://127.0.0.1:1", "");
    defer serial.deinit();
    var bad = file;
    bad.terms = &.{};
    bad.length = 0;
    bad.out = &.{ .id = hashing.data("not empty"), .writer = &writer };
    try std.testing.expectError(error.MissingLocation, DownloadBatch.readFiles(&serial, &.{ file, bad }, &budget));
    try std.testing.expectEqual(3, budget.idle.load(.monotonic));
}

test "shared downloads lend verified bytes and fall back when the cache is pinned" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cache = try Cache.init(a, io, .{ .max_entries = 1, .retain = false });
    defer cache.deinit();
    var client = try Client.init(a, io, "http://127.0.0.1:1", "");
    defer client.deinit();
    client.cache = &cache;

    const raw = &[_]u8{ 0, 3, 0, 0, 0, 3, 0, 0, 'a', 'b', 'c' };
    const id = try hashing.file(a, &.{.{ .hash = hashing.data("abc"), .size = 3 }});
    var term: recon.Term = .{ .hash = hashing.zero, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 3 };
    var src = std.Io.Reader.fixed(raw);
    var buf: [3]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buf);
    var slot: ?Cache.View = null;
    const out: Output = .{ .id = id, .writer = &writer, .view = &slot };
    var decoder: xorb.Decoder = .{ .allocator = a, .source = &src };
    defer decoder.clearAndFree();
    {
        try DownloadBatch.readFileTerm(&client, &decoder, &src, term, 0, out);
        defer slot.?.release();
        try std.testing.expectEqualStrings("abc", slot.?.bytes);
        try std.testing.expectEqual(0, writer.end);
        try std.testing.expectEqual(1, cache.stats().entries);

        term.hash = hashing.data("other");
        src = .fixed(raw);
        var fallback: ?Cache.View = null;
        try DownloadBatch.readFileTerm(&client, &decoder, &src, term, 0, .{ .id = id, .writer = &writer, .view = &fallback });
        try std.testing.expect(fallback == null);
        try std.testing.expectEqualStrings("abc", writer.buffered());
    }
    try std.testing.expectEqual(0, cache.stats().entries);
    slot = null;
    src = .fixed(raw);
    try std.testing.expectError(error.HashMismatch, DownloadBatch.readFileTerm(&client, &decoder, &src, term, 0, .{
        .id = hashing.zero,
        .writer = &writer,
        .view = &slot,
    }));
    try std.testing.expect(slot == null);
    try std.testing.expectEqual(0, cache.stats().entries);
}

test "shared downloads capture canonical chunks across wire frames" {
    const a = std.testing.allocator;
    var cache = try Cache.init(a, std.testing.io, .{ .retain = false });
    defer cache.deinit();
    const data: [constants.min_chunk_size + 1]u8 = @splat('z');
    for (data.len - 2..data.len + 1) |n| {
        const bytes = data[0..n];
        var encoded = try xorb.serialize(a, &.{
            .{ .data = bytes[0..3], .hash = hashing.data(bytes[0..3]) },
            .{ .data = bytes[3..], .hash = hashing.data(bytes[3..]) },
        }, .none);
        defer encoded.deinit(a);
        const term: recon.Term = .{ .hash = encoded.hash, .range = .{ .start = 0, .end = 2 }, .unpacked_length = @intCast(n) };
        var src = std.Io.Reader.fixed(encoded.bytes);
        var decoder: xorb.Decoder = .{ .allocator = a, .source = &src };
        defer decoder.clearAndFree();
        const node = hashing.Node{ .hash = hashing.data(bytes), .size = n };
        const id = try hashing.file(a, &.{node});
        var chunks: std.ArrayList(hashing.Node) = .empty;
        defer chunks.deinit(a);
        var view = (try cache.borrowOpened(id, term, 0, &decoder, &chunks)).?;
        defer view.release();
        try std.testing.expectEqualSlices(u8, bytes, view.bytes);
        try std.testing.expectEqualSlices(hashing.Node, &.{node}, chunks.items);
    }
}

test "warm views skip grouping across batches and stop at writer outputs" {
    const a = std.testing.allocator;
    var client = try Client.init(a, std.testing.io, "http://127.0.0.1:1", "");
    defer client.deinit();
    var cache = try Cache.init(a, std.testing.io, .{});
    defer cache.deinit();
    client.cache = &cache;
    const id = try hashing.file(a, &.{.{ .hash = hashing.data("a"), .size = 1 }});
    var src = std.Io.Reader.fixed(&.{ 0, 1, 0, 0, 0, 1, 0, 0, 'a' });
    var decoder: xorb.Decoder = .{ .allocator = a, .source = &src };
    defer decoder.clearAndFree();
    const term: recon.Term = .{ .hash = hashing.zero, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    var first = (try cache.borrowOpened(id, term, 0, &decoder, null)).?;
    first.release();

    var buf: [1]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buf);
    var outputs: [DownloadBatch.limit + 2]Output = undefined;
    var views: [outputs.len - 1]?Cache.View = @splat(null);
    defer for (&views) |*v| if (v.*) |*view| view.release();
    for (outputs[0..views.len], &views) |*out, *v| out.* = .{ .id = id, .writer = &writer, .view = v };
    outputs[views.len] = .{ .id = id, .writer = &writer };
    try client.downloadManyConcurrent(&outputs, 4);
    for (views) |v| try std.testing.expectEqualStrings("a", v.?.bytes);
    try std.testing.expectEqualStrings("a", writer.buffered());
}

test "batch reads split at byte gaps and retry rejected joins without duplicating output" {
    const support = @import("test_support");
    const t = std.testing;
    const frame = "\x00\x01\x00\x00\x00\x01\x00\x00";
    const replies = [_]support.HttpResponse{
        .{ .status = .forbidden },
        .{ .body = frame ++ "a" },
        .{ .body = frame ++ "b" ++ frame ++ "c" },
    };
    var server = try support.Loopback.init(t.allocator, t.io, &replies);
    defer server.deinit();
    const url = try server.objectUrl(t.allocator);
    defer t.allocator.free(url);
    var client = try Client.init(t.allocator, t.io, server.origin, "");
    defer client.deinit();
    var buf: [4]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buf);
    var outputs: [3]Output = undefined;
    var terms: [3]recon.Term = undefined;
    var locations: [3]recon.Location = undefined;
    var files: [3]DownloadBatch.File = undefined;
    for (&files, &outputs, &terms, &locations, "abc", 0..) |*f, *out, *term, *loc, byte, i| {
        const start: u32 = @intCast(i);
        const id = try hashing.file(t.allocator, &.{.{ .hash = hashing.data(&.{byte}), .size = 1 }});
        out.* = .{ .id = id, .writer = &writer };
        term.* = .{ .hash = hashing.zero, .range = .{ .start = start, .end = start + 1 }, .unpacked_length = 1 };
        loc.* = .{ .hash = term.hash, .range = term.range, .url = url, .byte_range = .{ .start = i * 9, .end = i * 9 + 8 } };
        f.* = .{ .out = out, .terms = term[0..1], .locations = loc[0..1], .loc = loc, .length = 1 };
    }
    var rest: []const DownloadBatch.File = &files;
    locations[0].byte_range.?.end = 7;
    try t.expectEqual(.file, DownloadBatch.Read.next(&rest).?.kind);
    try t.expectEqual(.joined, DownloadBatch.Read.next(&rest).?.kind);
    try t.expect(DownloadBatch.Read.next(&rest) == null);

    locations[0].byte_range.?.end = 8;
    try server.start();
    var spare: DownloadBatch.Budget = .{ .ordered = true };
    try DownloadBatch.readFiles(&client, &.{ files[0], files[0], files[1], files[2] }, &spare);
    try server.finish();
    try t.expectEqualStrings("aabc", writer.buffered());
    try t.expectEqual(3, server.exchanges.items.len);
    try t.expectEqualStrings("bytes=0-26", server.exchanges.items[0].range.?);
    try t.expectEqualStrings("bytes=0-8", server.exchanges.items[1].range.?);
    try t.expectEqualStrings("bytes=9-26", server.exchanges.items[2].range.?);
}

test "independent reads borrow a worker released after the first group" {
    const Sink = struct {
        writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
        spare: *DownloadBatch.Counter,
        release: bool,

        fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
            const self: *@This() = @fieldParentPtr("writer", w);
            if (self.release) {
                _ = self.spare.fetchAdd(1, .monotonic);
            } else if (self.spare.load(.monotonic) != 0) return error.WriteFailed;
            return std.Io.Writer.countSplat(data, splat);
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cache = try Cache.init(a, io, .{});
    defer cache.deinit();
    var client = try Client.init(a, io, "http://127.0.0.1:1", "");
    defer client.deinit();
    client.cache = &cache;

    var spare = DownloadBatch.Budget.init(2, 2);
    var first: Sink = .{ .spare = &spare.idle, .release = true };
    var second: Sink = .{ .spare = &spare.idle, .release = false };
    var buf: [1]u8 = undefined;
    var last: std.Io.Writer = .fixed(&buf);
    var terms: [3]recon.Term = undefined;
    var locations: [3]recon.Location = undefined;
    var files: [3]DownloadBatch.File = undefined;
    var outputs: [3]Output = undefined;
    for (&outputs, &files, &terms, &locations, "abc", [_]*std.Io.Writer{ &first.writer, &second.writer, &last }) |*out, *file, *term, *loc, byte, writer| {
        const hash = hashing.data(&.{byte});
        const id = try hashing.file(a, &.{.{ .hash = hash, .size = 1 }});
        term.* = .{ .hash = hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
        loc.* = .{ .hash = hash, .range = term.range, .url = "local", .byte_range = null };
        var reader = std.Io.Reader.fixed(&.{ 0, 1, 0, 0, 0, 1, 0, 0, byte });
        var decoder: xorb.Decoder = .{ .allocator = a, .source = &reader };
        defer decoder.clearAndFree();
        var view = (try cache.borrowOpened(id, term.*, 0, &decoder, null)).?;
        view.release();
        out.* = .{ .id = id, .writer = writer };
        file.* = .{
            .out = out,
            .terms = term[0..1],
            .locations = loc[0..1],
            .loc = null,
            .length = term.unpacked_length,
        };
    }
    try DownloadBatch.readFiles(&client, &files, &spare);
    try std.testing.expectEqualStrings("c", last.buffered());
    try std.testing.expectEqual(1, spare.idle.load(.monotonic));
}

test "local reuse rejects a pipe and Linux append mode before the first write" {
    if (@import("builtin").os.tag != .linux) return error.SkipZigTest;
    const linux = std.os.linux;
    const io = std.testing.io;
    var fds: [2]std.posix.fd_t = undefined;
    try std.testing.expectEqual(.SUCCESS, linux.errno(linux.pipe2(&fds, .{ .CLOEXEC = true })));
    defer _ = linux.close(fds[0]);
    defer _ = linux.close(fds[1]);
    const pipe: std.Io.File = .{ .handle = fds[1], .flags = .{ .nonblocking = false } };
    var pipe_writer = pipe.writer(io, &.{});
    try std.testing.expect(try Checkpoint.save(&pipe_writer.interface, 1) == null);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "dst", .{});
    defer file.close(io);
    const flags = linux.fcntl(file.handle, linux.F.GETFL, 0);
    try std.testing.expectEqual(.SUCCESS, linux.errno(flags));
    const append: u32 = @bitCast(linux.O{ .APPEND = true });
    try std.testing.expectEqual(.SUCCESS, linux.errno(linux.fcntl(file.handle, linux.F.SETFL, flags | append)));
    var out = file.writer(io, &.{});
    try std.testing.expect(try Checkpoint.save(&out.interface, 1) == null);
}

test "local rollback keeps a prefix whether or not it was flushed" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "dst", .{ .read = true });
    defer file.close(io);
    var buf: [8]u8 = undefined;
    var out = file.writer(io, &buf);
    const w = &out.interface;
    try w.writeAll("pre");
    const mark = (try Checkpoint.save(&out.interface, 3)).?;
    try w.writeAll("bad");
    try mark.restore(w);
    try std.testing.expectEqualStrings("pre", w.buffered());
    try std.testing.expectEqual(0, try file.length(io));
    try w.flush();
    try w.writeAll("bad");
    try mark.restore(w);
    try std.testing.expectEqual(3, out.logicalPos());
    try std.testing.expectEqual(0, w.end);
}

test "local rollback discards the speculative tail without flushing" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "dst", .{ .read = true });
    defer file.close(io);
    var buf: [4]u8 = undefined;
    var out = file.writer(io, &buf);
    const w = &out.interface;
    try w.writeAll("!");
    const mark = (try Checkpoint.save(&out.interface, 6)).?;
    try w.writeAll("bad");
    try w.flush();
    try w.writeAll("end");
    try mark.restore(w);
    try std.testing.expectEqual(1, out.logicalPos());
    try std.testing.expectEqual(0, w.end);
    try std.testing.expectEqual(4, try file.length(io));
}

test "local reconstruction retries stale or short bases without appending twice" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    const body =
        \\{"terms":[{"hash":"1111111111111111111111111111111111111111111111111111111111111111","range":{"start":0,"end":1},"unpacked_length":3}],
        \\"fetch_info":{"1111111111111111111111111111111111111111111111111111111111111111":[{"url":"ORIGIN/object","range":{"start":0,"end":1},"url_range":{"start":0,"end":10}}]}}
    ;
    const plan = try std.mem.replaceOwned(u8, a, body, "ORIGIN", server.origin);
    defer a.free(plan);
    const target: support.HttpResponse = .{ .body = plan };
    const remote: support.HttpResponse = .{ .body = "\x00\x03\x00\x00\x00\x03\x00\x00abc" };
    server.responses = &.{
        target, target, target, // valid base, then two batch outputs
        target, remote, // stale base
        target, remote, // short base
        target, .{ .status = .too_many_requests }, remote, // unavailable plan
        target, .{ .body = "{" }, remote, // malformed plan
        target, .{ .body = "\x00\x03\x00\x00\x00\x03\x00\x00xyz" }, // corrupt retry
    };
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: metrics.Stats = .{};
    client.stats = &stats;
    client.recon_version.store(1, .monotonic);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const id = try hashing.file(a, &.{.{ .hash = hashing.data("abc"), .size = 3 }});
    for ([_][]const u8{ "abc", "xyz", "ab" }, 0..) |contents, i| {
        try tmp.dir.writeFile(io, .{ .sub_path = "old", .data = contents });
        const file = try tmp.dir.openFile(io, "old", .{});
        defer file.close(io);
        const base: Download.Base = .{ .file = file, .id = id };
        var buf: [4]u8 = undefined;
        var out: std.Io.Writer = .fixed(&buf);
        try std.testing.expectError(error.InvalidOptions, client.download(id, &out, .{ .base = base, .range = .{ .start = 0, .end = 1 } }));
        try out.writeByte('!');
        var chunks: std.ArrayList(hashing.Node) = .empty;
        defer chunks.deinit(a);
        try chunks.append(a, .{ .hash = hashing.data("!"), .size = 1 });
        try std.testing.expectEqual(3, try client.download(id, &out, .{ .base = base, .window = 1, .chunks = &chunks }));
        try std.testing.expectEqualStrings("!abc", out.buffered());
        try std.testing.expectEqual(2, chunks.items.len);
        try std.testing.expectEqual(hashing.data("abc"), chunks.items[1].hash);
        if (i == 0) {
            var extra: [3]u8 = undefined;
            var other: std.Io.Writer = .fixed(&extra);
            out.end = 0;
            const batch = DownloadBatch{ .client = &client };
            try batch.downloadMany(&.{
                .{ .id = id, .writer = &out, .base = base },
                .{ .id = id, .writer = &other, .base = base },
            });
            try std.testing.expectEqualStrings("abc", out.buffered());
            try std.testing.expectEqualStrings("abc", other.buffered());
        }
    }
    const old = try tmp.dir.openFile(io, "old", .{});
    defer old.close(io);
    var buf: [3]u8 = undefined;
    var out: std.Io.Writer = .fixed(&buf);
    for (0..2) |_| {
        out.end = 0;
        const base: Download.Base = .{ .file = old, .id = hashing.data("previous") };
        _ = try client.download(id, &out, .{ .base = base });
        try std.testing.expectEqualStrings("abc", out.buffered());
    }
    out.end = 0;
    try std.testing.expectError(error.HashMismatch, client.download(id, &out, .{ .base = .{ .file = old, .id = id } }));
    try server.finish();
    const totals = stats.snapshot();
    try std.testing.expectEqual(21, totals.logical);
    try std.testing.expectEqual(21, totals.verified);
    try std.testing.expectEqual(9, totals.reused);
    try std.testing.expectEqual(55, totals.received);
    try std.testing.expectEqual(0, totals.active_requests);
    try std.testing.expectEqual(server.responses.len, server.exchanges.items.len);
}

test "local reconstruction retries files and shared outputs, and skips streams" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();

    // Distinct local offsets, one shared remote range.
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 2 * n);
    defer a.free(data);
    @memset(data[0..n], 'a');
    @memset(data[n..], 'b');
    const nodes = [_]hashing.Node{
        .{ .hash = hashing.data(data[0..n]), .size = n },
        .{ .hash = hashing.data(data[n..]), .size = n },
    };
    const id = try hashing.file(a, &nodes);
    var obj = try xorb.serialize(a, &.{
        .{ .hash = nodes[0].hash, .data = data[0..n] },
        .{ .hash = nodes[1].hash, .data = data[n..] },
    }, .lz4);
    defer obj.deinit(a);
    const plan = try std.fmt.allocPrint(a,
        \\{{"terms":[{{"hash":"{[0]s}","range":{{"start":0,"end":1}},"unpacked_length":{[1]d}}},
        \\{{"hash":"{[0]s}","range":{{"start":1,"end":2}},"unpacked_length":{[1]d}}}],
        \\"fetch_info":{{"{[0]s}":[{{"url":"{[2]s}/object","range":{{"start":0,"end":2}},"url_range":{{"start":0,"end":{[3]d}}}}}]}}}}
    , .{ hashing.toHex(obj.hash), n, server.origin, obj.body_length - 1 });
    defer a.free(plan);
    const cases = [_]enum { positional, ordered, fan, stream }{ .positional, .ordered, .fan, .stream };
    const target: support.HttpResponse = .{ .body = plan };
    const remote: support.HttpResponse = .{ .body = obj.bytes[0..obj.body_length] };
    const round = [_]support.HttpResponse{
        target, target, remote, // positional
        target, target, remote, // ordered
        target, target, remote, // fan
        target, remote, // a streaming child skips the old plan
    };
    server.responses = &([_]support.HttpResponse{ target, target } ++ round ++ round);
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: metrics.Stats = .{};
    client.stats = &stats;
    client.recon_version.store(1, .monotonic);

    const other_data = try a.alloc(u8, data.len + 1);
    defer a.free(other_data);
    const result = try a.alloc(u8, data.len + 2);
    defer a.free(result);
    for ([_]bool{ false, true }) |batch| {
        // Both entry points write through the interface directly to disk
        // even when the file fits in the unflushed buffer.
        try tmp.dir.writeFile(io, .{ .sub_path = "old", .data = data });
        const old = try tmp.dir.openFile(io, "old", .{});
        defer old.close(io);
        const file = try tmp.dir.createFile(io, "dst", .{ .read = true });
        defer file.close(io);
        var out = file.writer(io, other_data);
        const base: Download.Base = .{ .file = old, .id = id };
        if (batch) {
            try client.downloadMany(&.{.{ .id = id, .writer = &out.interface, .base = base }});
        } else {
            _ = try client.download(id, &out.interface, .{ .base = base });
        }
        try std.testing.expectEqual(data.len, try file.readPositionalAll(io, result, 0));
        try std.testing.expectEqualSlices(u8, data, result[0..data.len]);
    }
    for ([_]usize{ data.len, data.len - 1 }) |len| {
        if (len == data.len) data[0] = 'x';
        try tmp.dir.writeFile(io, .{ .sub_path = "old", .data = data[0..len] });
        data[0] = 'a';
        const old = try tmp.dir.openFile(io, "old", .{});
        defer old.close(io);
        for (cases) |case| {
            const file = try tmp.dir.createFile(io, "dst", .{ .read = true });
            defer file.close(io);
            var buffer: [8]u8 = undefined;
            var out = if (case == .stream) file.writerStreaming(io, &buffer) else file.writer(io, &buffer);
            try out.interface.writeByte('!');
            var chunks: std.ArrayList(hashing.Node) = .empty;
            defer chunks.deinit(a);
            const base: Download.Base = .{ .file = old, .id = hashing.data("old") };
            switch (case) {
                .positional => {
                    try out.interface.flush();
                    _ = try client.download(id, &out.interface, .{ .base = base });
                },
                .ordered => _ = try client.download(id, &out.interface, .{ .base = base, .chunks = &chunks }),
                .fan, .stream => {
                    var other = std.Io.Writer.fixed(other_data);
                    try other.writeByte('>');
                    var copy: std.ArrayList(hashing.Node) = .empty;
                    defer copy.deinit(a);
                    try client.downloadManyConcurrent(&.{
                        .{ .id = id, .writer = &other, .chunks = &copy, .base = base },
                        .{ .id = id, .writer = &out.interface, .chunks = &chunks },
                    }, 2);
                    try std.testing.expectEqual('>', other.buffered()[0]);
                    try std.testing.expectEqualSlices(u8, data, other.buffered()[1..]);
                    try std.testing.expectEqualDeep(chunks.items, copy.items);
                },
            }
            if (case != .positional) try std.testing.expectEqualDeep(@as([]const hashing.Node, &nodes), chunks.items);
            try out.interface.flush();
            try std.testing.expectEqual(data.len + 1, try file.readPositionalAll(io, result, 0));
            try std.testing.expectEqual('!', result[0]);
            try std.testing.expectEqualSlices(u8, data, result[1..][0..data.len]);
        }
    }
    try server.finish();
    const totals = stats.snapshot();
    try std.testing.expectEqual(14 * data.len, totals.logical);
    try std.testing.expectEqual(totals.logical, totals.verified);
    try std.testing.expectEqual(6 * data.len, totals.reused);
    try std.testing.expectEqual(8 * obj.body_length, totals.received);
    try std.testing.expectEqual(server.responses.len, server.exchanges.items.len);
    for (server.exchanges.items, server.responses) |exchange, reply| {
        if (reply.body.ptr == remote.body.ptr) try std.testing.expectEqualStrings("/object", exchange.target);
    }
}

test "confirmed v2 returns a missing file without probing v1" {
    const a = std.testing.allocator;
    const replies = [_]@import("test_support").HttpResponse{
        .{ .body = "{\"terms\":[],\"xorbs\":{}}" }, .{ .status = .not_found }, .{ .status = .internal_server_error },
    };
    var server = try @import("test_support").Loopback.init(a, std.testing.io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, std.testing.io, server.origin, "");
    defer client.deinit();
    var plan_owner = try client.getPlan(hashing.data("empty"), null);
    defer plan_owner.deinit(a);
    try std.testing.expectError(error.NotFound, client.getPlan(hashing.data("missing"), null));
    try std.testing.expectEqual(2, server.exchanges.items.len);
}

test "borrow leaves a cache miss with a base to download" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var cache = try Cache.init(a, io, .{});
    defer cache.deinit();
    var client = try Client.init(a, io, "http://127.0.0.1:1", "");
    defer client.deinit();
    client.cache = &cache;
    const base = Download.Base{ .id = hashing.data("old"), .file = undefined };
    try std.testing.expect(try client.borrow(hashing.data("new"), .{ .base = base }) == null);
}

test "indexed upload fetches the base only after a genuine gap" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const nodes = [_]hashing.Node{
        .{ .hash = hashing.data("a"), .size = 1 },
        .{ .hash = hashing.data("b"), .size = 1 },
    };
    const hex = hashing.toHex(try hashing.xorb(a, &nodes));
    const body = try std.fmt.allocPrint(a,
        \\{{"terms":[{{"hash":"{s}","range":{{"start":0,"end":2}},"unpacked_length":2}}],
        \\"fetch_info":{{"{s}":[{{"url":"unused","range":{{"start":0,"end":2}},"url_range":{{"start":0,"end":17}}}}]}}}}
    , .{ hex, hex });
    defer a.free(body);
    const replies = [_]support.HttpResponse{.{ .body = body }};
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    try session.core.index.addXorb(.{
        .hash = hashing.data("stored"),
        .chunks = &.{.{ .hash = nodes[0].hash, .size = 1 }},
        .raw_size = 1,
        .serialized_size = 9,
    });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const empty = try tmp.dir.createFile(io, "empty", .{ .read = true });
    defer empty.close(io);
    const base = hashing.data("base");
    _ = try session.addFile(empty, .{ .data = .{ .nodes = nodes[0..1] }, .base = base });
    try std.testing.expectEqual(0, server.exchanges.items.len);
    const result = try session.addFile(empty, .{ .data = .{ .nodes = &nodes }, .base = base });
    try std.testing.expectEqual(try hashing.file(a, &nodes), result.file_hash);
    try server.finish();
    try std.testing.expectEqual(1, server.exchanges.items.len);
}

test "indexed upload publishes the verified tail after a prepend" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 3 * n);
    defer a.free(data);
    var rng = std.Random.DefaultPrng.init(52);
    rng.random().bytes(data);

    // Three new chunks meet the end of two short old chunks. The second
    // old chunk starts inside the first read buffer.
    const old = try chunker.chunkBuffer(a, data[n..]);
    defer a.free(old);
    try std.testing.expect(old[0].data.len < n and old[1].data.len < n);
    var tree: hashing.Aggregator = .{};
    for (old) |chunk| try tree.add(.{ .hash = chunk.hash, .size = chunk.data.len });
    const new = try chunker.chunkBuffer(a, data);
    defer a.free(new);
    const nodes = try a.alloc(hashing.Node, new.len);
    defer a.free(nodes);
    for (new, nodes) |chunk, *node| node.* = .{ .hash = chunk.hash, .size = chunk.data.len };

    const hex = hashing.toHex(try tree.root());
    const plan = try std.fmt.allocPrint(a,
        \\{{"terms":[{{"hash":"{s}","range":{{"start":0,"end":{d}}},"unpacked_length":{d}}}],
        \\"xorbs":{{"{s}":[{{"url":"unused","ranges":[{{"chunks":{{"start":0,"end":{d}}},"bytes":{{"start":0,"end":{d}}}}}]}}]}}}}
    , .{ hex, old.len, tree.size, hex, old.len, tree.size + 8 * old.len - 1 });
    defer a.free(plan);
    const replies = [_]support.HttpResponse{
        .{ .status = .not_found }, .{ .body = plan }, .{}, .{ .body = support.result_json },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{ .pack = .{ .compression = .none } });
    defer session.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "data", .data = data });
    const file = try tmp.dir.openFile(io, "data", .{});
    defer file.close(io);
    const result = try session.addFile(file, .{ .data = .{ .nodes = nodes }, .base = try tree.fileHash() });
    try session.finish();
    try server.finish();

    try std.testing.expectEqual(try hashing.file(a, nodes), result.file_hash);
    const requests = server.exchanges.items;
    try std.testing.expectEqual(4, requests.len);
    try std.testing.expectEqualStrings("/v2/shards", requests[3].target);
    const reader = try shard.Reader.init(requests[3].body);
    const info = (try reader.findFile(result.file_hash)).?;
    try std.testing.expectEqual(2, info.count);
    const sent = try support.readUncompressedXorb(a, requests[2].body);
    defer a.free(sent);
    try std.testing.expectEqual(3, sent.len);
    for (sent, new[0..3]) |actual, expected| try std.testing.expectEqualSlices(u8, expected.data, actual.bytes);
    try std.testing.expectEqual(try hashing.xorb(a, nodes[0..3]), (try info.segment(0)).xorb_hash);
    try std.testing.expectEqualDeep(shard.Segment{
        .xorb_hash = try tree.root(),
        .unpacked_segment_bytes = @intCast(data.len - n - old[0].data.len - old[1].data.len),
        .chunk_index_start = 2,
        .chunk_index_end = @intCast(old.len),
    }, try info.segment(1));
}

test "rewrite probing replaces a skipped plan and streams only after both alignments miss" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const n = constants.max_chunk_size;
    const size = constants.max_xorb_size + n + 1;
    const h = hashing.toHex(hashing.data("old"));
    const body = try std.fmt.allocPrint(a,
        \\{{"terms":[{{"hash":"{s}","range":{{"start":0,"end":2}},"unpacked_length":{d}}},
        \\{{"hash":"{s}","range":{{"start":0,"end":512}},"unpacked_length":{d}}}],
        \\"fetch_info":{{"{s}":[{{"url":"unused","range":{{"start":0,"end":512}},"url_range":{{"start":0,"end":{d}}}}}]}}}}
    , .{ h, n + 1, h, constants.max_xorb_size, h, size });
    defer a.free(body);
    const replies = [_]support.HttpResponse{
        .{ .status = .not_found }, .{ .body = body }, .{ .body = body }, .{}, .{ .body = support.result_json },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    var session = try client.uploadSession(a, .{ .pack = .{ .sha256 = false } });
    defer session.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    const base = hashing.data("base");
    try file.setLength(io, size - 1);
    // The caller can skip addFile when the scan finds a known file.
    for ([_]hashing.Hash{ hashing.data("skipped"), base }) |id| {
        try std.testing.expect(try session.tryRewrite(file, size - 1, id, &.{}) == null);
        try std.testing.expectEqual(id, session.pending_base.?.plan.file_hash.?);
        try std.testing.expectEqual(0, session.pending_base.?.plan.locations.len);
        try std.testing.expect(session.core.state == .open and session.results_list.items.len == 0);
    }
    try file.setLength(io, size);
    const result = (try session.tryRewrite(file, size, base, &.{})).?;
    try session.finish();
    try server.finish();
    try std.testing.expectEqual(5, server.exchanges.items.len);
    const bytes = try a.alloc(u8, n);
    defer a.free(bytes);
    @memset(bytes, 0);
    const hash = hashing.data(bytes);
    var expected: hashing.Aggregator = .{};
    for (0..size / n) |_| try expected.add(.{ .hash = hash, .size = n });
    try expected.add(.{ .hash = hashing.data(bytes[0..1]), .size = 1 });
    try std.testing.expectEqual(size, result.size);
    try std.testing.expectEqual(try expected.fileHash(), result.file_hash);
}

test "local uploads honor the requested extent and borrow scratch only for this file" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{ .pack = .{ .compression = .none } });
    defer session.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    const size = constants.target_xorb_size;
    try file.setLength(io, size - 1);
    const scratch = try a.alloc(u8, size);
    defer a.free(scratch);
    const opts: UploadSession.AddFileOptions = .{ .size = size, .scratch = scratch };
    try std.testing.expectError(error.UnexpectedEndOfFile, session.addFile(file, opts));
    try std.testing.expect(session.core.state == .open and session.results_list.items.len == 0);
    try file.writePositionalAll(io, "extra", size);
    const result = try session.addFile(file, opts);
    try std.testing.expectEqual(0, session.core.read_buffer.len);
    @memset(scratch, 0xab);
    try session.finish();
    try server.finish();
    const requests = server.exchanges.items;
    try std.testing.expectEqual(3, requests.len);
    try std.testing.expect(std.mem.startsWith(u8, requests[0].target, "/v1/chunks/"));
    const sent = try support.readUncompressedXorb(a, requests[1].body);
    defer a.free(sent);
    try std.testing.expectEqual(1, sent.len);
    try std.testing.expectEqual(size, result.size);
    var expected: hashing.Aggregator = .{};
    try std.testing.expectEqual(constants.max_chunk_size, sent[0].bytes.len);
    try std.testing.expect(std.mem.allEqual(u8, sent[0].bytes, 0));
    const node: hashing.Node = .{ .hash = hashing.data(sent[0].bytes), .size = constants.max_chunk_size };
    for (0..size / constants.max_chunk_size) |_| try expected.add(node);
    try std.testing.expectEqual(try expected.fileHash(), result.file_hash);
}

test "rewrites publish the full SHA-256 with a warm shard or a missing plan" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, constants.max_xorb_size + 19);
    defer a.free(data);
    @memset(data, 0);
    var old = try storage.pack(a, data[0..n], .{});
    defer old.deinit(a);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    for ([_]bool{ false, true }) |warm| {
        @memset(data[0 .. 2 * n], 0);
        try file.writePositionalAll(io, data, 0);
        var server = try support.Loopback.init(a, io, &.{});
        defer server.deinit();
        // Unlike a 404, a transient failure does not populate the miss cache.
        if (warm) server.lookup_status = .service_unavailable;
        try server.startGlobalDedup(null);
        var client = try Client.init(a, io, server.origin, "");
        defer client.deinit();
        client.recon_version.store(1, .monotonic);
        var session = try client.uploadSession(a, .{ .pack = .{ .sha256 = true } });
        defer session.deinit();
        if (warm) {
            try std.testing.expect(try session.core.index.addGlobalOwned(try a.dupe(u8, old.shard_bytes), 0));
            // Both a first-chunk hit and a shifted second-chunk hit keep the scan.
            try std.testing.expect(try session.tryRewrite(file, data.len, old.file_hash, &.{}) == null);
            data[0] = 1;
            try file.writePositionalAll(io, data[0..1], 0);
            try std.testing.expect(try session.tryRewrite(file, data.len, old.file_hash, &.{}) == null);
            try std.testing.expect(session.core.state == .open and session.results_list.items.len == 0);
        }
        std.mem.writeInt(u16, data[0..2], 1160, .little);
        const first = hashing.data(data[0..n]);
        try std.testing.expect(dedup.eligible(first));
        var rng = std.Random.DefaultPrng.init(42);
        rng.random().bytes(data[n..][0..n]);
        try file.writePositionalAll(io, data[0 .. 2 * n], 0);
        const scratch = try a.alloc(u8, 2 * n + 1);
        defer a.free(scratch);
        const result = try session.tryRewrite(file, data.len, old.file_hash, scratch) orelse return error.TestExpectedRewrite;
        try std.testing.expectEqual(0, session.core.read_buffer.len);
        try session.finish();
        try server.finish();
        const requests = server.exchanges.items;
        var plans: usize = 0;
        var probes: usize = 0;
        for (requests) |req| {
            if (std.mem.startsWith(u8, req.target, "/v1/reconstructions/")) plans += 1;
            if (std.mem.endsWith(u8, req.target, &hashing.toHex(first))) probes += 1;
        }
        try std.testing.expectEqual(@intFromBool(!warm), plans);
        try std.testing.expectEqual(1, probes);
        const reader = try shard.Reader.init(requests[requests.len - 1].body);
        const info = (try reader.findFile(result.file_hash)).?;
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});
        try std.testing.expectEqual(data.len, result.size);
        try std.testing.expectEqual(hashing.fromStandard(digest), (try info.sha256()).?);
    }
}

test "a sampled shard recovers earlier chunks when the previous plan is unavailable" {
    try sampledRewrite(true);
}

test "a sampled miss still deduplicates repeated chunks in the open Xorb" {
    try sampledRewrite(false);
}

fn sampledRewrite(hit: bool) !void {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 2 * n);
    defer a.free(data);
    @memset(data, 0);
    // Both chunks reach the forced cut. Only the second triggers a sample.
    std.mem.writeInt(u16, data[n..][0..2], 1160, .little);
    try std.testing.expect(!dedup.eligible(hashing.data(data[0..n])));
    try std.testing.expect(dedup.eligible(hashing.data(data[n..])));
    var old = try storage.pack(a, data, .{});
    defer old.deinit(a);
    const replies = [_]support.HttpResponse{
        .{ .status = .not_found },
        .{ .status = .service_unavailable },
        if (hit) .{ .body = old.shard_bytes } else .{ .status = .not_found },
        .{},
        .{ .body = support.result_json },
    };
    var server = try support.Loopback.init(a, io, &replies);
    defer server.deinit();
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    var session = try client.uploadSession(a, .{ .pack = .{ .compression = .none, .sha256 = false } });
    defer session.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    const size = constants.max_xorb_size + n;
    try file.setLength(io, size);
    try file.writePositionalAll(io, &.{1}, 0);
    // Two zero chunks precede the sampled chunk in the first block.
    try file.writePositionalAll(io, data, 2 * n);
    const result = (try session.tryRewrite(file, size, old.file_hash, &.{})).?;
    try session.finish();
    try server.finish();
    const requests = server.exchanges.items;
    try std.testing.expectEqual(5, requests.len);
    const sent = try support.readUncompressedXorb(a, requests[3].body);
    defer a.free(sent);
    try std.testing.expect(std.mem.endsWith(u8, requests[2].target, &hashing.toHex(hashing.data(data[n..]))));
    try std.testing.expectEqual(if (hit) @as(usize, 1) else 3, sent.len);
    if (!hit) {
        try std.testing.expectEqualSlices(u8, data[0..n], sent[1].bytes);
        try std.testing.expectEqualSlices(u8, data[n..], sent[2].bytes);
    }
    data[0] = 1;
    try std.testing.expectEqualSlices(u8, data[0..n], sent[0].bytes);
    try std.testing.expectEqual(size, result.size);
}

test "a file resumes a prepared prefix exactly and rolls back a short suffix" {
    const t = std.testing;
    const io = t.io;
    var dir = t.tmpDir(.{});
    defer dir.cleanup();
    const file = try dir.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    var client = try Client.init(t.allocator, io, "", "");
    defer client.deinit();
    var session = try client.uploadSession(t.allocator, .{ .probes = .none });
    defer session.deinit();
    const data = try t.allocator.alloc(u8, 3 * constants.max_chunk_size + 13);
    defer t.allocator.free(data);
    @memset(data, 'a');
    const prefix = try Scan.prefix(t.allocator, null, data[0 .. constants.max_chunk_size + 9], false);
    defer t.allocator.free(prefix.chunks);
    session.fallback_chunk = @splat(1);
    const input: UploadSession.Prepared = .{ .prefix = &prefix, .fallback = @splat(2) };
    try t.expectError(error.UnexpectedEndOfFile, session.addPrepared(input, .{ .file = file, .size = data.len }));
    try t.expectEqual(@as(hashing.Hash, @splat(1)), session.fallback_chunk.?);
    try t.expectEqual(0, session.results().len);
    try file.writePositionalAll(io, data[prefix.len..], prefix.len);
    try file.writePositionalAll(io, "extra", data.len);
    // The last byte fits in the same buffer for a second read.
    const short = prefix.len + constants.max_chunk_size + 1;
    const small = try session.addPrepared(input, .{ .file = file, .size = short });
    try t.expect(session.core.read_buffer.len <= constants.max_chunk_size);
    try t.expectEqual((try session.add(.{ .bytes = data[0..short] })).file_hash, small.file_hash);

    const result = try session.addPrepared(input, .{ .file = file, .size = data.len });
    try t.expectEqual(data.len, result.size);
    try t.expectEqual((try session.add(.{ .bytes = data })).file_hash, result.file_hash);
    const whole = try session.addPrepared(input, null);
    try t.expectEqual((try session.add(.{ .bytes = data[0..prefix.len] })).file_hash, whole.file_hash);
    const earlier = try Scan.prefix(t.allocator, null, data[0..prefix.len], true);
    defer t.allocator.free(earlier.chunks);
    const appended = try session.addPrepared(.{ .prefix = &earlier }, .{ .file = file, .size = data.len });
    try t.expectEqual(result.file_hash, appended.file_hash);
    try t.expectEqual(@as(hashing.Hash, @splat(1)), session.fallback_chunk.?);
}

test "repeated prepared uploads keep working when a full read buffer cannot fit" {
    const t = std.testing;
    const a = t.allocator;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 2 * n + 1);
    defer a.free(data);
    var random = std.Random.DefaultPrng.init(88111);
    random.random().bytes(data);
    const prefix = try Scan.prefix(a, null, data[0..n], false);
    defer a.free(prefix.chunks);
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(t.io, "source", .{ .read = true });
    defer file.close(t.io);
    try file.writePositionalAll(t.io, data[n..], n);

    var server = try @import("test_support").Loopback.init(a, t.io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try Client.init(a, t.io, server.origin, "");
    defer client.deinit();
    const space = try a.alloc(u8, 2 << 20);
    defer a.free(space);
    var fixed = std.heap.FixedBufferAllocator.init(space);
    var session = try client.uploadSession(fixed.allocator(), .{
        .limits = .{ .max_requests = 1 },
        .probes = .none,
        .pack = .{ .compression = .none },
    });
    defer session.deinit();
    session.retain_results = false;
    var id: ?hashing.Hash = null;
    for (0..32) |_| {
        const r = try session.addPrepared(.{ .prefix = &prefix }, .{ .file = file, .size = data.len });
        try t.expectEqual(data.len, r.size);
        if (id) |expected| try t.expectEqual(expected, r.file_hash);
        id = r.file_hash;
    }
    try session.finish();
    try server.finish();
}

test "prepared prefixes preserve custom boundaries in memory and across a file suffix" {
    const t = std.testing;
    const a = t.allocator;
    var dir = t.tmpDir(.{});
    defer dir.cleanup();
    const file = try dir.dir.createFile(t.io, "source", .{ .read = true });
    defer file.close(t.io);
    const data = try a.alloc(u8, constants.max_chunk_size + 997);
    defer a.free(data);
    @memset(data, 'a');
    var client = try Client.init(a, t.io, "", "");
    defer client.deinit();
    // A fixed chunk spans the canonical cut, the unfinished tail and the suffix.
    var fixed = try chunker.Fixed.init(17 << 10);
    var session = try client.uploadSession(a, .{ .probes = .none, .pack = .{ .strategy = fixed.strategy() } });
    defer session.deinit();
    const expected = try session.add(.{ .bytes = data });
    const at = data.len - 200;
    try file.writePositionalAll(t.io, data[at..], at);
    for ([_]usize{ data.len, at }) |n| {
        const p = try Scan.prefix(a, null, data[0..n], n == data.len);
        defer a.free(p.chunks);
        const got = try session.addPrepared(.{ .prefix = &p }, if (n == data.len) null else .{ .file = file, .size = data.len });
        try t.expectEqual(expected.size, got.size);
        try t.expectEqual(expected.file_hash, got.file_hash);
    }
}

test "a prepared prefix resumes at its unfinished chunk and can discard result history" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: metrics.Stats = .{};
    client.stats = &stats;
    var captured: std.ArrayList(hashing.Node) = .empty;
    defer captured.deinit(a);
    var session = try client.uploadSession(a, .{ .pack = .{ .chunks = &captured, .compression = .none } });
    defer session.deinit();
    session.retain_results = false;
    const data = try a.alloc(u8, 3 * constants.max_chunk_size + 47);
    defer a.free(data);
    var rng = std.Random.DefaultPrng.init(19);
    rng.random().bytes(data);
    const all = try chunker.chunkBuffer(a, data);
    defer a.free(all);
    const cut = all[0].data.len;
    const boundary = cut + 11;
    var rest = std.Io.Reader.fixed(data[boundary..]);
    try std.testing.expectError(error.InvalidChunkSize, session.add(.{ .chunks = &.{
        .{ .data = "", .hash = hashing.zero },
    }, .bytes = &.{}, .reader = &rest }));
    try std.testing.expect(session.core.state == .open);
    const prefix = try Scan.prefix(a, .{ .io = io }, data[0..boundary], false);
    defer a.free(prefix.chunks);
    try std.testing.expectEqual(1, prefix.chunks.len);
    try std.testing.expectEqualSlices(u8, data[cut..boundary], prefix.tail);
    const result = try session.add(.{ .chunks = prefix.chunks, .bytes = prefix.tail, .reader = &rest });
    try std.testing.expectEqual(data.len, result.size);
    try std.testing.expectEqual(all.len, captured.items.len);
    for (all, captured.items) |chunk, node| {
        try std.testing.expectEqual(chunk.data.len, node.size);
        try std.testing.expectEqual(chunk.hash, node.hash);
    }
    try std.testing.expectEqual(try hashing.file(a, captured.items), result.file_hash);
    try session.finish();
    try std.testing.expectEqual(data.len, stats.snapshot().logical);
    try server.finish();
    try std.testing.expectEqual(0, session.results().len);
    try std.testing.expectEqual(0, session.results_list.capacity);
    const requests = server.exchanges.items;
    const reader = try shard.Reader.init(requests[requests.len - 1].body);
    const info = (try reader.findFile(result.file_hash)).?;
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});
    try std.testing.expectEqual(hashing.fromStandard(digest), (try info.sha256()).?);
}

test "indexed scratch is borrowed for one file and never replaces session storage" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{});
    defer server.deinit();
    try server.startGlobalDedup(null);
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var session = try client.uploadSession(a, .{});
    defer session.deinit();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    const nodes = [_]hashing.Node{.{ .hash = hashing.data("abc"), .size = 3 }};
    var scratch: [3]u8 = undefined;
    try file.writePositionalAll(io, "xyz", 0);
    try std.testing.expectError(error.HashMismatch, session.addFile(file, .{ .data = .{ .nodes = &nodes }, .scratch = &scratch }));
    try std.testing.expectEqualStrings("xyz", &scratch);
    try std.testing.expect(session.core.state == .open);
    try file.writePositionalAll(io, "abc", 0);
    const result = try session.addFile(file, .{ .data = .{ .nodes = &nodes }, .scratch = &scratch });
    try std.testing.expectEqualStrings("abc", &scratch);
    try std.testing.expectEqual(0, session.core.read_buffer.len);
    @memset(&scratch, 0);
    const other = [_]hashing.Node{.{ .hash = hashing.data("xyz"), .size = 3 }};
    try file.writePositionalAll(io, "xyz", 0);
    _ = try session.addFile(file, .{ .data = .{ .nodes = &other }, .scratch = scratch[0..1] });
    try std.testing.expect(session.core.read_buffer.len >= 3);
    const owned = session.core.read_buffer;
    try file.writePositionalAll(io, "uvw", 0);
    const last = [_]hashing.Node{.{ .hash = hashing.data("uvw"), .size = 3 }};
    _ = try session.addFile(file, .{ .data = .{ .nodes = &last }, .scratch = &scratch });
    try std.testing.expectEqualStrings("uvw", &scratch);
    try std.testing.expectEqual(owned.ptr, session.core.read_buffer.ptr);
    try std.testing.expectEqual(0, session.results().len);
    try session.finish();
    try server.finish();
    try std.testing.expectEqual(3, session.results().len);
    try std.testing.expectEqual(result, session.results()[0]);
}

test "shared budget holds a response slot until close and cancels a waiting upload" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{ .{ .body = "data" }, .{} });
    defer server.deinit();
    try server.start();
    var budget: budgets.Budget = .{ .requests = 1 };
    var reader = try Client.init(a, io, server.origin, "");
    defer reader.deinit();
    var stats: metrics.Stats = .{};
    reader.stats = &stats;
    var writer = try Client.init(a, io, server.origin, "");
    defer writer.deinit();
    reader.budget = &budget;
    writer.budget = &budget;
    writer.stats = &stats;
    {
        const opener = reader.opener();
        const source = try opener.open(.{ .hash = hashing.zero, .url = server.origin, .byte_range = null });
        defer opener.close(source);
        try std.testing.expectEqual(1, budget.active);
        var task = try io.concurrent(Client.putXorb, .{ &writer, hashing.zero, "pending" });
        try std.testing.expectError(error.Canceled, task.cancel(io));
        try std.testing.expectEqual(1, budget.active);
        try std.testing.expectEqual(1, stats.snapshot().active_requests);
    }
    try writer.putXorb(hashing.zero, "finished");
    try server.finish();
    try std.testing.expectEqual(0, stats.snapshot().active_requests);
    try std.testing.expectEqual(8, stats.snapshot().sent);
    try std.testing.expectEqualStrings("finished", server.exchanges.items[1].body);
    try std.testing.expectEqual(0, budget.active);
}

test "shared budget leaves a foreground slot when another session holds unread probes" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const io = std.testing.io;
    var server = try support.Loopback.init(a, io, &.{ .{ .status = .not_found }, .{ .status = .forbidden } });
    defer server.deinit();
    try server.start();
    var budget: budgets.Budget = .{ .requests = 2 };
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    var stats: metrics.Stats = .{};
    client.stats = &stats;
    client.budget = &budget;
    var first = try client.uploadSession(a, .{ .limits = .{ .max_requests = 8 } });
    defer first.deinit();
    var second = try client.uploadSession(a, .{});
    defer second.deinit();
    try std.testing.expectEqual(2, first.limits.max_requests);
    try first.prefetchChunks(&.{ hashing.data("one"), hashing.data("two") });
    try std.testing.expectEqual(1, first.global.probes.items.len);
    _ = try first.global.probes.items[0].task.await(io);
    try second.prefetchChunks(&.{hashing.data("three")});
    try std.testing.expectEqual(0, second.global.probes.items.len);
    try std.testing.expectError(error.Forbidden, client.getPlan(hashing.zero, null));
    try std.testing.expectEqual(1, budget.active);
    try std.testing.expectEqual(1, stats.snapshot().active_requests);
    try first.prefetchChunks(&.{});
    try std.testing.expectEqual(0, budget.active);
    try std.testing.expectEqual(0, stats.snapshot().active_requests);
    try server.finish();
}

test "shared budget divides staging between upload queues and download windows" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var client = try Client.init(a, io, "", "");
    defer client.deinit();
    var budget: budgets.Budget = .{ .staging_bytes = 12, .requests = 6, .compute = .{ .io = .failing } };
    client.budget = &budget;
    try std.testing.expectEqual(std.Io.failing.vtable, client.compute().?.io.vtable);
    var upload = try client.uploadSession(a, .{});
    defer upload.deinit();
    try std.testing.expectEqual(6, upload.limits.max_requests);
    try std.testing.expectEqual(12, upload.limits.max_bytes);
    const item: storage.Object = .{ .kind = .xorb, .hash = hashing.zero, .data = "12345", .raw_size = 100 };
    {
        var queue = try concurrent.UploadStore.init(a, io, storage.noStore(), upload.limits);
        defer queue.deinit();
        queue.budget = &budget;
        try queue.enqueue(item, null);
        try std.testing.expectEqual(5, budget.staged);
        try std.testing.expect(budgets.reserve(client.budget, io, 6));
        defer budgets.releaseBytes(client.budget, io, 6);
        try std.testing.expectEqual(11, budget.staged);
        try std.testing.expect(!budgets.reserve(client.budget, io, 2));
        var other = try concurrent.UploadStore.init(a, io, storage.noStore(), upload.limits);
        defer other.deinit();
        other.budget = &budget;
        try other.enqueue(item, null);
        try std.testing.expectEqual(0, other.in_flight);
        try std.testing.expectEqual(11, budget.staged);
    }
    try std.testing.expectEqual(0, budget.staged);
    try std.testing.expect(budgets.reserve(&budget, io, 12));
    budgets.releaseBytes(&budget, io, 12);
    try std.testing.expectEqual(0, budget.staged);
}

test "shared budget rejects zero requests before touching inputs" {
    const a = std.testing.allocator;
    var budget: budgets.Budget = .{ .requests = 0 };
    var client = try Client.init(a, std.testing.io, "", "");
    defer client.deinit();
    client.budget = &budget;
    var out: std.Io.Writer = .fixed(&.{});
    try std.testing.expectError(error.InvalidConcurrency, client.uploadSession(a, .{}));
    try std.testing.expectError(error.InvalidConcurrency, client.download(hashing.zero, &out, .{}));
    try std.testing.expectError(error.InvalidConcurrency, client.downloadManyConcurrent(&.{}, null));
    try std.testing.expectError(error.InvalidConcurrency, client.getPlan(hashing.zero, null));
}

test "a fast whole-file plan keeps the requested window within the request budget" {
    const support = @import("test_support");
    const a = std.testing.allocator;
    const count = 16;
    var server = try support.Loopback.init(a, std.testing.io, &.{});
    defer server.deinit();
    var body: std.Io.Writer.Allocating = .init(a);
    defer body.deinit();
    const w = &body.writer;
    try w.writeAll("{\"terms\":[");
    for (0..count) |i| {
        if (i != 0) try w.writeByte(',');
        try w.print(
            \\{{"hash":"{x:0>64}","range":{{"start":0,"end":1}},"unpacked_length":3}}
        , .{i + 1});
    }
    try w.writeAll("],\"fetch_info\":{");
    for (0..count) |i| {
        if (i != 0) try w.writeByte(',');
        try w.print(
            \\"{x:0>64}":[{{"url":"{s}/object","range":{{"start":0,"end":1}},"url_range":{{"start":0,"end":10}}}}]
        , .{ i + 1, server.origin });
    }
    try w.writeAll("}}");

    // Run each fetch inline. A failing sink stops the reader at the first
    // write, so the GET count reveals the first window without a timing race.
    var io = std.testing.io;
    var vtable = io.vtable.*;
    vtable.groupConcurrent = std.Io.failing.vtable.groupConcurrent;
    vtable.now = struct {
        fn now(_: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            return .zero;
        }
    }.now;
    io.vtable = &vtable;
    var replies: [count + 1]support.HttpResponse = @splat(.{ .body = "\x00\x03\x00\x00\x00\x03\x00\x00abc" });
    replies[0] = .{ .body = body.written() };
    server.responses = &replies;
    try server.start();
    var client = try Client.init(a, io, server.origin, "");
    defer client.deinit();
    client.recon_version.store(1, .monotonic);
    var budget: budgets.Budget = .{ .requests = 12 };
    client.budget = &budget;
    var out: std.Io.Writer = .fixed(&.{});
    try std.testing.expectError(error.WriteFailed, client.download(hashing.data("id"), &out, .{ .window = count }));
    try std.testing.expectEqual(1 + budget.requests, server.exchanges.items.len);
    try std.testing.expectEqual(0, budget.active);
    try std.testing.expectEqual(0, budget.staged);
}
