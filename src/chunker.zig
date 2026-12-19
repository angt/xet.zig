//! Content-defined chunking for Xet. Use `Chunker` for a stream and `chunkBuffer` for
//! a complete in-memory file.

const std = @import("std");
const Compute = @import("compute.zig");
const constants = @import("constants.zig");
const hashing = @import("hash.zig");

/// One chunk of a file and its hash
pub const Chunk = struct {
    /// Chunk bytes, borrowed from the input or from the chunker
    data: []const u8,
    /// Hash of `data`
    hash: hashing.Hash,

    /// The hash and size, independent of the borrowed bytes.
    pub fn node(self: Chunk) hashing.Node {
        return .{ .hash = self.hash, .size = self.data.len };
    }
};

/// One step through the input. Advance by `consumed` even when `chunk` is null.
pub const Result = struct {
    /// Null when no chunk is ready, including at the end of an empty file.
    chunk: ?Chunk,
    /// Number of input bytes the call took
    consumed: usize,
};

/// A borrowed boundary detector. Do not share a mutable context across active
/// chunkers.
pub const Strategy = struct {
    /// Caller state passed to `next_fn` and `reset_fn`
    context: *anyopaque,
    /// Finds the next boundary
    next_fn: *const fn (
        context: *anyopaque,
        previous: []const u8,
        input: []const u8,
    ) anyerror!?usize,
    /// Clears state before a new file and after each chunk
    reset_fn: ?*const fn (context: *anyopaque) void = null,

    /// Borrow a detector with a public next(previous, input) method returning
    /// !?usize. Its optional public reset() runs before a file and after each chunk.
    pub fn init(detector: anytype) Strategy {
        const T = @TypeOf(detector.*);
        const Adapter = struct {
            fn nextChunk(raw: *anyopaque, previous: []const u8, input: []const u8) anyerror!?usize {
                const self: *T = @ptrCast(@alignCast(raw));
                return self.next(previous, input);
            }

            fn resetChunk(raw: *anyopaque) void {
                const self: *T = @ptrCast(@alignCast(raw));
                self.reset();
            }
        };
        return .{
            .context = detector,
            .next_fn = Adapter.nextChunk,
            .reset_fn = if (@hasDecl(T, "reset")) Adapter.resetChunk else null,
        };
    }

    /// Returns a nonzero offset in `input` or null to continue. `previous` contains
    /// earlier bytes of the same chunk. Out-of-range offsets return
    /// `error.InvalidChunkBoundary`.
    pub fn next(self: Strategy, previous: []const u8, input: []const u8) !?usize {
        const boundary = try self.next_fn(self.context, previous, input) orelse return null;
        if (boundary == 0 or boundary > input.len) return error.InvalidChunkBoundary;
        return boundary;
    }

    /// Resets the borrowed context for a new file or chunk.
    pub fn reset(self: Strategy) void {
        if (self.reset_fn) |reset_fn| reset_fn(self.context);
    }
};

/// Fixed-size chunks for applications that control both upload and verification. These
/// boundaries can produce different IDs from canonical Xet chunking.
pub const Fixed = struct {
    /// Chunk size in bytes
    size: u32,

    /// Accepts sizes from 1 through 128 KiB. Otherwise returns `error.InvalidChunkSize`.
    pub fn init(size: u32) !Fixed {
        if (size == 0 or size > constants.max_chunk_size) return error.InvalidChunkSize;
        return .{ .size = size };
    }

    /// Returns a strategy that borrows this value at its current address.
    pub fn strategy(self: *Fixed) Strategy {
        return .init(self);
    }

    pub fn next(self: *Fixed, previous: []const u8, input: []const u8) !?usize {
        const remaining = self.size -| previous.len;
        if (remaining == 0) return error.InvalidChunkBoundary;
        if (input.len < remaining) return null;
        return remaining;
    }
};

/// Splits one file across any number of input fragments. Initialize once per stream,
/// then call `reset` between files and `deinit` when done.
pub const Chunker = struct {
    /// Holds the head of a chunk that spanned several fragments
    pending: std.ArrayList(u8),
    /// Rolling hash state for bytes already read
    hash: u64 = 0,
    /// True when `pending` holds the chunk returned by the last call
    returned_pending: bool = false,
    /// Caller boundaries, or null for the canonical Xet boundaries
    strategy: ?Strategy = null,

    /// Creates a chunker with the canonical Xet boundaries
    pub fn init() Chunker {
        return .{ .pending = .empty };
    }

    /// Borrows the supplied strategy and resets it before use.
    pub fn initWith(strategy: Strategy) Chunker {
        strategy.reset();
        return .{ .pending = .empty, .strategy = strategy };
    }

    /// Releases the buffered chunk tail
    pub fn deinit(self: *Chunker, allocator: std.mem.Allocator) void {
        self.pending.deinit(allocator);
    }

    /// Drops partial state so the chunker can start another file
    pub fn reset(self: *Chunker) void {
        self.pending.clearRetainingCapacity();
        self.hash = 0;
        self.returned_pending = false;
        if (self.strategy) |strategy| strategy.reset();
    }

    /// Returns at most one chunk. Advance by `consumed` and repeat with the remaining
    /// bytes. Set `final` on the last fragment. Consume borrowed data before the next
    /// call or reset.
    pub fn next(
        self: *Chunker,
        allocator: std.mem.Allocator,
        input: []const u8,
        final: bool,
    ) !Result {
        if (self.returned_pending) {
            self.pending.clearRetainingCapacity();
            self.returned_pending = false;
        }

        const consumed = try self.findBoundary(input) orelse blk: {
            if (!final) {
                try self.pending.appendSlice(allocator, input);
                return .{ .chunk = null, .consumed = input.len };
            }
            if (self.pending.items.len == 0 and input.len == 0) return .{
                .chunk = null,
                .consumed = 0,
            };
            break :blk input.len;
        };
        const bytes = if (self.pending.items.len == 0) input[0..consumed] else blk: {
            try self.pending.appendSlice(allocator, input[0..consumed]);
            self.returned_pending = true;
            break :blk self.pending.items;
        };
        self.hash = 0;
        if (self.strategy) |strategy| strategy.reset();
        return .{
            .chunk = .{ .data = bytes, .hash = hashing.data(bytes) },
            .consumed = consumed,
        };
    }

    /// Flushes any buffered tail. The result has a null chunk if no bytes remain.
    pub fn finish(self: *Chunker, allocator: std.mem.Allocator) !Result {
        return self.next(allocator, &.{}, true);
    }

    fn findBoundary(self: *Chunker, input: []const u8) !?usize {
        const strategy = self.strategy orelse return self.findDefault(input);
        const capacity = constants.max_chunk_size - self.pending.items.len;
        const available = input[0..@min(input.len, capacity)];
        if (try strategy.next(self.pending.items, available)) |boundary| return boundary;
        if (available.len == capacity) return capacity;
        return null;
    }

    fn findDefault(self: *Chunker, input: []const u8) ?usize {
        if (input.len == 0) return null;
        const previous_len = self.pending.items.len;
        var index: usize = 0;
        if (previous_len + 64 < constants.min_chunk_size) {
            index = @min(
                constants.min_chunk_size - previous_len - 64 - 1,
                input.len,
            );
        }
        const read_end = @min(input.len, constants.max_chunk_size - previous_len);
        const minimum_end = constants.min_chunk_size -| previous_len;
        var hash = self.hash;

        const warmup_end = @min(read_end, minimum_end -| 1);
        while (index < warmup_end) : (index += 1) {
            hash = hash +% hash +% constants.gear_table[input[index]];
        }
        if (read_end - index >= 64) {
            const b = input[index];
            if (hash == 0 -% constants.gear_table[b] and hash & constants.gear_mask != 0) {
                const repeated: @Vector(32, u8) = @splat(b);
                while (read_end - index >= 32) : (index += 32) {
                    const v: @Vector(32, u8) = input[index..][0..32].*;
                    if (!@reduce(.And, v == repeated)) break;
                }
            }
        }
        while (read_end - index >= 4) : (index += 4) {
            inline for (0..4) |lane| {
                hash = hash +% hash +% constants.gear_table[input[index + lane]];
                if (hash & constants.gear_mask == 0) return index + lane + 1;
            }
        }
        while (index < read_end) : (index += 1) {
            hash = hash +% hash +% constants.gear_table[input[index]];
            if ((hash & constants.gear_mask) == 0) {
                return index + 1;
            }
        }
        self.hash = hash;
        if (read_end + previous_len >= constants.max_chunk_size) {
            return constants.max_chunk_size - previous_len;
        }
        return null;
    }
};

/// Returns whether these bytes end at the first canonical chunk boundary.
pub fn isCompleteChunk(input: []const u8) bool {
    if (input.len < constants.min_chunk_size or input.len > constants.max_chunk_size) return false;
    const end = input.len;
    const mask = constants.gear_mask;
    if (end != constants.max_chunk_size and gearHash(input[end - 64 .. end]) & mask != 0) return false;

    const first = constants.min_chunk_size - 1;
    const width = (end - 1 - first) / 4;
    const initial = gearHash(input[first - 64 .. first]);
    if (initial == 0 -% constants.gear_table[input[first]]) {
        var current = Chunker.init();
        return current.findDefault(input) == end;
    }
    // A byte older than 64 shifts cannot affect the rolling hash.
    var lanes_hash: [4]u64 = undefined;
    lanes_hash[0] = initial;
    inline for (1..4) |lane| {
        const pos = first + lane * width;
        lanes_hash[lane] = gearHash(input[pos - 64 .. pos]);
    }
    for (0..width) |i| {
        var cut: u8 = 0;
        inline for (0..4) |lane| {
            const h = lanes_hash[lane] *% 2 +% constants.gear_table[input[first + lane * width + i]];
            lanes_hash[lane] = h;
            cut |= @intFromBool(h & mask == 0);
        }
        if (cut != 0) return false;
    }
    var h = lanes_hash[3];
    for (input[first + 4 * width .. end - 1]) |b| {
        h = h *% 2 +% constants.gear_table[b];
        if (h & mask == 0) return false;
    }
    return true;
}

fn gearHash(bytes: []const u8) u64 {
    var h: u64 = 0;
    for (bytes) |b| h = h *% 2 +% constants.gear_table[b];
    return h;
}

/// Splits a complete file at canonical boundaries. Free the returned array with
/// `allocator.free`. Each chunk's bytes borrow `input`.
pub fn chunkBuffer(allocator: std.mem.Allocator, input: []const u8) ![]Chunk {
    return chunkWith(allocator, input, null);
}

/// Like `chunkBuffer`, with optional custom boundaries. Null uses canonical chunking.
pub fn chunkWith(
    allocator: std.mem.Allocator,
    input: []const u8,
    strategy: ?Strategy,
) ![]Chunk {
    var current = if (strategy) |value| Chunker.initWith(value) else Chunker.init();
    defer current.deinit(allocator);
    var chunks: std.ArrayList(Chunk) = .empty;
    errdefer chunks.deinit(allocator);

    var position: usize = 0;
    while (position < input.len) {
        const result = try current.next(allocator, input[position..], true);
        if (result.chunk) |chunk| try chunks.append(allocator, chunk);
        position += result.consumed;
    }
    return chunks.toOwnedSlice(allocator);
}

const block_size = 2 * 1024 * 1024;

const Candidates = struct {
    offsets: [128]u32 = undefined,
    count: usize = 0,

    fn scan(self: *Candidates, input: []const u8, start: usize, end: usize) void {
        var hash: u64 = 0;
        for (input[start -| 64..start]) |b| hash = hash *% 2 +% constants.gear_table[b];
        var i = start;
        while (i < end) {
            const byte = input[i];
            if (hash == 0 -% constants.gear_table[byte] and hash & constants.gear_mask != 0) {
                const repeated: @Vector(32, u8) = @splat(byte);
                while (end - i >= 32) : (i += 32) {
                    const run: @Vector(32, u8) = input[i..][0..32].*;
                    if (!@reduce(.And, run == repeated)) break;
                }
            }
            const group_end = @min(i + 128, end);
            while (group_end - i >= 8) : (i += 8) {
                inline for (0..8) |j| {
                    hash = hash *% 2 +% constants.gear_table[input[i + j]];
                    if (hash & constants.gear_mask == 0) {
                        @branchHint(.unlikely);
                        if (!self.hit(i + j + 1)) return;
                    }
                }
            }
            while (i < group_end) : (i += 1) {
                hash = hash *% 2 +% constants.gear_table[input[i]];
                if (hash & constants.gear_mask == 0 and !self.hit(i + 1)) return;
            }
        }
    }

    fn hit(self: *Candidates, offset: usize) bool {
        defer self.count += 1;
        if (self.count == self.offsets.len) return false;
        self.offsets[self.count] = @intCast(offset);
        return true;
    }
};

fn equalBytes(a: []const u8, b: []const u8) bool {
    if (a.len != b.len) return false;
    if (a.len < 128) return std.mem.eql(u8, a, b);
    if (!std.mem.eql(u8, a[0..16], b[0..16])) return false;
    // Check both ends first. The last iteration may overlap by up to 127 bytes.
    const V = @Vector(128, u8);
    var i = a.len - 128;
    while (true) : (i -|= 128) {
        const x: V = a[i..][0..128].*;
        const y: V = b[i..][0..128].*;
        if (@reduce(.Or, x != y)) return false;
        if (i == 0) return true;
    }
}

/// Match a repeating pattern of complete canonical chunks at a chunk boundary.
/// The caller supplies trusted hashes and a disjoint destination. Each returned
/// chunk borrows the corresponding bytes of input, checked in full.
pub fn reuse(dst: []Chunk, input: []const u8, pattern: []const Chunk) []const Chunk {
    if (pattern.len == 0) return &.{};
    var rest = input;
    for (dst, 0..) |*chunk, i| {
        const prev = pattern[i % pattern.len];
        const n = prev.data.len;
        if (n == 0 or rest.len < n or !equalBytes(prev.data, rest[0..n])) return dst[0..i];
        chunk.* = .{ .data = rest[0..n], .hash = prev.hash };
        rest = rest[n..];
    }
    return dst;
}

/// Scratch for finding and hashing complete canonical chunks in a contiguous buffer.
pub const Batch = struct {
    chunks: [block_size / constants.min_chunk_size]Chunk = undefined,

    /// Returns complete canonical chunks and leaves the tail to the caller. An empty
    /// result requests scalar processing. The data borrows `input` and the next call
    /// overwrites the descriptors.
    pub fn collect(self: *Batch, compute: Compute, bytes: []const u8) []const Chunk {
        return self.collectMore(compute, bytes[0..@min(bytes.len, block_size)]);
    }

    /// Scan up to one Xorb of input using the same scratch space
    /// as collect. Dense inputs leave the excess for the next call.
    pub fn collectMore(self: *Batch, compute: Compute, bytes: []const u8) []const Chunk {
        var input = bytes[0..@min(bytes.len, constants.target_xorb_size)];

        // A short run rarely pays for delaying the parallel scan. Sample one
        // lane's worth of whole chunks ahead, then check every copy in full.
        var reused: usize = 0;
        const max = constants.max_chunk_size;
        const sample = @max(1, input.len / max / Compute.max_lanes) * max;
        if (input.len >= 2 * max and std.mem.eql(u8, input[0..32], input[sample..][0..32])) {
            var c = Chunker.init();
            const n = c.findDefault(input[0..max]).?;
            const first = input[0..n];
            const second = input[n..][0..n];
            if (equalBytes(first, second)) {
                const hash = hashing.data(first);
                self.chunks[0] = .{ .data = first, .hash = hash };
                self.chunks[1] = .{ .data = second, .hash = hash };
                reused = 2 + reuse(self.chunks[2..], input[2 * n ..], self.chunks[0..1]).len;
                input = input[reused * n ..];
                if (reused == self.chunks.len or input.len < constants.min_chunk_size) return self.chunks[0..reused];
            }
        }

        const io = compute.io;
        const lanes = compute.width(input.len);
        var candidates: [Compute.max_lanes]Candidates = @splat(.{});
        var tasks: [Compute.max_lanes - 1]std.Io.Future(void) = undefined;
        const jobs = tasks[0 .. lanes - 1];
        const stride = input.len / lanes;
        for (jobs, 0..) |*job, i| {
            job.* = io.async(Candidates.scan, .{ &candidates[i], input, i * stride, (i + 1) * stride });
        }
        candidates[jobs.len].scan(input, jobs.len * stride, input.len);
        for (jobs) |*job| job.await(io);
        var count = reused;
        var start: usize = 0;
        for (candidates[0..lanes]) |*lane| {
            if (lane.count > lane.offsets.len) return &.{};
            for (lane.offsets[0..lane.count]) |end| {
                while (end > start + constants.max_chunk_size)
                    self.cut(input, &start, &count, start + constants.max_chunk_size);
                if (end >= start + constants.min_chunk_size)
                    self.cut(input, &start, &count, end);
            }
        }
        while (input.len - start >= constants.max_chunk_size)
            self.cut(input, &start, &count, start + constants.max_chunk_size);
        const chunks = self.chunks[0..count];
        hashBatch(io, chunks[reused..], lanes);
        return chunks;
    }

    fn cut(self: *Batch, input: []const u8, start: *usize, count: *usize, end: usize) void {
        if (count.* < self.chunks.len) {
            self.chunks[count.*].data = input[start.*..end];
            count.* += 1;
        }
        start.* = end;
    }
};

/// Computes the hashes of chunks with known boundaries.
pub fn hashBatch(io: std.Io, chunks: []Chunk, width: usize) void {
    const lanes = @min(width, Compute.max_lanes);
    if (lanes <= 1 or chunks.len < lanes) return hashChunks(chunks);
    // Chunk lengths vary by up to 16x. Let each lane take the next free chunk.
    var index = std.atomic.Value(usize).init(0);
    var tasks: [Compute.max_lanes - 1]std.Io.Future(void) = undefined;
    const jobs = tasks[0 .. lanes - 1];
    for (jobs) |*job| job.* = io.async(hashNext, .{ chunks, &index });
    hashNext(chunks, &index);
    for (jobs) |*job| job.await(io);
}

fn hashNext(chunks: []Chunk, index: *std.atomic.Value(usize)) void {
    while (true) {
        const n = index.fetchAdd(1, .monotonic);
        if (n >= chunks.len) return;
        chunks[n].hash = hashing.data(chunks[n].data);
    }
}

fn hashChunks(chunks: []Chunk) void {
    for (chunks, 0..) |*chunk, i| {
        chunk.hash = if (i != 0 and equalBytes(chunks[i - 1].data, chunk.data))
            chunks[i - 1].hash
        else
            hashing.data(chunk.data);
    }
}

/// Iterates one input fragment with optional parallel hashing. Keep the iterator at a
/// stable address while `ready` borrows its batch storage. Reuse the same `Chunker`
/// across fragments.
pub const Iterator = struct {
    /// Runtime for parallel hashing. Null keeps the iterator on the scalar path.
    compute: ?Compute,
    input: []const u8,
    /// Chunks of the current batch
    ready: []const Chunk = &.{},
    /// Scratch for the current batch
    batch: Batch = undefined,
    /// True when the last chunk borrowed `input` directly
    from_input: bool = false,
    /// True when no later input belongs to the same file
    final: bool = false,

    /// Returns a borrowed chunk or null when this fragment is exhausted. Call
    /// `Chunker.finish` after the last fragment to collect any pending tail.
    pub fn next(
        self: *Iterator,
        c: *Chunker,
        allocator: std.mem.Allocator,
    ) !?Chunk {
        if (self.input.len == 0) return null;
        if (c.strategy == null and (c.pending.items.len == 0 or c.returned_pending)) {
            if (self.nextBatch()) |chunk| return chunk;
        }
        const result = try c.next(allocator, self.input, self.final);
        self.input = self.input[result.consumed..];
        if (result.chunk) |chunk| {
            self.from_input = !c.returned_pending;
            if (c.strategy == null and self.input.len >= chunk.data.len)
                self.ready = reuse(&self.batch.chunks, self.input, &.{chunk});
        }
        return result.chunk;
    }

    /// Walk a contiguous canonical prefix. The unfinished tail stays in input
    /// instead of being copied to a streaming chunker.
    pub fn nextBorrowed(self: *Iterator) ?Chunk {
        if (self.input.len == 0) return null;
        if (self.nextBatch()) |chunk| return chunk;
        var c = Chunker.init();
        const n = c.findDefault(self.input) orelse if (self.final) self.input.len else return null;
        const data = self.input[0..n];
        self.input = self.input[n..];
        self.from_input = true;
        const chunk = Chunk{ .data = data, .hash = hashing.data(data) };
        if (self.input.len >= n) self.ready = reuse(&self.batch.chunks, self.input, &.{chunk});
        return chunk;
    }

    inline fn nextBatch(self: *Iterator) ?Chunk {
        if (self.ready.len == 0) {
            const compute = self.compute orelse return null;
            if (compute.width(self.input.len) == 1) return null;
            self.ready = self.batch.collectMore(compute, self.input);
            if (self.ready.len == 0) {
                self.compute = null;
                return null;
            }
        }
        const result = self.ready[0];
        self.ready = self.ready[1..];
        self.input = self.input[result.data.len..];
        self.from_input = true;
        return result;
    }
};

fn fillRandom(output: []u8, initial_state: u64) void {
    var state = initial_state;
    var position: usize = 0;
    while (position < output.len) {
        state +%= 0x9e3779b97f4a7c15;
        var z = state;
        z = (z ^ (z >> 30)) *% 0xbf58476d1ce4e5b9;
        z = (z ^ (z >> 27)) *% 0x94d049bb133111eb;
        z ^= z >> 31;
        const count = @min(8, output.len - position);
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, z, .little);
        @memcpy(output[position..][0..count], bytes[0..count]);
        position += count;
    }
}

test "canonical one-megabyte boundaries" {
    const data = try std.testing.allocator.alloc(u8, 1_000_000);
    defer std.testing.allocator.free(data);
    fillRandom(data, 0);
    const expected = [_]usize{
        84493,  134421, 144853,  243318, 271793, 336457, 467529, 494581,
        582000, 596735, 616815,  653164, 678202, 724510, 815591, 827760,
        958832, 991092, 1000000,
    };
    const chunks = try chunkBuffer(std.testing.allocator, data);
    defer std.testing.allocator.free(chunks);
    try std.testing.expectEqual(@as(u8, 175), data[0]);
    try std.testing.expectEqual(@as(u8, 132), data[127]);
    try std.testing.expectEqual(@as(u8, 118), data[111111]);
    try std.testing.expectEqual(expected.len, chunks.len);
    var offset: usize = 0;
    for (chunks, expected) |chunk, end| {
        offset += chunk.data.len;
        try std.testing.expectEqual(end, offset);
    }
}

test "streaming and contiguous chunking agree" {
    const allocator = std.testing.allocator;
    const data = try std.testing.allocator.alloc(u8, 256_000);
    defer std.testing.allocator.free(data);
    fillRandom(data, 1);
    const contiguous = try chunkBuffer(std.testing.allocator, data);
    defer std.testing.allocator.free(contiguous);

    for ([_]usize{ 1, 37, 255, 8191 }) |step| {
        var chunker = Chunker.init();
        defer chunker.deinit(allocator);
        var streamed_data: std.ArrayList(u8) = .empty;
        defer streamed_data.deinit(std.testing.allocator);
        var streamed: std.ArrayList(Chunk) = .empty;
        defer streamed.deinit(std.testing.allocator);
        var position: usize = 0;
        while (position < data.len) {
            const end = @min(position + step, data.len);
            var input = data[position..end];
            while (input.len > 0) {
                const result = try chunker.next(allocator, input, false);
                if (result.chunk) |chunk| {
                    const offset = streamed_data.items.len;
                    try streamed_data.appendSlice(std.testing.allocator, chunk.data);
                    try streamed.append(std.testing.allocator, .{
                        .data = streamed_data.items[offset..],
                        .hash = chunk.hash,
                    });
                }
                input = input[result.consumed..];
            }
            position = end;
        }
        const final = try chunker.finish(allocator);
        if (final.chunk) |chunk| {
            try streamed_data.appendSlice(std.testing.allocator, chunk.data);
            try streamed.append(std.testing.allocator, chunk);
        }
        try std.testing.expectEqualSlices(u8, data, streamed_data.items);
        try std.testing.expectEqual(contiguous.len, streamed.items.len);
        for (contiguous, streamed.items) |a, b| {
            try std.testing.expectEqual(a.data.len, b.data.len);
            try std.testing.expectEqual(a.hash, b.hash);
        }
    }
}

test "constant data uses maximum-size chunks" {
    const data: [1_000_000]u8 = @splat(59);
    const chunks = try chunkBuffer(std.testing.allocator, &data);
    defer std.testing.allocator.free(chunks);
    const expected = [_]usize{ 131072, 262144, 393216, 524288, 655360, 786432, 917504, 1000000 };
    var offset: usize = 0;
    try std.testing.expectEqual(expected.len, chunks.len);
    for (chunks, expected) |chunk, end| {
        offset += chunk.data.len;
        try std.testing.expectEqual(end, offset);
    }
}

test "chunkBuffer borrows every chunk from the input" {
    const allocator = std.testing.allocator;
    for ([_]usize{ 1, constants.min_chunk_size, constants.max_chunk_size, 300_000 }) |size| {
        const data = try allocator.alloc(u8, size);
        defer allocator.free(data);
        fillRandom(data, size);
        const chunks = try chunkBuffer(allocator, data);
        defer allocator.free(chunks);
        for (chunks) |chunk| {
            const address = @intFromPtr(chunk.data.ptr);
            try std.testing.expect(address >= @intFromPtr(data.ptr));
            try std.testing.expect(address + chunk.data.len <= @intFromPtr(data.ptr) + data.len);
        }
    }
}

test "a boundary match beyond the maximum still cuts at the maximum" {
    const allocator = std.testing.allocator;
    const input = try allocator.alloc(u8, constants.max_chunk_size + constants.min_chunk_size);
    defer allocator.free(input);
    var found = false;
    for (0..256) |seed| {
        fillRandom(input, seed);
        var hash: u64 = 0;
        var index: usize = constants.min_chunk_size - 64 - 1;
        var first_boundary: ?usize = null;
        while (index < input.len) : (index += 1) {
            hash = hash +% hash +% constants.gear_table[input[index]];
            if ((hash & constants.gear_mask) == 0) {
                first_boundary = index + 1;
                break;
            }
        }
        if (first_boundary) |boundary| {
            if (boundary > constants.max_chunk_size and boundary < input.len) {
                found = true;
                break;
            }
        }
    }
    try std.testing.expect(found);
    var chunker = Chunker.init();
    defer chunker.deinit(allocator);
    const result = try chunker.next(allocator, input, false);
    try std.testing.expectEqual(constants.max_chunk_size, result.consumed);
    try std.testing.expectEqual(constants.max_chunk_size, result.chunk.?.data.len);
}

test "empty input produces no chunks" {
    const empty = try chunkBuffer(std.testing.allocator, "");
    defer std.testing.allocator.free(empty);
    try std.testing.expectEqual(@as(usize, 0), empty.len);
}

test "tiny input produces one complete chunk" {
    const tiny = try chunkBuffer(std.testing.allocator, "hello");
    defer std.testing.allocator.free(tiny);
    try std.testing.expectEqual(@as(usize, 1), tiny.len);
    try std.testing.expectEqualStrings("hello", tiny[0].data);
}

fn checkSteps(strategy: Strategy, input: []const u8, step: usize, expected: []const Chunk) !void {
    const allocator = std.testing.allocator;
    var current = Chunker.initWith(strategy);
    defer current.deinit(allocator);
    var offset: usize = 0;
    var index: usize = 0;
    while (true) {
        const end = @min(input.len, offset + step);
        const final = offset == input.len;
        const result = try current.next(allocator, input[offset..end], final);
        if (result.chunk) |chunk| {
            try std.testing.expect(index < expected.len);
            try std.testing.expectEqualSlices(u8, expected[index].data, chunk.data);
            try std.testing.expectEqual(expected[index].hash, chunk.hash);
            index += 1;
        }
        offset += result.consumed;
        if (final) break;
    }
    try std.testing.expectEqual(expected.len, index);
}

test "fixed chunks preserve data across fragmented input" {
    const allocator = std.testing.allocator;
    const input = "abcdefghij";
    var fixed = try Fixed.init(4);
    const contiguous = try chunkWith(allocator, input, fixed.strategy());
    defer allocator.free(contiguous);
    try std.testing.expectEqual(@as(usize, 3), contiguous.len);
    try std.testing.expectEqualStrings("abcd", contiguous[0].data);
    try std.testing.expectEqualStrings("efgh", contiguous[1].data);
    try std.testing.expectEqualStrings("ij", contiguous[2].data);

    try checkSteps(fixed.strategy(), input, 1, contiguous);
}

/// Rolling hash proving boundaries survive fragmentation and resets
const RollingHash = struct {
    hash: u64 = 0,
    processed: usize = 0,

    fn strategy(self: *RollingHash) Strategy {
        return .init(self);
    }

    pub fn reset(self: *RollingHash) void {
        self.* = .{};
    }

    pub fn next(self: *RollingHash, previous: []const u8, input: []const u8) !?usize {
        try std.testing.expectEqual(previous.len, self.processed);
        for (input, 0..) |byte, index| {
            self.hash = self.hash *% 31 +% byte;
            self.processed += 1;
            if (self.processed >= 4 and ((self.hash & 3) == 0 or self.processed % 16 == 0))
                return index + 1;
        }
        return null;
    }
};

test "custom rolling hash boundaries agree across input fragmentation" {
    const allocator = std.testing.allocator;
    const input = "a rolling hash chooses boundaries independently of write calls";
    var rolling: RollingHash = .{};
    const expected = try chunkWith(allocator, input, rolling.strategy());
    defer allocator.free(expected);
    try std.testing.expect(expected.len > 1);

    try checkSteps(rolling.strategy(), input, 3, expected);
}

test "a used strategy context resumes from a clean state on the next file" {
    const allocator = std.testing.allocator;
    const single = "reusing one borrowed context must not leak state between files";
    const longer = "reusing one borrowed context must not leak state between files or writes";

    var new_context: RollingHash = .{};
    const expected = try chunkWith(allocator, longer, new_context.strategy());
    defer allocator.free(expected);

    var used_context: RollingHash = .{};
    const first = try chunkWith(allocator, single, used_context.strategy());
    defer allocator.free(first);
    used_context.hash = 0xffff;
    used_context.processed = 3;

    const resumed = try chunkWith(allocator, longer, used_context.strategy());
    defer allocator.free(resumed);

    try std.testing.expectEqual(expected.len, resumed.len);
    for (expected, resumed) |want, got| {
        try std.testing.expectEqualSlices(u8, want.data, got.data);
        try std.testing.expect(hashing.eql(want.hash, got.hash));
    }
    try std.testing.expectEqual(new_context.processed, used_context.processed);
}

test "initWith resets borrowed state before the first chunk" {
    var context: RollingHash = .{ .hash = 0xffff, .processed = 9 };
    var current = Chunker.initWith(context.strategy());
    defer current.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u64, 0), context.hash);
    try std.testing.expectEqual(@as(usize, 0), context.processed);
}

/// Never returns a boundary, so only the maximum size can force a cut
const NeverCuts = struct {
    starts: usize = 0,
    stale_starts: usize = 0,
    awaiting_reset: bool = true,

    fn strategy(self: *NeverCuts) Strategy {
        return .init(self);
    }

    pub fn reset(self: *NeverCuts) void {
        self.awaiting_reset = true;
    }

    pub fn next(self: *NeverCuts, previous: []const u8, input: []const u8) !?usize {
        _ = input;
        if (self.awaiting_reset) {
            if (previous.len != 0) self.stale_starts += 1;
            self.starts += 1;
            self.awaiting_reset = false;
        }
        return null;
    }
};

test "a strategy that never cuts still forces a cut at the maximum size" {
    const allocator = std.testing.allocator;
    const input = try allocator.alloc(u8, constants.max_chunk_size);
    defer allocator.free(input);
    fillRandom(input, 7);
    var never: NeverCuts = .{};

    const chunks = try chunkWith(allocator, input, never.strategy());
    defer allocator.free(chunks);
    try std.testing.expectEqual(@as(usize, 1), chunks.len);
    try std.testing.expectEqual(constants.max_chunk_size, chunks[0].data.len);
    try std.testing.expectEqualSlices(u8, input, chunks[0].data);

    try std.testing.expectEqual(@as(usize, 1), never.starts);
    try std.testing.expectEqual(@as(usize, 0), never.stale_starts);
}

test "a forced maximum-size cut resets the strategy for the following chunk" {
    const allocator = std.testing.allocator;
    const size = constants.max_chunk_size + 5;
    const input = try allocator.alloc(u8, size);
    defer allocator.free(input);
    fillRandom(input, 11);
    var never: NeverCuts = .{};

    const chunks = try chunkWith(allocator, input, never.strategy());
    defer allocator.free(chunks);
    try std.testing.expectEqual(@as(usize, 2), chunks.len);
    try std.testing.expectEqual(constants.max_chunk_size, chunks[0].data.len);
    try std.testing.expectEqual(@as(usize, 5), chunks[1].data.len);
    try std.testing.expectEqualSlices(u8, input[0..constants.max_chunk_size], chunks[0].data);
    try std.testing.expectEqualSlices(u8, input[constants.max_chunk_size..], chunks[1].data);
    try std.testing.expect(hashing.eql(
        chunks[1].hash,
        hashing.data(input[constants.max_chunk_size..]),
    ));

    try std.testing.expectEqual(@as(usize, 2), never.starts);
    try std.testing.expectEqual(@as(usize, 0), never.stale_starts);
}

test "fragmented input forces one maximum-size cut and flushes the tail once" {
    const allocator = std.testing.allocator;
    const size = constants.max_chunk_size + 5;
    const input = try allocator.alloc(u8, size);
    defer allocator.free(input);
    fillRandom(input, 19);
    var never: NeverCuts = .{};

    const first = input[0..constants.max_chunk_size];
    const last = input[constants.max_chunk_size..];
    try checkSteps(never.strategy(), input, 7, &.{
        .{ .data = first, .hash = hashing.data(first) },
        .{ .data = last, .hash = hashing.data(last) },
    });

    try std.testing.expectEqual(@as(usize, 2), never.starts);
    try std.testing.expectEqual(@as(usize, 0), never.stale_starts);
}

test "a reused context starts each file with a cleared strategy" {
    const allocator = std.testing.allocator;
    const size = constants.max_chunk_size + 5;
    const input = try allocator.alloc(u8, size);
    defer allocator.free(input);
    fillRandom(input, 17);
    var never: NeverCuts = .{};

    for (0..2) |_| {
        const chunks = try chunkWith(allocator, input, never.strategy());
        defer allocator.free(chunks);
        try std.testing.expectEqual(@as(usize, 2), chunks.len);
    }
    try std.testing.expectEqual(@as(usize, 4), never.starts);
    try std.testing.expectEqual(@as(usize, 0), never.stale_starts);
}

test "an exact multiple of the maximum size emits no trailing empty chunk" {
    const allocator = std.testing.allocator;
    const size = constants.max_chunk_size * 2;
    const input = try allocator.alloc(u8, size);
    defer allocator.free(input);
    fillRandom(input, 13);
    var never: NeverCuts = .{};

    const chunks = try chunkWith(allocator, input, never.strategy());
    defer allocator.free(chunks);
    try std.testing.expectEqual(@as(usize, 2), chunks.len);
    for (chunks) |chunk| try std.testing.expectEqual(constants.max_chunk_size, chunk.data.len);
    try std.testing.expectEqual(@as(usize, 2), never.starts);
    try std.testing.expectEqual(@as(usize, 0), never.stale_starts);

    try checkSteps(never.strategy(), input, constants.max_chunk_size, chunks);
    try std.testing.expectEqual(@as(usize, 0), never.stale_starts);
}

test "chunk strategies reject invalid boundaries and sizes" {
    const Invalid = struct {
        fn zero(_: *anyopaque, _: []const u8, _: []const u8) !?usize {
            return 0;
        }

        fn oversized(_: *anyopaque, _: []const u8, input: []const u8) !?usize {
            return input.len + 1;
        }
    };
    var context: u8 = 0;
    try std.testing.expectError(error.InvalidChunkBoundary, chunkWith(
        std.testing.allocator,
        "data",
        .{ .context = &context, .next_fn = Invalid.zero },
    ));
    try std.testing.expectError(error.InvalidChunkBoundary, chunkWith(
        std.testing.allocator,
        "data",
        .{ .context = &context, .next_fn = Invalid.oversized },
    ));
    try std.testing.expectError(error.InvalidChunkSize, Fixed.init(0));
    try std.testing.expectError(error.InvalidChunkSize, Fixed.init(constants.max_chunk_size + 1));
}

test "parallel chunks agree with scalar cuts and hashes across input fragments" {
    const allocator = std.testing.allocator;
    const bytes = try allocator.alloc(u8, 3 * block_size + 77);
    defer allocator.free(bytes);
    var rng = std.Random.DefaultPrng.init(96);
    rng.random().bytes(bytes);
    @memset(bytes[block_size - 77 .. 2 * block_size + 1], 0);
    var expected = Chunker.init();
    defer expected.deinit(allocator);
    var actual = Chunker.init();
    defer actual.deinit(allocator);
    var pos: usize = 0;
    var consumed: usize = 0;
    for ([_]usize{ 37, block_size + 503, bytes.len }) |end| {
        var it = Iterator{ .compute = .{ .io = std.testing.io }, .input = bytes[pos..end] };
        while (try it.next(&actual, allocator)) |found| {
            const next = try expected.next(allocator, bytes[consumed..], true);
            try std.testing.expectEqual(next.chunk.?.hash, found.hash);
            try std.testing.expectEqual(next.consumed, found.data.len);
            consumed += found.data.len;
        }
        pos = end;
    }
    const tail = try actual.finish(allocator);
    if (tail.chunk) |last| {
        try std.testing.expectEqual(hashing.data(bytes[consumed..]), last.hash);
        consumed += last.data.len;
    }
    try std.testing.expectEqual(bytes.len, consumed);
}

test "chunk comparisons cover short and unaligned inputs" {
    const a: [257]u8 = @splat(0);
    var b = a;
    for ([_]usize{ 1, 127, 128, 129, 255, 256, 257 }) |n| {
        try std.testing.expect(equalBytes(a[0..n], b[0..n]));
        try std.testing.expect(!equalBytes(a[0..n], b[1..n]));
        for (b[0..n]) |*byte| {
            byte.* = 1;
            try std.testing.expect(!equalBytes(a[0..n], b[0..n]));
            byte.* = 0;
        }
    }
}

test "inline reuse stops at a changed byte and leaves an incomplete tail" {
    const a = std.testing.allocator;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 3 * n + 37);
    defer a.free(data);
    @memset(data, 0);
    data[3 * n - 1] = 1;

    var it = Iterator{ .compute = .{ .io = std.testing.io, .lanes = 1 }, .input = data };
    const first = it.nextBorrowed().?;
    try std.testing.expectEqual(1, it.ready.len);
    const copy = it.nextBorrowed().?;
    try std.testing.expectEqual(first.hash, copy.hash);
    try std.testing.expectEqual(data[n..].ptr, copy.data.ptr);
    try std.testing.expectEqual(hashing.data(data[2 * n .. 3 * n]), it.nextBorrowed().?.hash);
    try std.testing.expect(it.nextBorrowed() == null);
    try std.testing.expectEqualSlices(u8, data[3 * n ..], it.input);
}

test "only canonical chunks are reused across fragments" {
    const a = std.testing.allocator;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 3 * n);
    defer a.free(data);
    @memset(data, 0);

    var c = Chunker.init();
    defer c.deinit(a);
    _ = try c.next(a, data[0..17], false);
    var it = Iterator{ .compute = null, .input = data[17..] };
    const first = (try it.next(&c, a)).?;
    try std.testing.expect(!it.from_input);
    try std.testing.expectEqual(2, it.ready.len);
    for (1..3) |i| {
        const copy = (try it.next(&c, a)).?;
        try std.testing.expect(it.from_input);
        try std.testing.expectEqual(data[i * n ..].ptr, copy.data.ptr);
        try std.testing.expectEqual(first.hash, copy.hash);
    }
    try std.testing.expect((try c.finish(a)).chunk == null);

    var never: NeverCuts = .{};
    var custom = Chunker.initWith(never.strategy());
    defer custom.deinit(a);
    it = .{ .compute = null, .input = data };
    while (try it.next(&custom, a)) |_| {}
    try std.testing.expectEqual(3, never.starts);
}

test "periodic batches check every byte before reusing a chunk hash" {
    const a = std.testing.allocator;
    const data = try a.alloc(u8, block_size - 1);
    defer a.free(data);
    @memset(data, 'a');
    for ([_]bool{ false, true }) |edit| {
        if (edit) data[data.len - 1 - constants.max_chunk_size] ^= 1;
        var batch: Batch = undefined;
        const chunks = batch.collect(.{ .io = std.testing.io }, data);
        var scalar = Chunker.init();
        defer scalar.deinit(a);
        var rest: []const u8 = data;
        try std.testing.expect(chunks.len > 1);
        for (chunks) |chunk| {
            const expected = try scalar.next(a, rest, false);
            try std.testing.expectEqual(expected.chunk.?.hash, chunk.hash);
            try std.testing.expectEqual(expected.consumed, chunk.data.len);
            rest = rest[expected.consumed..];
        }
    }
}

test "frame boundary check agrees with the first canonical cut" {
    const a = std.testing.allocator;
    const data = try a.alloc(u8, 3 * constants.max_chunk_size);
    defer a.free(data);
    for (0..4) |seed| {
        fillRandom(data, seed);
        if (seed == 1) @memset(data, 0);
        if (seed == 2) @memset(data[4096..64000], 0xaa);
        for (0..16) |shift| {
            const buf = data[shift * 711 ..][0..constants.max_chunk_size];
            var c = Chunker.init();
            const cut = c.findDefault(buf).?;
            for ([_]usize{ constants.min_chunk_size - 1, constants.min_chunk_size, cut - 1, cut, cut + 1, constants.max_chunk_size }) |n| {
                const frame = data[shift * 711 ..][0..n];
                try std.testing.expectEqual(n == cut, isCompleteChunk(frame));
            }
        }
        const chunks = try chunkBuffer(a, data);
        defer a.free(chunks);
        if (chunks.len >= 2 and chunks[0].data.len + chunks[1].data.len <= constants.max_chunk_size)
            try std.testing.expect(!isCompleteChunk(data[0 .. chunks[0].data.len + chunks[1].data.len]));
    }
}

test "dense batches leave unreturned chunks for the next pass" {
    const a = std.testing.allocator;
    const step = 16 * 1024;
    const data = try a.alloc(u8, 320 * step);
    defer a.free(data);
    // Keep the 64-byte suffix of the first canonical cut from the fixture above.
    fillRandom(data[0..84493], 0);
    @memcpy(data[step - 64 .. step], data[84493 - 64 .. 84493]);
    for (1..320) |i| @memcpy(data[i * step ..][0..step], data[0..step]);
    try std.testing.expect(isCompleteChunk(data[0..step]));
    var batch: Batch = undefined;
    for (0..2) |_| {
        var rest: []const u8 = data;
        while (rest.len > 0) {
            const chunks = batch.collectMore(.{ .io = std.testing.io }, rest);
            try std.testing.expectEqual(@min(rest.len / step, batch.chunks.len), chunks.len);
            for (chunks) |chunk| {
                try std.testing.expectEqual(step, chunk.data.len);
                try std.testing.expectEqual(hashing.data(rest[0..step]), chunk.hash);
                rest = rest[step..];
            }
        }
        data[0] ^= 1; // Exercise the non-periodic path too.
    }
}
