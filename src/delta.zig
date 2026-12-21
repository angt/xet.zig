//! Plans local copies and remote fetches for a file with known chunk hashes.

const module = @This();
const std = @import("std");
const constants = @import("constants.zig");
const hashing = @import("hash.zig");
const recon = @import("recon.zig");

/// A chunk the caller still has to produce
pub const TargetChunk = struct {
    /// Position of the chunk in the file
    index: usize,
    /// Byte offset of the chunk in the file
    offset: u64,
    /// Expected hash of the chunk
    hash: hashing.Hash,
    /// Expected size of the chunk
    size: u32,
};

/// A caller-defined handle to local data. The cursor transfers matching handles to
/// copy operations, which release them on deinitialization.
pub const BaseMatch = struct {
    /// Matcher state for this match
    context: *anyopaque,
    /// Releases whatever the match holds
    release_fn: ?*const fn (context: *anyopaque) void = null,

    /// Releases the match and leaves the value undefined
    pub fn release(self: *BaseMatch) void {
        if (self.release_fn) |release_fn| release_fn(self.context);
        self.* = undefined;
    }
};

/// Matches target chunks against an existing source. Return null for a miss.
pub const Base = struct {
    /// Caller state passed to `match_fn`
    context: *anyopaque,
    /// Returns a match for `target`, or null when the chunk must be fetched
    match_fn: *const fn (context: *anyopaque, target: TargetChunk) anyerror!?BaseMatch,

    /// Returns a match for `target`, or null when the chunk must be fetched
    pub fn match(self: Base, target: TargetChunk) !?BaseMatch {
        return self.match_fn(self.context, target);
    }
};

/// Owns a base match until `Operation.deinit`. The caller reads the match and passes
/// the bytes to `write`.
pub const Copy = struct {
    /// The chunk this operation produces
    target: TargetChunk,
    /// The base chunk this operation reads
    source: BaseMatch,

    /// Checks the size and chunk hash before writing `bytes` to `sink`. A mismatch
    /// returns `error.SizeMismatch` or `error.HashMismatch`.
    pub fn write(self: Copy, bytes: []const u8, sink: *std.Io.Writer) !void {
        if (bytes.len != self.target.size) return error.SizeMismatch;
        if (!hashing.eql(hashing.data(bytes), self.target.hash)) return error.HashMismatch;
        try sink.writeAll(bytes);
    }
};

/// Fetches one run of chunks. The term and location are copied, but the expected
/// chunks and URL bytes must remain valid through the read.
pub const Fetch = struct {
    /// Byte offset of the run in the file
    offset: u64,
    /// Chunks this run must produce
    expected_chunks: []const recon.ExpectedChunk,
    /// The single term this run reads
    terms: [1]recon.Term,
    /// Where the term can be read from
    locations: [1]recon.Location,

    /// Replaces the location after an asynchronous metadata lookup.
    /// The location must cover the term and its URL must outlive the read.
    pub fn useLocation(self: *Fetch, location: recon.Location) !void {
        try recon.checkLocation(&.{location}, self.terms[0]);
        self.locations[0] = location;
    }

    /// Decodes a run and checks each chunk against its expected hash. The caller
    /// flushes `sink` and discards partial output on error.
    pub fn write(
        self: *Fetch,
        allocator: std.mem.Allocator,
        opener: recon.Opener,
        sink: *std.Io.Writer,
    ) !u64 {
        const target = self.plan();
        return recon.consumeVerified(allocator, &target, opener, self.expected_chunks, sink);
    }

    /// Returns a borrowed plan valid while the fetch and its target metadata remain
    /// alive.
    pub fn plan(self: *Fetch) recon.Plan {
        return .{
            .terms = &self.terms,
            .locations = &self.locations,
        };
    }
};

/// One step of a download program
pub const Operation = union(enum) {
    /// Produce a chunk from a base match
    copy: Copy,
    /// Produce a run from an object
    fetch: Fetch,

    /// Releases everything the operation owns
    pub fn deinit(self: *Operation) void {
        switch (self.*) {
            .copy => |*copy| copy.source.release(),
            .fetch => {},
        }
        self.* = undefined;
    }
};

/// A complete download program for one file.
/// Borrows target metadata and owns every base match the operations hold.
pub const Program = struct {
    /// Expected size of the file
    size: u64,
    /// Steps in file order
    operations: []Operation,

    /// Releases the operations and the list that holds them
    pub fn deinit(self: *Program, allocator: std.mem.Allocator) void {
        for (self.operations) |*operation| operation.deinit();
        allocator.free(self.operations);
        self.* = undefined;
    }
};

/// Produces owned operations one at a time, without collecting the whole plan
pub const Cursor = struct {
    /// One step of this program
    pub const Operation = module.Operation;
    /// Finder of existing chunks
    pub const Base = module.Base;
    /// One chunk found by a base
    pub const BaseMatch = module.BaseMatch;
    /// A chunk the caller still has to produce
    pub const TargetChunk = module.TargetChunk;
    /// What to read for one file and where to read it
    pub const Plan = recon.Plan;
    pub const OwnedPlan = recon.OwnedPlan;
    /// The size and hash a decoded chunk must have
    pub const ExpectedChunk = recon.ExpectedChunk;
    /// One range of chunks inside one Xorb
    pub const Term = recon.Term;
    /// Maps target terms to candidate byte offsets in a previous file.
    pub const reuseOffsets = recon.reuseOffsets;
    /// Where one Xorb range can be read from
    pub const Location = recon.Location;
    /// Opens readers for transport requests
    pub const Opener = recon.Opener;
    /// One object read
    pub const Request = recon.Request;
    /// Frame table of one Xorb
    pub const Frames = @import("xorb.zig").Frames;

    /// Optionally overrides the location for each run missing from the base. Returning
    /// null selects a location from the plan. Keep the URL valid until the fetch
    /// finishes.
    pub const Resolver = struct {
        /// Caller state passed to `locate_fn`
        context: *anyopaque,
        /// Returns a location for `term`, or null to use the plan locations
        locate_fn: *const fn (context: *anyopaque, term: Term) anyerror!?Location,
    };

    /// The plan this cursor walks
    target: *const recon.Plan,
    /// Chunks the file must contain
    expected_chunks: []const recon.ExpectedChunk,
    /// Source of base matches, or null to fetch every chunk
    base: ?module.Base,
    /// Optional override for the location of each fetch.
    resolver: ?Resolver = null,
    size: u64,
    /// Index of the next chunk to produce
    next_chunk: usize = 0,
    /// Byte offset of the next chunk
    file_offset: u64 = 0,
    /// Index of the term that holds the next chunk
    term_index: usize = 0,
    /// Index of the first chunk of that term
    term_first_chunk: usize = 0,
    /// Match found past a fetched run, kept for the next call
    lookahead: ?Lookahead = null,
    /// Ranks the plan locations for repeated terms
    locator: recon.Locator,

    const Lookahead = struct {
        chunk: module.TargetChunk,
        match: ?module.BaseMatch,
    };

    /// Validates a whole-file plan against the expected chunks. Keep the plan and
    /// nodes alive through the last issued fetch.
    pub fn init(
        allocator: std.mem.Allocator,
        target: *const recon.Plan,
        expected_chunks: []const recon.ExpectedChunk,
        base: ?module.Base,
    ) !Cursor {
        if (target.offset_into_first_range != 0 or target.output_length != null)
            return error.UnsupportedRange;
        return .{
            .target = target,
            .expected_chunks = expected_chunks,
            .base = base,
            .size = try validateTarget(target, expected_chunks),
            .locator = recon.Locator.init(allocator, target.locations),
        };
    }

    /// Releases the locator and any unissued match. The caller owns operations already
    /// returned by `next`.
    pub fn deinit(self: *Cursor) void {
        self.releaseLookahead();
        self.locator.deinit();
        self.* = undefined;
    }

    /// Returns an owned operation in file order or null at EOF. Call `op.deinit()`
    /// after use. A matcher error leaves the current position retryable.
    pub fn next(self: *Cursor) !?module.Operation {
        if (self.lookahead == null) {
            if (self.next_chunk == self.expected_chunks.len) return null;
            const match = try self.matchAt(self.next_chunk, self.file_offset);
            self.lookahead = .{
                .chunk = self.chunkAt(self.next_chunk, self.file_offset),
                .match = match,
            };
        }
        const found = self.lookahead.?;
        if (found.match) |match| {
            self.lookahead = null;
            self.advance();
            return .{ .copy = .{ .target = found.chunk, .source = match } };
        }

        const first = self.next_chunk;
        const first_term = self.termAt(first);
        const start_range = first_term.term.range.start + @as(
            u32,
            @intCast(first - first_term.first_chunk),
        );
        var end = first;
        var offset = self.file_offset;
        var size: u64 = 0;
        var pending: ?Lookahead = null;
        errdefer if (pending) |*lookahead| if (lookahead.match) |*match| match.release();
        while (end != first_term.first_chunk + first_term.count) {
            size += self.expected_chunks[end].size;
            offset += self.expected_chunks[end].size;
            end += 1;
            if (end == first_term.first_chunk + first_term.count) break;
            const match = try self.matchAt(end, offset);
            if (match != null) {
                pending = .{ .chunk = self.chunkAt(end, offset), .match = match };
                break;
            }
        }
        const term = recon.Term{
            .hash = first_term.term.hash,
            .unpacked_length = @intCast(size),
            .range = .{
                .start = start_range,
                .end = start_range + @as(u32, @intCast(end - first)),
            },
        };
        const location = try self.locate(term);
        self.next_chunk = end;
        self.file_offset = offset;
        self.lookahead = pending;
        return .{ .fetch = .{
            .offset = found.chunk.offset,
            .expected_chunks = self.expected_chunks[first..end],
            .terms = .{term},
            .locations = .{location},
        } };
    }

    fn locate(self: *Cursor, term: Term) !Location {
        if (self.resolver) |resolver| {
            if (try resolver.locate_fn(resolver.context, term)) |location| {
                try recon.checkLocation(&.{location}, term);
                return location;
            }
        }
        return try self.locator.find(term) orelse error.MissingLocation;
    }

    const TermAt = struct {
        term: recon.Term,
        first_chunk: usize,
        count: usize,
    };

    fn termAt(self: *Cursor, chunk_index: usize) TermAt {
        while (self.term_index < self.target.terms.len) {
            const term = self.target.terms[self.term_index];
            const count: usize = term.range.end - term.range.start;
            if (chunk_index < self.term_first_chunk + count)
                return .{ .term = term, .first_chunk = self.term_first_chunk, .count = count };
            self.term_index += 1;
            self.term_first_chunk += count;
        }
        unreachable;
    }

    fn chunkAt(self: *const Cursor, index: usize, offset: u64) module.TargetChunk {
        const expected = self.expected_chunks[index];
        return .{ .index = index, .offset = offset, .hash = expected.hash, .size = @intCast(expected.size) };
    }

    fn matchAt(self: *const Cursor, index: usize, offset: u64) !?module.BaseMatch {
        const base = self.base orelse return null;
        return base.match(self.chunkAt(index, offset));
    }

    fn advance(self: *Cursor) void {
        self.file_offset += self.expected_chunks[self.next_chunk].size;
        self.next_chunk += 1;
    }

    fn releaseLookahead(self: *Cursor) void {
        if (self.lookahead) |*lookahead| if (lookahead.match) |*match| match.release();
        self.lookahead = null;
    }
};

/// Collects every operation of one file into a program
pub fn plan(
    allocator: std.mem.Allocator,
    target: *const recon.Plan,
    expected_chunks: []const recon.ExpectedChunk,
    base: ?Base,
) !Program {
    var cursor = try Cursor.init(allocator, target, expected_chunks, base);
    defer cursor.deinit();
    var operations: std.ArrayList(Operation) = .empty;
    errdefer {
        for (operations.items) |*operation| operation.deinit();
        operations.deinit(allocator);
    }
    while (try cursor.next()) |operation_value| {
        var operation = operation_value;
        errdefer operation.deinit();
        try operations.append(allocator, operation);
    }
    return .{ .size = cursor.size, .operations = try operations.toOwnedSlice(allocator) };
}

/// Checks that the plan describes `expected_chunks` and returns the file size.
/// Returns `error.SizeMismatch`, `error.InvalidRange` or `error.HashMismatch`
/// when the plan and the chunks disagree.
pub fn validateTarget(
    target: *const recon.Plan,
    expected_chunks: []const recon.ExpectedChunk,
) !u64 {
    var nodes: hashing.Aggregator = .{};
    var next: usize = 0;
    var total: u64 = 0;
    for (target.terms) |term| {
        if (term.range.start >= term.range.end) return error.InvalidRange;
        const count: usize = term.range.end - term.range.start;
        if (count > expected_chunks.len -| next) return error.SizeMismatch;
        var term_size: u64 = 0;
        for (expected_chunks[next..][0..count]) |chunk| {
            if (chunk.size == 0 or chunk.size > constants.max_chunk_size)
                return error.InvalidChunkSize;
            term_size = std.math.add(u64, term_size, chunk.size) catch return error.InvalidSize;
            total = std.math.add(u64, total, chunk.size) catch return error.InvalidSize;
            if (target.file_hash != null) try nodes.add(chunk);
        }
        if (term_size != term.unpacked_length) return error.SizeMismatch;
        next += count;
    }
    if (next != expected_chunks.len) return error.SizeMismatch;
    if (target.file_hash) |expected_hash| {
        if (!hashing.eql(expected_hash, try nodes.fileHash())) return error.HashMismatch;
    }
    return total;
}
