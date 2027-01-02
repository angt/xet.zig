//! Map ordered, half-open Xorb chunk ranges to object locations. Byte
//! ranges on the wire include both endpoints. A plan describes work and
//! a manifest also supplies the expected identity of every chunk.

const std = @import("std");
const metrics = @import("stats.zig");
const chunker = @import("chunker.zig");
const constants = @import("constants.zig");
const hashing = @import("hash.zig");
const verify = @import("verify.zig");
const stream = @import("stream.zig");
const xorb = @import("xorb.zig");
const shard = @import("shard.zig");

/// A half-open range of chunk indices within one Xorb.
pub const Range = struct {
    /// First chunk index of the range
    start: u32,
    /// Chunk index after the last one
    end: u32,
};

/// One range of chunks inside one Xorb
pub const Term = struct {
    /// Hash of the Xorb that holds the chunks
    hash: hashing.Hash,
    /// Total decoded byte count for all chunks in the range.
    unpacked_length: u32,
    /// Chunks this term selects
    range: Range,

    pub fn fits(term: Term, limit: usize) bool {
        return term.unpacked_length <= limit and term.range.end - term.range.start <= constants.max_xorb_chunks;
    }
};

/// Yields verified runs in local file order. Prefer matches at the old
/// distance from either end, then search the gaps for moved Xorbs.
pub const XorbMatches = struct {
    terms: []const Term,
    nodes: []const hashing.Node,
    delta: i128,
    old: Cursor = .{},
    used: Cursor = .{},
    pending: ?Match = null,
    hint: usize = 0,
    budget: usize,
    front: Cursor = .{},
    back: Cursor = .{},
    source: ?struct { io: std.Io, file: std.Io.File } = null,

    const Match = struct { term: Term, start: usize, end: usize, offset: u64 };

    fn whole(term: Term) bool {
        return term.range.start == 0 and term.range.end > 0 and term.range.end <= constants.max_xorb_chunks;
    }

    const Cursor = struct {
        pos: u64 = 0,
        index: usize = 0,

        fn seek(c: *Cursor, nodes: []const hashing.Node, offset: u64) void {
            while (c.index < nodes.len and c.pos < offset) : (c.index += 1)
                c.pos += nodes[c.index].size;
        }

        fn find(c: *Cursor, a: std.mem.Allocator, nodes: []const hashing.Node, offset: u64, term: Term, used: usize) !?Match {
            c.seek(nodes, offset);
            if (c.pos != offset or c.index < used or term.range.end > nodes.len - c.index) return null;
            const end = c.index + term.range.end;
            const run = nodes[c.index..end];
            var size: u64 = 0;
            for (run) |node| size += node.size;
            if (size != term.unpacked_length or !hashing.eql(try hashing.xorb(a, run), term.hash)) return null;
            return .{ .term = term, .start = c.index, .end = end, .offset = offset };
        }
    };

    pub fn init(terms: []const Term, nodes: []const hashing.Node) !XorbMatches {
        var old: u64 = 0;
        for (terms) |term| old = std.math.add(u64, old, term.unpacked_length) catch return error.InvalidSize;
        var size: u64 = 0;
        for (nodes) |node| {
            if (node.size == 0 or node.size > constants.max_chunk_size) return error.InvalidChunkSize;
            size = std.math.add(u64, size, node.size) catch return error.FileTooLarge;
        }
        return .{
            .terms = terms,
            .nodes = nodes,
            .delta = @as(i128, size) - old,
            .budget = nodes.len *| 32,
        };
    }

    // Test alternate interior edges, including the last, so every term
    // touches a tested edge. A possible cut only requests the normal scan.
    pub fn possible(terms: []const Term, io: std.Io, file: std.Io.File, size: u64, buf: []u8) !bool {
        std.debug.assert(buf.len >= constants.max_chunk_size);
        if (terms.len < 2 or terms.len > size / (constants.target_xorb_size / 2)) return true;
        var old: u64 = 0;
        for (terms) |term| old = std.math.add(u64, old, term.unpacked_length) catch return true;
        var pos: u64 = 0;
        for (terms[0 .. terms.len - 1], 0..) |term, i| {
            pos += term.unpacked_length;
            if (i % 2 != 0 and i + 2 != terms.len) continue;
            if (pos == size or (pos < size and try boundary(io, file, pos, buf))) return true;
            const tail = old - pos;
            if (size != old and tail <= size and try boundary(io, file, size - tail, buf)) return true;
        }
        return false;
    }

    fn boundary(io: std.Io, file: std.Io.File, offset: u64, buf: []u8) !bool {
        var end = offset;
        for (0..4) |_| {
            if (end == 0) return true;
            if (end < constants.min_chunk_size) return false;
            const bytes = buf[0..@min(end, constants.max_chunk_size)];
            const n = file.readPositionalAll(io, bytes, end - bytes.len) catch |err| switch (err) {
                error.Canceled, error.SystemResources => return err,
                else => return true,
            };
            if (n != bytes.len) return true;
            // A minimum-length suffix tests only the natural cut at its end.
            // A forced cut also needs a boundary one maximum chunk earlier.
            if (chunker.isCompleteChunk(bytes[bytes.len - constants.min_chunk_size ..])) return true;
            if (bytes.len != constants.max_chunk_size or !chunker.isCompleteChunk(bytes)) return false;
            end -= bytes.len;
        }
        return true;
    }

    // A prepend can put the old start inside a new chunk. Rechunk just
    // enough to meet the scan, then verify the entire Xorb before reusing its tail.
    fn afterPrepend(m: *const XorbMatches, a: std.mem.Allocator, term: Term, offset: u64) !?Match {
        const source = m.source orelse return null;
        var start = m.back;
        if (start.pos == offset or term.range.end < 2) return null;
        var end = start;
        end.seek(m.nodes, offset + term.unpacked_length);
        if (end.pos != offset + term.unpacked_length or end.index == start.index) return null;

        // Bound speculative reads even if the two streams never resynchronize.
        const limit = 4;
        if (term.range.end > end.index - start.index + limit) return null;
        const buf = try a.alloc(u8, @min(term.unpacked_length, constants.max_chunk_size));
        defer a.free(buf);
        var chunks = chunker.Chunker.init();
        defer chunks.deinit(a);
        var tree: hashing.Aggregator = .{};
        for (0..limit) |_| {
            const bytes = buf[0..@min(buf.len, term.unpacked_length - tree.size)];
            const n = source.file.readPositionalAll(source.io, bytes, offset + tree.size) catch |err| switch (err) {
                error.Canceled, error.SystemResources => return err,
                else => return null,
            };
            if (n != bytes.len) return null;
            const chunk = (try chunks.next(a, bytes, true)).chunk orelse return null;
            try tree.add(chunk.node());
            start.seek(m.nodes, offset + tree.size);
            if (start.index >= end.index) return null;
            if (start.pos == offset + tree.size) break;
        } else return null;

        const tail = m.nodes[start.index..end.index];
        if (tree.leaves + tail.len != term.range.end) return null;
        var rest = term;
        rest.range.start = @intCast(tree.leaves);
        rest.unpacked_length -= @intCast(tree.size);
        for (tail) |node| try tree.add(node);
        if (!hashing.eql(try tree.root(), term.hash)) return null;
        return .{ .term = rest, .start = start.index, .end = end.index, .offset = start.pos };
    }

    // A changed neighbor can move the first canonical cut into an
    // otherwise intact Xorb. afterPrepend verifies the entire root, so a
    // download can copy the original bytes from the proposed start.
    fn recover(m: *XorbMatches, a: std.mem.Allocator, term: Term, pos: u64) !bool {
        if (!whole(term)) return false;
        m.back.seek(m.nodes, pos);
        if (m.back.pos <= pos) return false;
        return try m.afterPrepend(a, term, pos) != null;
    }

    fn aligned(m: *XorbMatches, a: std.mem.Allocator) !?Match {
        while (m.old.index < m.terms.len) {
            const term = m.terms[m.old.index];
            m.old.index += 1;
            const pos = m.old.pos;
            m.old.pos += term.unpacked_length;
            if (!whole(term)) continue;
            if (try m.front.find(a, m.nodes, pos, term, m.used.index)) |hit| return hit;
            if (m.delta == 0) continue;
            const shifted = std.math.cast(u64, pos + m.delta) orelse continue;
            if (try m.back.find(a, m.nodes, shifted, term, m.used.index)) |hit| return hit;
            if (pos == 0) {
                if (try m.afterPrepend(a, term, shifted)) |hit| return hit;
            }
        }
        return null;
    }

    // Slide exactly one Xorb's worth of chunks. Only a matching decoded
    // length warrants a Merkle root. Charge both operations to the same
    // budget so repeated lengths cannot cause quadratic hashing.
    fn slide(m: *XorbMatches, a: std.mem.Allocator, term: Term, gap: []const hashing.Node) !?Match {
        const n = term.range.end;
        if (!whole(term) or n > gap.len) return null;
        var size: u64 = 0;
        var offset = m.used.pos;
        var budget = m.budget;
        defer m.budget = budget;
        for (gap, 1..) |node, i| {
            if (budget == 0) break;
            budget -= 1;
            size += node.size;
            if (i < n) continue;
            const run = gap[i - n .. i];
            if (size == term.unpacked_length and budget >= 4 * n) {
                budget -= 4 * n;
                if (hashing.eql(try hashing.xorb(a, run), term.hash)) {
                    const start = m.used.index + (i - n);
                    return .{ .term = term, .start = start, .end = start + n, .offset = offset };
                }
            }
            size -= run[0].size;
            offset += run[0].size;
        }
        return null;
    }

    // Try nearby terms first, including the previous neighbor for moves
    // in reverse order. A hit leaves only the gap before it to search.
    fn relocated(m: *XorbMatches, a: std.mem.Allocator, end: usize) !?Match {
        var gap = m.nodes[m.used.index..end];
        for ([_]usize{ 6, std.math.maxInt(usize) }) |span| {
            if (m.budget == 0) break;
            var best: ?Match = null;
            var index = (m.hint + m.terms.len -| 2) % m.terms.len;
            for (0..@min(span, m.terms.len)) |_| {
                if (m.budget == 0) break;
                m.budget -= 1;
                const term = m.terms[index];
                index = if (index + 1 == m.terms.len) 0 else index + 1;
                const window = gap[0..@min(gap.len, term.range.end *| span)];
                const hit = try m.slide(a, term, window) orelse continue;
                m.hint = index;
                if (hit.start == m.used.index) return hit;
                best = hit;
                gap = gap[0 .. hit.start - m.used.index];
            }
            if (best) |hit| return hit;
        }

        // With no budget left, only try the next term at this exact
        // position. A miss ends the gap, so these checks are disjoint.
        if (m.budget != 0 or m.hint == m.terms.len) return null;
        const term = m.terms[m.hint];
        if (!whole(term)) return null;
        const hit = try m.used.find(a, m.nodes[0..end], m.used.pos, term, m.used.index) orelse return null;
        m.hint += 1;
        return hit;
    }

    pub fn next(m: *XorbMatches, a: std.mem.Allocator) !?Match {
        if (m.pending == null) m.pending = try m.aligned(a);
        const end = if (m.pending) |hit| hit.start else m.nodes.len;
        const moved = if (end > m.used.index and m.terms.len > 0) try m.relocated(a, end) else null;
        const hit = moved orelse m.pending orelse return null;
        if (moved == null) {
            m.pending = null;
            m.hint = m.old.index;
        }
        m.used = .{ .index = hit.end, .pos = hit.offset + hit.term.unpacked_length };
        return hit;
    }
};

pub fn setOffset(a: std.mem.Allocator, offsets: *?[]?u64, len: usize, i: usize, pos: u64) !void {
    if (offsets.* == null) {
        offsets.* = try a.alloc(?u64, len);
        @memset(offsets.*.?, null);
    }
    offsets.*.?[i] = pos;
}

// Supplement an old plan (if any) with complete Xorbs identified by a local scan.
// The matcher visits each occurrence in source order. One hit can serve many terms.
pub fn reuseScanned(
    a: std.mem.Allocator,
    io: std.Io,
    file: std.Io.File,
    nodes: []const hashing.Node,
    terms: []const Term,
    offsets: *?[]?u64,
) !void {
    var m = try XorbMatches.init(terms, nodes);
    var hits: hashing.Map(u64) = .empty;
    defer hits.deinit(a);
    var first: ?u64 = null;
    while (try m.next(a)) |hit| {
        if (first == null) first = hit.offset;
        try hits.put(a, hit.term.hash, hit.offset);
    }
    m.source = .{ .io = io, .file = file };
    m.back = .{};
    var pos: u64 = 0;
    for (terms, 0..) |term, i| {
        defer pos += term.unpacked_length;
        if (term.range.start != 0 or (offsets.* != null and offsets.*.?[i] != null)) continue;
        const start = hits.get(term.hash) orelse blk: {
            // A prepended header can shift the first run right up to the
            // first known match, even if later runs are missing.
            if (i == 0) {
                const shift = if (first) |end| end -| term.unpacked_length else std.math.cast(u64, m.delta) orelse 0;
                defer m.back = .{};
                if (shift != 0 and try m.recover(a, term, shift)) break :blk shift;
            }
            if (!try m.recover(a, term, pos)) continue;
            break :blk pos;
        };
        try setOffset(a, offsets, terms.len, i, start);
    }
}

// Borrow the terms and reuse one index for both ends of a range.
const Edge = enum {
    start,
    end,

    fn chunk(edge: Edge, t: *const Term) u32 {
        return if (edge == .start) t.range.start else t.range.end;
    }

    pub fn hash(edge: Edge, t: *const Term) u64 {
        return std.hash.Wyhash.hash(edge.chunk(t), &t.hash);
    }

    pub fn eql(edge: Edge, a: *const Term, b: *const Term) bool {
        return edge.chunk(a) == edge.chunk(b) and hashing.eql(a.hash, b.hash);
    }
};

/// Finds whole terms, prefixes and suffixes backed by the same Xorb chunks.
/// Offsets are relative to the first byte of `old`. Free the returned slice
/// with `a`. A null entry needs a fetch. Returns null when nothing matches.
/// These are unverified hints. Always verify the reconstructed file.
pub fn reuseOffsets(a: std.mem.Allocator, old: []const Term, target: []const Term) !?[]?u64 {
    // A base with the target ID can be read in order, even with repeated terms.
    if (old.len != 0 and old.ptr == target.ptr and old.len == target.len) {
        const offsets = try a.alloc(?u64, target.len);
        errdefer a.free(offsets);
        var pos: u64 = 0;
        for (old, offsets) |term, *offset| {
            try validateTermRange(term);
            offset.* = pos;
            pos = std.math.add(u64, pos, term.unpacked_length) catch return error.InvalidSize;
        }
        return offsets;
    }
    var offsets: ?[]?u64 = null;
    errdefer if (offsets) |items| a.free(items);
    var index: std.HashMapUnmanaged(*const Term, u64, Edge, std.hash_map.default_max_load_percentage) = .empty;
    defer index.deinit(a);
    var missing = target.len;
    for ([_]Edge{ .start, .end }) |edge| {
        index.clearRetainingCapacity();
        var pos: u64 = 0;
        for (old) |*term| {
            const count = try termChunkCount(term.*);
            const entry = try index.getOrPutContext(a, term, edge);
            // Keep the longest span at this edge, preferring the first on ties.
            const prev = entry.key_ptr.*;
            if (!entry.found_existing or count > prev.range.end - prev.range.start) {
                entry.key_ptr.* = term;
                entry.value_ptr.* = pos;
            }
            pos = std.math.add(u64, pos, term.unpacked_length) catch return error.InvalidSize;
        }
        for (target, 0..) |*term, i| {
            if (offsets != null and offsets.?[i] != null) continue;
            const count = try termChunkCount(term.*);
            const entry = index.getEntryContext(term, edge) orelse continue;
            const span = entry.key_ptr.*;
            const n = span.range.end - span.range.start;
            if (count > n or term.unpacked_length > span.unpacked_length) continue;
            if ((count == n) != (term.unpacked_length == span.unpacked_length)) continue;
            const delta = if (edge == .end) span.unpacked_length - term.unpacked_length else 0;
            try setOffset(a, &offsets, target.len, i, entry.value_ptr.* + delta);
            missing -= 1;
        }
        if (missing == 0) break;
    }
    return offsets;
}

/// An inclusive byte range inside one object
pub const ByteRange = stream.ByteRange;

/// Where one Xorb range can be read from
pub const Location = struct {
    /// Hash of the object the URL serves
    hash: hashing.Hash,
    /// Chunk range the object is known to hold
    range: Range,
    /// URL that serves the object
    url: []const u8,
    /// Byte range to request, or null for the complete object
    byte_range: ?ByteRange,
};

// Consecutive ranges of a grant borrow the same slice. Compare identity,
// not the text of potentially long signed URLs.
fn endsGrant(locations: []const Location, i: usize) bool {
    return i + 1 == locations.len or !std.meta.eql(locations[i].url, locations[i + 1].url);
}

/// Detach the URL slices in place, retaining one copy per grant.
pub fn copyUrls(a: std.mem.Allocator, locations: []Location) ![]u8 {
    var size: usize = 0;
    for (locations, 0..) |loc, i| {
        if (endsGrant(locations, i)) size = std.math.add(usize, size, loc.url.len) catch return error.OutOfMemory;
    }
    const urls = try a.alloc(u8, size);
    var rest = urls;
    for (locations, 0..) |*loc, i| {
        const url = rest[0..loc.url.len];
        if (endsGrant(locations, i)) {
            @memcpy(url, loc.url);
            rest = rest[url.len..];
        }
        loc.url = url;
    }
    return urls;
}

/// The slices in plan borrow this storage. Release once after the last reader.
pub const OwnedPlan = struct {
    plan: Plan,
    urls: []u8 = &.{},

    /// Free copied terms, locations and URLs. All borrowed plan slices expire.
    pub fn deinit(self: *OwnedPlan, a: std.mem.Allocator) void {
        a.free(self.urls);
        a.free(self.plan.locations);
        a.free(self.plan.terms);
        self.* = undefined;
    }
};

/// A borrowed description of a reconstruction. The caller owns the slices.
pub const Plan = struct {
    /// Ranges to decode in file order.
    terms: []const Term,
    /// Available sources for the ranges.
    locations: []const Location,
    /// Logical bytes to skip before producing output.
    offset_into_first_range: u64 = 0,
    /// Null requests the rest of the plan.
    output_length: ?u64 = null,
    /// Trusted file ID for whole-file verification.
    file_hash: ?hashing.Hash = null,

    /// Self-contained filter for a canonical donor. It survives the plan.
    /// Use rejects only to exclude candidates and verify the full ID before reuse.
    pub const Sample = struct {
        offset: u64,
        len: usize,
        check: union(enum) { boundary, chunk: hashing.Hash, file: hashing.Hash },

        /// Pass bytes read at offset. A short read is inconclusive. Only true
        /// rules out this candidate. Verify every survivor against the file ID.
        pub fn rejects(self: *const Sample, bytes: []const u8) bool {
            if (bytes.len != self.len) return false;
            return !switch (self.check) {
                .boundary => chunker.isCompleteChunk(bytes),
                .chunk => |id| hashing.eql(id, hashing.data(bytes)),
                .file => |id| hashing.eql(id, hashing.fileFromRoot(hashing.data(bytes))),
            };
        }
    };

    /// Derive a filter from the plan for byte `at` in `file`. Only a single
    /// chunk with a known start and a useful boundary can rule out a file.
    pub fn sample(plan: *const Plan, file: hashing.Node, at: u64) ?Sample {
        const skip = plan.offset_into_first_range;
        if (at >= file.size or skip > at or plan.terms.len != 1) return null;
        const term = plan.terms[0];
        const len = term.unpacked_length;
        if (skip >= len or term.range.end -| term.range.start != 1) return null;
        const start = at - skip;
        const min = constants.min_chunk_size;
        if ((start != 0 and start < min) or len < min or len > constants.max_chunk_size or len > file.size - start) return null;
        if (len == file.size) {
            // A packed Xorb may also start at zero. Trust its hash as a
            // leaf only when the file ID confirms the entire root.
            const leaf = term.range.start == 0 and hashing.eql(hashing.fileFromRoot(term.hash), file.hash);
            return .{ .offset = 0, .len = len, .check = if (leaf) .{ .chunk = term.hash } else .{ .file = file.hash } };
        }
        if (start + len == file.size) return null;
        // A natural cut depends only on the trailing Gear window. A forced
        // cut at the size limit requires the whole chunk.
        const n = if (len == constants.max_chunk_size) len else min;
        return .{ .offset = start + len - n, .len = n, .check = .boundary };
    }

    /// Check chunk boundaries and the optional file ID before opening a source.
    pub fn validateChunks(plan: *const Plan, expected: []const ExpectedChunk) !u64 {
        var rest = expected;
        var total: u64 = 0;
        for (plan.terms) |term| {
            const count = try termChunkCount(term);
            if (count > rest.len) return error.SizeMismatch;
            var size: u64 = 0;
            for (rest[0..count]) |chunk| {
                if (chunk.size == 0 or chunk.size > constants.max_chunk_size) return error.InvalidChunkSize;
                size += chunk.size;
            }
            if (size != term.unpacked_length) return error.SizeMismatch;
            total = std.math.add(u64, total, size) catch return error.InvalidSize;
            rest = rest[count..];
        }
        if (rest.len != 0) return error.SizeMismatch;
        if (plan.file_hash) |id| {
            if (!hashing.eql(id, try expectedFileHash(expected))) return error.HashMismatch;
        }
        return total;
    }

    /// Copy a plan, including all URL bytes.
    pub fn dupe(self: Plan, a: std.mem.Allocator) !OwnedPlan {
        var copy = self;
        copy.terms = try a.dupe(Term, self.terms);
        errdefer a.free(copy.terms);
        const locations = try a.dupe(Location, self.locations);
        errdefer a.free(locations);
        copy.locations = locations;
        return .{ .plan = copy, .urls = try copyUrls(a, locations) };
    }

    /// Decodes in file order and returns the byte count. Checks the file ID when
    /// present. A partial plan with a file ID returns `error.UnsupportedRange`.
    pub fn write(
        self: *const Plan,
        allocator: std.mem.Allocator,
        opener: Opener,
        sink: *std.Io.Writer,
    ) !u64 {
        return consume(allocator, self, opener, sink);
    }

    /// Checks ranges, sizes and locations without reading anything
    pub fn validate(self: *const Plan) !void {
        _ = try self.checkedLength(null);
    }

    /// Validates all terms, using a matching index for large plans.
    pub fn indexedLength(self: *const Plan, locator: *Locator) !u64 {
        const indexed = self.terms.len >= 8 and self.locations.len >= 32 and
            self.locations.ptr == locator.locations.ptr and self.locations.len == locator.locations.len;
        return self.checkedLength(if (indexed) locator else null);
    }

    fn checkedLength(self: *const Plan, locator: ?*Locator) !u64 {
        if (self.file_hash != null and
            (self.offset_into_first_range != 0 or self.output_length != null))
            return error.UnsupportedRange;
        var total: u64 = 0;
        for (self.terms) |term| {
            try validateTermRange(term);
            total = std.math.add(u64, total, term.unpacked_length) catch return error.InvalidSize;
            if (locator) |cache| {
                if (try cache.select(term) != null) continue;
            }
            try checkLocation(self.locations, term);
        }
        const available = std.math.sub(u64, total, self.offset_into_first_range) catch return error.InvalidRange;
        const length = self.output_length orelse available;
        if (length > available) return error.InvalidRange;
        return length;
    }
};

/// Per-transfer lookup state. A fallback keeps the same checked bounds.
pub const Prepared = struct {
    plan: Plan,
    locator: Locator,
    length: u64,

    pub fn init(a: std.mem.Allocator, plan: *const Plan) !Prepared {
        var locator = Locator.init(a, plan.locations);
        errdefer locator.deinit();
        const length = try plan.indexedLength(&locator);
        return .{ .plan = plan.*, .locator = locator, .length = length };
    }

    pub fn deinit(p: *Prepared) void {
        p.locator.deinit();
    }

    pub inline fn location(p: *Prepared, term: Term) !*const Location {
        return try p.locator.select(term) orelse error.MissingLocation;
    }

    // A remote Xorb shared by two terms belongs to the ordered reader. The
    // locator already assigns each hash a stable index, even with multiple URLs.
    pub fn independent(p: *Prepared, offsets: ?[]const ?u64) !bool {
        const a = p.locator.allocator;
        var seen: std.DynamicBitSetUnmanaged = .{};
        defer seen.deinit(a);
        // Keep sparse repairs on the stack, regardless of the location count.
        var few: [16]usize = undefined;
        var n: usize = 0;
        for (p.plan.terms, 0..) |*term, i| {
            if (!term.fits(constants.max_xorb_size)) return false;
            if (offsets) |base| if (base[i] != null) continue;
            const loc = try p.location(term.*);
            const range = loc.byte_range orelse return false;
            if (try stream.rangeLength(range) > constants.max_xorb_size + 2 * constants.max_chunk_size) return false;

            const index = p.locator.firstIndex(term.hash);
            if (n < few.len) {
                if (std.mem.findScalar(usize, few[0..n], index) != null) return false;
                few[n] = index;
                n += 1;
                continue;
            }
            if (seen.capacity() == 0) {
                seen = try .initEmpty(a, p.plan.locations.len);
                for (few) |j| seen.set(j);
            }
            if (seen.isSet(index)) return false;
            seen.set(index);
        }
        return true;
    }

    pub const Bounds = struct { first: usize, end: usize, skip: u64 };

    /// Keep a skipped prefix when the source has to be read in order.
    pub fn bounds(p: *const Prepared, seekable: bool) Bounds {
        const plan = &p.plan;
        if (p.length == 0) return .{ .first = 0, .end = 0, .skip = 0 };
        var first: usize = 0;
        var skip = plan.offset_into_first_range;
        if (seekable) while (skip >= plan.terms[first].unpacked_length) : (first += 1) {
            skip -= plan.terms[first].unpacked_length;
        };
        var end = plan.terms.len;
        if (plan.output_length != null or plan.terms[end - 1].unpacked_length == 0) {
            var left = skip + p.length;
            for (plan.terms[first..], first..) |term, i| {
                if (left <= term.unpacked_length) {
                    end = i + 1;
                    break;
                }
                left -= term.unpacked_length;
            }
        }
        return .{ .first = first, .end = end, .skip = skip };
    }
};

/// A Xorb hash, URL and optional inclusive byte range.
pub const Request = stream.Request;
/// Opens readers for transport requests
pub const Opener = stream.Opener;

/// Errors a plan can report
pub const Error = error{
    InvalidRange,
    InvalidSize,
    MissingLocation,
    SizeMismatch,
    UnsupportedFileHash,
    UnsupportedRange,
};

/// Decodes the plan into `output` and returns the filled prefix
pub fn reconstructInto(
    allocator: std.mem.Allocator,
    output: []u8,
    plan: *const Plan,
    opener: Opener,
) ![]u8 {
    var writer: std.Io.Writer = .fixed(output);
    _ = try consume(allocator, plan, opener, &writer);
    return writer.buffered();
}

/// Decodes the plan into a new buffer owned by the caller
pub fn reconstruct(allocator: std.mem.Allocator, plan: *const Plan, opener: Opener) ![]u8 {
    var output: std.Io.Writer.Allocating = .init(allocator);
    errdefer output.deinit();
    _ = try consume(allocator, plan, opener, &output.writer);
    return output.toOwnedSlice();
}

/// Streams terms in file order and checks the file ID when present.
/// Returns the number of bytes written. The caller flushes the sink.
pub fn consume(
    allocator: std.mem.Allocator,
    plan: *const Plan,
    opener: Opener,
    sink: *std.Io.Writer,
) !u64 {
    return consumeWith(allocator, plan, opener, sink, null);
}

/// Decodes the plan and checks the file ID with caller chunk boundaries.
/// A file hash matches only when the boundaries match the upload.
pub fn consumeWith(
    allocator: std.mem.Allocator,
    plan: *const Plan,
    opener: Opener,
    sink: *std.Io.Writer,
    strategy: ?chunker.Strategy,
) !u64 {
    var read = try Prepared.init(allocator, plan);
    defer read.deinit();
    return consumeRecording(&read, null, opener, sink, strategy, null, null);
}

/// Stream a validated plan, reusing its locator and checked output length.
pub fn consumeRecording(
    read: *Prepared,
    bounds: ?Prepared.Bounds,
    opener: Opener,
    sink: *std.Io.Writer,
    strategy: ?chunker.Strategy,
    chunks: ?*std.ArrayList(hashing.Node),
    progress: ?*metrics.Progress,
) !u64 {
    const plan = &read.plan;
    const expected = plan.file_hash orelse return consumeTerms(read, bounds, opener, sink, .{}, progress);
    var verifier = verify.Verifier.initWith(read.locator.allocator, sink, strategy);
    verifier.chunks = chunks;
    defer verifier.deinit();
    const out = if (plan.terms.len == 1) verifier.wholeWriter(plan.terms[0].unpacked_length) else sink;
    const written = consumeTerms(read, bounds, opener.verified(), out, .{ .verifier = &verifier }, progress) catch |err|
        return verifier.failure(err);
    try verifier.finish(expected);
    return written;
}

/// Decodes one opened term and checks every chunk against `expected`.
/// The plan must select exactly one term and carry no file hash.
pub fn decodeOpenedTermVerified(
    allocator: std.mem.Allocator,
    plan: *const Plan,
    source: *std.Io.Reader,
    expected: []const ExpectedChunk,
    sink: *std.Io.Writer,
) !u64 {
    if (plan.terms.len != 1 or plan.locations.len != 1) return error.InvalidRange;
    if (plan.offset_into_first_range != 0 or plan.output_length != null) return error.UnsupportedRange;
    if (plan.file_hash != null) return error.UnsupportedFileHash;
    try plan.validate();
    _ = try plan.validateChunks(expected);
    var verifier = ChunkVerifier{ .allocator = allocator, .expected = expected, .output = sink };
    defer verifier.pending.deinit(allocator);
    const decoded = decodeTermAt(
        allocator,
        plan.terms[0],
        plan.locations[0],
        source,
        &verifier.writer,
        .{ .expected = expected },
    ) catch |err|
        return verifier.error_value orelse err;
    if (decoded != plan.terms[0].unpacked_length) return error.SizeMismatch;
    if (verifier.index != expected.len or verifier.pending.items.len != 0) return error.SizeMismatch;
    return decoded;
}

fn validateTermRange(term: Term) !void {
    if (term.range.start >= term.range.end) return error.InvalidRange;
}

fn termChunkCount(term: Term) !usize {
    try validateTermRange(term);
    return term.range.end - term.range.start;
}

/// Decodes term `term_index` from an already opened `source`
pub fn decodeTerm(
    allocator: std.mem.Allocator,
    plan: *const Plan,
    term_index: usize,
    source: *std.Io.Reader,
    sink: *std.Io.Writer,
) !u64 {
    if (term_index >= plan.terms.len) return error.InvalidRange;
    const term = plan.terms[term_index];
    try validateTermRange(term);
    const location = findLocation(plan.locations, term) orelse
        return if (hasLocation(plan.locations, term)) error.InvalidRange else error.MissingLocation;
    return decodeTermAt(allocator, term, location, source, sink, .{});
}

/// Decodes a term through a location the caller picked
pub fn decodeLocatedTerm(
    allocator: std.mem.Allocator,
    term: Term,
    location: Location,
    source: *std.Io.Reader,
    sink: *std.Io.Writer,
) !u64 {
    return decodeLocatedFrames(allocator, term, location, source, sink, .{});
}

pub fn decodeLocatedFrames(
    allocator: std.mem.Allocator,
    term: Term,
    location: Location,
    source: *std.Io.Reader,
    sink: *std.Io.Writer,
    opts: xorb.Decoder.Options,
) !u64 {
    try validateTermRange(term);
    if (!covers(location, term)) return error.MissingLocation;
    if (!hasUsableRange(location)) return error.InvalidRange;
    return decodeTermAt(allocator, term, location, source, sink, opts);
}

fn decodeTermAt(
    allocator: std.mem.Allocator,
    term: Term,
    location: Location,
    source: *std.Io.Reader,
    sink: *std.Io.Writer,
    opts: xorb.Decoder.Options,
) !u64 {
    const base = if (location.byte_range == null) 0 else location.range.start;
    return (try xorb.decodeFrames(allocator, source, term.range.start - base, term.range.end - base, sink, opts)).bytes;
}

fn takeTermChunks(
    chunks: ?[]const ExpectedChunk,
    next: *usize,
    count: usize,
) ?[]const ExpectedChunk {
    const all = chunks orelse return null;
    const taken = all[next.*..][0..count];
    next.* += count;
    return taken;
}

fn consumeTerms(
    read: *Prepared,
    bounds: ?Prepared.Bounds,
    opener: Opener,
    sink: *std.Io.Writer,
    opts: xorb.Decoder.Options,
    progress: ?*metrics.Progress,
) !u64 {
    const plan = &read.plan;
    const wanted = read.length;
    if (opts.expected) |expected| _ = try plan.validateChunks(expected);
    if (wanted == 0) return 0;
    const terms = if (bounds) |b| plan.terms[b.first..b.end] else plan.terms;
    var skip = if (bounds) |b| b.skip else plan.offset_into_first_range;
    var written: u64 = 0;
    var next_chunk: usize = 0;
    var context = RangeWriter{
        .output = sink,
        .skip = &skip,
        .wanted = wanted,
        .written = &written,
    };
    context.borrow();
    defer context.commit();
    for (terms) |*term| {
        if (context.position() == wanted) break;
        const location = try read.location(term.*);
        const source = try opener.open(.{
            .hash = location.hash,
            .url = location.url,
            .byte_range = location.byte_range,
        });
        defer opener.close(source);

        defer if (progress) |p| p.update(context.position());
        const term_chunks = takeTermChunks(opts.expected, &next_chunk, term.range.end - term.range.start);
        const decoded = decodeTermAt(
            read.locator.allocator,
            term.*,
            location.*,
            source,
            &context.writer,
            .{ .expected = term_chunks, .verifier = opts.verifier },
        ) catch |err| switch (err) {
            error.ReadFailed => return opener.readError(source, err),
            else => return err,
        };
        if (decoded != term.unpacked_length) return error.SizeMismatch;
    }
    if (skip != 0 or context.position() != wanted) return error.SizeMismatch;
    return wanted;
}

/// Writer that skips a prefix and stops after a fixed length
pub const RangeWriter = struct {
    /// Writer that receives the selected bytes
    output: *std.Io.Writer,
    /// Bytes still to skip before the first write
    skip: *u64,
    /// Bytes to write in total
    wanted: u64,
    /// Bytes written so far
    written: *u64,
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },

    direct: bool = false,

    /// Exposes only the selected part of the caller's writable buffer to the decoder.
    pub fn borrow(self: *RangeWriter) void {
        self.direct = true;
        if (self.skip.* != 0) return;
        const free = self.output.buffer[self.output.end..];
        self.writer.buffer = free[0..@intCast(@min(free.len, self.wanted - self.written.*))];
    }

    fn position(self: *const RangeWriter) u64 {
        return self.written.* + self.writer.end;
    }

    pub fn commit(self: *RangeWriter) void {
        self.output.end += self.writer.end;
        self.written.* += self.writer.end;
        self.writer.end = 0;
        self.writer.buffer = &.{};
    }

    fn drain(
        writer: *std.Io.Writer,
        data: []const []const u8,
        splat: usize,
    ) std.Io.Writer.Error!usize {
        const self: *RangeWriter = @alignCast(@fieldParentPtr("writer", writer));
        self.commit();
        for (data[0 .. data.len - 1]) |bytes| try self.write(bytes);
        for (0..splat) |_| try self.write(data[data.len - 1]);
        if (self.direct) self.borrow();
        return std.Io.Writer.countSplat(data, splat);
    }

    fn write(self: *RangeWriter, input: []const u8) !void {
        var bytes = input;
        if (self.skip.* != 0) {
            const count: usize = @intCast(@min(self.skip.*, bytes.len));
            self.skip.* -= count;
            bytes = bytes[count..];
        }
        const count: usize = @intCast(@min(@as(u64, bytes.len), self.wanted - self.written.*));
        if (count != 0) try self.output.writeAll(bytes[0..count]);
        self.written.* += count;
    }
};

/// The size and hash a decoded chunk must have
pub const ExpectedChunk = xorb.ExpectedChunk;

/// A whole-file plan built from one shard, with its expected chunks
pub const Manifest = struct {
    /// Borrows one immutable MDB shard. Independent callers can build manifests
    /// concurrently.
    pub const Index = struct {
        /// Shard reader over the caller's bytes
        reader: shard.Reader,

        /// Creates an index over `bytes`
        pub fn init(bytes: []const u8) !Index {
            return .{ .reader = try shard.Reader.init(bytes) };
        }

        /// Checks the file metadata and returns an owned manifest that can outlive the
        /// index. The shard supplies Xorb hashes with empty URLs. Use a hash-aware opener
        /// or a resolver for remote reads. Returns `error.NotFound` if the shard has no
        /// such file.
        pub fn plan(self: Index, allocator: std.mem.Allocator, file_hash: hashing.Hash) !Manifest {
            const info = (try self.reader.findFile(file_hash)) orelse return error.NotFound;
            const terms = try allocator.alloc(Term, info.count);
            errdefer allocator.free(terms);
            const locations = try allocator.alloc(Location, info.count);
            errdefer allocator.free(locations);
            var out: PlanBuffers = .{ .terms = terms, .locations = locations };
            defer out.chunks.deinit(allocator);
            const size = try scanFile(allocator, info, &out);
            return .{
                .size = size,
                .plan = .{ .terms = terms, .locations = locations, .file_hash = file_hash },
                .chunks = try out.chunks.toOwnedSlice(allocator),
            };
        }
    };

    /// Read one file into an owned manifest. The input shard may be released on return.
    /// Reuse an Index when looking up several IDs in the same shard.
    pub fn fromShard(allocator: std.mem.Allocator, bytes: []const u8, id: hashing.Hash) !Manifest {
        const index = try Index.init(bytes);
        return index.plan(allocator, id);
    }

    /// File size in bytes
    size: u64,
    /// Where to read the file from
    plan: Plan,
    /// Chunks the file must decode to
    chunks: []const ExpectedChunk,

    /// Iterates Xorb placements in file order. Reuse a run only at a destination that
    /// already stores that Xorb.
    pub fn runs(self: *const Manifest) Runs {
        return .{ .terms = self.plan.terms, .chunks = self.chunks };
    }

    /// An iterator that borrows the manifest's terms and chunk metadata.
    pub const Runs = struct {
        terms: []const Term,
        chunks: []const ExpectedChunk,

        /// Returns the next stored run or null at EOF. The node slice borrows the
        /// manifest.
        pub fn next(self: *Runs) ?@import("dedup.zig").Run {
            if (self.terms.len == 0) return null;
            const term = self.terms[0];
            const n = term.range.end - term.range.start;
            const nodes = self.chunks[0..n];
            self.terms = self.terms[1..];
            self.chunks = self.chunks[n..];
            return .{ .xorb_hash = term.hash, .chunk_index_start = term.range.start, .nodes = nodes };
        }
    };

    /// Releases the plan and the expected chunks
    pub fn deinit(self: *Manifest, allocator: std.mem.Allocator) void {
        allocator.free(self.chunks);
        allocator.free(self.plan.locations);
        allocator.free(self.plan.terms);
        self.* = undefined;
    }
};

/// Storage the shard scan fills while it walks one file
const PlanBuffers = struct {
    /// Terms to fill, one per shard segment
    terms: []Term,
    /// Locations to fill, one per shard segment
    locations: []Location,
    /// Expected chunks collected in file order
    chunks: std.ArrayList(ExpectedChunk) = .empty,
};

/// Checks each stored chunk once and optionally keeps the reconstruction metadata
fn scanFile(allocator: std.mem.Allocator, info: shard.FileInfo, output: ?*PlanBuffers) !u64 {
    var nodes: hashing.Aggregator = .{};
    var size: u64 = 0;
    const checked = info.flags & shard.verification_flag != 0;
    for (0..info.count) |i| {
        const segment = try info.segment(@intCast(i));
        const object = (try info.reader.findXorb(segment.xorb_hash)) orelse return error.NotFound;
        const start = segment.chunk_index_start;
        const end = segment.chunk_index_end;
        if (start >= end or end > object.count) return error.InvalidRange;
        if (object.raw_size == 0) return error.InvalidShard;
        if (output) |out| {
            out.terms[i] = .{
                .hash = object.hash,
                .unpacked_length = segment.unpacked_segment_bytes,
                .range = .{ .start = start, .end = end },
            };
            out.locations[i] = .{
                .hash = object.hash,
                .range = .{ .start = 0, .end = object.count },
                .url = "",
                .byte_range = if (object.serialized_size == 0) null else .{ .start = 0, .end = object.serialized_size - 1 },
            };
            const needed = std.math.add(usize, out.chunks.items.len, end - start) catch return error.InvalidShard;
            try out.chunks.ensureTotalCapacity(allocator, needed);
        }
        var check = if (checked) std.crypto.hash.Blake3.init(.{ .key = constants.verification_key }) else undefined;
        var unpacked: u64 = 0;
        for (start..end) |j| {
            const chunk = try object.chunk(@intCast(j));
            const len = chunk.unpacked_segment_bytes;
            if (len == 0 or len > constants.max_chunk_size) return error.InvalidChunkSize;
            unpacked += len;
            try nodes.add(.{ .hash = chunk.hash, .size = len });
            if (checked) check.update(&chunk.hash);
            if (output) |out| out.chunks.appendAssumeCapacity(.{ .hash = chunk.hash, .size = len });
        }
        if (unpacked != segment.unpacked_segment_bytes or unpacked > object.raw_size) return error.SizeMismatch;
        if (checked) {
            var digest: hashing.Hash = undefined;
            check.final(&digest);
            if (!hashing.eql(try info.verification(@intCast(i)), digest)) return error.HashMismatch;
        }
        size = std.math.add(u64, size, unpacked) catch return error.InvalidSize;
    }
    if (!hashing.eql(info.hash, try nodes.fileHash())) return error.HashMismatch;
    return size;
}

/// Checks one file in a shard and returns its ID.
/// A null `file_hash` requires exactly one file in the shard.
pub fn validateShardFile(
    allocator: std.mem.Allocator,
    bytes: []const u8,
    file_hash: ?hashing.Hash,
) !hashing.Hash {
    const reader = try shard.Reader.init(bytes);
    if (file_hash == null and reader.footer.file_count != 1) return error.InvalidShard;
    const info = if (file_hash) |expected|
        (try reader.findFile(expected)) orelse return error.NotFound
    else
        try reader.fileAt(0);
    _ = try scanFile(allocator, info, null);
    return info.hash;
}

/// Decodes the plan and checks every chunk against `expected`.
/// Rejects a wrong file root before opening any source.
pub fn consumeVerified(
    allocator: std.mem.Allocator,
    plan: *const Plan,
    opener: Opener,
    expected: []const ExpectedChunk,
    sink: ?*std.Io.Writer,
) !u64 {
    if (plan.offset_into_first_range != 0 or plan.output_length != null) return error.UnsupportedRange;
    var verifier = ChunkVerifier{ .allocator = allocator, .expected = expected, .output = sink };
    defer verifier.pending.deinit(allocator);
    var read = try Prepared.init(allocator, plan);
    defer read.deinit();
    const count = consumeTerms(&read, null, opener.verified(), &verifier.writer, .{ .expected = expected }, null) catch |err|
        return verifier.error_value orelse err;
    if (verifier.index != expected.len or verifier.pending.items.len != 0) return error.SizeMismatch;
    return count;
}

fn expectedFileHash(expected: []const ExpectedChunk) !hashing.Hash {
    var nodes: hashing.Aggregator = .{};
    for (expected) |chunk| try nodes.add(chunk);
    return nodes.fileHash();
}

/// Writer that splits decoded bytes into the expected chunks and checks each one
const ChunkVerifier = struct {
    /// Allocator for a chunk that spans several writes
    allocator: std.mem.Allocator,
    expected: []const ExpectedChunk,
    output: ?*std.Io.Writer,
    index: usize = 0,
    pending: std.ArrayList(u8) = .empty,
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },
    error_value: ?anyerror = null,

    fn drain(
        writer: *std.Io.Writer,
        data: []const []const u8,
        splat: usize,
    ) std.Io.Writer.Error!usize {
        const self: *ChunkVerifier = @fieldParentPtr("writer", writer);
        for (data[0 .. data.len - 1]) |bytes| {
            self.write(bytes) catch |err| {
                self.error_value = err;
                return error.WriteFailed;
            };
        }
        for (0..splat) |_| {
            self.write(data[data.len - 1]) catch |err| {
                self.error_value = err;
                return error.WriteFailed;
            };
        }
        return std.Io.Writer.countSplat(data, splat);
    }

    fn write(self: *ChunkVerifier, input: []const u8) !void {
        var remaining = input;
        while (remaining.len != 0) {
            if (self.index == self.expected.len) return error.SizeMismatch;
            const expected = self.expected[self.index];
            if (expected.size == 0 or expected.size > constants.max_chunk_size) return error.InvalidChunkSize;
            if (self.pending.items.len > expected.size) return error.SizeMismatch;
            const needed = @as(usize, @intCast(expected.size)) - self.pending.items.len;
            const count = @min(needed, remaining.len);
            const part = remaining[0..count];
            remaining = remaining[count..];
            const chunk = if (count == expected.size) part else buffered: {
                try self.pending.appendSlice(self.allocator, part);
                if (self.pending.items.len != expected.size) continue;
                break :buffered self.pending.items;
            };
            if (!hashing.eql(hashing.data(chunk), expected.hash)) return error.HashMismatch;
            if (self.output) |sink| try sink.writeAll(chunk);
            self.pending.clearRetainingCapacity();
            self.index += 1;
        }
    }
};

/// Returns true when a location covers the term
pub fn hasLocation(locations: []const Location, term: Term) bool {
    for (locations) |location| {
        if (covers(location, term)) return true;
    }
    return false;
}

/// Checks that one location covers the term and has a usable byte range.
/// Returns `error.MissingLocation` when none covers it and
/// `error.InvalidRange` when a covering location has an unusable range.
pub fn checkLocation(locations: []const Location, term: Term) !void {
    var covered = false;
    for (locations) |location| {
        if (!covers(location, term)) continue;
        if (hasUsableRange(location)) return;
        covered = true;
    }
    if (covered) return error.InvalidRange;
    return error.MissingLocation;
}

/// Returns the location that needs the smallest request, or null
pub fn findLocation(locations: []const Location, term: Term) ?Location {
    return (bestLocation(locations, term) orelse return null).*;
}

fn bestLocation(locations: []const Location, term: Term) ?*const Location {
    var best: ?*const Location = null;
    for (locations) |*loc| best = choose(best, loc, term);
    return best;
}

inline fn choose(best: ?*const Location, loc: *const Location, term: Term) ?*const Location {
    if (!covers(loc.*, term) or !hasUsableRange(loc.*)) return best;
    if (best) |b| if (!betterRequest(loc.*, b.*)) return b;
    return loc;
}

fn hasUsableRange(location: Location) bool {
    const bytes = location.byte_range orelse return true;
    _ = stream.rangeLength(bytes) catch return false;
    return true;
}

fn betterRequest(candidate: Location, current: Location) bool {
    const bytes = candidate.byte_range orelse return false;
    const current_bytes = current.byte_range orelse return true;
    const span = bytes.end - bytes.start;
    const current_span = current_bytes.end - current_bytes.start;
    if (span != current_span) return span < current_span;
    return candidate.range.end - candidate.range.start < current.range.end - current.range.start;
}

fn covers(location: Location, term: Term) bool {
    if (term.range.start >= term.range.end) return false;
    if (!hashing.eql(location.hash, term.hash)) return false;
    if (location.range.start > term.range.start or location.range.end < term.range.end) return false;
    if (location.byte_range) |range| {
        if (range.start > range.end) return false;
    }
    return true;
}

/// Small, per-plan index of ranges already selected for reading. A miss can
/// always take the normal streaming path.
pub fn RangeSet(comptime T: type) type {
    return struct {
        const Self = @This();
        pub const capacity = 64;
        const none = capacity;

        heads: [capacity]u8 = @splat(none),
        next: [capacity]u8 = undefined,
        items: [capacity]*const T = undefined,
        len: usize = 0,

        fn bucket(item: *const T) usize {
            return item.hash[0] % capacity;
        }

        pub fn contains(outer: *const T, inner: *const T) bool {
            if (outer.range.start > inner.range.start or outer.range.end < inner.range.end or
                !hashing.eql(outer.hash, inner.hash)) return false;
            if (T == Location) {
                const a = outer.byte_range orelse return false;
                const b = inner.byte_range orelse return false;
                return a.start <= b.start and b.end <= a.end;
            }
            return true;
        }

        pub fn find(self: *const Self, item: *const T) ?usize {
            var i = self.heads[bucket(item)];
            while (i != none) : (i = self.next[i]) {
                if (contains(self.items[i], item)) return i;
            }
            return null;
        }

        pub fn put(self: *Self, i: usize, item: *const T) void {
            if (i == self.len) {
                self.len += 1;
            } else {
                var old = &self.heads[bucket(self.items[i])];
                while (old.* != i) old = &self.next[old.*];
                old.* = self.next[i];
            }
            const head = &self.heads[bucket(item)];
            self.next[i] = head.*;
            head.* = @intCast(i);
            self.items[i] = item;
        }
    };
}

/// Borrow the first match. Index on the next uncached query and
/// memoize rankings only for Xorbs with multiple locations.
pub const Locator = struct {
    allocator: std.mem.Allocator,
    locations: []const Location,
    links: []Link = &.{},
    first: ?struct { range: Range, location: ?*const Location } = null,
    ranked: std.AutoHashMapUnmanaged(Key, ?*const Location) = .empty,

    const Link = struct { head: u32, next: u32 };
    const Key = struct { index: u32, range: Range };

    pub fn init(allocator: std.mem.Allocator, locations: []const Location) Locator {
        return .{ .allocator = allocator, .locations = locations };
    }

    pub fn deinit(self: *Locator) void {
        self.ranked.deinit(self.allocator);
        self.allocator.free(self.links);
        self.* = undefined;
    }

    fn bucket(self: *const Locator, hash: hashing.Hash) *Link {
        return &self.links[@intCast(hashing.truncated(hash) % self.links.len)];
    }

    fn index(self: *Locator) !void {
        var i: u32 = @intCast(self.locations.len);
        self.links = try self.allocator.alloc(Link, i);
        for (self.links) |*link| link.head = i;
        // Prepend in reverse so equal requests retain response order.
        while (i != 0) {
            i -= 1;
            const head = &self.bucket(self.locations[i].hash).head;
            self.links[i].next = head.*;
            head.* = i;
        }
    }

    fn match(self: *const Locator, start: u32, hash: hashing.Hash) ?u32 {
        var i = start;
        while (i < self.links.len) : (i = self.links[i].next)
            if (hashing.eql(self.locations[i].hash, hash)) return i;
        return null;
    }

    pub fn find(self: *Locator, term: Term) !?Location {
        return (try self.select(term) orelse return null).*;
    }

    // Before the index exists, only the first uncached selection needs a scan.
    fn firstIndex(self: *const Locator, hash: hashing.Hash) usize {
        if (self.links.len != 0) return self.match(self.bucket(hash).head, hash).?;
        for (self.locations, 0..) |*loc, i| if (hashing.eql(loc.hash, hash)) return i;
        unreachable;
    }

    pub fn select(self: *Locator, term: Term) !?*const Location {
        const all = self.locations;
        if (all.len <= 1 or all.len > std.math.maxInt(u32)) return bestLocation(all, term);
        const first = self.first orelse {
            const loc = bestLocation(all, term);
            self.first = .{ .range = term.range, .location = loc };
            return loc;
        };
        if (first.location) |loc| {
            if (std.meta.eql(term.range, first.range) and hashing.eql(term.hash, loc.hash)) return loc;
        }

        if (self.links.len == 0) try self.index();
        const start = self.match(self.bucket(term.hash).head, term.hash) orelse return null;
        const second = self.match(self.links[start].next, term.hash) orelse return choose(null, &all[start], term);
        // The first matching index uniquely identifies the full hash.
        const entry = try self.ranked.getOrPut(self.allocator, .{ .index = start, .range = term.range });
        if (!entry.found_existing) {
            var best = choose(null, &all[start], term);
            var i = second;
            while (i < all.len) : (i = self.links[i].next) best = choose(best, &all[i], term);
            entry.value_ptr.* = best;
        }
        return entry.value_ptr.*;
    }
};

test "positional reads distinguish collisions but share grants for one Xorb" {
    const a = std.testing.allocator;
    const locs = try a.alloc(Location, 1025);
    defer a.free(locs);
    for (locs, 0..) |*loc, i| {
        loc.* = .{ .hash = hashing.zero, .url = "a", .range = .{ .start = 0, .end = 1 }, .byte_range = .{ .start = 0, .end = 7 } };
        std.mem.writeInt(u32, loc.hash[28..], @intCast(i), .little);
    }
    locs[0].hash = locs[1007].hash;
    locs[0].range = .{ .start = 1, .end = 2 };
    locs[0].url = "b";
    var terms: [19]Term = undefined;
    for (&terms, 0..) |*term, i| {
        const loc = locs[if (i == terms.len - 1) 0 else 1007 + i];
        term.* = .{ .hash = loc.hash, .range = loc.range, .unpacked_length = 1 };
    }
    var read = try Prepared.init(a, &.{ .terms = &terms, .locations = locs });
    defer read.deinit();
    try std.testing.expect(!try read.independent(null));
    var offsets: [terms.len]?u64 = @splat(null);
    offsets[18] = 0;
    try std.testing.expect(try read.independent(&offsets));
    var local = try Prepared.init(std.testing.failing_allocator, &.{ .terms = terms[0..3], .locations = locs });
    defer local.deinit();
    try std.testing.expect(try local.independent(&.{ 0, 1, 2 }));
}

test "plans reject output ranges beyond their declared contents before I/O" {
    const hash = hashing.data("object");
    var terms = [_]Term{.{
        .hash = hash,
        .unpacked_length = 100,
        .range = .{ .start = 0, .end = 1 },
    }};
    var locations = [_]Location{.{
        .hash = hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://object",
        .byte_range = null,
    }};
    var plan = Plan{
        .terms = &terms,
        .locations = &locations,
        .offset_into_first_range = 20,
        .output_length = 81,
    };
    try std.testing.expectError(error.InvalidRange, plan.validate());
    plan.output_length = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidRange, plan.validate());

    const Context = struct {
        calls: usize = 0,
        reader: std.Io.Reader = .fixed(""),
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{};
    try std.testing.expectError(error.InvalidRange, reconstruct(
        std.testing.allocator,
        &plan,
        .{ .context = &context, .open_fn = Context.open, .close_fn = Context.close },
    ));
    try std.testing.expectEqual(@as(usize, 0), context.calls);
    plan.output_length = 80;
    try plan.validate();
}

test "validated empty ranges write nothing without opening a source" {
    const hash = hashing.data("object");
    var terms = [_]Term{.{
        .hash = hash,
        .unpacked_length = 1,
        .range = .{ .start = 0, .end = 1 },
    }};
    var locations = [_]Location{.{
        .hash = hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://object",
        .byte_range = null,
    }};
    const Context = struct {
        calls: usize = 0,
        reader: std.Io.Reader = .fixed(""),
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{};
    const opener = Opener{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    };
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();

    var plan = Plan{
        .terms = &terms,
        .locations = &locations,
        .offset_into_first_range = 1,
        .output_length = 0,
    };
    try plan.validate();
    try std.testing.expectEqual(@as(u64, 0), try consume(
        std.testing.allocator,
        &plan,
        opener,
        &output.writer,
    ));
    plan.offset_into_first_range = 0;
    try plan.validate();
    try std.testing.expectEqual(@as(u64, 0), try consume(
        std.testing.allocator,
        &plan,
        opener,
        &output.writer,
    ));
    try std.testing.expectEqual(@as(usize, 0), context.calls);
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "whole empty files still verify their file hash" {
    const Context = struct {
        calls: usize = 0,
        reader: std.Io.Reader = .fixed(""),
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{};
    const opener = Opener{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    };
    var output: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer output.deinit();

    var plan = Plan{ .terms = &.{}, .locations = &.{}, .file_hash = hashing.zero };
    try std.testing.expectEqual(@as(u64, 0), try consume(
        std.testing.allocator,
        &plan,
        opener,
        &output.writer,
    ));
    plan.file_hash = hashing.data("not the empty file");
    try std.testing.expectError(error.HashMismatch, consume(
        std.testing.allocator,
        &plan,
        opener,
        &output.writer,
    ));
    try std.testing.expectEqual(@as(usize, 0), context.calls);
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "location lookup skips inverted ranges even when a valid duplicate follows" {
    const hash = hashing.data("object");
    const term = Term{
        .hash = hash,
        .unpacked_length = 3,
        .range = .{ .start = 0, .end = 1 },
    };
    var locations = [_]Location{
        .{
            .hash = hash,
            .range = .{ .start = 0, .end = 1 },
            .url = "memory://invalid",
            .byte_range = .{ .start = 2, .end = 1 },
        },
        .{
            .hash = hash,
            .range = .{ .start = 0, .end = 1 },
            .url = "memory://valid",
            .byte_range = .{ .start = 0, .end = 10 },
        },
    };
    var terms = [_]Term{term};
    var plan = Plan{
        .terms = &terms,
        .locations = &locations,
    };
    try plan.validate();
    try std.testing.expectEqualStrings("memory://valid", findLocation(&locations, term).?.url);
}

test "public lookups reject empty and inverted chunk ranges" {
    const allocator = std.testing.allocator;
    const hash = hashing.data("object");
    const location = Location{
        .hash = hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://object",
        .byte_range = null,
    };
    var locations = [_]Location{location};
    const empty = Term{ .hash = hash, .unpacked_length = 0, .range = .{ .start = 1, .end = 1 } };
    const inverted = Term{ .hash = hash, .unpacked_length = 0, .range = .{ .start = 2, .end = 1 } };
    for ([_]Term{ empty, inverted }) |term| {
        try std.testing.expect(!hasLocation(&locations, term));
        try std.testing.expect(findLocation(&locations, term) == null);
        var locator = Locator.init(allocator, &locations);
        defer locator.deinit();
        try std.testing.expect((try locator.find(term)) == null);

        var terms = [_]Term{term};
        var plan = Plan{ .terms = &terms, .locations = &locations };
        try std.testing.expectError(error.InvalidRange, plan.validate());
    }
}

test "repeated terms resolve the covering location and decode its chunk" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "aa", .hash = hashing.data("aa") },
        .{ .data = "bb", .hash = hashing.data("bb") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const count = 64;
    const terms = try allocator.alloc(Term, count);
    defer allocator.free(terms);
    for (terms) |*term| term.* = .{
        .hash = object.hash,
        .unpacked_length = 2,
        .range = .{ .start = 1, .end = 2 },
    };
    const locations = [_]Location{
        .{
            .hash = object.hash,
            .range = .{ .start = 0, .end = 1 },
            .url = "memory://decoy",
            .byte_range = null,
        },
        .{
            .hash = object.hash,
            .range = .{ .start = 1, .end = 2 },
            .url = "memory://covering",
            .byte_range = null,
        },
    };
    var plan = Plan{ .terms = terms, .locations = &locations };
    try plan.validate();
    for (plan.terms) |term|
        try std.testing.expectEqualStrings(
            "memory://covering",
            findLocation(plan.locations, term).?.url,
        );

    var source: std.Io.Reader = .fixed(object.bytes);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectEqual(@as(u64, 2), try decodeTerm(
        allocator,
        &plan,
        count - 1,
        &source,
        &output.writer,
    ));
    try std.testing.expectEqualStrings("bb", output.written());
}

test "located decoding rejects a term whose location names another object" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "aa", .hash = hashing.data("aa") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const foreign_chunks = [_]xorb.Chunk{
        .{ .data = "bb", .hash = hashing.data("bb") },
    };
    var foreign = try xorb.serialize(allocator, &foreign_chunks, .none);
    defer foreign.deinit(allocator);
    const term = Term{
        .hash = object.hash,
        .unpacked_length = 2,
        .range = .{ .start = 0, .end = 1 },
    };
    const location = Location{
        .hash = foreign.hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://foreign",
        .byte_range = null,
    };
    var source: std.Io.Reader = .fixed(foreign.bytes);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.MissingLocation,
        decodeLocatedTerm(allocator, term, location, &source, &output.writer),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "located decoding rejects a location that does not cover the term" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "aa", .hash = hashing.data("aa") },
        .{ .data = "bb", .hash = hashing.data("bb") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const term = Term{
        .hash = object.hash,
        .unpacked_length = 4,
        .range = .{ .start = 0, .end = 2 },
    };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();

    const later = Location{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 2 },
        .url = "memory://later",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    };
    var source: std.Io.Reader = .fixed(object.bytes);
    try std.testing.expectError(
        error.MissingLocation,
        decodeLocatedTerm(allocator, term, later, &source, &output.writer),
    );

    const shorter = Location{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://shorter",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    };
    source = .fixed(object.bytes);
    try std.testing.expectError(
        error.MissingLocation,
        decodeLocatedTerm(allocator, term, shorter, &source, &output.writer),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "location lookup prefers a tighter location listed last" {
    const allocator = std.testing.allocator;
    const count = 4096;
    const hash = hashing.data("shared");
    const locations = try allocator.alloc(Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = hash,
        .range = .{ .start = 0, .end = 4 },
        .url = "memory://broad",
        .byte_range = .{ .start = 0, .end = 39 },
    };
    locations[count - 1] = .{
        .hash = hash,
        .range = .{ .start = 1, .end = 4 },
        .url = "memory://tighter",
        .byte_range = .{ .start = 10, .end = 39 },
    };
    const term = Term{ .hash = hash, .unpacked_length = 2, .range = .{ .start = 1, .end = 3 } };
    try std.testing.expectEqualStrings("memory://tighter", findLocation(locations, term).?.url);
}

test "locator reuses the ranked location for repeated queries" {
    const allocator = std.testing.allocator;
    const count = 8192;
    const hash = hashing.data("shared");
    const locations = try allocator.alloc(Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://broad",
        .byte_range = .{ .start = 0, .end = 99 },
    };
    locations[count - 1] = .{
        .hash = hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://tight",
        .byte_range = .{ .start = 0, .end = 39 },
    };
    const term: Term = .{ .hash = hash, .unpacked_length = 1, .range = .{ .start = 0, .end = 1 } };
    var locator = Locator.init(allocator, locations);
    defer locator.deinit();
    for (0..count) |_|
        try std.testing.expectEqualStrings("memory://tight", (try locator.find(term)).?.url);
    try std.testing.expectEqual(0, locator.links.len);
}

test "locator ranks each distinct query once while terms cycle through ranges" {
    const allocator = std.testing.allocator;
    const count = 8192;
    const cycle = 16;
    const hash = hashing.data("shared");
    const locations = try allocator.alloc(Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = hash,
        .range = .{ .start = 0, .end = cycle },
        .url = "memory://packed",
        .byte_range = .{ .start = 0, .end = 999 },
    };
    var locator = Locator.init(allocator, locations);
    defer locator.deinit();
    for (0..count) |index| {
        const start: u32 = @intCast(index % cycle);
        const term: Term = .{ .hash = hash, .unpacked_length = 1, .range = .{ .start = start, .end = start + 1 } };
        try std.testing.expectEqual(&locations[0], (try locator.select(term)).?);
    }
    try std.testing.expectEqual(cycle - 1, locator.ranked.count());
}

test "repeated queries decode through the better location listed last" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "a", .hash = hashing.data("a") },
        .{ .data = "b", .hash = hashing.data("b") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const count = 512;
    const terms = try allocator.alloc(Term, count);
    defer allocator.free(terms);
    for (terms) |*term| term.* = .{
        .hash = object.hash,
        .unpacked_length = 1,
        .range = .{ .start = 1, .end = 2 },
    };
    const locations = try allocator.alloc(Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://decoy",
        .byte_range = .{ .start = 0, .end = @intCast(object.body_length - 1) },
    };
    const packed_start: u64 = 8 + chunks[0].data.len;
    const packed_end = packed_start + 8 + chunks[1].data.len - 1;
    locations[count - 1] = .{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 2 },
        .url = "memory://better",
        .byte_range = .{ .start = packed_start, .end = packed_end },
    };
    var plan = Plan{ .terms = terms, .locations = locations };

    const Context = struct {
        bytes: []const u8,
        requests: usize = 0,
        range: ?ByteRange = null,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.requests += 1;
            self.range = request.byte_range;
            try std.testing.expectEqualStrings("memory://better", request.url);
            const range = request.byte_range orelse return error.TestMissingRequest;
            self.reader = .fixed(
                self.bytes[@intCast(range.start)..][0..@intCast(range.end - range.start + 1)],
            );
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{ .bytes = object.bytes };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const written = try consume(allocator, &plan, .{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    }, &output.writer);
    try std.testing.expectEqual(@as(u64, count), written);
    try std.testing.expectEqual(count, context.requests);
    const requested = context.range.?;
    try std.testing.expectEqual(packed_start, requested.start);
    try std.testing.expectEqual(packed_end, requested.end);
    try std.testing.expectEqual(count, output.written().len);
    for (output.written()) |byte| try std.testing.expectEqual(@as(u8, 'b'), byte);
}

test "cycled ranges decode through their own selected location" {
    const allocator = std.testing.allocator;
    const cycle = 16;
    const pattern = "abcdefghijklmnop";
    var chunks: [cycle]xorb.Chunk = undefined;
    for (&chunks, 0..) |*chunk, index| {
        const byte = pattern[index..][0..1];
        chunk.* = .{ .data = byte, .hash = hashing.data(byte) };
    }
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);

    const count = 512;
    const terms = try allocator.alloc(Term, count);
    defer allocator.free(terms);
    for (terms, 0..) |*term, index| {
        const start: u32 = @intCast(index % cycle);
        term.* = .{
            .hash = object.hash,
            .unpacked_length = 1,
            .range = .{ .start = start, .end = start + 1 },
        };
    }
    const locations = try allocator.alloc(Location, count);
    defer allocator.free(locations);
    for (locations) |*location| location.* = .{
        .hash = object.hash,
        .range = .{ .start = 0, .end = cycle },
        .url = "memory://broad",
        .byte_range = .{ .start = 0, .end = @intCast(object.body_length - 1) },
    };
    for (0..cycle) |index| {
        const start: u64 = index * 9;
        locations[count - cycle + index] = .{
            .hash = object.hash,
            .range = .{ .start = @intCast(index), .end = @intCast(index + 1) },
            .url = "memory://tight",
            .byte_range = .{ .start = start, .end = start + 8 },
        };
    }
    var plan = Plan{ .terms = terms, .locations = locations };

    const Context = struct {
        bytes: []const u8,
        calls: usize = 0,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const start: u64 = (self.calls % cycle) * 9;
            try std.testing.expectEqualStrings("memory://tight", request.url);
            const range = request.byte_range orelse return error.TestMissingRequest;
            try std.testing.expectEqual(start, range.start);
            try std.testing.expectEqual(start + 8, range.end);
            self.calls += 1;
            self.reader = .fixed(
                self.bytes[@intCast(range.start)..][0..@intCast(range.end - range.start + 1)],
            );
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{ .bytes = object.bytes };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const written = try consume(allocator, &plan, .{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    }, &output.writer);
    try std.testing.expectEqual(@as(u64, count), written);
    try std.testing.expectEqual(count, context.calls);
    for (output.written(), 0..) |byte, index|
        try std.testing.expectEqual(@as(u8, pattern[index % cycle]), byte);
}

test "location lookup keeps a whole object when a packed range overflows" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "abc", .hash = hashing.data("abc") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const whole = Location{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://whole",
        .byte_range = null,
    };
    const overflowing = Location{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://overflowing",
        .byte_range = .{ .start = 0, .end = std.math.maxInt(u64) },
    };
    const term = Term{
        .hash = object.hash,
        .unpacked_length = 3,
        .range = .{ .start = 0, .end = 1 },
    };
    var orders = [_][2]Location{
        .{ whole, overflowing },
        .{ overflowing, whole },
    };
    for (&orders) |*locations| {
        try std.testing.expectEqualStrings("memory://whole", findLocation(locations, term).?.url);

        const Context = struct {
            bytes: []const u8,
            opens: usize = 0,
            reader: std.Io.Reader = undefined,
            fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.opens += 1;
                try std.testing.expect(request.byte_range == null);
                try std.testing.expectEqualStrings("memory://whole", request.url);
                self.reader = .fixed(self.bytes);
                return &self.reader;
            }
            fn close(_: *anyopaque, _: *std.Io.Reader) void {}
        };
        const terms = [_]Term{term};
        var plan = Plan{ .terms = &terms, .locations = locations };
        var context = Context{ .bytes = object.bytes };
        const result = try reconstruct(allocator, &plan, .{
            .context = &context,
            .open_fn = Context.open,
            .close_fn = Context.close,
        });
        defer allocator.free(result);
        try std.testing.expectEqualStrings("abc", result);
        try std.testing.expectEqual(@as(usize, 1), context.opens);
    }
}

test "recon rejects an overflow-only location before opening or writing" {
    const allocator = std.testing.allocator;
    const hash = hashing.data("object");
    const terms = [_]Term{.{
        .hash = hash,
        .unpacked_length = 1,
        .range = .{ .start = 0, .end = 1 },
    }};
    const locations = [_]Location{.{
        .hash = hash,
        .range = .{ .start = 0, .end = 1 },
        .url = "memory://overflowing",
        .byte_range = .{ .start = 0, .end = std.math.maxInt(u64) },
    }};
    var plan = Plan{ .terms = &terms, .locations = &locations };
    try std.testing.expectError(error.InvalidRange, plan.validate());
    try std.testing.expect(findLocation(plan.locations, terms[0]) == null);

    const Context = struct {
        opens: usize = 0,
        reader: std.Io.Reader = .fixed(""),
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.opens += 1;
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{};
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(error.InvalidRange, consume(allocator, &plan, .{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    }, &output.writer));
    try std.testing.expectEqual(@as(usize, 0), context.opens);
    try std.testing.expectEqual(@as(usize, 0), output.written().len);

    var source: std.Io.Reader = .fixed("");
    try std.testing.expectError(
        error.InvalidRange,
        decodeLocatedTerm(allocator, terms[0], locations[0], &source, &output.writer),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "location lookup prefers the tightest covering range" {
    const hash = hashing.data("object");
    const term = Term{
        .hash = hash,
        .unpacked_length = 3,
        .range = .{ .start = 1, .end = 2 },
    };
    const locations = [_]Location{
        .{
            .hash = hash,
            .range = .{ .start = 0, .end = 3 },
            .url = "memory://broad",
            .byte_range = .{ .start = 0, .end = 29 },
        },
        .{
            .hash = hash,
            .range = .{ .start = 1, .end = 2 },
            .url = "memory://tight",
            .byte_range = .{ .start = 10, .end = 19 },
        },
    };
    try std.testing.expectEqualStrings("memory://tight", findLocation(&locations, term).?.url);
}

test "location lookup keeps a range without packed offsets as a fallback" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "aa", .hash = hashing.data("aa") },
        .{ .data = "bb", .hash = hashing.data("bb") },
        .{ .data = "cc", .hash = hashing.data("cc") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const term = Term{
        .hash = object.hash,
        .unpacked_length = 2,
        .range = .{ .start = 1, .end = 2 },
    };
    const locations = [_]Location{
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
            .byte_range = null,
        },
    };
    try std.testing.expectEqualStrings("memory://broad", findLocation(&locations, term).?.url);
    try std.testing.expectEqualStrings("memory://tight", findLocation(locations[1..], term).?.url);

    const terms = [_]Term{term};
    var plan = Plan{ .terms = &terms, .locations = &locations };
    var source: std.Io.Reader = .fixed(object.bytes);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectEqual(@as(u64, 2), try decodeTerm(
        allocator,
        &plan,
        0,
        &source,
        &output.writer,
    ));
    try std.testing.expectEqualStrings("bb", output.written());
}

test "location lookup ranks candidates by the transport request they serve" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "a", .hash = hashing.data("a") },
        .{ .data = "b", .hash = hashing.data("b") },
        .{ .data = "c", .hash = hashing.data("c") },
        .{ .data = "d", .hash = hashing.data("d") },
        .{ .data = "e", .hash = hashing.data("e") },
        .{ .data = "f", .hash = hashing.data("f") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const bounded = Location{
        .hash = object.hash,
        .range = .{ .start = 4, .end = 6 },
        .url = "memory://bounded",
        .byte_range = .{ .start = 36, .end = 53 },
    };
    const whole = Location{
        .hash = object.hash,
        .range = .{ .start = 5, .end = 6 },
        .url = "memory://whole",
        .byte_range = null,
    };
    const term = Term{
        .hash = object.hash,
        .unpacked_length = 1,
        .range = .{ .start = 5, .end = 6 },
    };
    const orders = [_][2]Location{
        .{ bounded, whole },
        .{ whole, bounded },
    };
    for (orders) |locations| {
        const Context = struct {
            bytes: []const u8,
            range: ?ByteRange = null,
            reader: std.Io.Reader = undefined,
            fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.range = request.byte_range;
                const range = request.byte_range orelse ByteRange{
                    .start = 0,
                    .end = @intCast(self.bytes.len - 1),
                };
                self.reader = .fixed(
                    self.bytes[@intCast(range.start)..][0..@intCast(range.end - range.start + 1)],
                );
                return &self.reader;
            }
            fn close(_: *anyopaque, _: *std.Io.Reader) void {}
        };
        const terms = [_]Term{term};
        var plan = Plan{ .terms = &terms, .locations = &locations };
        var context = Context{ .bytes = object.bytes };
        const result = try reconstruct(allocator, &plan, .{
            .context = &context,
            .open_fn = Context.open,
            .close_fn = Context.close,
        });
        defer allocator.free(result);
        try std.testing.expectEqualStrings("f", result);
        const requested = context.range orelse return error.TestMissingRequest;
        try std.testing.expectEqual(@as(u64, 36), requested.start);
        try std.testing.expectEqual(@as(u64, 53), requested.end);
    }
}

test "whole-object locations decode terms from absolute chunk indices" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "aa", .hash = hashing.data("aa") },
        .{ .data = "bb", .hash = hashing.data("bb") },
        .{ .data = "cc", .hash = hashing.data("cc") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]Term{.{
        .hash = object.hash,
        .unpacked_length = 2,
        .range = .{ .start = 1, .end = 2 },
    }};
    const locations = [_]Location{.{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 2 },
        .url = "memory://whole",
        .byte_range = null,
    }};
    var plan = Plan{ .terms = &terms, .locations = &locations };

    const Context = struct {
        bytes: []const u8,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(request.byte_range == null);
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{ .bytes = object.bytes };
    const opener = Opener{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    };

    const result = try reconstruct(allocator, &plan, opener);
    defer allocator.free(result);
    try std.testing.expectEqualStrings("bb", result);

    const expected = [_]ExpectedChunk{.{ .hash = hashing.data("bb"), .size = 2 }};
    var verified: std.Io.Writer.Allocating = .init(allocator);
    defer verified.deinit();
    const count = try consumeVerified(allocator, &plan, opener, &expected, &verified.writer);
    try std.testing.expectEqual(@as(u64, 2), count);
    try std.testing.expectEqualStrings("bb", verified.written());
}

test "recon does not emit empty writes" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "AAA", .hash = hashing.data("AAA") },
        .{ .data = "BBB", .hash = hashing.data("BBB") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]Term{
        .{ .hash = object.hash, .unpacked_length = 6, .range = .{ .start = 0, .end = 2 } },
        .{ .hash = object.hash, .unpacked_length = 6, .range = .{ .start = 0, .end = 2 } },
    };
    const locations = [_]Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://object",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var plan = Plan{ .terms = &terms, .locations = &locations };
    plan.output_length = 1;

    const Context = struct {
        bytes: []const u8,
        reader: std.Io.Reader = undefined,
        empty_writes: usize = 0,
        output: std.Io.Writer.Allocating,
        writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },

        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
        fn drain(
            writer: *std.Io.Writer,
            data: []const []const u8,
            splat: usize,
        ) std.Io.Writer.Error!usize {
            const self: *@This() = @fieldParentPtr("writer", writer);
            const count = std.Io.Writer.countSplat(data, splat);
            if (count == 0) self.empty_writes += 1;
            for (data[0 .. data.len - 1]) |part| self.output.writer.writeAll(
                part,
            ) catch return error.WriteFailed;
            for (0..splat) |_| self.output.writer.writeAll(
                data[data.len - 1],
            ) catch return error.WriteFailed;
            return count;
        }
    };
    var context = Context{ .bytes = object.bytes, .output = .init(allocator) };
    defer context.output.deinit();
    _ = try consume(allocator, &plan, .{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    }, &context.writer);
    try std.testing.expectEqualStrings("A", context.output.written());
    try std.testing.expectEqual(@as(usize, 0), context.empty_writes);
}

test "shard plans validate Merkle roots and preserve every selected chunk" {
    const allocator = std.testing.allocator;
    const data = try allocator.alloc(u8, 300_000);
    defer allocator.free(data);
    for (data, 0..) |*byte, index| byte.* = @truncate(index *% 31 +% index / 97);
    const package = try @import("store.zig").pack(allocator, data, .{ .max_xorb_size = 64 * 1024 });
    defer {
        var mutable = package;
        mutable.deinit(allocator);
    }
    try std.testing.expect(package.objects.len > 1);
    try std.testing.expectEqual(package.file_hash, try validateShardFile(
        allocator,
        package.shard_bytes,
        null,
    ));
    var result = try Manifest.fromShard(allocator, package.shard_bytes, package.file_hash);
    defer result.deinit(allocator);
    try std.testing.expectEqual(@as(u64, data.len), result.size);
    try std.testing.expectEqual(package.objects.len, result.plan.terms.len);
    var total: u64 = 0;
    for (result.chunks) |chunk| total += chunk.size;
    try std.testing.expectEqual(@as(u64, data.len), total);
}

test "shard validation reports a missing file" {
    const allocator = std.testing.allocator;
    const package = try @import("store.zig").pack(allocator, "data", .{});
    defer {
        var mutable = package;
        mutable.deinit(allocator);
    }
    try std.testing.expectError(error.NotFound, validateShardFile(
        allocator,
        package.shard_bytes,
        hashing.zero,
    ));
}

test "shard plan for an empty file contains no chunks" {
    const allocator = std.testing.allocator;
    const empty = try @import("store.zig").pack(allocator, "", .{});
    defer {
        var mutable = empty;
        mutable.deinit(allocator);
    }
    var empty_plan = try Manifest.fromShard(allocator, empty.shard_bytes, empty.file_hash);
    defer empty_plan.deinit(allocator);
    try std.testing.expectEqual(@as(u64, 0), empty_plan.size);
    try std.testing.expectEqual(@as(usize, 0), empty_plan.chunks.len);
}

test "shard validation rejects a corrupted file Merkle root" {
    const allocator = std.testing.allocator;
    const empty = try @import("store.zig").pack(allocator, "", .{});
    defer {
        var mutable = empty;
        mutable.deinit(allocator);
    }
    @memset(empty.shard_bytes[shard.header_size..][0..hashing.zero.len], 1);
    try std.testing.expectError(error.HashMismatch, validateShardFile(
        allocator,
        empty.shard_bytes,
        null,
    ));
}

const PackOpener = struct {
    objects: []const xorb.Serialized,
    reader: std.Io.Reader = undefined,
    opens: usize = 0,

    fn opener(self: *PackOpener) Opener {
        return .{ .context = self, .open_fn = open, .close_fn = close };
    }

    fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
        const self: *PackOpener = @ptrCast(@alignCast(raw));
        for (self.objects) |object| {
            if (!hashing.eql(object.hash, request.hash)) continue;
            const range = request.byte_range orelse ByteRange{
                .start = 0,
                .end = @intCast(object.bytes.len - 1),
            };
            const start: usize = @intCast(range.start);
            const end: usize = @intCast(range.end + 1);
            if (start > end or end > object.bytes.len) return error.InvalidRange;
            self.opens += 1;
            self.reader = .fixed(object.bytes[start..end]);
            return &self.reader;
        }
        return error.NotFound;
    }

    fn close(_: *anyopaque, _: *std.Io.Reader) void {}
};

test "verified consumption round-trips fixed chunk boundaries" {
    const allocator = std.testing.allocator;
    var fixed = try chunker.Fixed.init(2);
    const package = try @import("store.zig").pack(allocator, "abcdef", .{
        .compression = .none,
        .strategy = fixed.strategy(),
    });
    defer {
        var mutable = package;
        mutable.deinit(allocator);
    }
    var manifest = try Manifest.fromShard(allocator, package.shard_bytes, package.file_hash);
    defer manifest.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 3), manifest.chunks.len);

    var source = PackOpener{ .objects = package.objects };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const count = try consumeVerified(
        allocator,
        &manifest.plan,
        source.opener(),
        manifest.chunks,
        &output.writer,
    );
    try std.testing.expectEqual(@as(u64, 6), count);
    try std.testing.expectEqualStrings("abcdef", output.written());

    var silent = PackOpener{ .objects = package.objects };
    try std.testing.expectEqual(
        @as(u64, 6),
        try consumeVerified(allocator, &manifest.plan, silent.opener(), manifest.chunks, null),
    );
}

test "verified consumption rejects an incorrect file root" {
    const allocator = std.testing.allocator;
    var fixed = try chunker.Fixed.init(2);
    const package = try @import("store.zig").pack(allocator, "abcdef", .{
        .compression = .none,
        .strategy = fixed.strategy(),
    });
    defer {
        var mutable = package;
        mutable.deinit(allocator);
    }
    var manifest = try Manifest.fromShard(allocator, package.shard_bytes, package.file_hash);
    defer manifest.deinit(allocator);
    manifest.plan.file_hash = hashing.data("wrong root");

    var source = PackOpener{ .objects = package.objects };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.HashMismatch,
        consumeVerified(
            allocator,
            &manifest.plan,
            source.opener(),
            manifest.chunks,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), source.opens);
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "verified consumption accepts a canonical file" {
    const allocator = std.testing.allocator;
    const package = try @import("store.zig").pack(allocator, "abcdef", .{ .compression = .none });
    defer {
        var mutable = package;
        mutable.deinit(allocator);
    }
    var manifest = try Manifest.fromShard(allocator, package.shard_bytes, package.file_hash);
    defer manifest.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 1), manifest.chunks.len);

    var source = PackOpener{ .objects = package.objects };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const count = try consumeVerified(
        allocator,
        &manifest.plan,
        source.opener(),
        manifest.chunks,
        &output.writer,
    );
    try std.testing.expectEqual(@as(u64, 6), count);
    try std.testing.expectEqualStrings("abcdef", output.written());
}

test "verified streaming reconstructs fragmented chunks and rejects wrong data" {
    const allocator = std.testing.allocator;
    const first = try allocator.alloc(u8, 10_000);
    defer allocator.free(first);
    for (first, 0..) |*byte, index| byte.* = @truncate(index *% 37);
    const chunks = [_]xorb.Chunk{
        .{ .data = first, .hash = hashing.data(first) },
        .{ .data = "second", .hash = hashing.data("second") },
    };
    var object = try xorb.serialize(allocator, &chunks, .none);
    defer object.deinit(allocator);
    const terms = [_]Term{.{
        .hash = object.hash,
        .unpacked_length = @intCast(first.len + 6),
        .range = .{ .start = 0, .end = 2 },
    }};
    const locations = [_]Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 2 },
        .url = "memory://verified",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var plan = Plan{ .terms = &terms, .locations = &locations };
    const expected = [_]ExpectedChunk{
        .{ .hash = hashing.data(first), .size = @intCast(first.len) },
        .{ .hash = hashing.data("second"), .size = 6 },
    };
    const Context = struct {
        bytes: []const u8,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{ .bytes = object.bytes };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const opener = Opener{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    };
    const count = try consumeVerified(allocator, &plan, opener, &expected, &output.writer);
    try std.testing.expectEqual(@as(u64, first.len + 6), count);
    try std.testing.expectEqualSlices(u8, first, output.written()[0..first.len]);
    try std.testing.expectEqualStrings("second", output.written()[first.len..]);

    var wrong = expected;
    wrong[0].hash = hashing.data("wrong");
    output.clearRetainingCapacity();
    try std.testing.expectError(error.HashMismatch, consumeVerified(
        allocator,
        &plan,
        opener,
        &wrong,
        &output.writer,
    ));
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
    try std.testing.expectError(error.HashMismatch, consumeVerified(
        allocator,
        &plan,
        opener,
        &wrong,
        null,
    ));

    var ranged = Plan{ .terms = &terms, .locations = &locations };
    ranged.output_length = 5;
    try std.testing.expectError(error.UnsupportedRange, consumeVerified(
        allocator,
        &ranged,
        opener,
        &expected,
        null,
    ));
}

test "streaming recon honors offsets and closes every source" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta", .hash = hashing.data("beta") },
        .{ .data = "gamma", .hash = hashing.data("gamma") },
    };
    var object = try xorb.serialize(allocator, &chunks, .lz4);
    defer object.deinit(allocator);
    const terms = [_]Term{
        .{ .hash = object.hash, .unpacked_length = 4, .range = .{ .start = 1, .end = 2 } },
        .{ .hash = object.hash, .unpacked_length = 5, .range = .{ .start = 2, .end = 3 } },
    };
    const locations = [_]Location{.{
        .hash = object.hash,
        .range = .{ .start = 1, .end = 3 },
        .url = "memory://range",
        .byte_range = .{ .start = 8, .end = 20 },
    }};
    var plan = Plan{ .terms = &terms, .locations = &locations };
    plan.offset_into_first_range = 1;
    plan.output_length = 7;

    const Context = struct {
        bytes: []const u8,
        opens: usize = 0,
        closes: usize = 0,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("memory://range", request.url);
            self.opens += 1;
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(raw: *anyopaque, _: *std.Io.Reader) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.closes += 1;
        }
    };
    const header_size = 8 + chunks[0].data.len;
    var context = Context{
        .bytes = object.bytes[header_size .. object.bytes.len - 4 - 92 - 40 * chunks.len],
    };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const count = try consume(allocator, &plan, .{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    }, &output.writer);
    try std.testing.expectEqual(@as(u64, 7), count);
    try std.testing.expectEqualStrings("etagamm", output.written());
    try std.testing.expectEqual(@as(usize, 2), context.opens);
    try std.testing.expectEqual(context.opens, context.closes);
}

test "reconstruct ranges through a generic opener" {
    const allocator = std.testing.allocator;
    const chunks = [_]xorb.Chunk{
        .{ .data = "alpha", .hash = hashing.data("alpha") },
        .{ .data = "beta", .hash = hashing.data("beta") },
        .{ .data = "gamma", .hash = hashing.data("gamma") },
    };
    var object = try xorb.serialize(allocator, &chunks, .lz4);
    defer object.deinit(allocator);
    const terms = [_]Term{.{
        .hash = object.hash,
        .unpacked_length = 9,
        .range = .{ .start = 1, .end = 3 },
    }};
    const locations = [_]Location{.{
        .hash = object.hash,
        .range = .{ .start = 0, .end = 3 },
        .url = "memory://object",
        .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
    }};
    var plan = Plan{ .terms = &terms, .locations = &locations };
    plan.offset_into_first_range = 2;
    plan.output_length = 5;

    const Context = struct {
        bytes: []const u8,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, request: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("memory://object", request.url);
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{ .bytes = object.bytes };
    const result = try reconstruct(allocator, &plan, .{
        .context = &context,
        .open_fn = Context.open,
        .close_fn = Context.close,
    });
    defer allocator.free(result);
    try std.testing.expectEqualStrings("tagam", result);
}

test "unverified consumption leaves the chunk index untouched without expected chunks" {
    const all = [_]ExpectedChunk{
        .{ .hash = hashing.data("ab"), .size = 2 },
        .{ .hash = hashing.data("c"), .size = 1 },
    };
    var next: usize = std.math.maxInt(usize) - 1;
    try std.testing.expect(takeTermChunks(null, &next, 2) == null);
    try std.testing.expectEqual(std.math.maxInt(usize) - 1, next);

    next = 0;
    try std.testing.expect(takeTermChunks(null, &next, 1) == null);
    try std.testing.expect(takeTermChunks(null, &next, 2) == null);
    try std.testing.expectEqual(@as(usize, 0), next);
    try std.testing.expectEqualSlices(ExpectedChunk, all[0..1], takeTermChunks(&all, &next, 1).?);
    try std.testing.expectEqualSlices(ExpectedChunk, all[1..2], takeTermChunks(&all, &next, 1).?);
    try std.testing.expectEqual(@as(usize, 2), next);
}

test "range writer consumes every splat repetition once" {
    var bytes: [9]u8 = undefined;
    var output: std.Io.Writer = .fixed(&bytes);
    var skip: u64 = 1;
    var written: u64 = 0;
    var range = RangeWriter{
        .output = &output,
        .skip = &skip,
        .wanted = 9,
        .written = &written,
    };
    var parts = [_][]const u8{"abcd"};
    try range.writer.writeSplatAll(&parts, 3);
    try std.testing.expectEqual(@as(u64, 0), skip);
    try std.testing.expectEqual(@as(u64, 9), written);
    try std.testing.expectEqualStrings("bcdabcdab", output.buffered());
}

test "chunk verifier consumes complete splat chunks without staging" {
    const allocator = std.testing.failing_allocator;
    const expected = [_]ExpectedChunk{
        .{ .hash = hashing.data("abc"), .size = 3 },
        .{ .hash = hashing.data("abc"), .size = 3 },
        .{ .hash = hashing.data("abc"), .size = 3 },
    };
    var bytes: [9]u8 = undefined;
    var output: std.Io.Writer = .fixed(&bytes);
    var verifier = ChunkVerifier{
        .allocator = allocator,
        .expected = &expected,
        .output = &output,
    };
    defer verifier.pending.deinit(allocator);
    var parts = [_][]const u8{"abc"};
    try verifier.writer.writeSplatAll(&parts, 3);
    try std.testing.expectEqual(@as(usize, 3), verifier.index);
    try std.testing.expectEqualStrings("abcabcabc", output.buffered());
}

const OpenedTerm = struct {
    object: xorb.Serialized,
    terms: [1]Term,
    locations: [1]Location,
    expected: []ExpectedChunk,
    reader: std.Io.Reader = undefined,

    fn init(allocator: std.mem.Allocator, inputs: []const []const u8) !OpenedTerm {
        const chunks = try allocator.alloc(xorb.Chunk, inputs.len);
        defer allocator.free(chunks);
        var nodes: hashing.Aggregator = .{};
        var size: u64 = 0;
        for (inputs, chunks) |input, *chunk| {
            chunk.* = .{ .data = input, .hash = hashing.data(input) };
            try nodes.add(.{ .hash = chunk.hash, .size = input.len });
            size += input.len;
        }
        var object = try xorb.serialize(allocator, chunks, .none);
        errdefer object.deinit(allocator);
        const expected = try allocator.alloc(ExpectedChunk, inputs.len);
        errdefer allocator.free(expected);
        for (inputs, expected) |input, *chunk| {
            chunk.* = .{ .hash = hashing.data(input), .size = @intCast(input.len) };
        }
        const terms = [_]Term{.{
            .hash = object.hash,
            .unpacked_length = @intCast(size),
            .range = .{ .start = 0, .end = @intCast(inputs.len) },
        }};
        const locations = [_]Location{.{
            .hash = object.hash,
            .range = .{ .start = 0, .end = @intCast(inputs.len) },
            .url = "memory://object",
            .byte_range = .{ .start = 0, .end = @intCast(object.bytes.len - 1) },
        }};
        return .{ .object = object, .terms = terms, .locations = locations, .expected = expected };
    }

    fn view(self: *const OpenedTerm) Plan {
        return .{ .terms = &self.terms, .locations = &self.locations };
    }

    fn deinit(self: *OpenedTerm, allocator: std.mem.Allocator) void {
        allocator.free(self.expected);
        self.object.deinit(allocator);
    }

    fn source(self: *OpenedTerm) *std.Io.Reader {
        self.reader = .fixed(self.object.bytes);
        return &self.reader;
    }
};

test "a complete file can decode and verify in the writer without allocation" {
    const a = std.testing.allocator;
    var fixture = try OpenedTerm.init(a, &.{ "abc", "def" });
    defer fixture.deinit(a);
    var source = PackOpener{ .objects = (&fixture.object)[0..1] };
    var view = fixture.view();
    const plan = &view;
    const node: hashing.Node = .{ .hash = hashing.data("abcdef"), .size = 6 };
    plan.file_hash = try hashing.file(a, &.{node});
    var storage: [2]hashing.Node = undefined;
    var chunks: std.ArrayList(hashing.Node) = .initBuffer(&storage);
    var buf: [8]u8 = @splat('!');
    var sink: std.Io.Writer = .fixed(&buf);
    try sink.writeByte('>');
    var read = try Prepared.init(std.testing.failing_allocator, plan);
    defer read.deinit();
    const n = try consumeRecording(&read, null, source.opener(), &sink, null, &chunks, null);
    try std.testing.expectEqual(6, n);
    try std.testing.expectEqualStrings(">abcdef", sink.buffered());
    try std.testing.expectEqualSlices(hashing.Node, &.{node}, chunks.items);

    sink.end = 1;
    plan.file_hash = hashing.zero;
    try std.testing.expectError(error.HashMismatch, plan.write(std.testing.failing_allocator, source.opener(), &sink));
    sink.end = 1;
    fixture.terms[0].unpacked_length -= 1;
    try std.testing.expectError(error.SizeMismatch, plan.write(a, source.opener(), &sink));
    try std.testing.expectEqual('!', buf[7]);
}

test "opened term verification writes every selected chunk" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{ "abc", "def" });
    defer fixture.deinit(allocator);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const count = try decodeOpenedTermVerified(
        allocator,
        &fixture.view(),
        fixture.source(),
        fixture.expected,
        &output.writer,
    );
    try std.testing.expectEqual(@as(u64, 6), count);
    try std.testing.expectEqualStrings("abcdef", output.written());
}

test "opened term verification rejects empty and inverted term ranges before writing" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();

    fixture.terms[0].range = .{ .start = 1, .end = 1 };
    try std.testing.expectError(
        error.InvalidRange,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            fixture.expected,
            &output.writer,
        ),
    );
    fixture.terms[0].range = .{ .start = 2, .end = 1 };
    try std.testing.expectError(
        error.InvalidRange,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            fixture.expected,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "opened term verification rejects plan output ranges before writing" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    var plan = fixture.view();
    plan.output_length = 2;
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.UnsupportedRange,
        decodeOpenedTermVerified(
            allocator,
            &plan,
            fixture.source(),
            fixture.expected,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "opened term verification rejects plan file hashes before writing" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();

    var plan = fixture.view();
    plan.file_hash = try hashing.file(
        allocator,
        &.{.{ .hash = hashing.data("abcdef"), .size = 6 }},
    );
    try std.testing.expectError(
        error.UnsupportedFileHash,
        decodeOpenedTermVerified(
            allocator,
            &plan,
            fixture.source(),
            fixture.expected,
            &output.writer,
        ),
    );
    plan.file_hash = hashing.data("wrong file");
    try std.testing.expectError(
        error.UnsupportedFileHash,
        decodeOpenedTermVerified(
            allocator,
            &plan,
            fixture.source(),
            fixture.expected,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "opened term verification rejects a chunk count the term does not select" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    const split = [_]ExpectedChunk{
        .{ .hash = hashing.data("abc"), .size = 3 },
        .{ .hash = hashing.data("def"), .size = 3 },
    };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.SizeMismatch,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            &split,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "opened term verification rejects expected sizes that disagree with the term" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();

    const short = [_]ExpectedChunk{.{ .hash = hashing.data("abcde"), .size = 5 }};
    try std.testing.expectError(
        error.SizeMismatch,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            &short,
            &output.writer,
        ),
    );
    const empty = [_]ExpectedChunk{.{ .hash = hashing.data(""), .size = 0 }};
    try std.testing.expectError(
        error.InvalidChunkSize,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            &empty,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "opened term verification rejects a same-size chunk with the wrong hash" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    var wrong = [_]ExpectedChunk{.{ .hash = hashing.data("abcdex"), .size = 6 }};
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.HashMismatch,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            &wrong,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "verified decoding rejects chunk splits the encoded records do not use" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{ "a", "bc" });
    defer fixture.deinit(allocator);
    fixture.expected[0] = .{ .hash = hashing.data("ab"), .size = 2 };
    fixture.expected[1] = .{ .hash = hashing.data("c"), .size = 1 };

    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.SizeMismatch,
        decodeOpenedTermVerified(
            allocator,
            &fixture.view(),
            fixture.source(),
            fixture.expected,
            &output.writer,
        ),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);

    const Context = struct {
        bytes: []const u8,
        reader: std.Io.Reader = undefined,
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reader = .fixed(self.bytes);
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    };
    var context = Context{ .bytes = fixture.object.bytes };
    try std.testing.expectError(
        error.SizeMismatch,
        consumeVerified(allocator, &fixture.view(), .{
            .context = &context,
            .open_fn = Context.open,
            .close_fn = Context.close,
        }, fixture.expected, &output.writer),
    );
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "opened term verification streams one-byte reads and repeated writes" {
    const allocator = std.testing.allocator;
    const large = try allocator.alloc(u8, 10_000);
    defer allocator.free(large);
    for (large, 0..) |*byte, index| byte.* = @truncate(index *% 17);
    var fixture = try OpenedTerm.init(allocator, &.{ large, "tail" });
    defer fixture.deinit(allocator);
    const Context = struct {
        bytes: []const u8,
        position: usize = 0,
        reader: std.Io.Reader = .{
            .vtable = &.{ .stream = streamOne },
            .buffer = &.{},
            .seek = 0,
            .end = 0,
        },

        fn streamOne(
            reader: *std.Io.Reader,
            writer: *std.Io.Writer,
            limit: std.Io.Limit,
        ) std.Io.Reader.StreamError!usize {
            const self: *@This() = @fieldParentPtr("reader", reader);
            if (self.position == self.bytes.len or limit == .nothing) return error.EndOfStream;
            try writer.writeAll(self.bytes[self.position..][0..1]);
            self.position += 1;
            return 1;
        }
    };
    var context = Context{ .bytes = fixture.object.bytes };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    const count = try decodeOpenedTermVerified(
        allocator,
        &fixture.view(),
        &context.reader,
        fixture.expected,
        &output.writer,
    );
    try std.testing.expectEqual(@as(u64, large.len + 4), count);
    try std.testing.expectEqualSlices(u8, large, output.written()[0..large.len]);
    try std.testing.expectEqualStrings("tail", output.written()[large.len..]);
}

test "verified consumption rejects expected chunks the plan does not select" {
    const allocator = std.testing.allocator;
    var fixture = try OpenedTerm.init(allocator, &.{"abcdef"});
    defer fixture.deinit(allocator);
    var context = struct {
        opens: usize = 0,
        reader: std.Io.Reader = .fixed(""),
        fn open(raw: *anyopaque, _: Request) !*std.Io.Reader {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.opens += 1;
            return &self.reader;
        }
        fn close(_: *anyopaque, _: *std.Io.Reader) void {}
    }{};
    const opener = Opener{
        .context = &context,
        .open_fn = @TypeOf(context).open,
        .close_fn = @TypeOf(context).close,
    };
    const split = [_]ExpectedChunk{
        .{ .hash = hashing.data("abc"), .size = 3 },
        .{ .hash = hashing.data("def"), .size = 3 },
    };
    var output: std.Io.Writer.Allocating = .init(allocator);
    defer output.deinit();
    try std.testing.expectError(
        error.SizeMismatch,
        consumeVerified(allocator, &fixture.view(), opener, &split, &output.writer),
    );
    const short = [_]ExpectedChunk{.{ .hash = hashing.data("abcde"), .size = 5 }};
    try std.testing.expectError(
        error.SizeMismatch,
        consumeVerified(allocator, &fixture.view(), opener, &short, &output.writer),
    );
    try std.testing.expectEqual(@as(usize, 0), context.opens);
    try std.testing.expectEqual(@as(usize, 0), output.written().len);
}

test "range writer lends only the selected bytes and commits before a drain" {
    var buf: [9]u8 = @splat('!');
    var sink: std.Io.Writer = .fixed(&buf);
    try sink.writeByte('>');
    var skip: u64 = 2;
    var written: u64 = 0;
    var range = RangeWriter{ .output = &sink, .skip = &skip, .wanted = 6, .written = &written };
    range.borrow();
    try range.writer.writeAll("__a");
    try std.testing.expectEqual(@intFromPtr(&buf[2]), @intFromPtr(range.writer.buffer.ptr));
    try std.testing.expectEqual(5, range.writer.buffer.len);
    try range.writer.writeAll("bc");
    try range.writer.writeAll("def_");
    range.commit();
    try std.testing.expectEqualStrings(">abcdef!!", &buf);
    try std.testing.expectEqual(6, written);
    try std.testing.expectEqualStrings(">abcdef", sink.buffered());
}

test "reuse follows moved ranges and requires a shared edge" {
    const a = std.testing.allocator;
    const first: Term = .{ .hash = hashing.data("a"), .range = .{ .start = 0, .end = 1 }, .unpacked_length = 7 };
    const whole: Term = .{ .hash = hashing.data("b"), .range = .{ .start = 10, .end = 14 }, .unpacked_length = 40 };
    const old = [_]Term{ first, whole };
    const target = [_]Term{
        .{ .hash = whole.hash, .range = .{ .start = 12, .end = 14 }, .unpacked_length = 18 },
        .{ .hash = whole.hash, .range = .{ .start = 11, .end = 13 }, .unpacked_length = 21 },
        whole,
        first,
        .{ .hash = whole.hash, .range = .{ .start = 10, .end = 11 }, .unpacked_length = 8 },
        .{ .hash = whole.hash, .range = whole.range, .unpacked_length = 39 },
    };
    const items = (try reuseOffsets(a, &old, &target)).?;
    defer a.free(items);
    try std.testing.expectEqualSlices(?u64, &.{ 29, null, 7, 0, 7, null }, items);
    try std.testing.expect(try reuseOffsets(a, &.{first}, &.{whole}) == null);
}

test "reusing the same plan reads repeated terms in order without an index" {
    const term: Term = .{ .hash = hashing.zero, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 7 };
    const terms = [_]Term{ term, term, term };
    var storage: [terms.len]?u64 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(std.mem.asBytes(&storage));
    const a = fixed.allocator();
    const offsets = (try reuseOffsets(a, &terms, &terms)).?;
    defer a.free(offsets);
    try std.testing.expectEqualSlices(?u64, &.{ 0, 7, 14 }, offsets);
}

test "reuse selects the widest span and prefers a matching start" {
    const a = std.testing.allocator;
    const prefix: Term = .{ .hash = hashing.zero, .range = .{ .start = 1, .end = 2 }, .unpacked_length = 10 };
    const whole: Term = .{ .hash = hashing.zero, .range = .{ .start = 1, .end = 5 }, .unpacked_length = 40 };
    const suffix: Term = .{ .hash = hashing.zero, .range = .{ .start = 4, .end = 5 }, .unpacked_length = 10 };
    const old = [_]Term{ prefix, suffix, whole, whole };
    const target = [_]Term{
        .{ .hash = hashing.zero, .range = .{ .start = 1, .end = 4 }, .unpacked_length = 30 },
        .{ .hash = hashing.zero, .range = .{ .start = 2, .end = 5 }, .unpacked_length = 30 },
        suffix,
    };
    const offsets = (try reuseOffsets(a, &old, &target)).?;
    defer a.free(offsets);
    try std.testing.expectEqualSlices(?u64, &.{ 20, 30, 10 }, offsets);
}

test "cold reuse verifies complete Xorbs at both ends of a resized file" {
    const a = std.testing.allocator;
    const one: hashing.Node = .{ .hash = hashing.data("a"), .size = 1 };
    const two: hashing.Node = .{ .hash = hashing.data("bb"), .size = 2 };
    const extra: hashing.Node = .{ .hash = hashing.data("xyz"), .size = 3 };
    const left: Term = .{ .hash = one.hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    const right: Term = .{ .hash = try hashing.xorb(a, &.{ two, one }), .range = .{ .start = 0, .end = 2 }, .unpacked_length = 3 };
    var inserted = try XorbMatches.init(&.{ left, right }, &.{ one, extra, two, one });
    try std.testing.expectEqual(0, (try inserted.next(a)).?.offset);
    const tail = (try inserted.next(a)).?;
    try std.testing.expectEqual(4, tail.offset);
    try std.testing.expectEqual(2, tail.start);
    try std.testing.expectEqual(4, tail.end);
    try std.testing.expect(try inserted.next(a) == null);

    var deleted = try XorbMatches.init(&.{ left, right }, &.{ two, one });
    try std.testing.expectEqual(right.hash, (try deleted.next(a)).?.term.hash);
    try std.testing.expect(try deleted.next(a) == null);
    var repeated = try XorbMatches.init(&.{ left, left }, &.{one});
    try std.testing.expect(try repeated.next(a) != null);
    try std.testing.expect(try repeated.next(a) == null);
}

test "partial Xorbs, incorrect sizes and different bytes never qualify for cold reuse" {
    const a = std.testing.allocator;
    const node: hashing.Node = .{ .hash = hashing.data("a"), .size = 1 };
    const terms = [_]Term{
        .{ .hash = node.hash, .range = .{ .start = 1, .end = 2 }, .unpacked_length = 1 },
        .{ .hash = try hashing.xorb(a, &.{ node, node }), .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 },
        .{ .hash = hashing.data("b"), .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 },
        .{ .hash = node.hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 2 },
    };
    var m = try XorbMatches.init(&terms, &@as([5]hashing.Node, @splat(node)));
    try std.testing.expect(try m.next(a) == null);
    try std.testing.expectError(error.InvalidChunkSize, XorbMatches.init(&terms, &.{.{ .hash = node.hash, .size = 0 }}));
}

test "cold reuse finds moved Xorbs in file order between aligned matches" {
    const a = std.testing.allocator;
    var nodes: [9]hashing.Node = undefined;
    for (&nodes, 0..) |*node, i| node.* = .{ .hash = hashing.data(&.{@intCast(i)}), .size = i + 1 };
    const first: Term = .{ .hash = nodes[0].hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    const middle: Term = .{ .hash = try hashing.xorb(a, nodes[5..7]), .range = .{ .start = 0, .end = 2 }, .unpacked_length = 13 };
    const other: Term = .{ .hash = try hashing.xorb(a, nodes[2..4]), .range = .{ .start = 0, .end = 2 }, .unpacked_length = 7 };
    const last: Term = .{ .hash = nodes[8].hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 9 };
    var m = try XorbMatches.init(&.{ first, middle, other, last }, &nodes);
    for ([_]usize{ 0, 2, 5, 8 }, [_]u64{ 0, 3, 15, 36 }) |start, offset| {
        const hit = (try m.next(a)).?;
        try std.testing.expectEqual(start, hit.start);
        try std.testing.expectEqual(offset, hit.offset);
        try std.testing.expectEqual(hit.term.hash, try hashing.xorb(a, nodes[start..hit.end]));
    }
    try std.testing.expect(try m.next(a) == null);
}

test "a moved run continues beyond the search budget up to the aligned suffix" {
    const a = std.testing.allocator;
    var nodes: [256]hashing.Node = undefined;
    for (&nodes, 0..) |*node, i| node.* = .{ .hash = hashing.data(&.{@intCast(i)}), .size = 1 };
    var terms: [129]Term = undefined;
    for (terms[0..128], nodes[64..192]) |*term, node|
        term.* = .{ .hash = node.hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    terms[128] = .{ .hash = nodes[255].hash, .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };

    var m = try XorbMatches.init(&terms, &nodes);
    for (64..192) |i| try std.testing.expectEqual(i, (try m.next(a)).?.offset);
    try std.testing.expectEqual(0, m.budget);
    try std.testing.expectEqual(255, (try m.next(a)).?.offset);
    try std.testing.expect(try m.next(a) == null);
}

test "equal-size relocation is bounded and preserves the aligned suffix" {
    const a = std.testing.allocator;
    const node: hashing.Node = .{ .hash = hashing.data("a"), .size = 1 };
    const last: Term = .{ .hash = hashing.data("z"), .range = .{ .start = 0, .end = 1 }, .unpacked_length = 1 };
    var nodes: [512]hashing.Node = @splat(node);
    nodes[nodes.len - 1].hash = last.hash;
    const miss: Term = .{ .hash = hashing.data("different"), .range = .{ .start = 0, .end = 32 }, .unpacked_length = 32 };
    var m = try XorbMatches.init(&.{ miss, last }, &nodes);
    try std.testing.expectEqual(nodes.len - 1, (try m.next(a)).?.start);
    try std.testing.expectEqual(0, m.budget);
    try std.testing.expect(try m.next(a) == null);
}

test "cold reuse verifies a prepended Xorb across shifted chunk boundaries" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const n = constants.max_chunk_size;
    const prefix = n + 22;
    const data = try a.alloc(u8, prefix + 4 * n);
    defer a.free(data);
    @memset(data[0 .. prefix + n], 0);
    var rng = std.Random.DefaultPrng.init(42);
    rng.random().bytes(data[prefix + n ..]);

    const old = try chunker.chunkBuffer(a, data[prefix..]);
    defer a.free(old);
    var tree: hashing.Aggregator = .{};
    for (old) |chunk| try tree.add(.{ .hash = chunk.hash, .size = chunk.data.len });
    const term: Term = .{
        .hash = try tree.root(),
        .unpacked_length = @intCast(tree.size),
        .range = .{ .start = 0, .end = @intCast(old.len) },
    };
    const new = try chunker.chunkBuffer(a, data);
    defer a.free(new);
    const nodes = try a.alloc(hashing.Node, new.len);
    defer a.free(nodes);
    for (new, nodes) |chunk, *node| node.* = .{ .hash = chunk.hash, .size = chunk.data.len };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, data, 0);
    var m = try XorbMatches.init(&.{term}, nodes);
    m.source = .{ .io = io, .file = file };
    const initial = m;
    try std.testing.expect(try m.recover(a, term, prefix));
    m = initial;
    const hit = (try m.next(a)).?;
    try std.testing.expectEqual(2, hit.term.range.start);
    try std.testing.expectEqual(3, hit.start);
    try std.testing.expectEqual(nodes.len, hit.end);
    try std.testing.expectEqual(data.len, hit.offset + hit.term.unpacked_length);
    try std.testing.expect(try m.next(a) == null);

    m = initial;
    nodes[nodes.len - 1].hash[0] ^= 1;
    try std.testing.expect(try m.next(a) == null);
    nodes[nodes.len - 1].hash[0] ^= 1;
    m = initial;
    try file.writePositionalAll(io, "x", prefix);
    try std.testing.expect(try m.next(a) == null);
    m = initial;
    try file.setLength(io, prefix);
    try std.testing.expect(try m.next(a) == null);
}

test "rewrite detection keeps natural, forced and shifted boundaries" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const n = constants.max_chunk_size;
    const data = try a.alloc(u8, 8 * n);
    defer a.free(data);
    const buf = try a.alloc(u8, n);
    defer a.free(buf);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "source", .{ .read = true });
    defer file.close(io);
    var rng = std.Random.DefaultPrng.init(52);
    rng.random().bytes(data);
    @memset(data[0..n], 0);
    try file.writePositionalAll(io, data, 0);
    const chunks = try chunker.chunkBuffer(a, data);
    defer a.free(chunks);
    var offset: u64 = 0;
    for (chunks[0 .. chunks.len - 1]) |chunk| {
        offset += chunk.data.len;
        try std.testing.expect(try XorbMatches.boundary(io, file, offset, buf));
    }

    // The old first term ends one byte past a forced cut. Only alignment
    // from the end of the shortened file can produce a match.
    const size = 8 << 20;
    try file.setLength(io, size);
    const first: Term = .{ .hash = hashing.zero, .range = .{ .start = 0, .end = 2 }, .unpacked_length = n + 1 };
    var last = first;
    last.unpacked_length = size - first.unpacked_length;
    try std.testing.expect(!try XorbMatches.possible(&.{ first, last }, io, file, size, buf));
    last.unpacked_length += 1;
    try std.testing.expect(try XorbMatches.possible(&.{ first, last }, io, file, size, buf));
    try std.testing.expect(try XorbMatches.possible(&.{first}, io, file, size, buf));
}
