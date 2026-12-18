//! Offline snapshot benchmark for directory uploads

const std = @import("std");
const xet = @import("xet");
const Memory = @import("memory.zig");
const Output = @import("output.zig");
const MiB = 1024 * 1024;
const Temp = std.heap.smp_allocator;
const Case = enum {
    empty_tree,
    tiny_unique,
    tiny_duplicates,
    one_chunk_objects,
    large_random,
    large_zeros,
    warm_scan,
    warm_runs,
    edit_scan,
    edit_runs,
    edit_tail,
    edit_tail_stream,
    mixed_tree_scan,
    mixed_tree_runs,
    mixed_tree_events,
};

const Index = struct {
    nodes: []const xet.hash.Node,
    object: xet.Hash,
    file_id: xet.Hash,
    by_hash: std.AutoHashMapUnmanaged(xet.Hash, u32),
    queries: usize = 0,

    fn run(self: *const Index, start: usize, end: usize) xet.Upload.Run {
        return .{ .xorb_hash = self.object, .chunk_index_start = @intCast(start), .nodes = self.nodes[start..end] };
    }

    fn lookup(ctx: *anyopaque, alloc: std.mem.Allocator, hashes: []const xet.Hash) !?xet.Upload.Match {
        const self: *Index = @ptrCast(@alignCast(ctx));
        self.queries += 1;
        const start = self.by_hash.get(hashes[0]) orelse return null;
        const nodes = self.nodes[start..];
        var n: usize = 1;
        while (n < @min(hashes.len, nodes.len) and xet.hash.eql(hashes[n], nodes[n].hash)) n += 1;
        return .{ .xorb_hash = self.object, .chunk_index_start = start, .nodes = try alloc.dupe(xet.hash.Node, nodes[0..n]) };
    }

    fn deinit(self: *Index) void {
        self.by_hash.deinit(Temp);
        Temp.free(self.nodes);
    }
};

/// Obtains real committed placements through public APIs, fitting one unique file in one object and shard
fn seed(out: *Output, tmp: *const std.Io.File.Atomic, bytes: []const u8) !Index {
    var checksum: u64 = 0;
    out.seed_checksum = &checksum;
    defer out.seed_checksum = null;
    var upload = xet.Upload.init(Temp, out.store(), .{});
    defer upload.deinit();
    errdefer out.abort();
    const file = try upload.addBytes(0, bytes, .{ .max_xorb_size = 64 * MiB });
    try upload.close();
    try out.pump(&upload);
    try out.flush();
    try upload.finish();
    try out.file.sync(out.io);
    if (out.counts.objects != 1 or out.counts.shards != 1) return error.InvalidFixture;
    const stored = try Temp.alloc(u8, @intCast(out.offset));
    defer Temp.free(stored);
    const reader = if (tmp.file_exists)
        try tmp.dir.openFile(out.io, &std.fmt.hex(tmp.file_basename_hex), .{})
    else
        tmp.file;
    defer if (tmp.file_exists) reader.close(out.io);
    if (try reader.readPositionalAll(out.io, stored, 0) != stored.len) return error.IncompleteSeed;
    const split = stored.len - out.counts.shard_bytes;
    if (std.hash.Wyhash.hash(0, stored[0..split]) != checksum) return error.InvalidSeed;
    var target = try xet.Manifest.fromShard(Temp, stored[split..], file.file_hash);
    defer target.plan.deinit(Temp);
    errdefer Temp.free(target.chunks);
    if (target.plan.terms.len != 1 or target.plan.terms[0].range.start != 0 or target.chunks.len < 3) return error.InvalidFixture;
    var index: Index = .{
        .nodes = target.chunks,
        .object = target.plan.terms[0].hash,
        .file_id = file.file_hash,
        .by_hash = .empty,
    };
    errdefer index.by_hash.deinit(Temp);
    for (index.nodes, 0..) |node, i|
        try index.by_hash.putNoClobber(Temp, node.hash, @intCast(i));
    return index;
}

const Stats = struct {
    logical: u64 = 0,
    input: u64 = 0,
    files: usize = 0,
    inputs: usize = 0,
    reads: usize = 0,
    reuse: usize = 0,
    batches: usize = 0,
    ids: std.hash.Wyhash = .init(0),
};

fn publish(upload: *xet.Upload, out: *Output, stats: *Stats, last: bool) !void {
    try upload.close();
    try out.pump(upload);
    try out.flush();
    if (last) try upload.finish() else try upload.flushBatch();
    stats.batches += 1;
}

fn exercise(
    which: Case,
    factor: u16,
    out: *Output,
    index: *Index,
    original: []const u8,
    edited: []const u8,
    zeros: []const u8,
    middle: usize,
    dirty_start: usize,
    memory: *Memory,
    stats: *Stats,
) !xet.Hash {
    const is_warm = switch (which) {
        .warm_scan,
        .warm_runs,
        .edit_scan,
        .edit_runs,
        .edit_tail,
        .edit_tail_stream,
        .mixed_tree_scan,
        .mixed_tree_runs,
        .mixed_tree_events,
        => true,
        else => false,
    };
    var upload = xet.Upload.init(memory.allocator(), out.store(), .{
        .report_references = which == .mixed_tree_events,
        .dedup_source = if (is_warm) .{ .context = index, .query_fn = Index.lookup } else null,
        .compute = .{ .io = out.io },
    });
    defer upload.deinit();
    errdefer out.abort();
    const count: usize = @as(usize, factor) * @as(usize, switch (which) {
        .empty_tree, .tiny_unique, .tiny_duplicates => 4096,
        .one_chunk_objects => 512,
        .mixed_tree_scan, .mixed_tree_runs, .mixed_tree_events => 1024,
        else => 1,
    });
    var last_id = xet.hash.zero;
    const options: xet.Upload.FileOptions = .{
        .max_xorb_chunks = if (which == .one_chunk_objects) 1 else 8192,
        .max_xorb_size = MiB,
    };
    var tree_offset: usize = 0;
    for (0..count) |i| {
        var tiny: [32]u8 = @splat(0);
        std.mem.writeInt(u64, tiny[0..8], i, .little);
        const result = switch (which) {
            .mixed_tree_scan, .mixed_tree_runs, .mixed_tree_events => blk: {
                const chunk = i % index.nodes.len;
                if (chunk == 0) tree_offset = 0;
                const size: usize = @intCast(index.nodes[chunk].size);
                const clean = original[tree_offset..][0..size];
                tree_offset += size;
                if (i % 100 == 0 or which == .mixed_tree_scan) {
                    const bytes = if (i % 100 == 0) &tiny else clean;
                    stats.inputs += 1;
                    stats.input += bytes.len;
                    break :blk try upload.addBytes(i, bytes, options);
                }
                var file: xet.Upload.File = undefined;
                try upload.beginFile(&file, i, options);
                defer file.deinit();
                try file.reuse(index.run(chunk, chunk + 1));
                stats.reuse += 1;
                break :blk try file.finish();
            },
            .warm_runs, .edit_runs, .edit_tail, .edit_tail_stream => blk: {
                var file: xet.Upload.File = undefined;
                try upload.beginFile(&file, i, options);
                defer file.deinit();
                try file.reuse(index.run(0, if (which == .warm_runs) index.nodes.len else middle));
                stats.reuse += 1;
                if (which != .warm_runs) {
                    const tail = edited[dirty_start..];
                    const bytes = if (which == .edit_runs) tail[0..@intCast(index.nodes[middle].size)] else tail;
                    const step = if (which == .edit_tail_stream) 64 * 1024 else bytes.len;
                    var parts = std.mem.window(u8, bytes, step, step);
                    while (parts.next()) |part| {
                        try file.write(part);
                        stats.inputs += 1;
                    }
                    stats.input += bytes.len;
                    if (which == .edit_runs) {
                        try file.reuse(index.run(middle + 1, index.nodes.len));
                        stats.reuse += 1;
                    }
                }
                break :blk try file.finish();
            },
            else => blk: {
                const bytes: []const u8 = switch (which) {
                    .empty_tree => "",
                    .tiny_unique, .one_chunk_objects => &tiny,
                    .tiny_duplicates => "same small file",
                    .large_random, .warm_scan => original,
                    .large_zeros => zeros,
                    .edit_scan => edited,
                    else => unreachable,
                };
                stats.input += bytes.len;
                stats.inputs += 1;
                break :blk try upload.addBytes(i, bytes, options);
            },
        };
        stats.files += 1;
        stats.logical += result.size;
        last_id = result.file_hash;
        stats.ids.update(&result.file_hash);
        try out.pump(&upload);
        if ((i + 1) % 256 == 0 and i + 1 < count) try publish(&upload, out, stats, false);
    }
    try publish(&upload, out, stats, true);
    return last_id;
}

/// Streams a caller-owned stable snapshot and drains new Xorbs between reads to bound the queue
fn directory(
    path: []const u8,
    tmp: *const std.Io.File.Atomic,
    out: *Output,
    memory: *Memory,
    stats: *Stats,
) !void {
    var root = try std.Io.Dir.cwd().openDir(out.io, path, .{ .iterate = true });
    defer root.close(out.io);
    var walker = try root.walk(Temp);
    defer if (@TypeOf(std.Io.Dir.Walker.deinit) == fn (*std.Io.Dir.Walker) void) walker.deinit() else walker.deinit(out.io);
    const buf = try Temp.alloc(u8, MiB);
    defer Temp.free(buf);
    var upload = xet.Upload.init(memory.allocator(), out.store(), .{ .report_references = false, .compute = .{ .io = out.io } });
    defer upload.deinit();
    errdefer out.abort();
    while (try walker.next(out.io)) |entry| {
        if (entry.kind != .file) continue;
        if (tmp.file_exists and std.mem.eql(u8, entry.basename, &std.fmt.hex(tmp.file_basename_hex))) {
            const candidate = try entry.dir.realPathFileAlloc(out.io, entry.basename, Temp);
            defer Temp.free(candidate);
            const sink = try tmp.dir.realPathFileAlloc(out.io, entry.basename, Temp);
            defer Temp.free(sink);
            if (std.mem.eql(u8, candidate, sink)) continue;
        }
        if (stats.files > 0 and stats.files % 256 == 0) try publish(&upload, out, stats, false);
        const src = try entry.dir.openFile(out.io, entry.basename, .{ .follow_symlinks = false });
        defer src.close(out.io);
        var file: xet.Upload.File = undefined;
        try upload.beginFile(&file, stats.files, .{ .max_xorb_size = MiB });
        defer file.deinit();
        var offset: u64 = 0;
        while (true) {
            stats.reads += 1;
            const n = try src.readPositional(out.io, &.{buf}, offset);
            if (n == 0) break;
            try file.write(buf[0..n]);
            offset += n;
            stats.inputs += 1;
            stats.input += n;
            try out.pump(&upload);
        }
        const result = try file.finish();
        stats.files += 1;
        stats.logical += result.size;
        try out.pump(&upload);
    }
    try publish(&upload, out, stats, true);
}

fn report(w: *std.Io.Writer, name: []const u8, out: *const Output, memory: *const Memory, stats: Stats, queries: usize, ns: i96) !void {
    if (memory.live.load(.monotonic) != 0) return error.AllocatorLeak;
    const sec = @as(f64, @floatFromInt(ns)) / std.time.ns_per_s;
    const mib_s = @as(f64, @floatFromInt(stats.logical)) / MiB / sec;
    try w.print("{s},{s},{d},{d},{d},{d:.3},{d:.2},{d:.0},{d},{d},{d},{d},{d},{d},{d},{d},{d},{d},{d},{d},{d}\n", .{
        name,                         @tagName(out.mode),            stats.files,         stats.logical, stats.input,        sec * 1000,      mib_s,              @as(f64, @floatFromInt(stats.files)) / sec,
        memory.peak.load(.monotonic), memory.calls.load(.monotonic), stats.inputs,        stats.reuse,   queries,            out.counts.refs, out.counts.objects, out.counts.shards,
        out.counts.bytes,             stats.batches,                 out.counts.peak_ops, stats.reads,   out.counts.submits,
    });
    try w.flush();
}

/// Runs the benchmark and prints one CSV row per case
pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    const mode: Output.Mode = if (args.len > 1) std.meta.stringToEnum(Output.Mode, args[1]) orelse return error.UnknownBackend else .serial;
    var backend: @import("backend.zig") = .{};
    const io = try backend.init(init, mode == .evented);
    defer backend.deinit();
    const use_dir = args.len > 2 and std.mem.eql(u8, args[2], "dir");
    if ((use_dir and args.len != 4) or (!use_dir and args.len > 3)) return error.InvalidArguments;
    var tmp = try std.Io.Dir.cwd().createFileAtomic(io, "xet-snapshot-bench", .{});
    defer tmp.deinit(io);
    var out = try Output.init(io, tmp.file, mode);
    defer out.deinit();
    var stdout_buf: [4096]u8 = undefined;
    var stdout = std.Io.File.Writer.init(.stdout(), io, &stdout_buf);
    const w = &stdout.interface;
    try w.writeAll("case,backend,files,logical_B,input_B,ms,MiB_s,files_s,xet_peak_B,allocator_calls,input_calls,reuse_calls,index_calls,ref_ops,object_puts,shard_puts,encoded_B,batches,peak_held_ops,source_reads,backend_submits\n");
    if (use_dir) {
        var memory: Memory = .{ .child = Temp };
        var stats: Stats = .{};
        const start = std.Io.Clock.awake.now(io);
        try directory(args[3], &tmp, &out, &memory, &stats);
        try out.file.sync(io);
        return report(w, "directory", &out, &memory, stats, 0, start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds);
    }
    const factor: u16 = if (args.len > 2) try std.fmt.parseInt(u16, args[2], 10) else 1;
    if (factor == 0) return error.InvalidArguments;
    const original = try Temp.alloc(u8, 8 * MiB);
    defer Temp.free(original);
    var prng = std.Random.DefaultPrng.init(20261129);
    prng.random().bytes(original);
    const zeros = try Temp.alloc(u8, original.len);
    defer Temp.free(zeros);
    @memset(zeros, 0);
    var index = try seed(&out, &tmp, original);
    defer index.deinit();
    const middle = index.nodes.len / 2;
    var dirty_start: usize = 0;
    for (index.nodes[0..middle]) |node| dirty_start += @intCast(node.size);
    const edited = try Temp.dupe(u8, original);
    defer Temp.free(edited);
    edited[dirty_start] ^= 1;

    var edited_id: ?xet.Hash = null;
    var tree_ids: ?u64 = null;
    for (std.enums.values(Case)) |which| {
        var memory: Memory = .{ .child = Temp };
        var stats: Stats = .{};
        index.queries = 0;
        out.counts = .{};
        const start = std.Io.Clock.awake.now(io);
        const id = try exercise(which, factor, &out, &index, original, edited, zeros, middle, dirty_start, &memory, &stats);
        try out.file.sync(io);
        const ns = start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;
        switch (which) {
            .warm_scan, .warm_runs => if (!xet.hash.eql(id, index.file_id) or out.counts.objects != 0) return error.InvalidWarmSnapshot,
            .edit_scan => {
                if (xet.hash.eql(id, index.file_id)) return error.UnchangedEdit;
                edited_id = id;
            },
            .edit_runs, .edit_tail, .edit_tail_stream => if (!xet.hash.eql(id, edited_id.?)) return error.InvalidEdit,
            .mixed_tree_scan => tree_ids = stats.ids.final(),
            .mixed_tree_runs, .mixed_tree_events => {
                if (stats.ids.final() != tree_ids.?) return error.InvalidDirectory;
                if ((which == .mixed_tree_events) != (out.counts.refs != 0)) return error.InvalidReferenceCount;
            },
            else => {},
        }
        try report(w, @tagName(which), &out, &memory, stats, index.queries, ns);
    }
}
