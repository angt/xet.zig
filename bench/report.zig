//! All decisions are derived from raw samples, including when reading a baseline.
const std = @import("std");
const Sample = @import("measure.zig").Sample;
const Allocator = std.mem.Allocator;
const Text = []const u8;
const mib = 1048576.0;
pub const max_runs = 99;
pub const min_runs = 5;

pub const Config = struct {
    schema: u32,
    zig: Text,
    os: Text,
    arch: Text,
    cpu: Text,
    features: Text,
    mode: Text,
    lanes: usize,
    page: usize,
    cpus: usize,
    jobs: usize,
    size_mib: usize,
    pace_mib_s: usize,
    seed: u64,
    file_id: Text,
    chunks: usize,

    pub fn compatible(c: Config, other: Config) !void {
        inline for (@typeInfo(Config).@"struct".field_names) |key| {
            const x = @field(c, key);
            const y = @field(other, key);
            const same = if (@TypeOf(x) == Text) std.mem.eql(u8, x, y) else x == y;
            if (!same) {
                std.debug.print("Baseline mismatch in {s}\n", .{key});
                return error.IncompatibleBaseline;
            }
        }
    }
};

pub const Run = struct {
    config: Config,
    runs: usize,
    rows: []Row,
    threshold_pct: f64,
    regressions: usize = 0,
    next: Text = "",

    pub fn find(r: Run, name: Text) ?*Row {
        for (r.rows) |*row| if (std.mem.eql(u8, name, row.name)) return row;
        return null;
    }

    pub fn validate(r: Run, before: Run, subset: bool) !void {
        try r.config.compatible(before.config);
        if (before.runs == 0 or before.runs > max_runs or
            before.rows.len == 0 or before.rows.len > 128) return error.InvalidBaseline;
        if (!subset and r.rows.len != before.rows.len) return error.CaseMismatch;
        for (before.rows, 0..) |row, i| {
            if (row.samples.len != before.runs or row.bytes == 0) return error.InvalidBaseline;
            if (before.find(row.name).? != &before.rows[i]) return error.DuplicateCase;
            for (row.samples) |s| {
                if (s.wall_ns == 0 or s.overlap_bytes > s.written_bytes or
                    s.peak_bytes > s.allocated_bytes or s.unaligned_writes > s.write_calls)
                    return error.InvalidBaseline;
            }
        }
        for (r.rows) |row| {
            const old = before.find(row.name) orelse {
                std.debug.print("Missing baseline for {s}\n", .{row.name});
                return error.CaseMismatch;
            };
            if (row.bytes != old.bytes) return error.CaseMismatch;
            if (row.source_hash != old.source_hash) return error.SourceMismatch;
        }
    }

    pub fn summarize(r: *Run, before: ?Run) !void {
        r.regressions = 0;
        for (r.rows) |*row| {
            row.summary = summarizeRow(row.samples);
            row.mib_per_s = number(row.bytes) / mib * 1e9 / row.summary.?.wall_ns.median;
            if (before) |old| {
                const prev = old.find(row.name).?;
                const old_rss = stats(prev.samples, "rss_bytes");
                if ((old_rss.median > 0) != (row.summary.?.rss_bytes.median > 0))
                    return error.RssAvailabilityChanged;
                row.change = compare(prev.samples, row.samples, r.threshold_pct);
                if (row.change.?.status == .regress) r.regressions += 1;
            }
        }
    }
};

pub const Row = struct {
    name: Text,
    bytes: usize,
    samples: []Sample,
    source_hash: u64 = 0,
    mib_per_s: f64 = 0,
    summary: ?Summary = null,
    change: ?Comparison = null,
};

const Stat = struct {
    median: f64,
    mad: f64,
    p90: f64,

    fn noise(s: Stat) f64 {
        return if (s.median == 0) 0 else 100 * s.mad / s.median;
    }
};

const Summary = struct {
    wall_ns: Stat,
    cpu_ns: Stat,
    total_ns: Stat,
    sync_ns: Stat,
    peak_bytes: Stat,
    allocations: Stat,
    allocated_bytes: Stat,
    rss_bytes: Stat,
    minor_faults: Stat,
    file_reads: Stat,
    unaligned_writes: Stat,
    fetches: Stat,
    reused_bytes: Stat,
    encoded_bytes: Stat,
    read_calls: Stat,
    read_cpu_ns: Stat,
    concurrent_reads: Stat,
    write_calls: Stat,
    write_cpu_ns: Stat,
    written_bytes: Stat,
    other_cpu_ns: Stat,
    overlap_pct: Stat,
};

fn mid(sorted: []const f64) f64 {
    return (sorted[sorted.len / 2] + sorted[(sorted.len - 1) / 2]) / 2;
}

fn stats(samples: []const Sample, comptime field: Text) Stat {
    var buf: [max_runs]f64 = undefined;
    const values = buf[0..samples.len];
    for (samples, values) |s, *v| {
        v.* = if (comptime std.mem.eql(u8, field, "total_ns"))
            number(s.wall_ns) + number(s.sync_ns)
        else if (comptime std.mem.eql(u8, field, "overlap_pct"))
            100 * number(s.overlap_bytes) / @max(number(s.written_bytes), 1)
        else if (comptime std.mem.eql(u8, field, "other_cpu_ns"))
            number(s.cpu_ns -| s.read_cpu_ns -| s.write_cpu_ns)
        else
            number(@field(s, field));
    }
    std.mem.sort(f64, values, {}, std.sort.asc(f64));
    const median = mid(values);
    const p90 = values[@divCeil(9 * values.len, 10) - 1];
    for (values) |*v| v.* = @abs(v.* - median);
    std.mem.sort(f64, values, {}, std.sort.asc(f64));
    return .{ .median = median, .mad = mid(values), .p90 = p90 };
}

fn summarizeRow(samples: []const Sample) Summary {
    var summary: Summary = undefined;
    inline for (@typeInfo(Summary).@"struct".field_names) |name| {
        @field(summary, name) = stats(samples, name);
    }
    return summary;
}

fn number(n: anytype) f64 {
    return @floatFromInt(n);
}

const Status = enum { steady, gain, noisy, regress, short };
const Change = struct {
    pct: ?f64,
    status: Status,
};

const Comparison = struct {
    base_ns: f64,
    wall_ns: Change,
    cpu_ns: Change,
    total_ns: Change,
    peak_bytes: Change,
    allocations: Change,
    allocated_bytes: Change,
    rss_bytes: Change,
    file_reads: Change,
    write_calls: Change,
    unaligned_writes: Change,
    fetches: Change,
    encoded_bytes: Change,
    status: Status,
};

const io_metrics = .{ "file_reads", "write_calls", "unaligned_writes", "fetches" };
const metrics = .{
    "wall_ns", "cpu_ns", "total_ns", "peak_bytes", "allocations", "allocated_bytes", "rss_bytes", "encoded_bytes",
} ++ io_metrics;

fn classify(old: Stat, new: Stat, threshold: f64, enough: bool) Change {
    const pct = if (old.median > 0) 100 * (new.median - old.median) / old.median else null;
    const diff = new.median - old.median;
    const limit = old.median * threshold / 100;
    const noise = 3 * @max(old.mad, new.mad);
    const status: Status = if (!enough) .short else if (@abs(diff) <= limit)
        .steady
    else if (@abs(diff) <= noise)
        .noisy
    else if (diff > 0)
        .regress
    else
        .gain;
    return .{ .pct = pct, .status = status };
}

fn compare(old: []const Sample, new: []const Sample, threshold: f64) Comparison {
    var result: Comparison = undefined;
    result.status = .steady;
    result.base_ns = stats(old, "wall_ns").median;
    const enough = old.len >= min_runs and new.len >= min_runs;
    inline for (metrics) |name| {
        const prev = stats(old, name);
        const cur = stats(new, name);
        // Some process CPU clocks are too coarse for short workloads.
        const change: Change = if (comptime std.mem.eql(u8, name, "cpu_ns")) blk: {
            if (prev.median == 0 or cur.median == 0) break :blk .{ .pct = null, .status = .steady };
            break :blk classify(prev, cur, threshold, enough);
        } else classify(prev, cur, threshold, enough);
        @field(result, name) = change;
        // A faster wall time must never cancel out increased CPU or memory.
        if (@backingInt(change.status) > @backingInt(result.status)) result.status = change.status;
    }
    return result;
}

test "median, nearest-rank p90 and MAD resist a single outlier" {
    const samples = [_]Sample{
        .{ .wall_ns = 101 }, .{ .wall_ns = 10000 }, .{ .wall_ns = 99 },
        .{ .wall_ns = 100 }, .{ .wall_ns = 97 },
    };
    const s = stats(&samples, "wall_ns");
    try std.testing.expectEqual(@as(f64, 100), s.median);
    try std.testing.expectEqual(@as(f64, 1), s.mad);
    try std.testing.expectEqual(@as(f64, 10000), s.p90);
    try std.testing.expectEqual(@as(f64, 99.5), stats(samples[1..], "wall_ns").median);
}

test "short runs, exact threshold, noise and new allocations" {
    const old: [5]Sample = @splat(.{ .wall_ns = 100 });
    var new: [5]Sample = @splat(.{ .wall_ns = 105 });
    try std.testing.expectEqual(Status.steady, compare(&old, &new, 5).status);
    try std.testing.expectEqual(Status.short, compare(old[0..3], &new, 5).status);
    for (&new, [_]u64{ 90, 100, 110, 120, 130 }) |*sample, n| sample.wall_ns = n;
    try std.testing.expectEqual(Status.noisy, compare(&old, &new, 5).status);
    for (&new) |*sample| sample.* = .{ .wall_ns = 80, .peak_bytes = 8 };
    const result = compare(&old, &new, 5);
    try std.testing.expectEqual(Status.regress, result.status);
    try std.testing.expectEqual(Status.gain, result.wall_ns.status);
    try std.testing.expectEqual(null, result.peak_bytes.pct);
}

test "CPU, durability, allocation count and payload size can independently regress" {
    const old: [5]Sample = @splat(.{ .wall_ns = 100, .cpu_ns = 80, .encoded_bytes = 10 });
    inline for (.{ "cpu_ns", "sync_ns", "allocations", "encoded_bytes" }) |field| {
        var new = old;
        for (&new) |*sample| @field(sample, field) += 25;
        try std.testing.expectEqual(Status.regress, compare(&old, &new, 5).status);
    }
}

test "a source win cannot mask short-match regressions" {
    const cases = [_]struct { name: Text, old: u64, new: u64, status: Status }{
        .{ .name = "codec.source", .old = 18568, .new = 14496, .status = .gain },
        .{ .name = "codec.token4", .old = 11706, .new = 15467, .status = .regress },
        .{ .name = "codec.token5", .old = 11322, .new = 13910, .status = .regress },
        .{ .name = "lz4.token4", .old = 2623, .new = 3542, .status = .regress },
        .{ .name = "lz4.token5", .old = 2535, .new = 3153, .status = .regress },
        .{ .name = "lz4.token6", .old = 2369, .new = 2824, .status = .regress },
        .{ .name = "lz4.token8", .old = 2127, .new = 2401, .status = .regress },
        .{ .name = "lz4.token12", .old = 1839, .new = 1819, .status = .steady },
        .{ .name = "lz4.token32", .old = 1455, .new = 1102, .status = .gain },
    };
    // Replay the observed medians as synthetic samples, independent of host speed.
    var samples: [2][cases.len][min_runs]Sample = undefined;
    var rows: [2][cases.len]Row = undefined;
    for (&rows, &samples, 0..) |*side, *values, i| {
        for (side, values, cases) |*row, *series, c| {
            const us = if (i == 0) c.old else c.new;
            series.* = @splat(.{ .wall_ns = us * 1000 });
            row.* = .{ .name = c.name, .bytes = 1, .samples = series };
        }
    }
    const before: Run = .{
        .config = std.mem.zeroes(Config),
        .rows = &rows[0],
        .threshold_pct = 5,
        .runs = min_runs,
    };
    var after = before;
    after.rows = &rows[1];
    try after.validate(before, false);
    try after.summarize(before);
    for (after.rows, cases) |row, c| try std.testing.expectEqual(c.status, row.change.?.status);
    try std.testing.expectEqual(6, after.regressions);
    after.rows[0].source_hash = 1;
    try std.testing.expectError(error.SourceMismatch, after.validate(before, false));
}

// Format first, then measure every cell. Wide counters cannot move one row
// out of alignment. All cells are ASCII so byte counts equal terminal widths.
fn Table(comptime columns: usize) type {
    return struct {
        const Self = @This();
        rows: std.ArrayList([columns]Text) = .empty,
        widths: [columns]usize = @splat(0),

        fn add(t: *Self, a: Allocator, cells: [columns]Text) !void {
            for (&t.widths, cells) |*width, cell| width.* = @max(width.*, cell.len);
            try t.rows.append(a, cells);
        }

        fn print(t: Self, w: *std.Io.Writer) !void {
            for (t.rows.items) |row| {
                for (row, t.widths, 0..) |cell, width, i| {
                    if (i != 0) try w.splatByteAll(' ', 2 + width - cell.len);
                    try w.writeAll(cell);
                    if (i == 0) try w.splatByteAll(' ', width - cell.len);
                }
                try w.writeByte('\n');
            }
        }
    };
}

const fmt = std.fmt.allocPrint;

fn fixed(a: Allocator, n: f64) !Text {
    return fmt(a, "{d:.2}", .{n});
}

fn integer(a: Allocator, n: f64) !Text {
    return fmt(a, "{d:.0}", .{n});
}

fn delta(a: Allocator, change: Change, current: f64) !Text {
    const mark: Text = switch (change.status) {
        .regress => "!",
        .noisy => "~",
        else => "",
    };
    const pct = change.pct orelse return if (current == 0) "-" else fmt(a, "{s}new", .{mark});
    return fmt(a, "{s}{s}{d:.1}%", .{ mark, if (pct > 0) "+" else "", pct });
}

pub fn render(a: Allocator, w: *std.Io.Writer, run: Run) !void {
    const cfg = run.config;
    try w.print("xet bench   Zig {s}   {s} {s}   {s}   {s}   SIMD {d}   {d} B pages\n", .{
        cfg.zig, cfg.os, cfg.arch, cfg.cpu, cfg.mode, cfg.lanes, cfg.page,
    });
    try w.print("{d} MiB   {d} chunks   jobs {d}   runs {d} + 1 warmup   all outputs checked\n", .{
        cfg.size_mib, cfg.chunks, cfg.jobs, run.runs,
    });
    var speed: Table(11) = .{};
    var counts: Table(8) = .{};
    var io: Table(10) = .{};
    var diff: Table(11) = .{};
    var ops: Table(5) = .{};
    try speed.add(a, .{
        "case",     "MiB",     "MiB/s",  "wall ms", "p90 ms", "MAD %", "CPU ms",
        "peak KiB", "sum KiB", "allocs", "RSS MiB",
    });
    try counts.add(a, .{
        "case", "enc bytes", "reuse MiB", "fetches", "pread", "pwrite", "off page", "faults",
    });
    try io.add(a, .{
        "case", "net reads", "peak", "writes", "3+ %", "read CPU", "write CPU", "other CPU", "sync", "total",
    });
    try diff.add(a, .{
        "case", "base ms", "wall", "CPU", "total", "peak", "sum", "allocs", "RSS", "encoded", "signal",
    });
    try ops.add(a, .{ "case", "pread", "pwrite", "off page", "fetches" });
    for (run.rows) |row| {
        const m = row.summary.?;
        const size = number(row.bytes) / mib;
        try speed.add(a, .{
            row.name,
            try integer(a, size),
            try fixed(a, row.mib_per_s),
            try fixed(a, m.wall_ns.median / 1e6),
            try fixed(a, m.wall_ns.p90 / 1e6),
            try fixed(a, m.wall_ns.noise()),
            if (m.cpu_ns.median == 0) "-" else try fixed(a, m.cpu_ns.median / 1e6),
            try fixed(a, m.peak_bytes.median / 1024),
            try fixed(a, m.allocated_bytes.median / 1024),
            try integer(a, m.allocations.median),
            if (m.rss_bytes.median == 0) "-" else try fixed(a, m.rss_bytes.median / mib),
        });
        if (m.fetches.median != 0 or m.file_reads.median != 0 or m.write_calls.median != 0 or
            m.encoded_bytes.median != 0 or m.reused_bytes.median != 0)
        {
            try counts.add(a, .{
                row.name,
                if (m.encoded_bytes.median == 0) "-" else try integer(a, m.encoded_bytes.median),
                if (m.reused_bytes.median == 0) "-" else try fixed(a, m.reused_bytes.median / mib),
                try integer(a, m.fetches.median),
                try integer(a, m.file_reads.median),
                try integer(a, m.write_calls.median),
                if (m.write_calls.median == 0) "-" else try integer(a, m.unaligned_writes.median),
                if (m.rss_bytes.median == 0) "-" else try integer(a, m.minor_faults.median),
            });
        }
        if (m.write_calls.median != 0 or m.read_calls.median != 0) {
            const reads = m.read_calls.median > 0;
            const writes = m.write_calls.median > 0;
            try io.add(a, .{
                row.name,
                if (reads) try integer(a, m.read_calls.median) else "-",
                if (reads) try integer(a, m.concurrent_reads.median) else "-",
                if (writes) try integer(a, m.write_calls.median) else "-",
                if (writes) try fixed(a, m.overlap_pct.median) else "-",
                if (reads) try fixed(a, m.read_cpu_ns.median / 1e6) else "-",
                if (writes) try fixed(a, m.write_cpu_ns.median / 1e6) else "-",
                try fixed(a, m.other_cpu_ns.median / 1e6),
                if (m.sync_ns.median == 0) "-" else try fixed(a, m.sync_ns.median / 1e6),
                try fixed(a, m.total_ns.median / 1e6),
            });
        }
        if (row.change) |d| {
            try diff.add(a, .{
                row.name,
                try fixed(a, d.base_ns / 1e6),
                try delta(a, d.wall_ns, m.wall_ns.median),
                if (d.cpu_ns.pct == null) "-" else try delta(a, d.cpu_ns, m.cpu_ns.median),
                if (m.sync_ns.median == 0) "-" else try delta(a, d.total_ns, m.total_ns.median),
                try delta(a, d.peak_bytes, m.peak_bytes.median),
                try delta(a, d.allocated_bytes, m.allocated_bytes.median),
                try delta(a, d.allocations, m.allocations.median),
                try delta(a, d.rss_bytes, m.rss_bytes.median),
                try delta(a, d.encoded_bytes, m.encoded_bytes.median),
                @tagName(d.status),
            });
            var changed = false;
            inline for (io_metrics) |field| {
                const metric = @field(d, field);
                if (metric.pct) |pct| {
                    if (pct != 0) changed = true;
                } else if (@field(m, field).median != 0) changed = true;
            }
            if (changed) try ops.add(a, .{
                row.name,
                try delta(a, d.file_reads, m.file_reads.median),
                try delta(a, d.write_calls, m.write_calls.median),
                try delta(a, d.unaligned_writes, m.unaligned_writes.median),
                try delta(a, d.fetches, m.fetches.median),
            });
        }
    }
    try w.writeAll("\nMedians   Wall excludes sync. Heap shows peak and cumulative growth." ++
        " RSS covers the HTTP client.\n");
    try speed.print(w);
    if (counts.rows.items.len > 1) {
        try w.writeAll("\nWork   Fetches count source opens. Off page counts writes ending between page boundaries.\n");
        try counts.print(w);
    }
    if (io.rows.items.len > 1) {
        try w.writeAll("\nI/O in ms   Peak concurrent socket reads. 3+ measures bytes at write depth 3+.\n");
        try io.print(w);
    }
    if (diff.rows.items.len > 1) {
        try w.print(
            "\nChange vs baseline   Lower is better. Threshold {d:.1}% and 3 x MAD.   ! regress   ~ noisy\n",
            .{run.threshold_pct},
        );
        try diff.print(w);
        if (ops.rows.items.len > 1) {
            try w.writeAll("\nChanges in I/O counts\n");
            try ops.print(w);
        }
        if (run.rows[0].change.?.status == .short)
            try w.writeAll("Too few samples for a verdict.\n")
        else
            try w.print("Regressions   {d} of {d} cases\n", .{ run.regressions, run.rows.len });
    }
    if (run.find("hash.std")) |ref| if (run.find("hash.xet")) |local| {
        const pct = 100 * (local.summary.?.wall_ns.median / ref.summary.?.wall_ns.median - 1);
        try w.print("\nXet vs Zig   {s}{d:.2}% single-thread hash time\n", .{ if (pct > 0) "+" else "", pct });
    };
    try w.print("\nNext   {s}\n", .{run.next});
}

pub fn suggest(a: Allocator, run: Run) !Text {
    for ([_]Status{ .regress, .short, .noisy }) |status| {
        var largest: f64 = -1;
        var target: Text = "";
        var metric: Text = "";
        for (run.rows) |row| {
            const d = row.change orelse continue;
            if (d.status != status) continue;
            if (status == .short) return "Use at least 5 samples on both sides before judging a change.";
            inline for (metrics) |name| {
                const change = @field(d, name);
                const magnitude = @abs(change.pct orelse std.math.inf(f64));
                if (change.status == status and magnitude > largest) {
                    largest = magnitude;
                    target = row.name;
                    metric = name;
                }
            }
        }
        if (target.len != 0) {
            const action = if (status == .regress)
                "Investigate"
            else if (run.runs < 11)
                "Repeat both builds with --runs 11"
            else
                "Isolate this case on an idle host";
            return fmt(a, "{s}   {s} / {s}   {s}", .{ action, target, metric, location(target) });
        }
    }
    // A matched cost breakdown is evidence about the measured calls only.
    // Ask for a control before attributing the unmeasured remainder to hashing.
    for ([_]Text{ "http.fast", "http.paced", "pull.file", "pull.overwrite" }) |key| {
        const row = run.find(key) orelse continue;
        const m = row.summary.?;
        const read = m.read_cpu_ns.median;
        const write = m.write_cpu_ns.median;
        const other = m.other_cpu_ns.median;
        if (m.cpu_ns.median == 0) continue;
        if (m.sync_ns.median > m.wall_ns.median)
            return fmt(a, "{s} spends more time syncing than transferring. Check pull.write.", .{key});
        const target = if (read >= write and read >= other)
            "socket reads. Compare http.fast and http.paced in src/transport.zig."
        else if (write >= other)
            "positional writes. Compare pull.write, pull.file and pull.overwrite."
        else
            "other work. Isolate verification with hash.batch and pull.memory.";
        return fmt(a, "{s}   {d:.0}% of CPU in {s}", .{
            key, 100 * @max(read, write, other) / m.cpu_ns.median, target,
        });
    }
    if (run.find("hash.std")) |ref| if (run.find("hash.xet")) |local| {
        if (ref.summary.?.wall_ns.median <= local.summary.?.wall_ns.median)
            return "Zig matched or beat Xet. Repeat hash with --runs 11 before keeping the local fast path.";
    };
    var slowest = run.rows[0];
    for (run.rows[1..]) |row| {
        if (row.summary.?.cpu_ns.median > slowest.summary.?.cpu_ns.median) slowest = row;
    }
    return fmt(a, "{s} used the most CPU per trial. Inspect {s}", .{ slowest.name, location(slowest.name) });
}

fn location(name: Text) Text {
    const hints = .{
        .{ "http.upload", "src/http.zig and src/store.zig" },
        .{ "http.batch", "src/http.zig and src/download.zig" },
        .{ "http.views", "src/http.zig and src/cache.zig" },
        .{ "push.sync", "src/store.zig and src/xorb.zig" },
        .{ "push.queued", "src/concurrent.zig and src/upload.zig" },
        .{ "push.relocated", "src/dedup.zig and src/upload.zig" },
        .{ "pack.ranges", "src/download.zig and src/pack.zig" },
        .{ "lz4", "src/lz4.zig" },
        .{ "hash", "src/blake3.zig and src/hash.zig" },
        .{ "scan", "src/scan.zig and src/chunker.zig" },
        .{ "codec", "src/lz4.zig and src/xorb.zig" },
        .{ "push", "src/upload.zig and src/store.zig" },
        .{ "pull", "src/concurrent.zig and src/verify.zig" },
        .{ "pack", "src/pack.zig" },
        .{ "cache", "src/cache.zig" },
        .{ "http", "src/transport.zig and src/concurrent.zig" },
    };
    inline for (hints) |hint| if (std.mem.startsWith(u8, name, hint[0])) return hint[1];
    return "bench/suite.zig";
}

test "wide cells right-align the entire column" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var t: Table(3) = .{};
    try t.add(a, .{ "case", "ms", "%" });
    try t.add(a, .{ "abcde", "1000", "2" });
    try t.add(a, .{ "tiny", "1", "99" });
    var out: std.Io.Writer.Allocating = .init(a);
    try t.print(&out.writer);
    try std.testing.expectEqualStrings("case     ms   %\nabcde  1000   2\ntiny      1  99\n", out.written());
}

test "baseline checks every sample and allows only explicit subsets" {
    var samples = [_]Sample{.{ .cpu_ns = 11, .wall_ns = 10 }};
    var rows = [_]Row{
        .{ .name = "a", .bytes = 100, .samples = &samples },
        .{ .name = "b", .bytes = 200, .samples = &samples },
    };
    const before: Run = .{
        .config = std.mem.zeroes(Config),
        .rows = &rows,
        .threshold_pct = 5,
        .runs = 1,
    };
    var r = before;
    r.rows = rows[0..1];
    try r.validate(before, true);
    try std.testing.expectError(error.CaseMismatch, r.validate(before, false));
    rows[1].name = "a";
    try std.testing.expectError(error.DuplicateCase, r.validate(before, true));
    rows[1].name = "b";
    samples[0].wall_ns = 0;
    try std.testing.expectError(error.InvalidBaseline, r.validate(before, true));
}

test "memory churn, process RSS and I/O counts catch regressions despite faster wall time" {
    const old: [5]Sample = @splat(.{
        .wall_ns = 100,
        .cpu_ns = 80,
        .peak_bytes = 12,
        .allocated_bytes = 24,
        .allocations = 2,
        .rss_bytes = 64,
    });
    inline for (.{ "allocations", "allocated_bytes", "rss_bytes" } ++ io_metrics) |field| {
        var new = old;
        for (&new) |*sample| {
            sample.wall_ns = 50;
            @field(sample, field) += 64;
        }
        const changes = compare(&old, &new, 5);
        try std.testing.expectEqual(Status.gain, changes.wall_ns.status);
        try std.testing.expectEqual(Status.regress, @field(changes, field).status);
        try std.testing.expectEqual(Status.regress, changes.status);
    }
}
