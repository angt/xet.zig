//! Transfer files by content ID. Start with Client for HTTP, Scan for local
//! identity, Upload for a custom store or Download for random access.
//! The caller supplies allocators, std.Io, file handles and output writers.
//! Publish a destination only after verification and a successful flush.

/// Upload, download and inspect reconstruction plans at one CAS endpoint.
pub const Client = @import("http.zig").Client;
/// Share request and staging limits across transfers on the same runtime.
pub const Budget = @import("budget.zig").Budget;
/// Select the runtime, size threshold and maximum lanes for one compute batch.
pub const Compute = @import("compute.zig");
/// Observe logical progress, payload traffic and active requests across clients.
pub const Stats = @import("stats.zig").Stats;
/// Share bounded, pinned runs of decoded bytes within one permission scope.
pub const Cache = @import("cache.zig");
/// Hash a stable file and optionally retain nodes or chunks for a later upload.
pub const Scan = @import("scan.zig");
/// Publish through a custom Store or drive each storage operation yourself.
pub const Upload = @import("upload.zig").Session;
/// Read exact byte ranges, share active work and drive manual reconstruction.
pub const Download = @import("download.zig");
/// Own the plan and expected chunks for one file selected from a shard.
pub const Manifest = @import("recon.zig").Manifest;
/// Accept encoded Xorbs and shards through caller-provided callbacks.
pub const Store = @import("store.zig").Store;
/// Look up trusted, immutable file contents by ID in a mapping or an open file.
pub const Pack = @import("pack.zig");
/// A binary Xet ID. Use hash.toHex and hash.fromHex at text boundaries.
pub const Hash = hash.Hash;
/// Find chunk boundaries in contiguous or fragmented input.
pub const chunker = @import("chunker.zig");
/// Compute chunk, verification, Xorb and file hashes in Xet format.
pub const hash = @import("hash.zig");
