//! Xet transfers over HTTP or caller-provided storage.
//! Use `Client` for CAS requests, `Upload` for custom storage and `Download` to share
//! active range reads.

/// HTTP client for a single content-addressed store.
pub const Client = @import("http.zig").Client;
/// Request, compute and staging limits shared by one or more clients.
pub const Budget = @import("budget.zig").Budget;
/// Runtime and scheduling for one batch of chunk work.
pub const Compute = @import("compute.zig");
/// Optional transfer counters shared by one or more clients.
pub const Stats = @import("stats.zig").Stats;
/// Bounded cache of decoded Xorb ranges. Borrowed bytes stay pinned until release.
pub const Cache = @import("cache.zig");
/// Reusable scratch for hashing local files and preparing uploads.
pub const Scan = @import("scan.zig");
/// Packs files into Xorbs and publishes shards through a caller-provided store.
pub const Upload = @import("upload.zig").Session;
/// Schedules byte ranges and shares overlapping reads while they are in flight.
pub const Download = @import("download.zig");
/// Owned file plan and expected chunk hashes from a shard.
pub const Manifest = @import("recon.zig").ShardPlan;
/// Destination for Xorbs and shards.
pub const Store = @import("store.zig").Store;
/// Immutable local files indexed by Xet ID. The caller must trust the payloads.
pub const Pack = @import("pack.zig");
/// Binary Xet ID. Use `hash.toHex` and `hash.fromHex` for text.
pub const Hash = hash.Hash;
/// Streaming and in-memory chunking with canonical or custom boundaries.
pub const chunker = @import("chunker.zig");
/// Xet hashes, Merkle trees and text encoding.
pub const hash = @import("hash.zig");
