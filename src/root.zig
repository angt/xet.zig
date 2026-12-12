//! Xet transfers for standard readers, writers and caller scheduled storage
//! Start with `Client`, which uploads files and downloads them into a writer

/// Connection to one Xet store
pub const Client = @import("http.zig").Client;
/// Bounded decoded Xorb runs shared by range readers and verified downloads
pub const Cache = @import("cache.zig");
/// Packs files and schedules storage writes or hands them to the caller
pub const Upload = @import("upload.zig").Session;
/// Schedules byte ranges and shares in-flight reads between callers
pub const Download = @import("download.zig");
/// Owned file layout and checked chunks from a shard
pub const Manifest = @import("recon.zig").ShardPlan;
/// Destination for Xorbs and shards
pub const Store = @import("store.zig").Store;
/// Immutable image of verified files, indexed by binary Xet ID
pub const Pack = @import("pack.zig");
/// A 32-byte Xet hash
pub const Hash = hash.Hash;
/// Canonical streaming chunker and parallel buffer iterator
pub const chunker = @import("chunker.zig");
/// Hashing and Merkle helpers
pub const hash = @import("hash.zig");
