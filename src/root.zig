//! Xet transfers for standard readers, writers and caller scheduled storage
//! Start with `Client`, which uploads files and downloads them into a writer

/// Connection to one Xet store
pub const Client = @import("http.zig").Client;
/// Plans files and queues storage work for the caller to run
pub const Upload = @import("upload.zig").Session;
/// Produces the copy and fetch operations that rebuild one file
pub const Download = @import("delta.zig").Cursor;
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
