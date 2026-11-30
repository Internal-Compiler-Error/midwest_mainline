//! Values the protocol fixes: changing one makes this client speak something other clients
//! don't. What a user may tune is in `tuning`.

use std::time::Duration;

/// BEP 3: the unit pieces are asked for in. Clients ask for 16 KiB and many refuse more.
pub const BLOCK_SIZE: usize = 16 * 1024;

/// BEP 9: metadata (the info dict) is exchanged in fixed 16KiB pieces, same size as BLOCK_SIZE
/// but conceptually distinct (one is torrent data, the other is the torrent's own metadata).
pub const METADATA_PIECE_SIZE: usize = 16 * 1024;

/// The largest block we serve. BEP 3 clients ask for 16 KiB; some go up to 128 KiB, and
/// libtorrent hangs up on a request for more.
pub const MAX_SERVED_BLOCK: u32 = 128 * 1024;

/// BEP 15: a connection ID may be used for a minute after it was received.
pub const UDP_CONNECTION_ID_TTL: Duration = Duration::from_secs(60);
