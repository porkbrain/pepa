//! Wire protocol limits and URL query parameters.
//! Most values enter a service's protocol [hash](crate::hash_input), so
//! changing one reloads connected clients.

use std::time::Duration;

use pepa_primitives::Bytes;

use crate::Requests;

/// Maximum byte size of a client message or frame.
pub const MAX_MESSAGE: Bytes = Bytes::new(8 * 1024);
/// Maximum concurrent in-flight requests per connection (read or awaiting write).
pub const IN_FLIGHT: Requests = Requests::new(32);
/// Interval at which the server writes at least a heartbeat when otherwise idle.
pub const HEARTBEAT: Duration = Duration::from_secs(5);
/// Maximum silence before either peer treats the connection as dead.
pub const SILENCE: Duration = Duration::from_secs(20);
/// URL query parameter carrying the client's [`crate::ProtocolHash`].
pub const PROTOCOL_PARAM: &str = "protocol";
/// URL query parameter carrying a bearer token when query-parameter authentication is enabled.
pub const TOKEN_PARAM: &str = "token";

/// Maximum clock lead accepted on client idempotency keys.
pub use pepa_primitives::KEY_AHEAD;
/// Maximum age accepted on client idempotency keys.
pub use pepa_primitives::KEY_EXPIRY;

// A lost heartbeat mustn't end a live connection.
const _: () = assert!(HEARTBEAT.as_millis() * 2 < SILENCE.as_millis());
