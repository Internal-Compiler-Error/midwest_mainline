use crate::blocklist::Blocklist;
use crate::config::{ClientId, Encryption, SettingsWatch};
use crate::net::Net;
use crate::tuning::Tuning;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

#[derive(Debug, Clone)]
pub struct Identity {
    pub peer_id: [u8; 20],
    /// Only `.port()` is actually used as a bind address: `bt_client::accept_incoming` listens
    /// on that port on both an IPv4 and an IPv6 socket regardless of which family `serving`
    /// itself is, so we accept inbound connections over either.
    pub serving: SocketAddr,
    /// we run a DHT node: announced in the handshake, and followed by a Port message
    pub dht: bool,
    pub encryption: Encryption,
    /// what we call ourselves; `peer_id` was made from it
    pub client: ClientId,
    /// the interface everything we send goes through (see `net`)
    pub net: Net,
    /// addresses never dialled or accepted
    pub blocklist: Blocklist,
    /// the settings as they are now; what was copied out of them above is what the client
    /// started with
    pub settings: SettingsWatch,
}

impl Identity {
    /// The tunables as they are set now. A copy, so nothing is held while it's used.
    pub fn tuning(&self) -> Tuning {
        self.settings.borrow().tuning
    }

    /// The port peers are told they can dial us on (BEP 10's `p`): none while we hide behind
    /// a proxy, where nothing listens and the port would be one more thing known about us.
    pub fn advertised_port(&self) -> Option<u16> {
        (!self.net.hides_address()).then(|| self.serving.port())
    }

    /// The DHT node's UDP port: uTP has the listen port's number, and a node's port is its own
    /// business (BEP 5 carries it in the Port message), so the next one up keeps it stable
    /// across restarts and one thing to forward.
    pub fn dht_port(&self) -> u16 {
        let port = self.serving.port();
        if port == u16::MAX { port - 1 } else { port + 1 }
    }
}

/// A fresh peer id of this client's own, in the Azureus style other clients recognise:
/// `-DL0100-` (version 0.1.0) then twelve random bytes. A session's comes from its settings,
/// which may name another client (`Settings::client_id`).
pub fn random_peer_id() -> [u8; 20] {
    ClientId::ours().peer_id()
}

/// Where sockets bind: every interface, except in unit tests, which keep to loopback so macOS's
/// firewall doesn't ask about each freshly built test binary.
pub(crate) const BIND_V4: Ipv4Addr = if cfg!(test) {
    Ipv4Addr::LOCALHOST
} else {
    Ipv4Addr::UNSPECIFIED
};
pub(crate) const BIND_V6: Ipv6Addr = if cfg!(test) {
    Ipv6Addr::LOCALHOST
} else {
    Ipv6Addr::UNSPECIFIED
};
