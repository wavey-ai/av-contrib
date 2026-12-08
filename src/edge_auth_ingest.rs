//! Fast-MAC edge authentication (`needletail-edge-auth`) helpers for contributor
//! ingest frontends (RTMP, SRT, RIST, DAW/AEP1 UDP, and HTTP ingest/ops).
//!
//! Everything here is fail-closed when an [`EdgeAuthGate`] is active:
//! - Ingest paths require `PERM_PUBLISH` and exact stream binding (unless the
//!   ticket carries `FLAG_WILDCARD_STREAM`).
//! - Ops/status paths (`/api/*`, `/metrics`) require `PERM_ADMIN`.
//! - Long-lived sessions re-check `ArcSwap<AuthControlSnapshot>` via
//!   `is_session_alive` (~15 ns) so 1-second control-plane revocations and
//!   epoch bumps take effect immediately mid-stream.

use crate::audio_epoch_hls::rendition_stream_id;
use crate::soundkit_v2::soundkit_group_payload_kind;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use dashmap::DashMap;
use http::StatusCode;
use music_audio_session::DecodedMultichannelAudioGroup;
use needletail_edge_auth::{
    extract_ticket_from_http, AuthError, AuthorizedSession, EdgeAuthGate, FLAG_WILDCARD_STREAM,
    PERM_PUBLISH, TICKET_BYTES,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
#[cfg(feature = "srt-ingest")]
use tracing::warn;

/// 4-byte prefix for the 60-byte DAW/AEP1 UDP authentication registration datagram:
/// `b"NTA1" || raw_56_byte_ticket`.
pub const NTA1_AUTH_MAGIC: &[u8; 4] = b"NTA1";

/// Total wire length of an `NTA1` UDP authentication registration datagram.
pub const NTA1_AUTH_DATAGRAM_LEN: usize = NTA1_AUTH_MAGIC.len() + TICKET_BYTES;

/// Instant positive acknowledgement reply sent to a UDP publisher after a valid `NTA1` handshake.
pub const NTA1_AUTH_OK: &[u8; 6] = b"NTA1OK";

/// Instant negative acknowledgement reply sent to a UDP publisher after a rejected `NTA1` handshake.
pub const NTA1_AUTH_NO: &[u8; 6] = b"NTA1NO";

/// The ingress grant active when this publisher's AEP1 datagram arrived.
/// Repair symbols carry no independent stream ID. Enforce the grant against
/// fully recovered media before it can reach a rendition or the mesh lane.
#[derive(Clone)]
pub struct Aep1UdpPublishGrant {
    gate: EdgeAuthGate,
    session: AuthorizedSession,
    base_stream_id: u64,
}

impl std::fmt::Debug for Aep1UdpPublishGrant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Aep1UdpPublishGrant")
            .finish_non_exhaustive()
    }
}

impl Aep1UdpPublishGrant {
    pub fn new(gate: EdgeAuthGate, session: AuthorizedSession, base_stream_id: u64) -> Self {
        Self {
            gate,
            session,
            base_stream_id,
        }
    }

    pub(crate) fn session(&self) -> AuthorizedSession {
        self.session
    }

    pub(crate) fn check_group(&self, group: &DecodedMultichannelAudioGroup) -> Result<(), String> {
        if self.session.perms & PERM_PUBLISH == 0 {
            return Err(AuthError::MissingPermission.to_string());
        }
        let payload_kind = soundkit_group_payload_kind(group)?;
        let stream_id = rendition_stream_id(self.base_stream_id, group.group_id, payload_kind)?;
        if self.session.flags & FLAG_WILDCARD_STREAM == 0 && self.session.stream_id != stream_id {
            return Err(AuthError::StreamMismatch.to_string());
        }
        check_session_alive_for_stream(&self.gate, &self.session, stream_id, unix_now_sec())
            .map_err(|error| error.to_string())
    }
}

/// Current Unix wall-clock timestamp in whole seconds.
#[inline]
pub fn unix_now_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Parse a static bootstrap signing key argument of the form `<kid>:<32-byte-base64url>`.
pub fn parse_edge_auth_key_arg(raw: &str) -> Result<(u16, [u8; 32]), String> {
    let trimmed = raw.trim();
    let (kid_str, key_b64) = trimmed
        .split_once(':')
        .ok_or_else(|| "expected `<kid>:<32-byte-base64url>`".to_string())?;
    let kid: u16 = kid_str
        .trim()
        .parse()
        .map_err(|err| format!("invalid edge-auth key id `{}`: {err}", kid_str.trim()))?;
    let key_b64 = key_b64.trim().trim_end_matches('=');
    let decoded = URL_SAFE_NO_PAD
        .decode(key_b64.as_bytes())
        .map_err(|err| format!("invalid base64url key material for kid {kid}: {err}"))?;
    let key: [u8; 32] = decoded.try_into().map_err(|v: Vec<u8>| {
        format!(
            "edge-auth key for kid {kid} must decode to exactly 32 bytes, got {}",
            v.len()
        )
    })?;
    Ok((kid, key))
}

/// Extract an optional numeric `stream_id` and ticket string from protocol-specific
/// ingest credentials:
/// - SRT AccessControl streamid: `#!::r=<stream_id>,t=<ticket>` or `#!::t=<ticket>`
///   (other keys such as `m=publish` are ignored; `token=<ticket>` is also accepted).
/// - RTMP stream key / RIST CNAME auth string: `<stream_id>:<ticket>`, `bearer:<ticket>`,
///   `<stream_id>?t=<ticket>`, or bare `<ticket>`.
pub fn parse_stream_and_ticket(raw: &str) -> (Option<u64>, Option<&str>) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return (None, None);
    }

    // SRT AccessControl syntax: `#!::r=<stream_id>,t=<ticket>` or `#!::t=<ticket>`
    if let Some(rest) = trimmed.strip_prefix("#!::") {
        let mut stream_id: Option<u64> = None;
        let mut ticket: Option<&str> = None;
        for part in rest.split(',') {
            let Some((k, v)) = part.split_once('=') else {
                continue;
            };
            let key = k.trim();
            let val = v.trim();
            if val.is_empty() {
                continue;
            }
            match key {
                "r" => {
                    if let Ok(id) = val.parse::<u64>() {
                        stream_id = Some(id);
                    } else if let Some(tail) = val.rsplit('/').next() {
                        if let Ok(id) = tail.parse::<u64>() {
                            stream_id = Some(id);
                        }
                    }
                }
                "t" | "token" => {
                    ticket = Some(val);
                }
                _ => {}
            }
        }
        return (stream_id, ticket);
    }

    // Query-style RTMP stream key: `<stream_id>?t=<ticket>` or `<name>?t=<ticket>`
    if let Some((prefix, query)) = trimmed.split_once('?') {
        let stream_id = prefix.trim().parse::<u64>().ok();
        let ticket = extract_ticket_from_http(None, Some(query));
        return (stream_id, ticket);
    }

    // Colon-delimited RTMP stream key / RIST CNAME: `<stream_id>:<ticket>` or `bearer:<ticket>`
    if let Some((left, right)) = trimmed.split_once(':') {
        let left = left.trim();
        let right = right.trim();
        let ticket = (!right.is_empty()).then_some(right);
        if let Ok(id) = left.parse::<u64>() {
            return (Some(id), ticket);
        }
        if left.eq_ignore_ascii_case("bearer") {
            return (None, ticket);
        }
        return (None, ticket);
    }

    // Bare numeric stream id without a ticket (e.g. RTMP key "2001"): no ticket present.
    if let Ok(id) = trimmed.parse::<u64>() {
        return (Some(id), None);
    }

    // Bare ticket `<ticket>`
    (None, Some(trimmed))
}

/// Authorize a protocol ingest credential string (`RTMP` stream key, `SRT` streamid,
/// or `RIST` CNAME/auth string), strictly requiring `PERM_PUBLISH`.
pub fn authorize_ingest_ticket(
    gate: &EdgeAuthGate,
    raw: &str,
    fallback_stream_id: u64,
    now_sec: u64,
) -> Result<AuthorizedSession, AuthError> {
    let (parsed_stream_id, ticket) = parse_stream_and_ticket(raw);
    let Some(ticket) = ticket else {
        return Err(AuthError::MissingToken);
    };
    let stream_id = parsed_stream_id.unwrap_or(fallback_stream_id);
    gate.authorize_b64(ticket, PERM_PUBLISH, stream_id, now_sec)
}

/// Zero-crypto (~15 ns) liveness check for an already-admitted session publishing to
/// `stream_id`, enforcing expiry, tenant suspension, tenant/stream grant epochs, and
/// session revocations (including `stream_min_epoch` for wildcard-stream tickets).
#[inline]
pub fn check_session_alive_for_stream(
    gate: &EdgeAuthGate,
    session: &AuthorizedSession,
    stream_id: u64,
    now_sec: u64,
) -> Result<(), AuthError> {
    let mut effective = *session;
    if stream_id != 0 {
        effective.stream_id = stream_id;
    }
    gate.is_session_alive(&effective, now_sec)
}

/// Map an [`AuthError`] to an HTTP status code.
#[inline]
pub fn auth_error_http_status(err: AuthError) -> StatusCode {
    match err {
        AuthError::MissingToken
        | AuthError::MalformedEncoding
        | AuthError::InvalidMagic
        | AuthError::UnsupportedVersion(_)
        | AuthError::UnknownKey(_)
        | AuthError::InvalidMac
        | AuthError::Expired => StatusCode::UNAUTHORIZED,
        AuthError::MissingPermission
        | AuthError::StreamMismatch
        | AuthError::TenantSuspended
        | AuthError::TenantEpochRevoked
        | AuthError::StreamEpochRevoked
        | AuthError::SessionRevoked => StatusCode::FORBIDDEN,
        AuthError::TenantCapExceeded => StatusCode::TOO_MANY_REQUESTS,
    }
}

/// Lock-free peer authorization table for DAW/AEP1 UDP and pure-Rust RIST ingest.
///
/// Publishers register their `SocketAddr` by sending a 60-byte `NTA1` datagram
/// (`b"NTA1" || raw_56_byte_ticket`) carrying `PERM_PUBLISH`. Subsequent media
/// datagrams pay only a lock-free `DashMap` lookup + `ArcSwap` snapshot check
/// (~15 ns), immediately dropping traffic on 1-second tenant/stream epoch bumps
/// or session revocations.
#[derive(Debug, Default)]
pub struct Aep1UdpAuthTable {
    peers: DashMap<SocketAddr, AuthorizedSession>,
}

impl Aep1UdpAuthTable {
    pub fn new() -> Self {
        Self {
            peers: DashMap::new(),
        }
    }

    /// Authenticate a 60-byte `b"NTA1" || raw_56_byte_ticket` datagram and bind
    /// `peer -> AuthorizedSession`.
    ///
    /// On failure, any existing valid binding for `peer` is left untouched so a
    /// spoofed invalid datagram cannot evict a legitimate publisher.
    pub fn register_datagram(
        &self,
        peer: SocketAddr,
        datagram: &[u8],
        gate: &EdgeAuthGate,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        if datagram.len() != NTA1_AUTH_DATAGRAM_LEN || &datagram[..4] != NTA1_AUTH_MAGIC {
            return Err(AuthError::MalformedEncoding);
        }
        let raw: &[u8; TICKET_BYTES] = datagram[4..NTA1_AUTH_DATAGRAM_LEN]
            .try_into()
            .map_err(|_| AuthError::MalformedEncoding)?;
        let claimed_stream_id = u64::from_be_bytes(raw[16..24].try_into().unwrap());
        let session = gate.authorize_raw(raw, PERM_PUBLISH, claimed_stream_id, now_sec)?;
        self.peers.insert(peer, session);
        Ok(session)
    }

    /// Authenticate a base64url ticket string (`<stream_id>:<ticket>`, `<ticket>`,
    /// or `#!::...`) and bind `peer -> AuthorizedSession`.
    pub fn register_ticket_b64(
        &self,
        peer: SocketAddr,
        raw: &str,
        fallback_stream_id: u64,
        gate: &EdgeAuthGate,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        let session = authorize_ingest_ticket(gate, raw, fallback_stream_id, now_sec)?;
        self.peers.insert(peer, session);
        Ok(session)
    }

    /// Hot-path (~15 ns) check that `peer` is registered, holds `PERM_PUBLISH`,
    /// is permitted to publish to `stream_id`, and has not expired or been revoked
    /// in the latest `EdgeAuthGate` control snapshot.
    #[inline]
    pub fn check_peer(
        &self,
        peer: &SocketAddr,
        stream_id: u64,
        gate: &EdgeAuthGate,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        let Some(entry) = self.peers.get(peer) else {
            return Err(AuthError::MissingToken);
        };
        let session = *entry;
        drop(entry);

        if (session.perms & PERM_PUBLISH) != PERM_PUBLISH {
            return Err(AuthError::MissingPermission);
        }
        if (session.flags & FLAG_WILDCARD_STREAM) == 0 && session.stream_id != stream_id {
            return Err(AuthError::StreamMismatch);
        }
        if let Err(err) = check_session_alive_for_stream(gate, &session, stream_id, now_sec) {
            if !matches!(err, AuthError::StreamEpochRevoked)
                || (session.flags & FLAG_WILDCARD_STREAM) == 0
            {
                self.peers.remove(peer);
            }
            return Err(err);
        }
        Ok(session)
    }

    /// Hot-path (~15 ns) check that `peer` holds a currently alive `PERM_PUBLISH`
    /// session before spending CPU decoding a Media-FEC packet whose `stream_id`
    /// is not known until reassembly completes.
    #[inline]
    pub fn check_peer_alive(
        &self,
        peer: &SocketAddr,
        gate: &EdgeAuthGate,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        let Some(entry) = self.peers.get(peer) else {
            return Err(AuthError::MissingToken);
        };
        let session = *entry;
        drop(entry);

        if (session.perms & PERM_PUBLISH) != PERM_PUBLISH {
            return Err(AuthError::MissingPermission);
        }
        if let Err(err) = gate.is_session_alive(&session, now_sec) {
            self.peers.remove(peer);
            return Err(err);
        }
        Ok(session)
    }

    /// Evict expired or revoked peers from the table.
    pub fn prune_expired(&self, gate: &EdgeAuthGate, now_sec: u64) -> usize {
        let before = self.peers.len();
        self.peers
            .retain(|_, session| gate.is_session_alive(session, now_sec).is_ok());
        before.saturating_sub(self.peers.len())
    }

    pub fn remove(&self, peer: &SocketAddr) -> Option<AuthorizedSession> {
        self.peers.remove(peer).map(|(_, session)| session)
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }
}

/// Fail-closed `SrtAuth` authorizer backed by [`EdgeAuthGate`].
#[derive(Clone)]
pub struct EdgeAuthSrtAuthorizer {
    gate: EdgeAuthGate,
    fallback_stream_id: u64,
    passphrase: Option<String>,
}

impl EdgeAuthSrtAuthorizer {
    pub fn new(gate: EdgeAuthGate, fallback_stream_id: u64) -> Self {
        Self {
            gate,
            fallback_stream_id,
            passphrase: None,
        }
    }

    pub fn with_passphrase(mut self, passphrase: Option<String>) -> Self {
        self.passphrase = passphrase;
        self
    }

    pub fn authorize_stream_id(
        &self,
        stream_id: Option<&str>,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        let Some(raw) = stream_id else {
            return Err(AuthError::MissingToken);
        };
        authorize_ingest_ticket(&self.gate, raw, self.fallback_stream_id, now_sec)
    }
}

#[cfg(feature = "srt-ingest")]
impl upload_response::SrtAuth for EdgeAuthSrtAuthorizer {
    fn authenticate(&self, stream_id: Option<&str>) -> Option<Option<String>> {
        match self.authorize_stream_id(stream_id, unix_now_sec()) {
            Ok(_) => Some(self.passphrase.clone()),
            Err(err) => {
                warn!(
                    fallback_stream_id = self.fallback_stream_id,
                    error = %err,
                    "SRT publish rejected by edge auth"
                );
                None
            }
        }
    }
}

/// Fail-closed `PureRistAuth` authorizer backed by [`EdgeAuthGate`] and a lock-free
/// [`Aep1UdpAuthTable`].
///
/// Unregistered peers are always denied. Peers authenticate with a `PERM_PUBLISH`
/// `NTL1` ticket (via `NTA1` UDP registration or CNAME/auth registration) and are
/// checked on every received RIST packet against the live 1-second revocation snapshot.
#[derive(Clone)]
pub struct EdgeAuthRistAuthorizer {
    gate: EdgeAuthGate,
    stream_id: u64,
    peers: Arc<Aep1UdpAuthTable>,
}

impl EdgeAuthRistAuthorizer {
    pub fn new(gate: EdgeAuthGate, stream_id: u64, peers: Arc<Aep1UdpAuthTable>) -> Self {
        Self {
            gate,
            stream_id,
            peers,
        }
    }

    pub fn peers(&self) -> &Arc<Aep1UdpAuthTable> {
        &self.peers
    }

    /// Verify a RIST CNAME / auth string (`<stream_id>:<ticket>` or `<ticket>`)
    /// and authorize `peer` for publishing.
    pub fn authorize_peer_cname(
        &self,
        peer: SocketAddr,
        raw_cname: &str,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        self.peers
            .register_ticket_b64(peer, raw_cname, self.stream_id, &self.gate, now_sec)
    }

    /// Verify a 60-byte `NTA1` registration datagram and authorize `peer` for RIST publishing.
    pub fn authorize_peer_datagram(
        &self,
        peer: SocketAddr,
        datagram: &[u8],
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        self.peers
            .register_datagram(peer, datagram, &self.gate, now_sec)
    }

    /// Check whether `peer` is currently authorized to publish to `self.stream_id`.
    #[inline]
    pub fn check_peer(
        &self,
        peer: &SocketAddr,
        now_sec: u64,
    ) -> Result<AuthorizedSession, AuthError> {
        self.peers
            .check_peer(peer, self.stream_id, &self.gate, now_sec)
    }
}

impl upload_response::PureRistAuth for EdgeAuthRistAuthorizer {
    fn authenticate(&self, peer_addr: &SocketAddr) -> bool {
        self.check_peer(peer_addr, unix_now_sec()).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use needletail_edge_auth::{
        sign_ticket, sign_ticket_b64, tenant_id_from_str, AuthControlSnapshot, EdgeTicketClaims,
        TenantCaps, PERM_ADMIN, PERM_LISTEN, TICKET_VERSION,
    };
    use upload_response::PureRistAuth;
    #[cfg(feature = "srt-ingest")]
    use upload_response::SrtAuth;

    const TEST_KEY: [u8; 32] = [
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f, 0x10,
    ];
    const NOW_SEC: u64 = 1_900_000_000;

    fn make_gate() -> EdgeAuthGate {
        EdgeAuthGate::new(AuthControlSnapshot::with_single_key(7, TEST_KEY))
    }

    fn make_claims(perms: u8, stream_id: u64, flags: u16, epoch: u32) -> EdgeTicketClaims {
        EdgeTicketClaims {
            version: TICKET_VERSION,
            perms,
            kid: 7,
            flags,
            tenant_id: tenant_id_from_str("prj_av_contrib_test"),
            stream_id,
            session_id: 0x0102_0304_0506_0708,
            exp_sec: (NOW_SEC + 3600) as u32,
            grant_epoch: epoch,
        }
    }

    fn make_nta1(claims: &EdgeTicketClaims) -> [u8; NTA1_AUTH_DATAGRAM_LEN] {
        let raw = sign_ticket(claims, &TEST_KEY);
        let mut datagram = [0u8; NTA1_AUTH_DATAGRAM_LEN];
        datagram[..4].copy_from_slice(NTA1_AUTH_MAGIC);
        datagram[4..].copy_from_slice(&raw);
        datagram
    }

    #[test]
    fn parses_static_edge_auth_key_arg() {
        let encoded = URL_SAFE_NO_PAD.encode(TEST_KEY);
        let (kid, key) = parse_edge_auth_key_arg(&format!("42:{encoded}")).expect("valid key");
        assert_eq!(kid, 42);
        assert_eq!(key, TEST_KEY);

        // Tolerates optional whitespace and trailing '=' padding.
        let (kid2, key2) =
            parse_edge_auth_key_arg(&format!(" 7 : {encoded}= ")).expect("padded key");
        assert_eq!(kid2, 7);
        assert_eq!(key2, TEST_KEY);

        assert!(parse_edge_auth_key_arg("missing_colon").is_err());
        assert!(parse_edge_auth_key_arg("notanumber:AAAA").is_err());
        assert!(parse_edge_auth_key_arg("1:not-valid-base64!!!").is_err());
        assert!(parse_edge_auth_key_arg(&format!("1:{}", URL_SAFE_NO_PAD.encode([0u8; 16]))).is_err());
    }

    #[test]
    fn parses_srt_rtmp_and_rist_stream_and_ticket_formats() {
        let tok = sign_ticket_b64(&make_claims(PERM_PUBLISH, 2001, 0, 1), &TEST_KEY);

        // SRT formats
        assert_eq!(
            parse_stream_and_ticket(&format!("#!::r=2001,t={tok}")),
            (Some(2001), Some(tok.as_str()))
        );
        assert_eq!(
            parse_stream_and_ticket(&format!("#!::m=publish,t={tok},r=2001")),
            (Some(2001), Some(tok.as_str()))
        );
        assert_eq!(
            parse_stream_and_ticket(&format!("#!::t={tok}")),
            (None, Some(tok.as_str()))
        );
        assert_eq!(
            parse_stream_and_ticket(&format!("#!::r=live/2001,token={tok}")),
            (Some(2001), Some(tok.as_str()))
        );
        assert_eq!(parse_stream_and_ticket("#!::r=2001"), (Some(2001), None));

        // RTMP / RIST formats
        assert_eq!(
            parse_stream_and_ticket(&format!("2001:{tok}")),
            (Some(2001), Some(tok.as_str()))
        );
        assert_eq!(
            parse_stream_and_ticket(&tok),
            (None, Some(tok.as_str()))
        );
        assert_eq!(
            parse_stream_and_ticket(&format!("bearer:{tok}")),
            (None, Some(tok.as_str()))
        );
        assert_eq!(
            parse_stream_and_ticket(&format!("2001?t={tok}")),
            (Some(2001), Some(tok.as_str()))
        );
        assert_eq!(parse_stream_and_ticket("2001"), (Some(2001), None));
        assert_eq!(parse_stream_and_ticket("2001:"), (Some(2001), None));
        assert_eq!(parse_stream_and_ticket("   "), (None, None));
    }

    #[test]
    fn authorize_ingest_ticket_enforces_publish_perm_and_stream_binding() {
        let gate = make_gate();
        let pub_2001 = sign_ticket_b64(&make_claims(PERM_PUBLISH, 2001, 0, 3), &TEST_KEY);
        let listen_2001 = sign_ticket_b64(&make_claims(PERM_LISTEN, 2001, 0, 3), &TEST_KEY);
        let admin_2001 = sign_ticket_b64(&make_claims(PERM_ADMIN, 2001, 0, 3), &TEST_KEY);
        let wildcard_pub = sign_ticket_b64(
            &make_claims(PERM_PUBLISH, 0, FLAG_WILDCARD_STREAM, 3),
            &TEST_KEY,
        );

        // Valid SRT / RTMP / RIST publish tickets
        let s1 = authorize_ingest_ticket(&gate, &format!("#!::r=2001,t={pub_2001}"), 6, NOW_SEC)
            .expect("srt publish");
        assert_eq!(s1.stream_id, 2001);

        let s2 = authorize_ingest_ticket(&gate, &format!("2001:{pub_2001}"), 7, NOW_SEC)
            .expect("rtmp/rist publish");
        assert_eq!(s2.stream_id, 2001);

        // Bare ticket uses fallback_stream_id
        let s3 = authorize_ingest_ticket(&gate, &pub_2001, 2001, NOW_SEC).expect("bare publish");
        assert_eq!(s3.stream_id, 2001);

        // Wildcard ticket authorizes arbitrary stream_id
        authorize_ingest_ticket(&gate, &format!("9999:{wildcard_pub}"), 7, NOW_SEC)
            .expect("wildcard publish");

        // PERM_LISTEN and PERM_ADMIN without PERM_PUBLISH are rejected
        assert_eq!(
            authorize_ingest_ticket(&gate, &format!("#!::r=2001,t={listen_2001}"), 6, NOW_SEC),
            Err(AuthError::MissingPermission)
        );
        assert_eq!(
            authorize_ingest_ticket(&gate, &format!("2001:{listen_2001}"), 7, NOW_SEC),
            Err(AuthError::MissingPermission)
        );
        assert_eq!(
            authorize_ingest_ticket(&gate, &format!("2001:{admin_2001}"), 7, NOW_SEC),
            Err(AuthError::MissingPermission)
        );

        // Stream mismatch rejected (both explicit prefix and fallback)
        assert_eq!(
            authorize_ingest_ticket(&gate, &format!("2002:{pub_2001}"), 2001, NOW_SEC),
            Err(AuthError::StreamMismatch)
        );
        assert_eq!(
            authorize_ingest_ticket(&gate, &pub_2001, 2002, NOW_SEC),
            Err(AuthError::StreamMismatch)
        );

        // Missing token rejected
        assert_eq!(
            authorize_ingest_ticket(&gate, "2001", 2001, NOW_SEC),
            Err(AuthError::MissingToken)
        );
        assert_eq!(
            authorize_ingest_ticket(&gate, "#!::r=2001", 2001, NOW_SEC),
            Err(AuthError::MissingToken)
        );
    }

    #[test]
    fn udp_auth_table_nta1_binding_stream_check_and_1s_epoch_revocation() {
        let gate = make_gate();
        let table = Aep1UdpAuthTable::new();
        let peer: SocketAddr = "198.51.100.10:50001".parse().unwrap();
        let other_peer: SocketAddr = "198.51.100.11:50002".parse().unwrap();

        // Unregistered peer is rejected fail-closed.
        assert_eq!(
            table.check_peer(&peer, 2001, &gate, NOW_SEC),
            Err(AuthError::MissingToken)
        );

        // Malformed / short / wrong-magic NTA1 datagrams rejected.
        assert_eq!(
            table.register_datagram(peer, b"NTA1short", &gate, NOW_SEC),
            Err(AuthError::MalformedEncoding)
        );
        let mut wrong_magic = make_nta1(&make_claims(PERM_PUBLISH, 2001, 0, 5));
        wrong_magic[0] = b'X';
        assert_eq!(
            table.register_datagram(peer, &wrong_magic, &gate, NOW_SEC),
            Err(AuthError::MalformedEncoding)
        );

        // PERM_LISTEN ticket rejected during NTA1 handshake.
        let listen_datagram = make_nta1(&make_claims(PERM_LISTEN, 2001, 0, 5));
        assert_eq!(
            table.register_datagram(peer, &listen_datagram, &gate, NOW_SEC),
            Err(AuthError::MissingPermission)
        );
        assert!(table.is_empty());

        // Valid PERM_PUBLISH NTA1 handshake binds peer.
        let claims = make_claims(PERM_PUBLISH, 2001, 0, 5);
        let pub_datagram = make_nta1(&claims);
        let session = table
            .register_datagram(peer, &pub_datagram, &gate, NOW_SEC)
            .expect("valid NTA1");
        assert_eq!(session.stream_id, 2001);
        assert_eq!(session.tenant_id, claims.tenant_id);
        assert_eq!(table.len(), 1);

        // Hot-path check passes for stream 2001, rejects wrong stream & other peer.
        assert_eq!(table.check_peer(&peer, 2001, &gate, NOW_SEC), Ok(session));
        assert_eq!(
            table.check_peer(&peer, 2002, &gate, NOW_SEC),
            Err(AuthError::StreamMismatch)
        );
        assert_eq!(
            table.check_peer(&other_peer, 2001, &gate, NOW_SEC),
            Err(AuthError::MissingToken)
        );

        // A spoofed bad NTA1 packet from peer's address must NOT evict the valid session.
        let mut tampered_mac = pub_datagram;
        tampered_mac[44] ^= 0x01;
        assert_eq!(
            table.register_datagram(peer, &tampered_mac, &gate, NOW_SEC),
            Err(AuthError::InvalidMac)
        );
        let mut tampered_stream = pub_datagram;
        tampered_stream[20] ^= 0x01;
        assert!(table
            .register_datagram(peer, &tampered_stream, &gate, NOW_SEC)
            .is_err());
        assert_eq!(table.check_peer(&peer, 2001, &gate, NOW_SEC), Ok(session));

        // 1-second snapshot bump revokes tenant epoch immediately and evicts peer.
        let mut next = AuthControlSnapshot::with_single_key(7, TEST_KEY);
        next.version = 2;
        next.tenant_min_epoch.insert(claims.tenant_id, 6);
        assert!(gate.apply_snapshot(next));

        assert_eq!(
            table.check_peer(&peer, 2001, &gate, NOW_SEC + 1),
            Err(AuthError::TenantEpochRevoked)
        );
        assert!(table.is_empty());
    }

    #[test]
    fn udp_auth_table_enforces_wildcard_stream_revocation_and_suspension() {
        let gate = make_gate();
        let table = Aep1UdpAuthTable::new();
        let peer: SocketAddr = "198.51.100.20:51000".parse().unwrap();
        let claims = make_claims(PERM_PUBLISH, 0, FLAG_WILDCARD_STREAM, 4);
        table
            .register_datagram(peer, &make_nta1(&claims), &gate, NOW_SEC)
            .expect("wildcard NTA1");

        // Allowed on any stream initially.
        assert!(table.check_peer(&peer, 2001, &gate, NOW_SEC).is_ok());
        assert!(table.check_peer(&peer, 3001, &gate, NOW_SEC).is_ok());

        // Stream-specific epoch revocation blocks stream 2001 while leaving 3001 alive.
        let mut snap2 = AuthControlSnapshot::with_single_key(7, TEST_KEY);
        snap2.version = 2;
        snap2.stream_min_epoch.insert(2001, 5);
        assert!(gate.apply_snapshot(snap2));
        assert_eq!(
            table.check_peer(&peer, 2001, &gate, NOW_SEC + 1),
            Err(AuthError::StreamEpochRevoked)
        );
        assert!(table.check_peer(&peer, 3001, &gate, NOW_SEC + 1).is_ok());

        // Tenant suspension immediately kills all streams and evicts peer.
        let mut snap3 = AuthControlSnapshot::with_single_key(7, TEST_KEY);
        snap3.version = 3;
        snap3.tenant_caps.insert(
            claims.tenant_id,
            TenantCaps {
                suspended: true,
                ..Default::default()
            },
        );
        assert!(gate.apply_snapshot(snap3));
        assert_eq!(
            table.check_peer(&peer, 3001, &gate, NOW_SEC + 2),
            Err(AuthError::TenantSuspended)
        );
        assert!(table.is_empty());
    }

    #[cfg(feature = "srt-ingest")]
    #[test]
    fn srt_authorizer_enforces_publish_ticket_and_revocation() {
        let now = unix_now_sec();
        let gate = make_gate();
        let auth = EdgeAuthSrtAuthorizer::new(gate.clone(), 6);

        let mut claims = make_claims(PERM_PUBLISH, 2001, 0, 2);
        claims.exp_sec = (now + 3600) as u32;
        let pub_tok = sign_ticket_b64(&claims, &TEST_KEY);

        let mut listen_claims = claims;
        listen_claims.perms = PERM_LISTEN;
        let listen_tok = sign_ticket_b64(&listen_claims, &TEST_KEY);

        assert_eq!(auth.authenticate(None), None);
        assert_eq!(auth.authenticate(Some("#!::r=2001")), None);
        assert_eq!(
            auth.authenticate(Some(&format!("#!::r=2001,t={listen_tok}"))),
            None
        );
        assert_eq!(
            auth.authenticate(Some(&format!("#!::r=2001,t={pub_tok}"))),
            Some(None)
        );

        let mut revoked = AuthControlSnapshot::with_single_key(7, TEST_KEY);
        revoked.version = 2;
        revoked.tenant_min_epoch.insert(claims.tenant_id, 3);
        assert!(gate.apply_snapshot(revoked));
        assert_eq!(
            auth.authenticate(Some(&format!("#!::r=2001,t={pub_tok}"))),
            None
        );
    }

    #[test]
    fn rist_authorizer_is_fail_closed_and_enforces_epoch_revocation() {
        let now = unix_now_sec();
        let gate = make_gate();
        let peers = Arc::new(Aep1UdpAuthTable::new());
        let auth = EdgeAuthRistAuthorizer::new(gate.clone(), 1001, peers);
        let peer: SocketAddr = "203.0.113.5:5004".parse().unwrap();

        // Fail-closed before registration.
        assert!(!auth.authenticate(&peer));

        let mut claims = make_claims(PERM_PUBLISH, 1001, 0, 2);
        claims.exp_sec = (now + 3600) as u32;
        let pub_tok = sign_ticket_b64(&claims, &TEST_KEY);

        let mut listen_claims = claims;
        listen_claims.perms = PERM_LISTEN;
        let listen_tok = sign_ticket_b64(&listen_claims, &TEST_KEY);

        // PERM_LISTEN CNAME registration fails and peer remains denied.
        assert_eq!(
            auth.authorize_peer_cname(peer, &format!("1001:{listen_tok}"), now),
            Err(AuthError::MissingPermission)
        );
        assert!(!auth.authenticate(&peer));

        // Valid PERM_PUBLISH CNAME registration succeeds and allows RIST packets.
        auth.authorize_peer_cname(peer, &format!("1001:{pub_tok}"), now)
            .expect("valid RIST cname auth");
        assert!(auth.authenticate(&peer));

        // 1s epoch bump immediately rejects RIST peer.
        let mut revoked = AuthControlSnapshot::with_single_key(7, TEST_KEY);
        revoked.version = 2;
        revoked.tenant_min_epoch.insert(claims.tenant_id, 3);
        assert!(gate.apply_snapshot(revoked));
        assert!(!auth.authenticate(&peer));
    }
}
