#![allow(dead_code)]

use std::time::Duration;

use hkdf::Hkdf;
use sha2::Sha256;
use snow::{Builder, HandshakeState as NoiseHandshakeState, TransportState};

use crate::config::validate_node_name;
use crate::config::AppConfig;
use crate::error::AppError;
use crate::identity::{Identity, InstanceId};

const AUTH_CONTEXT_VERSION: u8 = 1;
const NOISE_PSK_LABEL: &[u8] = b"tinytier-noise-psk";
const NOISE_PSK_LEN: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeSuite {
    NoiseXxpsk3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataCipher {
    Aes256Gcm,
    ChaCha20Poly1305,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeState {
    TransportOpen,
    HelloReceived,
    NoiseInProgress,
    SecureControlReady,
    AuthContextExchanged,
    CipherNegotiated,
    Established,
    Closing,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CipherCapabilities {
    pub supports_aes_gcm: bool,
    pub supports_chacha20: bool,
    pub aes_accel: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NegotiatedCipher {
    pub data_cipher: DataCipher,
}

#[derive(Debug, Clone)]
pub struct SecurityContext {
    pub handshake_suite: HandshakeSuite,
    pub preferred_data_ciphers: Vec<DataCipher>,
    pub owner_tombstone_ttl: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionRole {
    Initiator,
    Responder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionFailureReason {
    HelloTimeout,
    HelloMismatch,
    NoiseTimeout,
    AuthContextTimeout,
    AuthContextInvalid,
    CipherNegotiationFailed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientHello {
    pub protocol_version: u8,
    pub handshake_suite: HandshakeSuite,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthContext {
    pub node_name: String,
    pub instance_id: InstanceId,
    pub max_frame_size: u32,
    pub max_concurrent_streams: u32,
    pub capabilities: CipherCapabilities,
}

#[derive(Debug)]
pub struct EstablishedSession {
    pub transport: TransportState,
    pub remote_auth: AuthContext,
    pub negotiated_cipher: NegotiatedCipher,
}

impl EstablishedSession {
    pub fn encrypt_message(&mut self, payload: &[u8]) -> Result<Vec<u8>, AppError> {
        let mut out = vec![0_u8; payload.len() + 64];
        let len = self.transport.write_message(payload, &mut out)?;
        out.truncate(len);
        Ok(out)
    }

    pub fn decrypt_message(&mut self, payload: &[u8]) -> Result<Vec<u8>, AppError> {
        let mut out = vec![0_u8; payload.len()];
        let len = self.transport.read_message(payload, &mut out)?;
        out.truncate(len);
        Ok(out)
    }
}

impl SecurityContext {
    pub fn from_config(config: &AppConfig) -> Self {
        Self {
            handshake_suite: HandshakeSuite::NoiseXxpsk3,
            preferred_data_ciphers: vec![DataCipher::Aes256Gcm, DataCipher::ChaCha20Poly1305],
            owner_tombstone_ttl: config.owner_tombstone_ttl,
        }
    }

    pub fn describe(&self) -> String {
        format!(
            "handshake={} ciphers={} tombstone_ttl={}s",
            self.handshake_suite.as_spec(),
            self.preferred_data_ciphers.len(),
            self.owner_tombstone_ttl.as_secs(),
        )
    }

    pub fn negotiate_data_cipher(
        local: CipherCapabilities,
        remote: CipherCapabilities,
    ) -> Option<NegotiatedCipher> {
        if local.supports_aes_gcm
            && remote.supports_aes_gcm
            && local.aes_accel
            && remote.aes_accel
        {
            return Some(NegotiatedCipher {
                data_cipher: DataCipher::Aes256Gcm,
            });
        }

        if local.supports_chacha20 && remote.supports_chacha20 {
            return Some(NegotiatedCipher {
                data_cipher: DataCipher::ChaCha20Poly1305,
            });
        }

        None
    }

    pub fn local_capabilities(&self) -> CipherCapabilities {
        CipherCapabilities {
            supports_aes_gcm: true,
            supports_chacha20: true,
            aes_accel: detect_aes_acceleration(),
        }
    }

    pub fn build_client_hello(&self) -> ClientHello {
        ClientHello {
            protocol_version: 1,
            handshake_suite: self.handshake_suite,
        }
    }

    pub fn build_auth_context(&self, identity: &Identity, config: &AppConfig) -> AuthContext {
        AuthContext {
            node_name: identity.node_name().to_owned(),
            instance_id: *identity.instance_id(),
            max_frame_size: config.max_frame_size as u32,
            max_concurrent_streams: config.max_concurrent_streams as u32,
            capabilities: self.local_capabilities(),
        }
    }

    pub fn new_handshake(
        &self,
        role: SessionRole,
        token: &str,
    ) -> Result<NoiseHandshakeState, AppError> {
        let params: snow::params::NoiseParams = self
            .handshake_suite
            .as_spec()
            .parse()
            .map_err(|error: snow::Error| AppError::Noise(error.to_string()))?;
        let keypair = Builder::new(params.clone()).generate_keypair()?;
        let psk = derive_psk(token)?;
        let builder = Builder::new(params)
            .local_private_key(&keypair.private)
            .psk(3, &psk);

        match role {
            SessionRole::Initiator => Ok(builder.build_initiator()?),
            SessionRole::Responder => Ok(builder.build_responder()?),
        }
    }

    pub fn finalize_session(
        &self,
        transport: TransportState,
        remote_auth: AuthContext,
    ) -> Result<EstablishedSession, AppError> {
        let negotiated_cipher = Self::negotiate_data_cipher(
            self.local_capabilities(),
            remote_auth.capabilities,
        )
        .ok_or_else(|| {
            SessionFailureReason::CipherNegotiationFailed
                .protocol_error("cipher negotiation failed")
        })?;

        Ok(EstablishedSession {
            transport,
            remote_auth,
            negotiated_cipher,
        })
    }
}

impl HandshakeSuite {
    pub const fn as_spec(self) -> &'static str {
        match self {
            Self::NoiseXxpsk3 => "Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s",
        }
    }

    pub const fn as_u16(self) -> u16 {
        match self {
            Self::NoiseXxpsk3 => 1,
        }
    }

    pub const fn from_u16(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::NoiseXxpsk3),
            _ => None,
        }
    }
}

impl SessionFailureReason {
    pub const fn code(self) -> u16 {
        match self {
            Self::HelloTimeout => 1001,
            Self::HelloMismatch => 1002,
            Self::NoiseTimeout => 1003,
            Self::AuthContextTimeout => 1004,
            Self::AuthContextInvalid => 1005,
            Self::CipherNegotiationFailed => 1006,
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::HelloTimeout => "hello_timeout",
            Self::HelloMismatch => "hello_mismatch",
            Self::NoiseTimeout => "noise_timeout",
            Self::AuthContextTimeout => "auth_context_timeout",
            Self::AuthContextInvalid => "auth_context_invalid",
            Self::CipherNegotiationFailed => "cipher_negotiation_failed",
        }
    }

    pub fn protocol_error(self, detail: &str) -> AppError {
        AppError::Protocol(format!(
            "reason_code={} reason={} detail={detail}",
            self.code(),
            self.label(),
        ))
    }
}

impl ClientHello {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(5);
        out.push(self.protocol_version);
        out.extend_from_slice(&self.handshake_suite.as_u16().to_be_bytes());
        out.extend_from_slice(&0_u16.to_be_bytes());
        out
    }

    pub fn decode(payload: &[u8]) -> Result<Self, AppError> {
        if payload.len() != 5 {
            return Err(AppError::Protocol("invalid client hello length".to_owned()));
        }

        let handshake_suite = u16::from_be_bytes([payload[1], payload[2]]);
        let handshake_suite = HandshakeSuite::from_u16(handshake_suite)
            .ok_or_else(|| AppError::Protocol("unsupported handshake suite".to_owned()))?;

        Ok(Self {
            protocol_version: payload[0],
            handshake_suite,
        })
    }
}

impl AuthContext {
    pub fn encode(&self) -> Result<Vec<u8>, AppError> {
        let node_name = self.node_name.as_bytes();
        let node_name_len: u16 = node_name
            .len()
            .try_into()
            .map_err(|_| AppError::Protocol("node_name too long".to_owned()))?;

        let mut out = Vec::with_capacity(1 + 2 + node_name.len() + 16 + 4 + 4 + 2);
        out.push(AUTH_CONTEXT_VERSION);
        out.extend_from_slice(&node_name_len.to_be_bytes());
        out.extend_from_slice(node_name);
        out.extend_from_slice(&self.instance_id.as_bytes());
        out.extend_from_slice(&self.max_frame_size.to_be_bytes());
        out.extend_from_slice(&self.max_concurrent_streams.to_be_bytes());
        out.push(cipher_flags(self.capabilities));
        out.push(u8::from(self.capabilities.aes_accel));
        Ok(out)
    }

    pub fn decode(payload: &[u8]) -> Result<Self, AppError> {
        if payload.len() < 1 + 2 + 16 + 4 + 4 + 2 {
            return Err(AppError::Protocol("auth context too short".to_owned()));
        }
        if payload[0] != AUTH_CONTEXT_VERSION {
            return Err(AppError::Protocol("unsupported auth context version".to_owned()));
        }

        let name_len = u16::from_be_bytes([payload[1], payload[2]]) as usize;
        let fixed_offset = 3;
        let end_name = fixed_offset + name_len;
        let tail_len = 16 + 4 + 4 + 2;
        if payload.len() < end_name + tail_len {
            return Err(AppError::Protocol("truncated auth context".to_owned()));
        }

        let node_name = String::from_utf8(payload[fixed_offset..end_name].to_vec())
            .map_err(|_| AppError::Protocol("invalid auth node_name".to_owned()))?;
        validate_node_name(&node_name).map_err(|error| match error {
            AppError::InvalidConfig(message) => {
                AppError::Protocol(format!("invalid auth node_name: {message}"))
            }
            other => other,
        })?;
        let mut cursor = end_name;

        let mut instance_bytes = [0_u8; 16];
        instance_bytes.copy_from_slice(&payload[cursor..cursor + 16]);
        cursor += 16;

        let max_frame_size = u32::from_be_bytes(payload[cursor..cursor + 4].try_into().unwrap());
        cursor += 4;
        let max_concurrent_streams =
            u32::from_be_bytes(payload[cursor..cursor + 4].try_into().unwrap());
        cursor += 4;
        let cipher_flags = payload[cursor];
        cursor += 1;
        let aes_accel = payload[cursor] != 0;

        Ok(Self {
            node_name,
            instance_id: InstanceId::from_bytes(instance_bytes),
            max_frame_size,
            max_concurrent_streams,
            capabilities: capabilities_from_flags(cipher_flags, aes_accel),
        })
    }
}

fn derive_psk(token: &str) -> Result<[u8; NOISE_PSK_LEN], AppError> {
    let hkdf = Hkdf::<Sha256>::new(None, token.as_bytes());
    let mut psk = [0_u8; NOISE_PSK_LEN];
    hkdf.expand(NOISE_PSK_LABEL, &mut psk)
        .map_err(|_| AppError::Noise("failed to derive noise psk".to_owned()))?;
    Ok(psk)
}

fn cipher_flags(capabilities: CipherCapabilities) -> u8 {
    (u8::from(capabilities.supports_aes_gcm) << 0)
        | (u8::from(capabilities.supports_chacha20) << 1)
}

fn capabilities_from_flags(flags: u8, aes_accel: bool) -> CipherCapabilities {
    CipherCapabilities {
        supports_aes_gcm: flags & 0x01 != 0,
        supports_chacha20: flags & 0x02 != 0,
        aes_accel,
    }
}

fn detect_aes_acceleration() -> bool {
    #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
    {
        std::is_x86_feature_detected!("aes")
    }

    #[cfg(not(any(target_arch = "x86", target_arch = "x86_64")))]
    {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AuthContext, CipherCapabilities, ClientHello, DataCipher, HandshakeSuite, SecurityContext,
    };
    use crate::identity::InstanceId;

    #[test]
    fn prefers_aes_when_both_sides_have_acceleration() {
        let local = CipherCapabilities {
            supports_aes_gcm: true,
            supports_chacha20: true,
            aes_accel: true,
        };
        let remote = CipherCapabilities {
            supports_aes_gcm: true,
            supports_chacha20: true,
            aes_accel: true,
        };

        let negotiated = SecurityContext::negotiate_data_cipher(local, remote)
            .expect("cipher should negotiate");

        assert_eq!(negotiated.data_cipher, DataCipher::Aes256Gcm);
    }

    #[test]
    fn falls_back_to_chacha_without_mutual_aes_acceleration() {
        let local = CipherCapabilities {
            supports_aes_gcm: true,
            supports_chacha20: true,
            aes_accel: false,
        };
        let remote = CipherCapabilities {
            supports_aes_gcm: true,
            supports_chacha20: true,
            aes_accel: true,
        };

        let negotiated = SecurityContext::negotiate_data_cipher(local, remote)
            .expect("cipher should negotiate");

        assert_eq!(negotiated.data_cipher, DataCipher::ChaCha20Poly1305);
    }

    #[test]
    fn client_hello_round_trips() {
        let encoded = ClientHello {
            protocol_version: 1,
            handshake_suite: HandshakeSuite::NoiseXxpsk3,
        }
        .encode();

        let decoded = ClientHello::decode(&encoded).expect("client hello should decode");
        assert_eq!(decoded.protocol_version, 1);
        assert_eq!(decoded.handshake_suite, HandshakeSuite::NoiseXxpsk3);
    }

    #[test]
    fn auth_context_round_trips() {
        let context = AuthContext {
            node_name: "node-a".to_owned(),
            instance_id: InstanceId::from_bytes([7_u8; 16]),
            max_frame_size: 65536,
            max_concurrent_streams: 4096,
            capabilities: CipherCapabilities {
                supports_aes_gcm: true,
                supports_chacha20: true,
                aes_accel: false,
            },
        };

        let encoded = context.encode().expect("auth context should encode");
        let decoded = AuthContext::decode(&encoded).expect("auth context should decode");
        assert_eq!(decoded, context);
    }

    #[test]
    fn rejects_invalid_auth_context_node_name() {
        let context = AuthContext {
            node_name: "node a".to_owned(),
            instance_id: InstanceId::from_bytes([7_u8; 16]),
            max_frame_size: 65536,
            max_concurrent_streams: 4096,
            capabilities: CipherCapabilities {
                supports_aes_gcm: true,
                supports_chacha20: true,
                aes_accel: false,
            },
        };

        let encoded = context.encode().expect("auth context should encode");
        let error = AuthContext::decode(&encoded).expect_err("invalid node name should fail");
        assert!(matches!(error, crate::error::AppError::Protocol(_)));
    }
}
