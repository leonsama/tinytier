#![allow(dead_code)]

use bytes::{Buf, BufMut, Bytes};

use crate::error::AppError;
use crate::tunnel::{EgressPath, OpenStreamKind, StreamTransport, TunnelOpenRequest};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireVersion {
    V1,
}

impl WireVersion {
    pub const CURRENT: Self = Self::V1;

    pub const fn as_u8(self) -> u8 {
        match self {
            Self::V1 => 1,
        }
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::V1),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub version: WireVersion,
    pub frame_type: FrameType,
    pub flags: u16,
    pub stream_id: u32,
    pub payload_len: u32,
    pub reserved: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    OpenStream,
    OpenResult,
    StreamData,
    UdpPacket,
    CloseStream,
    StreamReset,
    Ping,
    Pong,
    Disconnect,
    NodeNameClaim,
    NodeNameWithdraw,
    RouteUpdate,
    RouteWithdraw,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireMessage {
    OpenStream {
        stream_id: u32,
        request: TunnelOpenRequest,
    },
    OpenResult {
        stream_id: u32,
        status_code: u16,
        bind_host: String,
        bind_port: u16,
    },
    StreamData {
        stream_id: u32,
        payload: Bytes,
    },
    UdpPacket {
        stream_id: u32,
        payload: Bytes,
    },
    CloseStream {
        stream_id: u32,
        reason_code: u16,
    },
    StreamReset {
        stream_id: u32,
        reason_code: u16,
    },
    Ping {
        nonce: u64,
    },
    Pong {
        nonce: u64,
    },
    Disconnect {
        reason_code: u16,
        detail_code: u16,
    },
    NodeNameClaim {
        node_name: String,
        instance_id: String,
        claim_seq: u64,
        flags: u16,
    },
    NodeNameWithdraw {
        node_name: String,
        instance_id: String,
        withdraw_seq: u64,
        reason_code: u16,
    },
    RouteUpdate {
        target_node_name: String,
        target_instance_id: String,
        seqno: u64,
        metric: u32,
        ttl: u8,
        path_vector: Vec<String>,
    },
    RouteWithdraw {
        target_node_name: String,
        target_instance_id: String,
        seqno: u64,
        reason_code: u16,
    },
}

impl FrameType {
    pub const fn as_u8(self) -> u8 {
        match self {
            Self::OpenStream => 1,
            Self::OpenResult => 2,
            Self::StreamData => 3,
            Self::UdpPacket => 4,
            Self::CloseStream => 5,
            Self::StreamReset => 6,
            Self::Ping => 7,
            Self::Pong => 8,
            Self::Disconnect => 9,
            Self::NodeNameClaim => 10,
            Self::NodeNameWithdraw => 11,
            Self::RouteUpdate => 12,
            Self::RouteWithdraw => 13,
        }
    }

    pub const fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::OpenStream),
            2 => Some(Self::OpenResult),
            3 => Some(Self::StreamData),
            4 => Some(Self::UdpPacket),
            5 => Some(Self::CloseStream),
            6 => Some(Self::StreamReset),
            7 => Some(Self::Ping),
            8 => Some(Self::Pong),
            9 => Some(Self::Disconnect),
            10 => Some(Self::NodeNameClaim),
            11 => Some(Self::NodeNameWithdraw),
            12 => Some(Self::RouteUpdate),
            13 => Some(Self::RouteWithdraw),
            _ => None,
        }
    }
}

impl WireMessage {
    pub fn encode(&self) -> Result<Vec<u8>, AppError> {
        let mut payload = Vec::new();
        let (frame_type, stream_id) = match self {
            Self::OpenStream { stream_id, request } => {
                encode_open_request(&mut payload, request)?;
                (FrameType::OpenStream, *stream_id)
            }
            Self::OpenResult {
                stream_id,
                status_code,
                bind_host,
                bind_port,
            } => {
                payload.put_u16(*status_code);
                put_string(&mut payload, bind_host)?;
                payload.put_u16(*bind_port);
                (FrameType::OpenResult, *stream_id)
            }
            Self::StreamData { stream_id, payload: data } => {
                payload.extend_from_slice(data);
                (FrameType::StreamData, *stream_id)
            }
            Self::UdpPacket { stream_id, payload: data } => {
                payload.extend_from_slice(data);
                (FrameType::UdpPacket, *stream_id)
            }
            Self::CloseStream {
                stream_id,
                reason_code,
            } => {
                payload.put_u16(*reason_code);
                (FrameType::CloseStream, *stream_id)
            }
            Self::StreamReset {
                stream_id,
                reason_code,
            } => {
                payload.put_u16(*reason_code);
                (FrameType::StreamReset, *stream_id)
            }
            Self::Ping { nonce } => {
                payload.put_u64(*nonce);
                (FrameType::Ping, 0)
            }
            Self::Pong { nonce } => {
                payload.put_u64(*nonce);
                (FrameType::Pong, 0)
            }
            Self::Disconnect {
                reason_code,
                detail_code,
            } => {
                payload.put_u16(*reason_code);
                payload.put_u16(*detail_code);
                (FrameType::Disconnect, 0)
            }
            Self::NodeNameClaim {
                node_name,
                instance_id,
                claim_seq,
                flags,
            } => {
                put_string(&mut payload, node_name)?;
                put_string(&mut payload, instance_id)?;
                payload.put_u64(*claim_seq);
                payload.put_u16(*flags);
                (FrameType::NodeNameClaim, 0)
            }
            Self::NodeNameWithdraw {
                node_name,
                instance_id,
                withdraw_seq,
                reason_code,
            } => {
                put_string(&mut payload, node_name)?;
                put_string(&mut payload, instance_id)?;
                payload.put_u64(*withdraw_seq);
                payload.put_u16(*reason_code);
                (FrameType::NodeNameWithdraw, 0)
            }
            Self::RouteUpdate {
                target_node_name,
                target_instance_id,
                seqno,
                metric,
                ttl,
                path_vector,
            } => {
                put_string(&mut payload, target_node_name)?;
                put_string(&mut payload, target_instance_id)?;
                payload.put_u64(*seqno);
                payload.put_u32(*metric);
                payload.put_u8(*ttl);
                put_string_vec(&mut payload, path_vector)?;
                (FrameType::RouteUpdate, 0)
            }
            Self::RouteWithdraw {
                target_node_name,
                target_instance_id,
                seqno,
                reason_code,
            } => {
                put_string(&mut payload, target_node_name)?;
                put_string(&mut payload, target_instance_id)?;
                payload.put_u64(*seqno);
                payload.put_u16(*reason_code);
                (FrameType::RouteWithdraw, 0)
            }
        };

        let header = FrameHeader {
            version: WireVersion::CURRENT,
            frame_type,
            flags: 0,
            stream_id,
            payload_len: payload.len() as u32,
            reserved: 0,
        };

        let mut out = Vec::with_capacity(16 + payload.len());
        header.encode(&mut out);
        out.extend_from_slice(&payload);
        Ok(out)
    }

    pub fn decode(buffer: &[u8]) -> Result<Self, AppError> {
        let (header, payload) = FrameHeader::decode(buffer)?;
        match header.frame_type {
            FrameType::OpenStream => Ok(Self::OpenStream {
                stream_id: header.stream_id,
                request: decode_open_request(payload)?,
            }),
            FrameType::OpenResult => {
                let mut payload = payload;
                ensure_len(payload.len(), 2)?;
                let status_code = payload.get_u16();
                let bind_host = get_string(&mut payload)?;
                ensure_len(payload.len(), 2)?;
                let bind_port = payload.get_u16();
                Ok(Self::OpenResult {
                    stream_id: header.stream_id,
                    status_code,
                    bind_host,
                    bind_port,
                })
            }
            FrameType::StreamData => Ok(Self::StreamData {
                stream_id: header.stream_id,
                payload: Bytes::copy_from_slice(payload),
            }),
            FrameType::UdpPacket => Ok(Self::UdpPacket {
                stream_id: header.stream_id,
                payload: Bytes::copy_from_slice(payload),
            }),
            FrameType::CloseStream => {
                ensure_len(payload.len(), 2)?;
                Ok(Self::CloseStream {
                    stream_id: header.stream_id,
                    reason_code: u16::from_be_bytes([payload[0], payload[1]]),
                })
            }
            FrameType::StreamReset => {
                ensure_len(payload.len(), 2)?;
                Ok(Self::StreamReset {
                    stream_id: header.stream_id,
                    reason_code: u16::from_be_bytes([payload[0], payload[1]]),
                })
            }
            FrameType::Ping => Ok(Self::Ping {
                nonce: decode_u64(payload)?,
            }),
            FrameType::Pong => Ok(Self::Pong {
                nonce: decode_u64(payload)?,
            }),
            FrameType::Disconnect => {
                ensure_len(payload.len(), 4)?;
                Ok(Self::Disconnect {
                    reason_code: u16::from_be_bytes([payload[0], payload[1]]),
                    detail_code: u16::from_be_bytes([payload[2], payload[3]]),
                })
            }
            FrameType::NodeNameClaim => {
                let mut payload = payload;
                let node_name = get_string(&mut payload)?;
                let instance_id = get_string(&mut payload)?;
                ensure_len(payload.len(), 10)?;
                let claim_seq = payload.get_u64();
                let flags = payload.get_u16();
                Ok(Self::NodeNameClaim {
                    node_name,
                    instance_id,
                    claim_seq,
                    flags,
                })
            }
            FrameType::NodeNameWithdraw => {
                let mut payload = payload;
                let node_name = get_string(&mut payload)?;
                let instance_id = get_string(&mut payload)?;
                ensure_len(payload.len(), 10)?;
                let withdraw_seq = payload.get_u64();
                let reason_code = payload.get_u16();
                Ok(Self::NodeNameWithdraw {
                    node_name,
                    instance_id,
                    withdraw_seq,
                    reason_code,
                })
            }
            FrameType::RouteUpdate => {
                let mut payload = payload;
                let target_node_name = get_string(&mut payload)?;
                let target_instance_id = get_string(&mut payload)?;
                ensure_len(payload.len(), 13)?;
                let seqno = payload.get_u64();
                let metric = payload.get_u32();
                let ttl = payload.get_u8();
                let path_vector = get_string_vec(&mut payload)?;
                Ok(Self::RouteUpdate {
                    target_node_name,
                    target_instance_id,
                    seqno,
                    metric,
                    ttl,
                    path_vector,
                })
            }
            FrameType::RouteWithdraw => {
                let mut payload = payload;
                let target_node_name = get_string(&mut payload)?;
                let target_instance_id = get_string(&mut payload)?;
                ensure_len(payload.len(), 10)?;
                let seqno = payload.get_u64();
                let reason_code = payload.get_u16();
                Ok(Self::RouteWithdraw {
                    target_node_name,
                    target_instance_id,
                    seqno,
                    reason_code,
                })
            }
        }
    }
}

impl FrameHeader {
    fn encode(&self, out: &mut Vec<u8>) {
        out.push(self.version.as_u8());
        out.push(self.frame_type.as_u8());
        out.put_u16(self.flags);
        out.put_u32(self.stream_id);
        out.put_u32(self.payload_len);
        out.put_u32(self.reserved);
    }

    fn decode(buffer: &[u8]) -> Result<(Self, &[u8]), AppError> {
        ensure_len(buffer.len(), 16)?;
        let version = WireVersion::from_u8(buffer[0])
            .ok_or_else(|| AppError::Protocol("unsupported wire version".to_owned()))?;
        let frame_type = FrameType::from_u8(buffer[1])
            .ok_or_else(|| AppError::Protocol("unsupported frame type".to_owned()))?;
        let flags = u16::from_be_bytes([buffer[2], buffer[3]]);
        let stream_id = u32::from_be_bytes(buffer[4..8].try_into().unwrap());
        let payload_len = u32::from_be_bytes(buffer[8..12].try_into().unwrap());
        let reserved = u32::from_be_bytes(buffer[12..16].try_into().unwrap());
        let payload_len_usize = payload_len as usize;
        ensure_len(buffer.len() - 16, payload_len_usize)?;
        let payload = &buffer[16..16 + payload_len_usize];

        Ok((
            Self {
                version,
                frame_type,
                flags,
                stream_id,
                payload_len,
                reserved,
            },
            payload,
        ))
    }
}

fn encode_open_request(out: &mut Vec<u8>, request: &TunnelOpenRequest) -> Result<(), AppError> {
    match &request.kind {
        OpenStreamKind::DirectNode {
            node_name,
            port,
            transport,
        } => {
            out.put_u8(0);
            out.put_u8(transport_to_u8(*transport));
            put_string(out, node_name)?;
            out.put_u16(*port);
        }
        OpenStreamKind::Egress {
            via,
            host,
            port,
            transport,
        } => {
            out.put_u8(1);
            out.put_u8(transport_to_u8(*transport));
            match via {
                EgressPath::LocalNode => out.put_u8(0),
                EgressPath::RemoteNode(node_name) => {
                    out.put_u8(1);
                    put_string(out, node_name)?;
                }
            }
            put_string(out, host)?;
            out.put_u16(*port);
        }
    }

    Ok(())
}

fn decode_open_request(payload: &[u8]) -> Result<TunnelOpenRequest, AppError> {
    let mut payload = payload;
    ensure_len(payload.len(), 2)?;
    let request_kind = payload.get_u8();
    let transport = transport_from_u8(payload.get_u8())?;

    let kind = match request_kind {
        0 => {
            let node_name = get_string(&mut payload)?;
            ensure_len(payload.len(), 2)?;
            let port = payload.get_u16();
            OpenStreamKind::DirectNode {
                node_name,
                port,
                transport,
            }
        }
        1 => {
            ensure_len(payload.len(), 1)?;
            let via = match payload.get_u8() {
                0 => EgressPath::LocalNode,
                1 => EgressPath::RemoteNode(get_string(&mut payload)?),
                _ => return Err(AppError::Protocol("invalid egress path".to_owned())),
            };
            let host = get_string(&mut payload)?;
            ensure_len(payload.len(), 2)?;
            let port = payload.get_u16();
            OpenStreamKind::Egress {
                via,
                host,
                port,
                transport,
            }
        }
        _ => return Err(AppError::Protocol("invalid open stream kind".to_owned())),
    };

    Ok(TunnelOpenRequest { kind })
}

fn put_string(out: &mut Vec<u8>, value: &str) -> Result<(), AppError> {
    let len: u16 = value
        .len()
        .try_into()
        .map_err(|_| AppError::Protocol("string too long".to_owned()))?;
    out.put_u16(len);
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn get_string(payload: &mut &[u8]) -> Result<String, AppError> {
    ensure_len(payload.len(), 2)?;
    let len = payload.get_u16() as usize;
    ensure_len(payload.len(), len)?;
    let value = String::from_utf8(payload[..len].to_vec())
        .map_err(|_| AppError::Protocol("invalid utf8 string".to_owned()))?;
    payload.advance(len);
    Ok(value)
}

fn put_string_vec(out: &mut Vec<u8>, values: &[String]) -> Result<(), AppError> {
    let len: u16 = values
        .len()
        .try_into()
        .map_err(|_| AppError::Protocol("too many path vector entries".to_owned()))?;
    out.put_u16(len);
    for value in values {
        put_string(out, value)?;
    }
    Ok(())
}

fn get_string_vec(payload: &mut &[u8]) -> Result<Vec<String>, AppError> {
    ensure_len(payload.len(), 2)?;
    let len = payload.get_u16() as usize;
    let mut values = Vec::with_capacity(len);
    for _ in 0..len {
        values.push(get_string(payload)?);
    }
    Ok(values)
}

fn transport_to_u8(transport: StreamTransport) -> u8 {
    match transport {
        StreamTransport::Tcp => 0,
        StreamTransport::Udp => 1,
    }
}

fn transport_from_u8(value: u8) -> Result<StreamTransport, AppError> {
    match value {
        0 => Ok(StreamTransport::Tcp),
        1 => Ok(StreamTransport::Udp),
        _ => Err(AppError::Protocol("invalid stream transport".to_owned())),
    }
}

fn decode_u64(payload: &[u8]) -> Result<u64, AppError> {
    ensure_len(payload.len(), 8)?;
    Ok(u64::from_be_bytes(payload[..8].try_into().unwrap()))
}

fn ensure_len(actual: usize, required: usize) -> Result<(), AppError> {
    if actual < required {
        return Err(AppError::Protocol("truncated protocol payload".to_owned()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::WireMessage;
    use crate::tunnel::{EgressPath, OpenStreamKind, StreamTransport, TunnelOpenRequest};

    #[test]
    fn round_trips_open_stream_message() {
        let message = WireMessage::OpenStream {
            stream_id: 7,
            request: TunnelOpenRequest {
                kind: OpenStreamKind::Egress {
                    via: EgressPath::RemoteNode("edge-a".to_owned()),
                    host: "example.com".to_owned(),
                    port: 443,
                    transport: StreamTransport::Tcp,
                },
            },
        };

        let encoded = message.encode().expect("message should encode");
        let decoded = WireMessage::decode(&encoded).expect("message should decode");
        assert_eq!(decoded, message);
    }

    #[test]
    fn round_trips_stream_data_message() {
        let message = WireMessage::StreamData {
            stream_id: 9,
            payload: Bytes::from_static(b"hello"),
        };

        let encoded = message.encode().expect("message should encode");
        let decoded = WireMessage::decode(&encoded).expect("message should decode");
        assert_eq!(decoded, message);
    }

    #[test]
    fn round_trips_udp_packet_message() {
        let message = WireMessage::UdpPacket {
            stream_id: 11,
            payload: Bytes::from_static(b"udp-bytes"),
        };

        let encoded = message.encode().expect("message should encode");
        let decoded = WireMessage::decode(&encoded).expect("message should decode");
        assert_eq!(decoded, message);
    }

    #[test]
    fn round_trips_route_update_message() {
        let message = WireMessage::RouteUpdate {
            target_node_name: "node-c".to_owned(),
            target_instance_id: "abc123".to_owned(),
            seqno: 3,
            metric: 2,
            ttl: 7,
            path_vector: vec!["node-c".to_owned(), "node-b".to_owned()],
        };

        let encoded = message.encode().expect("message should encode");
        let decoded = WireMessage::decode(&encoded).expect("message should decode");
        assert_eq!(decoded, message);
    }
}
