#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, copy_bidirectional},
    net::UdpSocket,
    sync::mpsc,
};

use crate::config::AppConfig;
use crate::error::AppError;
use crate::tunnel::{EgressPath, OpenStreamKind, StreamTransport, TunnelOpenRequest};

const UDP_ASSOCIATION_CHANNEL_CAPACITY: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyProtocol {
    Socks5,
    Http,
    Https,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyBinding {
    pub protocol: ProxyProtocol,
    pub bind: SocketAddr,
    pub via_node: Option<String>,
}

pub trait IoStream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T> IoStream for T where T: AsyncRead + AsyncWrite + Unpin + Send {}

pub type BoxedStream = Pin<Box<dyn IoStream>>;

pub struct OpenedConnection<S> {
    pub bind: SocketAddr,
    pub stream: S,
}

pub struct OpenedUdpConnection {
    pub bind: SocketAddr,
    pub outgoing: mpsc::Sender<Vec<u8>>,
    pub incoming: mpsc::Receiver<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct UdpAssociationKey {
    host: String,
    port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Socks5UdpPacket {
    fragment: u8,
    target_host: String,
    target_port: u16,
    payload: Vec<u8>,
}

pub trait ProxyDispatcher {
    type Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static;

    fn is_known_node(&self, host: &str) -> bool;

    async fn open_tcp(
        &self,
        request: TunnelOpenRequest,
    ) -> Result<OpenedConnection<Self::Stream>, AppError>;

    async fn open_udp(&self, request: TunnelOpenRequest) -> Result<OpenedUdpConnection, AppError>;
}

impl<T> ProxyDispatcher for Arc<T>
where
    T: ProxyDispatcher + Send + Sync + 'static,
{
    type Stream = T::Stream;

    fn is_known_node(&self, host: &str) -> bool {
        self.as_ref().is_known_node(host)
    }

    async fn open_tcp(
        &self,
        request: TunnelOpenRequest,
    ) -> Result<OpenedConnection<Self::Stream>, AppError> {
        self.as_ref().open_tcp(request).await
    }

    async fn open_udp(&self, request: TunnelOpenRequest) -> Result<OpenedUdpConnection, AppError> {
        self.as_ref().open_udp(request).await
    }
}

#[derive(Debug, Clone)]
pub struct ProxyListener {
    pub bind: SocketAddr,
}

#[derive(Debug, Clone)]
pub struct ProxyStack {
    pub socks5: ProxyListener,
    pub http: ProxyListener,
}

impl ProxyStack {
    pub fn from_config(config: &AppConfig) -> Self {
        Self {
            socks5: ProxyListener {
                bind: config.socks5_listen,
            },
            http: ProxyListener {
                bind: config.http_proxy_listen,
            },
        }
    }

    pub fn describe(&self) -> String {
        format!("socks5={} http={}", self.socks5.bind, self.http.bind)
    }

    pub fn parse_listener_uri(raw: &str) -> Result<ProxyBinding, AppError> {
        let url = url::Url::parse(raw).map_err(|_| AppError::InvalidProxyUri(raw.to_owned()))?;

        let protocol = match url.scheme() {
            "socks5" => ProxyProtocol::Socks5,
            "http" => ProxyProtocol::Http,
            "https" => ProxyProtocol::Https,
            _ => return Err(AppError::InvalidProxyUri(raw.to_owned())),
        };

        let host = url
            .host_str()
            .ok_or_else(|| AppError::InvalidProxyUri(raw.to_owned()))?;
        let port = url
            .port_or_known_default()
            .ok_or_else(|| AppError::InvalidProxyUri(raw.to_owned()))?;
        let bind = format!("{host}:{port}").parse::<SocketAddr>()?;
        let via_node = match url.username() {
            "" => None,
            value => Some(value.to_owned()),
        };

        Ok(ProxyBinding {
            protocol,
            bind,
            via_node,
        })
    }

    pub fn extract_basic_proxy_user(header_value: &str) -> Result<Option<String>, AppError> {
        let Some(encoded) = header_value.strip_prefix("Basic ") else {
            return Ok(None);
        };

        let decoded = STANDARD
            .decode(encoded)
            .map_err(|_| AppError::InvalidProxyAuthorization)?;
        let decoded = String::from_utf8(decoded).map_err(|_| AppError::InvalidProxyAuthorization)?;
        let Some((username, _password)) = decoded.split_once(':') else {
            return Err(AppError::InvalidProxyAuthorization);
        };

        if username.is_empty() {
            Ok(None)
        } else {
            Ok(Some(username.to_owned()))
        }
    }

    pub fn build_connect_request<F>(
        target_host: &str,
        target_port: u16,
        protocol: ProxyProtocol,
        via_node: Option<&str>,
        default_via_node: Option<&str>,
        is_known_node: F,
    ) -> Result<TunnelOpenRequest, AppError>
    where
        F: Fn(&str) -> bool,
    {
        let transport = match protocol {
            ProxyProtocol::Socks5 | ProxyProtocol::Http | ProxyProtocol::Https => StreamTransport::Tcp,
        };

        if is_known_node(target_host) {
            return Ok(TunnelOpenRequest {
                kind: OpenStreamKind::DirectNode {
                    node_name: target_host.to_owned(),
                    port: target_port,
                    transport,
                },
            });
        }

        let via_node = via_node.or(default_via_node).ok_or(AppError::MissingEgressNode)?;
        let via = EgressPath::RemoteNode(via_node.to_owned());

        Ok(TunnelOpenRequest {
            kind: OpenStreamKind::Egress {
                via,
                host: target_host.to_owned(),
                port: target_port,
                transport,
            },
        })
    }

    pub fn build_udp_request<F>(
        target_host: &str,
        target_port: u16,
        via_node: Option<&str>,
        default_via_node: Option<&str>,
        is_known_node: F,
    ) -> Result<TunnelOpenRequest, AppError>
    where
        F: Fn(&str) -> bool,
    {
        if is_known_node(target_host) {
            return Ok(TunnelOpenRequest {
                kind: OpenStreamKind::DirectNode {
                    node_name: target_host.to_owned(),
                    port: target_port,
                    transport: StreamTransport::Udp,
                },
            });
        }

        let via_node = via_node.or(default_via_node).ok_or(AppError::MissingEgressNode)?;
        let via = EgressPath::RemoteNode(via_node.to_owned());

        Ok(TunnelOpenRequest {
            kind: OpenStreamKind::Egress {
                via,
                host: target_host.to_owned(),
                port: target_port,
                transport: StreamTransport::Udp,
            },
        })
    }

    pub async fn serve_socks5_connection<IO, D>(
        mut io: IO,
        dispatcher: &D,
        default_egress_node: Option<&str>,
    ) -> Result<(), AppError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
        D: ProxyDispatcher,
    {
        let methods = read_socks5_methods(&mut io).await?;
        tracing::trace!(?methods, "socks5 methods received");
        let selected_method = if methods.contains(&0x02) {
            0x02
        } else if methods.contains(&0x00) {
            0x00
        } else {
            0xff
        };

        io.write_all(&[0x05, selected_method]).await?;

        if selected_method == 0xff {
            return Err(AppError::Protocol("no supported socks5 auth method".to_owned()));
        }

        let via_node = if selected_method == 0x02 {
            let username = read_socks5_username_password(&mut io).await?;
            io.write_all(&[0x01, 0x00]).await?;
            username
        } else {
            None
        };

        let (command, target_host, target_port) = read_socks5_request(&mut io).await?;
        tracing::debug!(command, %target_host, target_port, via_node = ?via_node, "socks5 request parsed");

        match command {
            0x01 => {
                let request = Self::build_connect_request(
                    &target_host,
                    target_port,
                    ProxyProtocol::Socks5,
                    via_node.as_deref(),
                    default_egress_node,
                    |host| dispatcher.is_known_node(host),
                )?;

                tracing::debug!(request = ?request.kind, "dispatching socks5 request");

                let OpenedConnection {
                    bind,
                    mut stream,
                } = dispatcher.open_tcp(request).await?;

                write_socks5_reply(&mut io, 0x00, bind).await?;
                let _ = copy_bidirectional(&mut io, &mut stream).await?;
                Ok(())
            }
            0x03 => {
                Self::serve_socks5_udp_associate(io, dispatcher, via_node, default_egress_node).await
            }
            _ => {
                write_socks5_reply(&mut io, 0x07, SocketAddr::from(([0, 0, 0, 0], 0))).await?;
                Err(AppError::Protocol("unsupported socks5 command".to_owned()))
            }
        }
    }

    pub async fn serve_http_connection<IO, D>(
        mut io: IO,
        dispatcher: &D,
        default_egress_node: Option<&str>,
    ) -> Result<(), AppError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
        D: ProxyDispatcher,
    {
        let buffer = read_http_head(&mut io, 16 * 1024).await?;
        let parsed = parse_http_request(&buffer)?;
        let via_node = parsed.proxy_authorization.as_deref();
        tracing::debug!(
            protocol = ?parsed.protocol,
            is_connect = parsed.is_connect,
            target_host = %parsed.target_host,
            target_port = parsed.target_port,
            via_node = ?via_node,
            "http proxy request parsed"
        );

        let request = Self::build_connect_request(
            &parsed.target_host,
            parsed.target_port,
            parsed.protocol,
            via_node,
            default_egress_node,
            |host| dispatcher.is_known_node(host),
        )?;

        tracing::debug!(request = ?request.kind, "dispatching http proxy request");

        let OpenedConnection {
            bind: _,
            mut stream,
        } = dispatcher.open_tcp(request).await?;

        if parsed.is_connect {
            io.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await?;
            let _ = copy_bidirectional(&mut io, &mut stream).await?;
            return Ok(());
        }

        stream.write_all(&parsed.forward_head).await?;
        if !parsed.buffered_body.is_empty() {
            stream.write_all(&parsed.buffered_body).await?;
        }
        let _ = copy_bidirectional(&mut io, &mut stream).await?;

        Ok(())
    }
}

impl ProxyStack {
    async fn serve_socks5_udp_associate<IO, D>(
        mut io: IO,
        dispatcher: &D,
        via_node: Option<String>,
        default_egress_node: Option<&str>,
    ) -> Result<(), AppError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
        D: ProxyDispatcher,
    {
        let relay_socket = UdpSocket::bind(("127.0.0.1", 0)).await?;
        let bind = relay_socket.local_addr()?;
        write_socks5_reply(&mut io, 0x00, bind).await?;

        let (association_tx, mut association_rx) = mpsc::channel(UDP_ASSOCIATION_CHANNEL_CAPACITY);
        let mut associations: HashMap<UdpAssociationKey, mpsc::Sender<Vec<u8>>> = HashMap::new();
        let mut client_addr: Option<SocketAddr> = None;
        let mut relay_buffer = vec![0_u8; 65_536];
        let mut control_probe = [0_u8; 1];

        loop {
            tokio::select! {
                result = relay_socket.recv_from(&mut relay_buffer) => {
                    let (len, source_addr) = result?;
                    if client_addr.is_none() {
                        client_addr = Some(source_addr);
                    }
                    if client_addr != Some(source_addr) {
                        tracing::debug!(%source_addr, expected = ?client_addr, "ignoring socks5 udp datagram from unexpected client");
                        continue;
                    }

                    let packet = parse_socks5_udp_packet(&relay_buffer[..len])?;
                    if packet.fragment != 0 {
                        tracing::debug!(fragment = packet.fragment, "ignoring fragmented socks5 udp packet");
                        continue;
                    }

                    let key = UdpAssociationKey {
                        host: packet.target_host.clone(),
                        port: packet.target_port,
                    };

                    if !associations.contains_key(&key) {
                        let request = Self::build_udp_request(
                            &packet.target_host,
                            packet.target_port,
                            via_node.as_deref(),
                            default_egress_node,
                            |host| dispatcher.is_known_node(host),
                        )?;
                        tracing::debug!(request = ?request.kind, "dispatching socks5 udp associate target");
                        let OpenedUdpConnection {
                            outgoing,
                            mut incoming,
                            ..
                        } = dispatcher.open_udp(request).await?;
                        let association_tx = association_tx.clone();
                        let key_clone = key.clone();
                        tokio::spawn(async move {
                            while let Some(payload) = incoming.recv().await {
                                if association_tx.send((key_clone.clone(), payload)).await.is_err() {
                                    break;
                                }
                            }
                        });
                        associations.insert(key.clone(), outgoing);
                    }

                    let Some(outgoing) = associations.get(&key).cloned() else {
                        continue;
                    };
                    if outgoing.send(packet.payload).await.is_err() {
                        associations.remove(&key);
                    }
                }
                maybe_packet = association_rx.recv() => {
                    let Some((key, payload)) = maybe_packet else {
                        break;
                    };
                    let Some(client_addr) = client_addr else {
                        continue;
                    };
                    let packet = build_socks5_udp_packet(&key.host, key.port, &payload)?;
                    relay_socket.send_to(&packet, client_addr).await?;
                }
                result = io.read(&mut control_probe) => {
                    let read = result?;
                    if read == 0 {
                        break;
                    }
                }
            }
        }

        Ok(())
    }
}

struct ParsedHttpRequest {
    protocol: ProxyProtocol,
    is_connect: bool,
    target_host: String,
    target_port: u16,
    proxy_authorization: Option<String>,
    forward_head: Vec<u8>,
    buffered_body: Vec<u8>,
}

async fn read_socks5_methods<IO>(io: &mut IO) -> Result<Vec<u8>, AppError>
where
    IO: AsyncRead + Unpin,
{
    let version = io.read_u8().await?;
    if version != 0x05 {
        return Err(AppError::Protocol("unsupported socks5 version".to_owned()));
    }

    let method_count = io.read_u8().await? as usize;
    let mut methods = vec![0_u8; method_count];
    io.read_exact(&mut methods).await?;
    Ok(methods)
}

async fn read_socks5_username_password<IO>(io: &mut IO) -> Result<Option<String>, AppError>
where
    IO: AsyncRead + Unpin,
{
    let version = io.read_u8().await?;
    if version != 0x01 {
        return Err(AppError::Protocol(
            "unsupported socks5 username/password version".to_owned(),
        ));
    }

    let username_len = io.read_u8().await? as usize;
    let mut username = vec![0_u8; username_len];
    io.read_exact(&mut username).await?;

    let password_len = io.read_u8().await? as usize;
    let mut password = vec![0_u8; password_len];
    io.read_exact(&mut password).await?;

    let username = String::from_utf8(username)
        .map_err(|_| AppError::Protocol("invalid socks5 username encoding".to_owned()))?;

    if username.is_empty() {
        Ok(None)
    } else {
        Ok(Some(username))
    }
}

async fn read_socks5_request<IO>(io: &mut IO) -> Result<(u8, String, u16), AppError>
where
    IO: AsyncRead + Unpin,
{
    let version = io.read_u8().await?;
    if version != 0x05 {
        return Err(AppError::Protocol("unsupported socks5 request version".to_owned()));
    }

    let command = io.read_u8().await?;
    let _reserved = io.read_u8().await?;
    let atyp = io.read_u8().await?;

    let host = match atyp {
        0x01 => {
            let mut octets = [0_u8; 4];
            io.read_exact(&mut octets).await?;
            std::net::Ipv4Addr::from(octets).to_string()
        }
        0x03 => {
            let len = io.read_u8().await? as usize;
            let mut raw = vec![0_u8; len];
            io.read_exact(&mut raw).await?;
            String::from_utf8(raw)
                .map_err(|_| AppError::Protocol("invalid socks5 domain name".to_owned()))?
        }
        0x04 => {
            let mut octets = [0_u8; 16];
            io.read_exact(&mut octets).await?;
            std::net::Ipv6Addr::from(octets).to_string()
        }
        _ => return Err(AppError::Protocol("unsupported socks5 address type".to_owned())),
    };

    let port = io.read_u16().await?;

    Ok((command, host, port))
}

async fn write_socks5_reply<IO>(io: &mut IO, reply: u8, bind: SocketAddr) -> Result<(), AppError>
where
    IO: AsyncWrite + Unpin,
{
    match bind {
        SocketAddr::V4(addr) => {
            let mut response = vec![0x05, reply, 0x00, 0x01];
            response.extend_from_slice(&addr.ip().octets());
            response.extend_from_slice(&addr.port().to_be_bytes());
            io.write_all(&response).await?;
        }
        SocketAddr::V6(addr) => {
            let mut response = vec![0x05, reply, 0x00, 0x04];
            response.extend_from_slice(&addr.ip().octets());
            response.extend_from_slice(&addr.port().to_be_bytes());
            io.write_all(&response).await?;
        }
    }

    Ok(())
}

async fn read_http_head<IO>(io: &mut IO, max_size: usize) -> Result<Vec<u8>, AppError>
where
    IO: AsyncRead + Unpin,
{
    let mut buffer = Vec::with_capacity(1024);
    let mut byte = [0_u8; 1];

    while buffer.len() < max_size {
        let read = io.read(&mut byte).await?;
        if read == 0 {
            return Err(AppError::Protocol(
                "unexpected eof while reading http head".to_owned(),
            ));
        }
        buffer.push(byte[0]);
        if buffer.ends_with(b"\r\n\r\n") {
            return Ok(buffer);
        }
    }

    Err(AppError::Protocol("http head too large".to_owned()))
}

fn parse_http_request(buffer: &[u8]) -> Result<ParsedHttpRequest, AppError> {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut request = httparse::Request::new(&mut headers);
    let header_len = match request
        .parse(buffer)
        .map_err(|error| AppError::Protocol(format!("invalid http request: {error}")))?
    {
        httparse::Status::Complete(len) => len,
        httparse::Status::Partial => {
            return Err(AppError::Protocol(
                "incomplete http request head".to_owned(),
            ));
        }
    };

    let method = request
        .method
        .ok_or_else(|| AppError::Protocol("missing http method".to_owned()))?;
    let path = request
        .path
        .ok_or_else(|| AppError::Protocol("missing http target".to_owned()))?;
    let version = request
        .version
        .ok_or_else(|| AppError::Protocol("missing http version".to_owned()))?;

    let proxy_authorization = request
        .headers
        .iter()
        .find(|header| header.name.eq_ignore_ascii_case("Proxy-Authorization"))
        .map(|header| std::str::from_utf8(header.value).map(str::to_owned))
        .transpose()
        .map_err(|_| AppError::InvalidProxyAuthorization)
        .and_then(|value| match value {
            Some(value) => ProxyStack::extract_basic_proxy_user(&value),
            None => Ok(None),
        })?;

    if method.eq_ignore_ascii_case("CONNECT") {
        let (target_host, target_port) = parse_authority(path, 443)?;
        return Ok(ParsedHttpRequest {
            protocol: ProxyProtocol::Https,
            is_connect: true,
            target_host,
            target_port,
            proxy_authorization,
            forward_head: Vec::new(),
            buffered_body: buffer[header_len..].to_vec(),
        });
    }

    let (protocol, target_host, target_port, origin_form) = if let Ok(url) = url::Url::parse(path) {
        let protocol = match url.scheme() {
            "http" => ProxyProtocol::Http,
            "https" => ProxyProtocol::Https,
            scheme => {
                return Err(AppError::Protocol(format!(
                    "unsupported proxied scheme `{scheme}`"
                )));
            }
        };
        let host = url
            .host_str()
            .ok_or_else(|| AppError::Protocol("absolute uri missing host".to_owned()))?
            .to_owned();
        let port = url.port_or_known_default().unwrap_or(80);
        let mut origin = url.path().to_owned();
        if let Some(query) = url.query() {
            origin.push('?');
            origin.push_str(query);
        }
        if origin.is_empty() {
            origin.push('/');
        }
        (protocol, host, port, origin)
    } else {
        let host_header = request
            .headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case("Host"))
            .ok_or_else(|| AppError::Protocol("missing Host header".to_owned()))?;
        let host_header = std::str::from_utf8(host_header.value)
            .map_err(|_| AppError::Protocol("invalid Host header encoding".to_owned()))?;
        let (host, port) = parse_authority(host_header, 80)?;
        (ProxyProtocol::Http, host, port, path.to_owned())
    };

    let mut forward_head = format!("{method} {origin_form} HTTP/1.{version}\r\n").into_bytes();
    for header in request.headers.iter() {
        if header.name.eq_ignore_ascii_case("Proxy-Authorization")
            || header.name.eq_ignore_ascii_case("Proxy-Connection")
        {
            continue;
        }
        forward_head.extend_from_slice(header.name.as_bytes());
        forward_head.extend_from_slice(b": ");
        forward_head.extend_from_slice(header.value);
        forward_head.extend_from_slice(b"\r\n");
    }
    forward_head.extend_from_slice(b"\r\n");

    Ok(ParsedHttpRequest {
        protocol,
        is_connect: false,
        target_host,
        target_port,
        proxy_authorization,
        forward_head,
        buffered_body: buffer[header_len..].to_vec(),
    })
}

fn parse_authority(authority: &str, default_port: u16) -> Result<(String, u16), AppError> {
    let url = url::Url::parse(&format!("tcp://{authority}"))
        .map_err(|_| AppError::Protocol(format!("invalid authority `{authority}`")))?;
    let host = url
        .host_str()
        .ok_or_else(|| AppError::Protocol(format!("authority `{authority}` missing host")))?;
    Ok((host.to_owned(), url.port().unwrap_or(default_port)))
}

fn parse_socks5_udp_packet(packet: &[u8]) -> Result<Socks5UdpPacket, AppError> {
    if packet.len() < 4 {
        return Err(AppError::Protocol("truncated socks5 udp packet".to_owned()));
    }
    let fragment = packet[2];
    let atyp = packet[3];
    let mut cursor = 4;

    let target_host = match atyp {
        0x01 => {
            if packet.len() < cursor + 4 {
                return Err(AppError::Protocol("truncated socks5 udp ipv4 target".to_owned()));
            }
            let host = std::net::Ipv4Addr::from([packet[cursor], packet[cursor + 1], packet[cursor + 2], packet[cursor + 3]]).to_string();
            cursor += 4;
            host
        }
        0x03 => {
            if packet.len() <= cursor {
                return Err(AppError::Protocol("truncated socks5 udp domain target".to_owned()));
            }
            let len = packet[cursor] as usize;
            cursor += 1;
            if packet.len() < cursor + len {
                return Err(AppError::Protocol("truncated socks5 udp domain bytes".to_owned()));
            }
            let host = String::from_utf8(packet[cursor..cursor + len].to_vec())
                .map_err(|_| AppError::Protocol("invalid socks5 udp domain target".to_owned()))?;
            cursor += len;
            host
        }
        0x04 => {
            if packet.len() < cursor + 16 {
                return Err(AppError::Protocol("truncated socks5 udp ipv6 target".to_owned()));
            }
            let host = std::net::Ipv6Addr::from(<[u8; 16]>::try_from(&packet[cursor..cursor + 16]).unwrap()).to_string();
            cursor += 16;
            host
        }
        _ => {
            return Err(AppError::Protocol("unsupported socks5 udp address type".to_owned()));
        }
    };

    if packet.len() < cursor + 2 {
        return Err(AppError::Protocol("truncated socks5 udp target port".to_owned()));
    }
    let target_port = u16::from_be_bytes([packet[cursor], packet[cursor + 1]]);
    cursor += 2;

    Ok(Socks5UdpPacket {
        fragment,
        target_host,
        target_port,
        payload: packet[cursor..].to_vec(),
    })
}

fn build_socks5_udp_packet(target_host: &str, target_port: u16, payload: &[u8]) -> Result<Vec<u8>, AppError> {
    let mut packet = vec![0_u8, 0_u8, 0_u8];
    if let Ok(ipv4) = target_host.parse::<std::net::Ipv4Addr>() {
        packet.push(0x01);
        packet.extend_from_slice(&ipv4.octets());
    } else if let Ok(ipv6) = target_host.parse::<std::net::Ipv6Addr>() {
        packet.push(0x04);
        packet.extend_from_slice(&ipv6.octets());
    } else {
        let host_len: u8 = target_host
            .len()
            .try_into()
            .map_err(|_| AppError::Protocol("socks5 udp domain target too long".to_owned()))?;
        packet.push(0x03);
        packet.push(host_len);
        packet.extend_from_slice(target_host.as_bytes());
    }
    packet.extend_from_slice(&target_port.to_be_bytes());
    packet.extend_from_slice(payload);
    Ok(packet)
}

#[cfg(test)]
mod tests {
    use std::{net::{Ipv4Addr, SocketAddr}, sync::Arc};

    use super::{OpenedConnection, OpenedUdpConnection, ProxyDispatcher, ProxyProtocol, ProxyStack};
    use crate::error::AppError;
    use crate::tunnel::{EgressPath, OpenStreamKind, StreamTransport};
    use tokio::{io::{AsyncReadExt, AsyncWriteExt, DuplexStream}, net::UdpSocket, sync::{Mutex, mpsc}};

    #[derive(Clone, Default)]
    struct MockDispatcher {
        known_nodes: Arc<Vec<String>>,
        requests: Arc<Mutex<Vec<crate::tunnel::TunnelOpenRequest>>>,
    }

    impl MockDispatcher {
        fn with_known_nodes(known_nodes: &[&str]) -> Self {
            Self {
                known_nodes: Arc::new(known_nodes.iter().map(|value| value.to_string()).collect()),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        async fn take_requests(&self) -> Vec<crate::tunnel::TunnelOpenRequest> {
            self.requests.lock().await.clone()
        }
    }

    impl ProxyDispatcher for MockDispatcher {
        type Stream = DuplexStream;

        fn is_known_node(&self, host: &str) -> bool {
            self.known_nodes.iter().any(|value| value == host)
        }

        async fn open_tcp(
            &self,
            request: crate::tunnel::TunnelOpenRequest,
        ) -> Result<OpenedConnection<Self::Stream>, AppError> {
            self.requests.lock().await.push(request);
            let (stream, peer) = tokio::io::duplex(1024);
            drop(peer);
            Ok(OpenedConnection {
                bind: SocketAddr::from((Ipv4Addr::LOCALHOST, 40000)),
                stream,
            })
        }

        async fn open_udp(
            &self,
            request: crate::tunnel::TunnelOpenRequest,
        ) -> Result<OpenedUdpConnection, AppError> {
            self.requests.lock().await.push(request);
            let (outgoing, mut outgoing_rx) = mpsc::channel(8);
            let (incoming_tx, incoming) = mpsc::channel(8);
            tokio::spawn(async move {
                while let Some(packet) = outgoing_rx.recv().await {
                    if incoming_tx.send(packet).await.is_err() {
                        break;
                    }
                }
            });
            Ok(OpenedUdpConnection {
                bind: SocketAddr::from((Ipv4Addr::LOCALHOST, 40001)),
                outgoing,
                incoming,
            })
        }
    }

    #[test]
    fn socks5_udp_packet_round_trips() {
        let encoded = super::build_socks5_udp_packet("node-b", 5353, b"ping")
            .expect("udp packet should encode");
        let decoded = super::parse_socks5_udp_packet(&encoded)
            .expect("udp packet should decode");

        assert_eq!(decoded.fragment, 0);
        assert_eq!(decoded.target_host, "node-b");
        assert_eq!(decoded.target_port, 5353);
        assert_eq!(decoded.payload, b"ping");
    }

    #[test]
    fn parses_listener_uri_with_node_name_userinfo() {
        let binding = ProxyStack::parse_listener_uri("socks5://edge-a@127.0.0.1:1080")
            .expect("listener uri should parse");

        assert_eq!(binding.protocol, super::ProxyProtocol::Socks5);
        assert_eq!(binding.via_node.as_deref(), Some("edge-a"));
    }

    #[test]
    fn extracts_proxy_user_from_basic_authorization() {
        let username = ProxyStack::extract_basic_proxy_user("Basic bm9kZS0xOg==")
            .expect("header should decode");

        assert_eq!(username.as_deref(), Some("node-1"));
    }

    #[test]
    fn maps_known_node_target_to_direct_node_request() {
        let request = ProxyStack::build_connect_request(
            "node-1",
            443,
            ProxyProtocol::Https,
            Some("exit-a"),
            None,
            |host| host == "node-1",
        )
        .expect("known node should map to direct request");

        assert_eq!(
            request.kind,
            OpenStreamKind::DirectNode {
                node_name: "node-1".to_owned(),
                port: 443,
                transport: StreamTransport::Tcp,
            },
        );
    }

    #[test]
    fn maps_unknown_target_to_remote_egress_request() {
        let request = ProxyStack::build_connect_request(
            "example.com",
            443,
            ProxyProtocol::Https,
            Some("edge-a"),
            None,
            |_| false,
        )
        .expect("explicit exit node should map to remote egress");

        assert_eq!(
            request.kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("edge-a".to_owned()),
                host: "example.com".to_owned(),
                port: 443,
                transport: StreamTransport::Tcp,
            },
        );
    }

    #[test]
    fn maps_udp_target_to_remote_egress_request() {
        let request = ProxyStack::build_udp_request("1.1.1.1", 53, Some("edge-a"), None, |_| false)
            .expect("explicit exit node should map to remote udp egress");

        assert_eq!(
            request.kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("edge-a".to_owned()),
                host: "1.1.1.1".to_owned(),
                port: 53,
                transport: StreamTransport::Udp,
            },
        );
    }

    #[test]
    fn rejects_remote_egress_without_explicit_exit_node() {
        let error = ProxyStack::build_connect_request(
            "example.com",
            80,
            ProxyProtocol::Http,
            None,
            None,
            |_| false,
        )
        .expect_err("non-node target should require an explicit exit node");

        assert!(matches!(error, AppError::MissingEgressNode));
    }

    #[test]
    fn uses_default_exit_node_for_unknown_tcp_target() {
        let request = ProxyStack::build_connect_request(
            "example.com",
            443,
            ProxyProtocol::Https,
            None,
            Some("edge-a"),
            |_| false,
        )
        .expect("default exit node should be used");

        assert_eq!(
            request.kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("edge-a".to_owned()),
                host: "example.com".to_owned(),
                port: 443,
                transport: StreamTransport::Tcp,
            },
        );
    }

    #[tokio::test]
    async fn socks5_io_dispatches_username_as_remote_exit_node() {
        let dispatcher = MockDispatcher::with_known_nodes(&[]);
        let (mut client, server) = tokio::io::duplex(1024);
        let dispatcher_for_task = dispatcher.clone();

        let server_task = tokio::spawn(async move {
            ProxyStack::serve_socks5_connection(server, &dispatcher_for_task, None).await
        });

        client.write_all(&[0x05, 0x01, 0x02]).await.expect("write methods");
        let mut selected = [0_u8; 2];
        client.read_exact(&mut selected).await.expect("read method selection");
        assert_eq!(selected, [0x05, 0x02]);

        client
            .write_all(&[0x01, 0x06, b'e', b'd', b'g', b'e', b'-', b'a', 0x00])
            .await
            .expect("write username/password auth");
        let mut auth_reply = [0_u8; 2];
        client.read_exact(&mut auth_reply).await.expect("read auth reply");
        assert_eq!(auth_reply, [0x01, 0x00]);

        client
            .write_all(&[
                0x05, 0x01, 0x00, 0x03, 0x0b, b'e', b'x', b'a', b'm', b'p', b'l', b'e', b'.',
                b'c', b'o', b'm', 0x01, 0xbb,
            ])
            .await
            .expect("write connect request");

        let mut reply = [0_u8; 10];
        client.read_exact(&mut reply).await.expect("read connect reply");
        assert_eq!(reply[0], 0x05);
        assert_eq!(reply[1], 0x00);

        drop(client);
        server_task.await.expect("join server task").expect("socks5 should succeed");

        let requests = dispatcher.take_requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("edge-a".to_owned()),
                host: "example.com".to_owned(),
                port: 443,
                transport: StreamTransport::Tcp,
            }
        );
    }

    #[tokio::test]
    async fn http_connect_reads_proxy_authorization_as_exit_node() {
        let dispatcher = MockDispatcher::with_known_nodes(&[]);
        let (mut client, server) = tokio::io::duplex(2048);
        let dispatcher_for_task = dispatcher.clone();

        let server_task = tokio::spawn(async move {
            ProxyStack::serve_http_connection(server, &dispatcher_for_task, None).await
        });

        client
            .write_all(
                b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\nProxy-Authorization: Basic ZWRnZS1hOg==\r\n\r\n",
            )
            .await
            .expect("write http connect request");

        let mut response = vec![0_u8; 39];
        client.read_exact(&mut response).await.expect("read http connect response");
        assert_eq!(
            &response,
            b"HTTP/1.1 200 Connection Established\r\n\r\n"
        );

        drop(client);
        server_task.await.expect("join server task").expect("http connect should succeed");

        let requests = dispatcher.take_requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("edge-a".to_owned()),
                host: "example.com".to_owned(),
                port: 443,
                transport: StreamTransport::Tcp,
            }
        );
    }

    #[tokio::test]
    async fn socks5_udp_associate_relays_datagrams() {
        let dispatcher = MockDispatcher::with_known_nodes(&["node-b"]);
        let (mut client, server) = tokio::io::duplex(2048);
        let dispatcher_for_task = dispatcher.clone();

        let server_task = tokio::spawn(async move {
            ProxyStack::serve_socks5_connection(server, &dispatcher_for_task, None).await
        });

        client.write_all(&[0x05, 0x01, 0x00]).await.expect("write methods");
        let mut selected = [0_u8; 2];
        client.read_exact(&mut selected).await.expect("read method selection");
        assert_eq!(selected, [0x05, 0x00]);

        client
            .write_all(&[0x05, 0x03, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
            .await
            .expect("write udp associate request");

        let mut reply = [0_u8; 10];
        client.read_exact(&mut reply).await.expect("read udp associate reply");
        assert_eq!(reply[0], 0x05);
        assert_eq!(reply[1], 0x00);
        let relay_port = u16::from_be_bytes([reply[8], reply[9]]);

        let udp_client = UdpSocket::bind(("127.0.0.1", 0)).await.expect("bind udp client");
        let packet = super::build_socks5_udp_packet("node-b", 5353, b"ping")
            .expect("build socks5 udp packet");
        udp_client
            .send_to(&packet, ("127.0.0.1", relay_port))
            .await
            .expect("send udp packet to relay");

        let mut response = vec![0_u8; 1024];
        let (len, _) = udp_client.recv_from(&mut response).await.expect("receive udp response");
        let decoded = super::parse_socks5_udp_packet(&response[..len])
            .expect("decode relayed udp packet");
        assert_eq!(decoded.target_host, "node-b");
        assert_eq!(decoded.target_port, 5353);
        assert_eq!(decoded.payload, b"ping");

        drop(client);
        server_task.await.expect("join server task").expect("udp associate should succeed");

        let requests = dispatcher.take_requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].kind,
            OpenStreamKind::DirectNode {
                node_name: "node-b".to_owned(),
                port: 5353,
                transport: StreamTransport::Udp,
            }
        );
    }

    #[tokio::test]
    async fn http_connect_uses_default_exit_node_when_authorization_is_missing() {
        let dispatcher = MockDispatcher::with_known_nodes(&[]);
        let (mut client, server) = tokio::io::duplex(2048);
        let dispatcher_for_task = dispatcher.clone();

        let server_task = tokio::spawn(async move {
            ProxyStack::serve_http_connection(server, &dispatcher_for_task, Some("edge-a")).await
        });

        client
            .write_all(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n")
            .await
            .expect("write http connect request");

        let mut response = vec![0_u8; 39];
        client.read_exact(&mut response).await.expect("read http connect response");
        assert_eq!(&response, b"HTTP/1.1 200 Connection Established\r\n\r\n");

        drop(client);
        server_task.await.expect("join server task").expect("http connect should succeed");

        let requests = dispatcher.take_requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("edge-a".to_owned()),
                host: "example.com".to_owned(),
                port: 443,
                transport: StreamTransport::Tcp,
            }
        );
    }

    #[test]
    fn parses_absolute_form_http_request_and_strips_proxy_authorization() {
        let request = b"GET http://example.com:8080/hello?name=tiny HTTP/1.1\r\nHost: example.com:8080\r\nProxy-Authorization: Basic ZWRnZS1hOg==\r\nX-Test: 1\r\n\r\n";
        let parsed = super::parse_http_request(request).expect("http request should parse");

        assert_eq!(parsed.protocol, ProxyProtocol::Http);
        assert!(!parsed.is_connect);
        assert_eq!(parsed.target_host, "example.com");
        assert_eq!(parsed.target_port, 8080);
        assert_eq!(parsed.proxy_authorization.as_deref(), Some("edge-a"));

        let rewritten = String::from_utf8(parsed.forward_head).expect("rewritten head should be utf8");
        assert!(rewritten.starts_with("GET /hello?name=tiny HTTP/1.1\r\n"));
        assert!(!rewritten.contains("Proxy-Authorization"));
        assert!(rewritten.contains("X-Test: 1\r\n"));
    }

    #[tokio::test]
    async fn rejects_http_head_that_exceeds_limit() {
        let (mut client, mut server) = tokio::io::duplex(512);

        let writer = tokio::spawn(async move {
            let oversized = format!(
                "GET / HTTP/1.1\r\nX-Oversized: {}\r\n\r\n",
                "a".repeat(256)
            );
            client.write_all(oversized.as_bytes()).await.expect("write oversized head");
        });

        let result = super::read_http_head(&mut server, 128).await;

        writer.await.expect("join writer task");
        assert!(matches!(result, Err(AppError::Protocol(_))));
    }
}
