#![allow(dead_code)]

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use fastwebsockets::{FragmentCollector, handshake, upgrade};
use http_body_util::Empty;
use hyper::{Request, Response, body::{Bytes, Incoming}, header::{CONNECTION, UPGRADE}, upgrade::Upgraded};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio_rustls::{TlsConnector, rustls::{ClientConfig, RootCertStore, pki_types::ServerName}};
use url::Url;

use crate::{config::AppConfig, error::AppError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Ws,
    Wss,
}

#[derive(Debug, Clone)]
pub struct ListenerPlan {
    pub enabled: bool,
    pub bind: SocketAddr,
}

#[derive(Debug, Clone)]
pub struct PeerEndpoint {
    pub url: Url,
    pub kind: TransportKind,
}

#[derive(Debug, Clone)]
pub struct TransportPlan {
    pub listener: ListenerPlan,
    pub peers: Vec<PeerEndpoint>,
}

pub type WsStream = FragmentCollector<TokioIo<Upgraded>>;

impl TransportPlan {
    pub fn from_config(config: &AppConfig) -> Result<Self, AppError> {
        let peers = config
            .peers
            .iter()
            .map(|peer| PeerEndpoint::parse(peer))
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self {
            listener: ListenerPlan {
                enabled: config.listen_enabled,
                bind: config.listen_addr,
            },
            peers,
        })
    }

    pub fn describe(&self) -> String {
        format!(
            "listener={} peers={}",
            if self.listener.enabled {
                self.listener.bind.to_string()
            } else {
                "disabled".to_owned()
            },
            self.peers.len(),
        )
    }
}

impl PeerEndpoint {
    pub fn parse(raw: &str) -> Result<Self, AppError> {
        let url = Url::parse(raw)?;
        let kind = match url.scheme() {
            "ws" => TransportKind::Ws,
            "wss" => TransportKind::Wss,
            scheme => {
                return Err(AppError::UnsupportedPeerScheme {
                    scheme: scheme.to_owned(),
                    url: raw.to_owned(),
                });
            }
        };

        Ok(Self { url, kind })
    }

    pub fn host_header(&self) -> Result<String, AppError> {
        let host = self
            .url
            .host_str()
            .ok_or_else(|| AppError::Protocol("peer url missing host".to_owned()))?;
        let port = self
            .url
            .port_or_known_default()
            .ok_or_else(|| AppError::Protocol("peer url missing port".to_owned()))?;
        Ok(format!("{host}:{port}"))
    }
}

pub struct SpawnExecutor;

impl<Fut> hyper::rt::Executor<Fut> for SpawnExecutor
where
    Fut: Future + Send + 'static,
    Fut::Output: Send + 'static,
{
    fn execute(&self, fut: Fut) {
        tokio::task::spawn(fut);
    }
}

pub async fn connect_ws(endpoint: &PeerEndpoint) -> Result<WsStream, AppError> {
    let host = endpoint
        .url
        .host_str()
        .ok_or_else(|| AppError::Protocol("peer url missing host".to_owned()))?;
    let port = endpoint
        .url
        .port_or_known_default()
        .ok_or_else(|| AppError::Protocol("peer url missing port".to_owned()))?;
    let stream = TcpStream::connect((host, port)).await?;
    let request = Request::builder()
        .method("GET")
        .uri(endpoint.url.as_str())
        .header("Host", endpoint.host_header()?)
        .header(UPGRADE, "websocket")
        .header(CONNECTION, "upgrade")
        .header("Sec-WebSocket-Key", handshake::generate_key())
        .header("Sec-WebSocket-Version", "13")
        .body(Empty::<Bytes>::new())
        .map_err(|error| AppError::Protocol(format!("invalid ws request: {error}")))?;

    let (mut ws, _) = match endpoint.kind {
        TransportKind::Ws => handshake::client(&SpawnExecutor, request, stream).await?,
        TransportKind::Wss => {
            let connector = tls_connector();
            let server_name = ServerName::try_from(host.to_owned())
                .map_err(|_| AppError::Protocol("peer url host is not a valid dns name".to_owned()))?;
            let tls_stream = connector.connect(server_name, stream).await?;
            handshake::client(&SpawnExecutor, request, tls_stream).await?
        }
    };
    ws.set_writev(false);
    ws.set_auto_close(true);
    ws.set_auto_pong(true);
    Ok(FragmentCollector::new(ws))
}

fn tls_connector() -> TlsConnector {
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let config = ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    TlsConnector::from(Arc::new(config))
}

pub fn is_upgrade_request(request: &Request<Incoming>) -> bool {
    upgrade::is_upgrade_request(request)
}

pub fn upgrade_request(
    request: &mut Request<Incoming>,
) -> Result<(Response<Empty<Bytes>>, upgrade::UpgradeFut), AppError> {
    upgrade::upgrade(request).map_err(AppError::from)
}

#[cfg(test)]
mod tests {
    use super::{PeerEndpoint, TransportKind};

    #[test]
    fn parses_ws_peer() {
        let endpoint = PeerEndpoint::parse("ws://127.0.0.1:7000")
            .expect("ws peer should parse");

        assert_eq!(endpoint.kind, TransportKind::Ws);
        assert_eq!(endpoint.url.scheme(), "ws");
    }

    #[test]
    fn parses_wss_peer() {
        let endpoint = PeerEndpoint::parse("wss://edge.example.com/ws")
            .expect("wss peer should parse");

        assert_eq!(endpoint.kind, TransportKind::Wss);
        assert_eq!(endpoint.url.scheme(), "wss");
    }

    #[test]
    fn rejects_unsupported_peer_scheme() {
        let error = PeerEndpoint::parse("http://edge.example.com/ws")
            .expect_err("http scheme should fail");

        assert!(matches!(
            error,
            crate::error::AppError::UnsupportedPeerScheme { .. }
        ));
    }
}
