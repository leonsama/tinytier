use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{
    Arc,
    atomic::{AtomicU32, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use bytes::Bytes;
use dashmap::DashMap;
use fastwebsockets::{Frame, FragmentCollector, OpCode};
use http_body_util::Empty;
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes as HttpBytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    config::{AppConfig, ProxyCommandConfig},
    error::AppError,
    identity::Identity,
    protocol::{WireMessage, WireVersion},
    proxy::{BoxedStream, OpenedConnection, OpenedUdpConnection, ProxyDispatcher, ProxyStack},
    router::{OwnerRecord, OwnerState, RouteAdvertisement, RouteWithdraw, Router},
    security::{
        AuthContext, ClientHello, EstablishedSession, SecurityContext, SessionFailureReason,
        SessionRole,
    },
    transport::{
        PeerEndpoint, TransportPlan, WsStream, connect_ws, is_upgrade_request, upgrade_request,
    },
    tunnel::{EgressPath, OpenStreamKind, StreamTransport, TunnelOpenRequest, TunnelPlan},
};

const STATUS_OPEN_OK: u16 = 0;
const STATUS_OPEN_FAILED: u16 = 1;
const STREAM_CLOSE_NORMAL: u16 = 0;
const STREAM_RESET_PROTOCOL: u16 = 1;
const BRIDGE_BUFFER_SIZE: usize = 16 * 1024;
const SESSION_CHANNEL_CAPACITY: usize = 256;
const ROUTE_TTL: u8 = 8;
const WITHDRAW_REASON_PEER_LOST: u16 = 1;
const CLAIM_SEQ_INITIAL: u64 = 1;
const RECONNECT_BASE_DELAY: Duration = Duration::from_millis(500);
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(5);
const HELLO_TIMEOUT: Duration = Duration::from_secs(3);
const NOISE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const AUTH_CONTEXT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CLIENT_HELLO_SIZE: usize = 256;
const MAX_AUTH_CONTEXT_SIZE: usize = 4 * 1024;
const SESSION_REKEY_INTERVAL: Duration = Duration::from_secs(30 * 60);
const PROXY_COMMAND_OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const PROXY_COMMAND_RETRY_DELAY: Duration = Duration::from_millis(250);

type PendingOpenMap = Arc<DashMap<u32, oneshot::Sender<Result<SocketAddr, AppError>>>>;
type InboundStreamMap = Arc<DashMap<u32, mpsc::Sender<Vec<u8>>>>;
type InboundUdpMap = Arc<DashMap<u32, mpsc::Sender<Vec<u8>>>>;
type PeerDirectory = Arc<DashMap<String, Arc<PeerHandle>>>;

#[derive(Debug)]
pub struct App {
    config: AppConfig,
    identity: Identity,
    transport: TransportPlan,
    security: SecurityContext,
    router: Router,
    proxy: ProxyStack,
    tunnel: TunnelPlan,
}

#[derive(Clone)]
struct NetworkDispatcher {
    local_node_name: String,
    peers: PeerDirectory,
    router: Router,
    metrics: Arc<RuntimeMetrics>,
}

struct PeerHandle {
    node_name: String,
    instance_id: String,
    role: SessionRole,
    outbound: PeerOutbound,
    pending_opens: PendingOpenMap,
    inbound_streams: InboundStreamMap,
    inbound_udp_packets: InboundUdpMap,
    metrics: Arc<RuntimeMetrics>,
    next_stream_id: AtomicU32,
    shutdown_tx: watch::Sender<bool>,
}

#[derive(Clone)]
struct PeerOutbound {
    control_tx: mpsc::Sender<WireMessage>,
    data_tx: mpsc::Sender<WireMessage>,
    metrics: Arc<RuntimeMetrics>,
}

impl PeerOutbound {
    async fn send(&self, message: WireMessage) -> Result<(), mpsc::error::SendError<WireMessage>> {
        match outbound_priority(&message) {
            OutboundPriority::Control => self.control_tx.send(message).await,
            OutboundPriority::Data => self.data_tx.send(message).await,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OutboundPriority {
    Control,
    Data,
}

#[derive(Default)]
struct RuntimeMetrics {
    tcp_stream_opens: AtomicU64,
    udp_association_opens: AtomicU64,
    control_messages_sent: AtomicU64,
    data_messages_sent: AtomicU64,
    inbound_messages_received: AtomicU64,
    tcp_bytes_forwarded: AtomicU64,
    udp_packets_forwarded: AtomicU64,
}

struct RuntimeHandles {
    dispatcher: Arc<NetworkDispatcher>,
    metrics: Arc<RuntimeMetrics>,
    tasks: Vec<JoinHandle<Result<(), AppError>>>,
}

impl RuntimeHandles {
    fn stop(self) {
        for task in self.tasks {
            task.abort();
        }
    }
}

impl RuntimeMetrics {
    fn summary(&self) -> String {
        format!(
            "tcp_streams={} udp_assoc={} ctrl_sent={} data_sent={} inbound={} tcp_bytes={} udp_packets={}",
            self.tcp_stream_opens.load(Ordering::Relaxed),
            self.udp_association_opens.load(Ordering::Relaxed),
            self.control_messages_sent.load(Ordering::Relaxed),
            self.data_messages_sent.load(Ordering::Relaxed),
            self.inbound_messages_received.load(Ordering::Relaxed),
            self.tcp_bytes_forwarded.load(Ordering::Relaxed),
            self.udp_packets_forwarded.load(Ordering::Relaxed),
        )
    }
}

impl App {
    pub fn new(config: AppConfig) -> Result<Self, AppError> {
        let identity = Identity::new(config.node_name.clone());
        let transport = TransportPlan::from_config(&config)?;
        let security = SecurityContext::from_config(&config);
        let router = Router::from_config(&config);
        let proxy = ProxyStack::from_config(&config);
        let tunnel = TunnelPlan::from_config(&config);

        Ok(Self {
            config,
            identity,
            transport,
            security,
            router,
            proxy,
            tunnel,
        })
    }

    pub fn describe(&self) -> String {
        format!(
            "wire=v{} node_name={} instance_id={} listen_enabled={} peers={} log_level={} outbound_bind={} default_egress={} [{}] [{}] [{}] [{}] [{}] token_len={} cfg={}",
            WireVersion::CURRENT.as_u8(),
            self.identity.node_name(),
            self.identity.instance_id().as_hex(),
            self.config.listen_enabled,
            self.config.peers.len(),
            self.config.log_level,
            self.config
                .outbound_bind
                .map(|addr| addr.to_string())
                .unwrap_or_else(|| "none".to_owned()),
            self.config
                .default_egress_node
                .as_deref()
                .unwrap_or("none"),
            self.transport.describe(),
            self.security.describe(),
            self.router.describe(),
            self.proxy.describe(),
            self.tunnel.describe(),
            self.config.token.len(),
            self.config
                .config_path
                .as_ref()
                .map(|path| path.display().to_string())
                .unwrap_or_else(|| "none".to_owned()),
        )
    }

    pub async fn run(self) -> Result<(), AppError> {
        let runtime = self.spawn_runtime(true).await?;
        tokio::signal::ctrl_c().await?;
        tracing::info!(metrics = %runtime.metrics.summary(), "tinytier runtime stopping");
        runtime.stop();

        Ok(())
    }

    pub async fn run_proxy_command(self, proxy_command: ProxyCommandConfig) -> Result<(), AppError> {
        let runtime = self.spawn_runtime(false).await?;
        let result = run_proxy_command_session(&runtime.dispatcher, &proxy_command).await;
        tracing::info!(metrics = %runtime.metrics.summary(), "tinytier proxy command stopping");
        runtime.stop();
        result
    }

    async fn spawn_runtime(&self, serve_local_proxies: bool) -> Result<RuntimeHandles, AppError> {
        let peers = Arc::new(DashMap::new());
        let metrics = Arc::new(RuntimeMetrics::default());
        let router = self.router.clone();
        router.apply_owner_claim(OwnerRecord {
            node_name: self.identity.node_name().to_owned(),
            instance_id: self.identity.instance_id().as_hex(),
            claim_seq: CLAIM_SEQ_INITIAL,
            state: OwnerState::Live,
        });
        let dispatcher = Arc::new(NetworkDispatcher {
            local_node_name: self.identity.node_name().to_owned(),
            peers: peers.clone(),
            router: router.clone(),
            metrics: metrics.clone(),
        });

        let identity = Arc::new(self.identity.clone());
        let security = self.security.clone();
        let config = self.config.clone();
        let mut tasks = Vec::new();

        if self.transport.listener.enabled {
            tracing::info!(bind = %self.transport.listener.bind, "ws listener enabled");
            tasks.push(tokio::spawn(run_ws_listener(
                self.transport.listener.bind,
                dispatcher.clone(),
                identity.clone(),
                security.clone(),
                config.clone(),
            )));
        }

        for endpoint in self.transport.peers.clone() {
            tracing::info!(peer = %endpoint.url, "configured outbound peer");
            tasks.push(tokio::spawn(run_outbound_peer(
                endpoint,
                dispatcher.clone(),
                identity.clone(),
                security.clone(),
                config.clone(),
            )));
        }

        if serve_local_proxies {
            let socks5_listener = TcpListener::bind(self.proxy.socks5.bind).await?;
            let http_listener = TcpListener::bind(self.proxy.http.bind).await?;
            let default_egress_node = self.config.default_egress_node.clone();

            let socks_dispatcher = dispatcher.clone();
            let socks_default_egress = default_egress_node.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    let (socket, remote_addr) = socks5_listener.accept().await?;
                    tracing::debug!(%remote_addr, "accepted socks5 client");
                    let dispatcher = socks_dispatcher.clone();
                    let default_egress_node = socks_default_egress.clone();
                    tokio::spawn(async move {
                        if let Err(error) = ProxyStack::serve_socks5_connection(
                            socket,
                            &dispatcher,
                            default_egress_node.as_deref(),
                        ).await {
                            tracing::warn!(%error, "socks5 connection failed");
                        }
                    });
                }

                #[allow(unreachable_code)]
                Ok::<(), AppError>(())
            }));

            let http_dispatcher = dispatcher.clone();
            let http_default_egress = default_egress_node.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    let (socket, remote_addr) = http_listener.accept().await?;
                    tracing::debug!(%remote_addr, "accepted http proxy client");
                    let dispatcher = http_dispatcher.clone();
                    let default_egress_node = http_default_egress.clone();
                    tokio::spawn(async move {
                        if let Err(error) = ProxyStack::serve_http_connection(
                            socket,
                            &dispatcher,
                            default_egress_node.as_deref(),
                        ).await {
                            tracing::warn!(%error, "http proxy connection failed");
                        }
                    });
                }

                #[allow(unreachable_code)]
                Ok::<(), AppError>(())
            }));
        }

        Ok(RuntimeHandles {
            dispatcher,
            metrics,
            tasks,
        })
    }
}

async fn run_proxy_command_session(
    dispatcher: &Arc<NetworkDispatcher>,
    proxy_command: &ProxyCommandConfig,
) -> Result<(), AppError> {
    let connection = open_proxy_command_stream(dispatcher, proxy_command).await?;
    bridge_proxy_command_stdio(connection.stream).await
}

fn build_proxy_command_request(
    dispatcher: &NetworkDispatcher,
    proxy_command: &ProxyCommandConfig,
) -> Result<TunnelOpenRequest, AppError> {
    if dispatcher.is_known_node(&proxy_command.target_host) {
        return Ok(TunnelOpenRequest {
            kind: OpenStreamKind::DirectNode {
                node_name: proxy_command.target_host.clone(),
                port: proxy_command.target_port,
                transport: StreamTransport::Tcp,
            },
        });
    }

    let via_node = proxy_command
        .via_node
        .clone()
        .ok_or(AppError::MissingEgressNode)?;

    Ok(TunnelOpenRequest {
        kind: OpenStreamKind::Egress {
            via: EgressPath::RemoteNode(via_node),
            host: proxy_command.target_host.clone(),
            port: proxy_command.target_port,
            transport: StreamTransport::Tcp,
        },
    })
}

async fn open_proxy_command_stream(
    dispatcher: &Arc<NetworkDispatcher>,
    proxy_command: &ProxyCommandConfig,
) -> Result<OpenedConnection<BoxedStream>, AppError> {
    let deadline = Instant::now() + PROXY_COMMAND_OPEN_TIMEOUT;
    let last_error = loop {
        let request = match build_proxy_command_request(dispatcher.as_ref(), proxy_command) {
            Ok(request) => request,
            Err(error) => {
                if Instant::now() >= deadline {
                    break error;
                }
                tokio::time::sleep(PROXY_COMMAND_RETRY_DELAY).await;
                continue;
            }
        };

        match dispatcher.open_tcp(request.clone()).await {
            Ok(connection) => return Ok(connection),
            Err(error) => {
                if Instant::now() >= deadline {
                    break error;
                }
                tokio::time::sleep(PROXY_COMMAND_RETRY_DELAY).await;
            }
        }
    };

    Err(last_error)
}

async fn bridge_proxy_command_stdio(stream: BoxedStream) -> Result<(), AppError> {
    let (mut remote_read, mut remote_write) = tokio::io::split(stream);
    let mut upstream = tokio::spawn(async move {
        let mut stdin = tokio::io::stdin();
        tokio::io::copy(&mut stdin, &mut remote_write).await?;
        remote_write.shutdown().await?;
        Ok::<(), AppError>(())
    });
    let mut downstream = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        tokio::io::copy(&mut remote_read, &mut stdout).await?;
        stdout.flush().await?;
        Ok::<(), AppError>(())
    });

    tokio::select! {
        upstream_result = &mut upstream => {
            upstream_result
                .map_err(|error| AppError::Protocol(format!("proxy command upstream task failed: {error}")))??;
            downstream
                .await
                .map_err(|error| AppError::Protocol(format!("proxy command downstream task failed: {error}")))??;
            Ok(())
        }
        downstream_result = &mut downstream => {
            downstream_result
                .map_err(|error| AppError::Protocol(format!("proxy command downstream task failed: {error}")))??;
            upstream.abort();
            Ok(())
        }
    }
}

impl NetworkDispatcher {
    fn remote_peer(&self, node_name: &str) -> Result<Arc<PeerHandle>, AppError> {
        if let Some(peer) = self
            .peers
            .get(node_name)
            .map(|entry| entry.value().clone())
        {
            return Ok(peer);
        }

        let route = self
            .router
            .best_route(node_name)
            .ok_or_else(|| AppError::Protocol(format!("route to peer `{node_name}` is not available")))?;
        self.peers
            .get(&route.next_hop)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| {
                AppError::Protocol(format!(
                    "route to peer `{node_name}` points to disconnected next hop `{}`",
                    route.next_hop
                ))
            })
    }

    async fn send_to_peer(&self, peer_name: &str, message: WireMessage) -> Result<(), AppError> {
        let peer = self.remote_peer(peer_name)?;
        peer.outbound
            .send(message)
            .await
            .map_err(|_| AppError::Protocol(format!("peer session `{peer_name}` is closed")))
    }

    async fn broadcast_control(&self, message: WireMessage, except_peer: Option<&str>) {
        for entry in self.peers.iter() {
            let peer_name = entry.key().clone();
            if except_peer.is_some_and(|value| value == peer_name) {
                continue;
            }

            if let Err(error) = entry
                .value()
                .outbound
                .send(message.clone())
                .await
            {
                tracing::debug!(%error, peer = %peer_name, message = ?message, "control broadcast skipped for closed peer");
            }
        }
    }

    fn local_route_advertisement(&self, identity: &Identity) -> RouteAdvertisement {
        RouteAdvertisement {
            target_node_name: identity.node_name().to_owned(),
            target_instance_id: identity.instance_id().as_hex(),
            seqno: CLAIM_SEQ_INITIAL,
            metric: 0,
            ttl: ROUTE_TTL,
            path_vector: vec![identity.node_name().to_owned()],
        }
    }

    async fn send_full_routing_state(
        &self,
        peer_name: &str,
        identity: &Identity,
    ) -> Result<(), AppError> {
        self.send_to_peer(
            peer_name,
            WireMessage::NodeNameClaim {
                node_name: identity.node_name().to_owned(),
                instance_id: identity.instance_id().as_hex(),
                claim_seq: CLAIM_SEQ_INITIAL,
                flags: 0,
            },
        )
        .await?;
        self.send_to_peer(peer_name, route_update_message(self.local_route_advertisement(identity))).await?;

        for owner in self.router.all_owners() {
            if owner.node_name == identity.node_name() {
                continue;
            }
            self.send_to_peer(
                peer_name,
                WireMessage::NodeNameClaim {
                    node_name: owner.node_name,
                    instance_id: owner.instance_id,
                    claim_seq: owner.claim_seq,
                    flags: owner_state_flags(owner.state),
                },
            )
            .await?;
        }

        for route in self.router.all_active_routes() {
            if route.target_node_name == identity.node_name() {
                continue;
            }
            self.send_to_peer(peer_name, route_update_message(route_to_advertisement(&route))).await?;
        }

        Ok(())
    }
}

impl ProxyDispatcher for NetworkDispatcher {
    type Stream = BoxedStream;

    fn is_known_node(&self, host: &str) -> bool {
        host == self.local_node_name
            || self.peers.contains_key(host)
            || self.router.current_owner(host).is_some()
            || self.router.best_route(host).is_some()
    }

    async fn open_tcp(
        &self,
        request: TunnelOpenRequest,
    ) -> Result<OpenedConnection<Self::Stream>, AppError> {
        tracing::debug!(request = ?request.kind, "dispatching proxy request into network");
        match &request.kind {
            OpenStreamKind::DirectNode {
                node_name,
                port,
                transport: StreamTransport::Tcp,
            } if node_name == &self.local_node_name => {
                let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, *port)).await?;
                let bind = stream.local_addr()?;
                tracing::debug!(node = %node_name, port = *port, %bind, "opened direct local node stream");
                let stream: BoxedStream = Box::pin(stream);
                Ok(OpenedConnection {
                    bind,
                    stream,
                })
            }
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode(node_name),
                host,
                port,
                transport: StreamTransport::Tcp,
            } if node_name == &self.local_node_name => {
                let stream = TcpStream::connect((host.as_str(), *port)).await?;
                let bind = stream.local_addr()?;
                tracing::debug!(node = %node_name, host = %host, port = *port, %bind, "opened local stream for routed remote egress request");
                let stream: BoxedStream = Box::pin(stream);
                Ok(OpenedConnection {
                    bind,
                    stream,
                })
            }
            OpenStreamKind::Egress {
                via: EgressPath::LocalNode,
                host,
                port,
                transport: StreamTransport::Tcp,
            } => {
                let stream = TcpStream::connect((host.as_str(), *port)).await?;
                let bind = stream.local_addr()?;
                tracing::debug!(host = %host, port = *port, %bind, "opened local egress stream");
                let stream: BoxedStream = Box::pin(stream);
                Ok(OpenedConnection {
                    bind,
                    stream,
                })
            }
            OpenStreamKind::DirectNode {
                node_name,
                transport: StreamTransport::Tcp,
                ..
            }
            | OpenStreamKind::Egress {
                via: EgressPath::RemoteNode(node_name),
                transport: StreamTransport::Tcp,
                ..
            } => self.remote_peer(node_name)?.open_stream(request).await,
            OpenStreamKind::Egress {
                transport: StreamTransport::Udp,
                ..
            }
            | OpenStreamKind::DirectNode {
                transport: StreamTransport::Udp,
                ..
            } => Err(AppError::Protocol(
                "udp dispatch is not implemented in this milestone".to_owned(),
            )),
        }
    }

    async fn open_udp(&self, request: TunnelOpenRequest) -> Result<OpenedUdpConnection, AppError> {
        tracing::debug!(request = ?request.kind, "dispatching udp proxy request into network");
        match &request.kind {
            OpenStreamKind::DirectNode {
                node_name,
                port,
                transport: StreamTransport::Udp,
            } if node_name == &self.local_node_name => open_connected_udp_socket("127.0.0.1", *port).await,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode(node_name),
                host,
                port,
                transport: StreamTransport::Udp,
            } if node_name == &self.local_node_name => open_connected_udp_socket(host, *port).await,
            OpenStreamKind::Egress {
                via: EgressPath::LocalNode,
                host,
                port,
                transport: StreamTransport::Udp,
            } => open_connected_udp_socket(host, *port).await,
            OpenStreamKind::DirectNode {
                node_name,
                transport: StreamTransport::Udp,
                ..
            }
            | OpenStreamKind::Egress {
                via: EgressPath::RemoteNode(node_name),
                transport: StreamTransport::Udp,
                ..
            } => self.remote_peer(node_name)?.open_udp(request).await,
            _ => Err(AppError::Protocol(
                "udp open requested for non-udp tunnel kind".to_owned(),
            )),
        }
    }
}

impl PeerHandle {
    fn new(
        node_name: String,
        instance_id: String,
        outbound: PeerOutbound,
        metrics: Arc<RuntimeMetrics>,
        role: SessionRole,
    ) -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            node_name,
            instance_id,
            role,
            outbound,
            pending_opens: Arc::new(DashMap::new()),
            inbound_streams: Arc::new(DashMap::new()),
            inbound_udp_packets: Arc::new(DashMap::new()),
            metrics,
            next_stream_id: AtomicU32::new(match role {
                SessionRole::Initiator => 1,
                SessionRole::Responder => 2,
            }),
            shutdown_tx,
        }
    }

    fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown_tx.subscribe()
    }

    async fn open_stream(
        &self,
        request: TunnelOpenRequest,
    ) -> Result<OpenedConnection<BoxedStream>, AppError> {
        let stream_id = self.next_stream_id.fetch_add(2, Ordering::Relaxed);
        let (bind_tx, bind_rx) = oneshot::channel();
        let (local_stream, bridge_stream) = tokio::io::duplex(64 * 1024);
        let (incoming_tx, incoming_rx) = mpsc::channel(SESSION_CHANNEL_CAPACITY);

        self.pending_opens.insert(stream_id, bind_tx);
        self.inbound_streams.insert(stream_id, incoming_tx);

        tracing::debug!(peer = %self.node_name, stream_id, request = ?request.kind, "opening remote stream");

        self.outbound
            .send(WireMessage::OpenStream {
                stream_id,
                request,
            })
            .await
            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;

        let bind = match bind_rx.await {
            Ok(Ok(bind)) => {
                tracing::debug!(peer = %self.node_name, stream_id, %bind, "remote stream open acknowledged");
                self.metrics.tcp_stream_opens.fetch_add(1, Ordering::Relaxed);
                bind
            }
            Ok(Err(error)) => {
                self.pending_opens.remove(&stream_id);
                self.inbound_streams.remove(&stream_id);
                return Err(error);
            }
            Err(_) => {
                self.pending_opens.remove(&stream_id);
                self.inbound_streams.remove(&stream_id);
                return Err(AppError::Protocol("peer open response dropped".to_owned()));
            }
        };

        let outbound = self.outbound.clone();
        let inbound_streams = self.inbound_streams.clone();
        tokio::spawn(async move {
            if let Err(error) = forward_stream(stream_id, bridge_stream, incoming_rx, outbound, inbound_streams).await {
                tracing::warn!(%error, stream_id, "proxy bridge failed");
            }
        });

        Ok(OpenedConnection {
            bind,
            stream: Box::pin(local_stream),
        })
    }

    async fn open_udp(&self, request: TunnelOpenRequest) -> Result<OpenedUdpConnection, AppError> {
        let stream_id = self.next_stream_id.fetch_add(2, Ordering::Relaxed);
        let (bind_tx, bind_rx) = oneshot::channel();
        let (outgoing, outgoing_rx) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
        let (incoming_tx, incoming) = mpsc::channel(SESSION_CHANNEL_CAPACITY);

        self.pending_opens.insert(stream_id, bind_tx);
        self.inbound_udp_packets.insert(stream_id, incoming_tx);

        tracing::debug!(peer = %self.node_name, stream_id, request = ?request.kind, "opening remote udp association");

        self.outbound
            .send(WireMessage::OpenStream {
                stream_id,
                request,
            })
            .await
            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;

        let bind = match bind_rx.await {
            Ok(Ok(bind)) => {
                tracing::debug!(peer = %self.node_name, stream_id, %bind, "remote udp association acknowledged");
                self.metrics.udp_association_opens.fetch_add(1, Ordering::Relaxed);
                bind
            }
            Ok(Err(error)) => {
                self.pending_opens.remove(&stream_id);
                self.inbound_udp_packets.remove(&stream_id);
                return Err(error);
            }
            Err(_) => {
                self.pending_opens.remove(&stream_id);
                self.inbound_udp_packets.remove(&stream_id);
                return Err(AppError::Protocol("peer udp open response dropped".to_owned()));
            }
        };

        let outbound = self.outbound.clone();
        let inbound_udp_packets = self.inbound_udp_packets.clone();
        tokio::spawn(async move {
            if let Err(error) = forward_udp_channel(stream_id, outgoing_rx, outbound, inbound_udp_packets).await {
                tracing::warn!(%error, stream_id, "udp bridge failed");
            }
        });

        Ok(OpenedUdpConnection {
            bind,
            outgoing,
            incoming,
        })
    }
}

async fn run_ws_listener(
    bind: SocketAddr,
    dispatcher: Arc<NetworkDispatcher>,
    identity: Arc<Identity>,
    security: SecurityContext,
    config: AppConfig,
) -> Result<(), AppError> {
    let listener = TcpListener::bind(bind).await?;
    tracing::info!(%bind, "ws listener bound");
    loop {
        let (stream, remote_addr) = listener.accept().await?;
        tracing::debug!(%remote_addr, "accepted inbound ws tcp connection");
        let dispatcher = dispatcher.clone();
        let identity = identity.clone();
        let security = security.clone();
        let config = config.clone();
        tokio::spawn(async move {
            let service = service_fn(move |mut request: Request<Incoming>| {
            let dispatcher = dispatcher.clone();
                let identity = identity.clone();
                let security = security.clone();
                let config = config.clone();
                async move {
                    if !is_upgrade_request(&request) {
                        return Ok::<_, Infallible>(simple_response(StatusCode::BAD_REQUEST));
                    }

                    match upgrade_request(&mut request) {
                        Ok((response, fut)) => {
                            tokio::spawn(async move {
                                match fut.await {
                                    Ok(mut ws) => {
                                        ws.set_writev(false);
                                        ws.set_auto_close(true);
                                        ws.set_auto_pong(true);
                                        let ws = FragmentCollector::new(ws);
                                        if let Err(error) = accept_peer_session(
                                            ws,
                                            dispatcher,
                                            identity,
                                            security,
                                            config,
                                            SessionRole::Responder,
                                        )
                                        .await
                                        {
                                            tracing::warn!(%error, "incoming ws session failed");
                                        }
                                    }
                                    Err(error) => {
                                        tracing::warn!(%error, "websocket upgrade future failed");
                                    }
                                }
                            });

                            Ok::<_, Infallible>(response)
                        }
                        Err(error) => {
                            tracing::warn!(%error, "websocket upgrade rejected");
                            Ok(simple_response(StatusCode::BAD_REQUEST))
                        }
                    }
                }
            });

            let connection = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades();
            if let Err(error) = connection.await {
                tracing::warn!(%error, "ws listener connection failed");
            }
        });
    }
}

async fn run_outbound_peer(
    endpoint: PeerEndpoint,
    dispatcher: Arc<NetworkDispatcher>,
    identity: Arc<Identity>,
    security: SecurityContext,
    config: AppConfig,
) -> Result<(), AppError> {
    let mut retry_delay = RECONNECT_BASE_DELAY;

    loop {
        tracing::info!(peer = %endpoint.url, "dialing outbound ws peer");
        match connect_ws(&endpoint).await {
            Ok(ws) => {
                tracing::debug!(peer = %endpoint.url, "outbound ws peer connected");
                retry_delay = RECONNECT_BASE_DELAY;
                if let Err(error) = accept_peer_session(
                    ws,
                    dispatcher.clone(),
                    identity.clone(),
                    security.clone(),
                    config.clone(),
                    SessionRole::Initiator,
                )
                .await
                {
                    tracing::warn!(%error, peer = %endpoint.url, "outbound peer session ended");
                    if let AppError::DuplicatePeerConnection(remote_node_name) = &error {
                        while dispatcher.peers.contains_key(remote_node_name) {
                            tracing::debug!(peer = %endpoint.url, remote = %remote_node_name, "canonical peer session is active; deferring duplicate outbound redial");
                            tokio::time::sleep(RECONNECT_MAX_DELAY).await;
                        }
                        retry_delay = RECONNECT_BASE_DELAY;
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, peer = %endpoint.url, "outbound ws peer dial failed");
            }
        }

        tracing::debug!(
            peer = %endpoint.url,
            retry_delay_ms = retry_delay.as_millis(),
            "scheduling outbound peer reconnect"
        );
        tokio::time::sleep(retry_delay).await;
        retry_delay = retry_delay.saturating_mul(2).min(RECONNECT_MAX_DELAY);
    }
}

async fn accept_peer_session(
    mut ws: WsStream,
    dispatcher: Arc<NetworkDispatcher>,
    identity: Arc<Identity>,
    security: SecurityContext,
    config: AppConfig,
    role: SessionRole,
) -> Result<(), AppError> {
    let established = perform_session_handshake(&mut ws, role, &identity, &security, &config).await?;
    let remote_node_name = established.remote_auth.node_name.clone();
    let remote_instance_id = established.remote_auth.instance_id.as_hex();
    let preferred_role = canonical_connection_role(&identity, &remote_node_name, &remote_instance_id);
    if let Some(existing) = dispatcher.peers.get(&remote_node_name).map(|entry| entry.clone()) {
        let keep_new = role == preferred_role && existing.role != preferred_role;
        if keep_new {
            tracing::info!(
                remote = %remote_node_name,
                existing_role = ?existing.role,
                new_role = ?role,
                "replacing duplicate peer session with canonical direction"
            );
            existing.shutdown();
        } else {
            tracing::info!(
                remote = %remote_node_name,
                existing_role = ?existing.role,
                new_role = ?role,
                "closing duplicate peer session"
            );
            return Err(AppError::DuplicatePeerConnection(remote_node_name));
        }
    }
    tracing::info!(
        local = %identity.node_name(),
        remote = %remote_node_name,
        role = ?role,
        "peer session established"
    );
    let (control_tx, control_rx) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
    let (data_tx, data_rx) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
    let peer = Arc::new(PeerHandle::new(
        remote_node_name.clone(),
        remote_instance_id.clone(),
        PeerOutbound {
            control_tx,
            data_tx,
            metrics: dispatcher.metrics.clone(),
        },
        dispatcher.metrics.clone(),
        role,
    ));
    dispatcher.peers.insert(remote_node_name.clone(), peer.clone());

    dispatcher.router.apply_owner_claim(OwnerRecord {
        node_name: remote_node_name.clone(),
        instance_id: remote_instance_id.clone(),
        claim_seq: CLAIM_SEQ_INITIAL,
        state: OwnerState::Live,
    });
    if let Some(best_route) = dispatcher.router.upsert_route(
        RouteAdvertisement {
            target_node_name: remote_node_name.clone(),
            target_instance_id: remote_instance_id.clone(),
            seqno: CLAIM_SEQ_INITIAL,
            metric: 0,
            ttl: ROUTE_TTL,
            path_vector: vec![remote_node_name.clone()],
        },
        &remote_node_name,
        identity.node_name(),
    ) {
        tracing::debug!(
            target = %best_route.target_node_name,
            next_hop = %best_route.next_hop,
            metric = best_route.metric,
            seqno = best_route.seqno,
            "installed direct peer route"
        );
        dispatcher
            .broadcast_control(
                WireMessage::NodeNameClaim {
                    node_name: remote_node_name.clone(),
                    instance_id: remote_instance_id.clone(),
                    claim_seq: CLAIM_SEQ_INITIAL,
                    flags: owner_state_flags(OwnerState::Live),
                },
                Some(&remote_node_name),
            )
            .await;
        dispatcher
            .broadcast_control(route_update_message(route_to_advertisement(&best_route)), Some(&remote_node_name))
            .await;
    }

    dispatcher.send_full_routing_state(&remote_node_name, &identity).await?;
    tracing::debug!(peer = %remote_node_name, "sent routing snapshot to new peer");
    let shutdown_rx = peer.shutdown_receiver();

    let result = run_session_actor(
        ws,
        established,
        peer.clone(),
        dispatcher.clone(),
        identity.node_name().to_owned(),
        control_rx,
        data_rx,
        shutdown_rx,
    )
    .await;

    if dispatcher
        .peers
        .get(&remote_node_name)
        .is_some_and(|current| Arc::ptr_eq(current.value(), &peer))
    {
        dispatcher.peers.remove(&remote_node_name);
    }
    dispatcher.router.apply_owner_withdraw(
        &remote_node_name,
        &remote_instance_id,
        CLAIM_SEQ_INITIAL,
    );
    dispatcher
        .broadcast_control(
            WireMessage::NodeNameWithdraw {
                node_name: remote_node_name.clone(),
                instance_id: remote_instance_id.clone(),
                withdraw_seq: CLAIM_SEQ_INITIAL,
                reason_code: WITHDRAW_REASON_PEER_LOST,
            },
            Some(&remote_node_name),
        )
        .await;
    let withdrawn_routes = dispatcher.router.remove_routes_via_peer(&remote_node_name);
    for withdraw in withdrawn_routes {
        if let Some(active) = dispatcher.router.best_route(&withdraw.target_node_name) {
            tracing::debug!(
                lost_next_hop = %remote_node_name,
                target = %active.target_node_name,
                replacement_next_hop = %active.next_hop,
                metric = active.metric,
                seqno = active.seqno,
                "peer disconnect switched route to replacement candidate"
            );
            dispatcher
                .broadcast_control(route_update_message(route_to_advertisement(&active)), Some(&remote_node_name))
                .await;
        } else {
            tracing::debug!(
                lost_next_hop = %remote_node_name,
                target = %withdraw.target_node_name,
                target_instance = %withdraw.target_instance_id,
                seqno = withdraw.seqno,
                "peer disconnect withdrew route without replacement"
            );
            dispatcher
                .broadcast_control(route_withdraw_message(withdraw), Some(&remote_node_name))
                .await;
        }
    }
    tracing::info!(remote = %remote_node_name, role = ?role, metrics = %dispatcher.metrics.summary(), "peer session closed");
    result
}

async fn perform_session_handshake(
    ws: &mut WsStream,
    role: SessionRole,
    identity: &Identity,
    security: &SecurityContext,
    config: &AppConfig,
) -> Result<EstablishedSession, AppError> {
    tracing::debug!(role = ?role, "starting session handshake");
    match role {
        SessionRole::Initiator => {
            tracing::debug!(role = ?role, "sending client hello");
            write_ws_binary_with_timeout(
                ws,
                security.build_client_hello().encode(),
                HELLO_TIMEOUT,
                SessionFailureReason::HelloTimeout,
                "send client hello",
            )
            .await?;
        }
        SessionRole::Responder => {
            let hello = read_ws_binary_with_timeout(
                ws,
                HELLO_TIMEOUT,
                MAX_CLIENT_HELLO_SIZE,
                SessionFailureReason::HelloTimeout,
                "receive client hello",
            )
            .await?;
            let hello = ClientHello::decode(&hello)?;
            let handshake_suite = format!("{:?}", hello.handshake_suite);
            tracing::debug!(role = ?role, protocol_version = hello.protocol_version, handshake_suite = %handshake_suite, "received client hello");
            if hello.protocol_version != 1 || hello.handshake_suite != security.handshake_suite {
                return Err(SessionFailureReason::HelloMismatch.protocol_error(
                    "handshake preface mismatch",
                ));
            }
        }
    }

    let mut handshake = security.new_handshake(role, &config.token)?;
    let mut scratch = vec![0_u8; config.max_frame_size.max(1024)];
    let mut outbound = vec![0_u8; config.max_frame_size.max(1024)];

    match role {
        SessionRole::Initiator => {
            let len = handshake.write_message(&[], &mut outbound)?;
            tracing::trace!(role = ?role, len, step = 1_u8, "sending handshake message");
            write_ws_binary_with_timeout(
                ws,
                outbound[..len].to_vec(),
                NOISE_HANDSHAKE_TIMEOUT,
                SessionFailureReason::NoiseTimeout,
                "send handshake message 1",
            ).await?;

            let response = read_ws_binary_with_timeout(
                ws,
                NOISE_HANDSHAKE_TIMEOUT,
                config.max_frame_size.max(1024),
                SessionFailureReason::NoiseTimeout,
                "receive handshake message 2",
            )
            .await?;
            tracing::trace!(role = ?role, len = response.len(), step = 2_u8, "received handshake message");
            handshake.read_message(&response, &mut scratch)?;

            let len = handshake.write_message(&[], &mut outbound)?;
            tracing::trace!(role = ?role, len, step = 3_u8, "sending handshake message");
            write_ws_binary_with_timeout(
                ws,
                outbound[..len].to_vec(),
                NOISE_HANDSHAKE_TIMEOUT,
                SessionFailureReason::NoiseTimeout,
                "send handshake message 3",
            ).await?;
        }
        SessionRole::Responder => {
            let request = read_ws_binary_with_timeout(
                ws,
                NOISE_HANDSHAKE_TIMEOUT,
                config.max_frame_size.max(1024),
                SessionFailureReason::NoiseTimeout,
                "receive handshake message 1",
            )
            .await?;
            tracing::trace!(role = ?role, len = request.len(), step = 1_u8, "received handshake message");
            handshake.read_message(&request, &mut scratch)?;

            let len = handshake.write_message(&[], &mut outbound)?;
            tracing::trace!(role = ?role, len, step = 2_u8, "sending handshake message");
            write_ws_binary_with_timeout(
                ws,
                outbound[..len].to_vec(),
                NOISE_HANDSHAKE_TIMEOUT,
                SessionFailureReason::NoiseTimeout,
                "send handshake message 2",
            ).await?;

            let confirmation = read_ws_binary_with_timeout(
                ws,
                NOISE_HANDSHAKE_TIMEOUT,
                config.max_frame_size.max(1024),
                SessionFailureReason::NoiseTimeout,
                "receive handshake message 3",
            )
            .await?;
            tracing::trace!(role = ?role, len = confirmation.len(), step = 3_u8, "received handshake message");
            handshake.read_message(&confirmation, &mut scratch)?;
        }
    }

    let mut transport = handshake.into_transport_mode()?;
    let local_auth = security.build_auth_context(identity, config).encode()?;
    if local_auth.len() > MAX_AUTH_CONTEXT_SIZE {
        return Err(SessionFailureReason::AuthContextInvalid
            .protocol_error("auth context exceeds size limit"));
    }
    let mut encrypted_auth = vec![0_u8; local_auth.len() + 64];
    let len = transport.write_message(&local_auth, &mut encrypted_auth)?;
    tracing::trace!(role = ?role, len, "sending encrypted auth context");
    write_ws_binary_with_timeout(
        ws,
        encrypted_auth[..len].to_vec(),
        AUTH_CONTEXT_TIMEOUT,
        SessionFailureReason::AuthContextTimeout,
        "send auth context",
    ).await?;

    let remote_auth_encrypted = read_ws_binary_with_timeout(
        ws,
        AUTH_CONTEXT_TIMEOUT,
        MAX_AUTH_CONTEXT_SIZE + 64,
        SessionFailureReason::AuthContextTimeout,
        "receive auth context",
    )
    .await?;
    let mut remote_auth_plain = vec![0_u8; remote_auth_encrypted.len()];
    let len = transport.read_message(&remote_auth_encrypted, &mut remote_auth_plain)?;
    remote_auth_plain.truncate(len);
    let remote_auth = AuthContext::decode(&remote_auth_plain).map_err(|error| {
        SessionFailureReason::AuthContextInvalid.protocol_error(&error.to_string())
    })?;
    tracing::debug!(role = ?role, remote = %remote_auth.node_name, max_concurrent_streams = remote_auth.max_concurrent_streams, max_frame_size = remote_auth.max_frame_size, "received encrypted auth context");
    security.finalize_session(transport, remote_auth)
}

async fn run_session_actor(
    mut ws: WsStream,
    mut session: EstablishedSession,
    peer: Arc<PeerHandle>,
    dispatcher: Arc<NetworkDispatcher>,
    local_node_name: String,
    mut control_rx: mpsc::Receiver<WireMessage>,
    mut data_rx: mpsc::Receiver<WireMessage>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<(), AppError> {
    let rekey_deadline = tokio::time::sleep(SESSION_REKEY_INTERVAL);
    tokio::pin!(rekey_deadline);
    loop {
        tokio::select! {
            biased;
            _ = &mut rekey_deadline => {
                return Err(AppError::Protocol("session lifetime expired; reconnect required".to_owned()));
            }
            changed = shutdown_rx.changed() => {
                if changed.is_ok() && *shutdown_rx.borrow() {
                    return Err(AppError::DuplicatePeerConnection(peer.node_name.clone()));
                }
            }
            maybe_message = control_rx.recv() => {
                let Some(message) = maybe_message else {
                    if data_rx.is_closed() {
                        return Ok(());
                    }
                    continue;
                };
                send_wire_message(&mut ws, &mut session, &peer, message).await?;
            }
            maybe_message = data_rx.recv() => {
                let Some(message) = maybe_message else {
                    if control_rx.is_closed() {
                        return Ok(());
                    }
                    continue;
                };
                send_wire_message(&mut ws, &mut session, &peer, message).await?;
                while let Ok(next_message) = data_rx.try_recv() {
                    send_wire_message(&mut ws, &mut session, &peer, next_message).await?;
                }
            }
            incoming = read_ws_binary(&mut ws) => {
                let encrypted = incoming?;
                dispatcher.metrics.inbound_messages_received.fetch_add(1, Ordering::Relaxed);
                tracing::trace!(peer = %peer.node_name, peer_instance = %peer.instance_id, ciphertext_len = encrypted.len(), "received encrypted wire payload");
                let decoded = session.decrypt_message(&encrypted)?;
                let message = WireMessage::decode(&decoded)?;
                tracing::trace!(peer = %peer.node_name, peer_instance = %peer.instance_id, inbound = ?message, plaintext_len = decoded.len(), "received wire message");
                handle_incoming_message(message, &peer, &dispatcher, &local_node_name).await?;
            }
        }
    }
}

async fn handle_incoming_message(
    message: WireMessage,
    peer: &Arc<PeerHandle>,
    dispatcher: &Arc<NetworkDispatcher>,
    local_node_name: &str,
) -> Result<(), AppError> {
    tracing::trace!(peer = %peer.node_name, message = ?message, "handling wire message");
    match message {
        WireMessage::OpenStream { stream_id, request } => {
            tracing::debug!(peer = %peer.node_name, stream_id, request = ?request.kind, "opening inbound stream target");
            let is_udp = matches!(
                &request.kind,
                OpenStreamKind::DirectNode {
                    transport: StreamTransport::Udp,
                    ..
                } | OpenStreamKind::Egress {
                    transport: StreamTransport::Udp,
                    ..
                }
            );
            if is_udp {
                match dispatcher.open_udp(request).await {
                    Ok(OpenedUdpConnection {
                        bind,
                        outgoing,
                        incoming,
                    }) => {
                        let bind_host = bind.ip().to_string();
                        tracing::debug!(peer = %peer.node_name, stream_id, %bind, "inbound udp association opened");
                        peer.outbound
                            .send(WireMessage::OpenResult {
                                stream_id,
                                status_code: STATUS_OPEN_OK,
                                bind_host,
                                bind_port: bind.port(),
                            })
                            .await
                            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;

                        peer.inbound_udp_packets.insert(stream_id, outgoing);
                        let outbound = peer.outbound.clone();
                        let inbound_udp_packets = peer.inbound_udp_packets.clone();
                        tokio::spawn(async move {
                            if let Err(error) = forward_udp_channel(stream_id, incoming, outbound, inbound_udp_packets).await {
                                tracing::warn!(%error, stream_id, "remote udp target bridge failed");
                            }
                        });
                    }
                    Err(error) => {
                        peer.outbound
                            .send(WireMessage::OpenResult {
                                stream_id,
                                status_code: STATUS_OPEN_FAILED,
                                bind_host: Ipv4Addr::UNSPECIFIED.to_string(),
                                bind_port: 0,
                            })
                            .await
                            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
                        tracing::warn!(%error, stream_id, "open udp association rejected");
                    }
                }
            } else {
                match dispatcher.open_tcp(request).await {
                    Ok(OpenedConnection { bind, stream }) => {
                        let bind_host = bind.ip().to_string();
                        tracing::debug!(peer = %peer.node_name, stream_id, %bind, "inbound stream target opened");
                        peer.outbound
                            .send(WireMessage::OpenResult {
                                stream_id,
                                status_code: STATUS_OPEN_OK,
                                bind_host,
                                bind_port: bind.port(),
                            })
                            .await
                            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;

                        let (incoming_tx, incoming_rx) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
                        peer.inbound_streams.insert(stream_id, incoming_tx);
                        let outbound = peer.outbound.clone();
                        let inbound_streams = peer.inbound_streams.clone();
                        tokio::spawn(async move {
                            if let Err(error) = forward_stream(stream_id, stream, incoming_rx, outbound, inbound_streams).await {
                                tracing::warn!(%error, stream_id, "remote target bridge failed");
                            }
                        });
                    }
                    Err(error) => {
                        peer.outbound
                            .send(WireMessage::OpenResult {
                                stream_id,
                                status_code: STATUS_OPEN_FAILED,
                                bind_host: Ipv4Addr::UNSPECIFIED.to_string(),
                                bind_port: 0,
                            })
                            .await
                            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
                        tracing::warn!(%error, stream_id, "open stream rejected");
                    }
                }
            }
        }
        WireMessage::OpenResult {
            stream_id,
            status_code,
            bind_host,
            bind_port,
        } => {
            tracing::debug!(peer = %peer.node_name, stream_id, status_code, bind_host = %bind_host, bind_port, "received open result");
            if let Some((_, tx)) = peer.pending_opens.remove(&stream_id) {
                if status_code == STATUS_OPEN_OK {
                    let bind_ip = bind_host
                        .parse::<IpAddr>()
                        .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
                    let _ = tx.send(Ok(SocketAddr::new(bind_ip, bind_port)));
                } else {
                    let _ = tx.send(Err(AppError::Protocol(format!(
                        "remote stream open failed on peer `{}`",
                        peer.node_name
                    ))));
                }
            }
        }
        WireMessage::StreamData { stream_id, payload } => {
            tracing::trace!(peer = %peer.node_name, stream_id, len = payload.len(), "received stream data");
            let sender = peer
                .inbound_streams
                .get(&stream_id)
                .map(|entry| entry.value().clone());
            if let Some(sender) = sender {
                if sender.send(payload.to_vec()).await.is_err() {
                    peer.inbound_streams.remove(&stream_id);
                }
            } else {
                peer.outbound
                    .send(WireMessage::StreamReset {
                        stream_id,
                        reason_code: STREAM_RESET_PROTOCOL,
                    })
                    .await
                    .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
            }
        }
        WireMessage::UdpPacket { stream_id, payload } => {
            tracing::trace!(peer = %peer.node_name, stream_id, len = payload.len(), "received udp packet");
            let sender = peer
                .inbound_udp_packets
                .get(&stream_id)
                .map(|entry| entry.value().clone());
            if let Some(sender) = sender {
                if sender.send(payload.to_vec()).await.is_err() {
                    peer.inbound_udp_packets.remove(&stream_id);
                }
            } else {
                peer.outbound
                    .send(WireMessage::StreamReset {
                        stream_id,
                        reason_code: STREAM_RESET_PROTOCOL,
                    })
                    .await
                    .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
            }
        }
        WireMessage::CloseStream { stream_id, .. } | WireMessage::StreamReset { stream_id, .. } => {
            tracing::debug!(peer = %peer.node_name, stream_id, "closing inbound stream state");
            peer.inbound_streams.remove(&stream_id);
            peer.inbound_udp_packets.remove(&stream_id);
        }
        WireMessage::Ping { nonce } => {
            tracing::trace!(peer = %peer.node_name, nonce, "received ping");
            peer.outbound
                .send(WireMessage::Pong { nonce })
                .await
                .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
        }
        WireMessage::Pong { nonce } => {
            tracing::trace!(peer = %peer.node_name, nonce, "received pong");
        }
        WireMessage::NodeNameClaim {
            node_name,
            instance_id,
            claim_seq,
            flags,
        } => {
            let state = owner_state_from_flags(flags);
            let updated = dispatcher.router.apply_owner_claim(OwnerRecord {
                node_name: node_name.clone(),
                instance_id: instance_id.clone(),
                claim_seq,
                state,
            });
            if updated {
                tracing::debug!(peer = %peer.node_name, %node_name, %instance_id, claim_seq, state = ?state, "owner claim accepted");
                dispatcher
                    .broadcast_control(
                        WireMessage::NodeNameClaim {
                            node_name,
                            instance_id,
                            claim_seq,
                            flags,
                        },
                        Some(&peer.node_name),
                    )
                    .await;
            } else {
                tracing::debug!(peer = %peer.node_name, %node_name, %instance_id, claim_seq, state = ?state, "owner claim ignored by local policy");
            }
        }
        WireMessage::NodeNameWithdraw {
            node_name,
            instance_id,
            withdraw_seq,
            reason_code,
        } => {
            let updated = dispatcher
                .router
                .apply_owner_withdraw(&node_name, &instance_id, withdraw_seq);
            dispatcher
                .router
                .remove_route(&node_name, &instance_id, &peer.node_name);
            if updated {
                tracing::debug!(peer = %peer.node_name, %node_name, %instance_id, withdraw_seq, reason_code, "owner withdraw accepted");
                dispatcher
                    .broadcast_control(
                        WireMessage::NodeNameWithdraw {
                            node_name,
                            instance_id,
                            withdraw_seq,
                            reason_code,
                        },
                        Some(&peer.node_name),
                    )
                    .await;
            } else {
                tracing::debug!(peer = %peer.node_name, %node_name, %instance_id, withdraw_seq, reason_code, "owner withdraw ignored by local policy");
            }
        }
        WireMessage::RouteUpdate {
            target_node_name,
            target_instance_id,
            seqno,
            metric,
            ttl,
            path_vector,
        } => {
            let active = dispatcher.router.upsert_route(
                RouteAdvertisement {
                    target_node_name: target_node_name.clone(),
                    target_instance_id: target_instance_id.clone(),
                    seqno,
                    metric,
                    ttl,
                    path_vector,
                },
                &peer.node_name,
                local_node_name,
            );

            if let Some(active) = active {
                tracing::debug!(peer = %peer.node_name, target = %active.target_node_name, next_hop = %active.next_hop, metric = active.metric, seqno = active.seqno, "route update accepted");
                dispatcher
                    .broadcast_control(
                        route_update_message(route_to_advertisement(&active)),
                        Some(&peer.node_name),
                    )
                    .await;
            } else {
                tracing::debug!(peer = %peer.node_name, target = %target_node_name, %target_instance_id, seqno, metric, ttl, "route update ignored by local policy");
            }
        }
        WireMessage::RouteWithdraw {
            target_node_name,
            target_instance_id,
            seqno,
            reason_code,
        } => {
            let replacement = dispatcher
                .router
                .remove_route(&target_node_name, &target_instance_id, &peer.node_name);
            if let Some(active) = replacement {
                tracing::debug!(peer = %peer.node_name, target = %active.target_node_name, next_hop = %active.next_hop, metric = active.metric, seqno = active.seqno, "route withdraw switched to replacement route");
                dispatcher
                    .broadcast_control(
                        route_update_message(route_to_advertisement(&active)),
                        Some(&peer.node_name),
                    )
                    .await;
            } else {
                tracing::debug!(peer = %peer.node_name, target = %target_node_name, %target_instance_id, seqno, reason_code, "route withdraw removed active route");
                dispatcher
                    .broadcast_control(
                        WireMessage::RouteWithdraw {
                            target_node_name,
                            target_instance_id,
                            seqno,
                            reason_code,
                        },
                        Some(&peer.node_name),
                    )
                    .await;
            }
        }
        WireMessage::Disconnect { .. } => {
            return Err(AppError::Protocol("peer requested disconnect".to_owned()));
        }
    }

    Ok(())
}

async fn forward_stream<S>(
    stream_id: u32,
    stream: S,
    mut inbound_rx: mpsc::Receiver<Vec<u8>>,
    outbound: PeerOutbound,
    inbound_streams: InboundStreamMap,
) -> Result<(), AppError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    tracing::debug!(stream_id, "stream forwarder started");
    let (mut reader, mut writer) = tokio::io::split(stream);
    let write_task = tokio::spawn(async move {
        while let Some(chunk) = inbound_rx.recv().await {
            tracing::trace!(stream_id, len = chunk.len(), "forwarding inbound chunk to local target");
            writer.write_all(&chunk).await?;
        }
        writer.shutdown().await?;
        Ok::<(), AppError>(())
    });

    let mut buffer = vec![0_u8; BRIDGE_BUFFER_SIZE];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            break;
        }

        tracing::trace!(stream_id, len = read, "forwarding local chunk to peer");
        outbound
            .metrics
            .tcp_bytes_forwarded
            .fetch_add(read as u64, Ordering::Relaxed);

        outbound
            .send(WireMessage::StreamData {
                stream_id,
                payload: Bytes::copy_from_slice(&buffer[..read]),
            })
            .await
            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
    }

    inbound_streams.remove(&stream_id);
    tracing::trace!(stream_id, "stream reached eof, sending close");
    let _ = outbound
        .send(WireMessage::CloseStream {
            stream_id,
            reason_code: STREAM_CLOSE_NORMAL,
        })
        .await;
    let _ = write_task.await;
    Ok(())
}

async fn read_ws_binary(ws: &mut WsStream) -> Result<Vec<u8>, AppError> {
    loop {
        let frame = ws.read_frame().await?;
        match frame.opcode {
            OpCode::Binary => {
                tracing::trace!(len = frame.payload.len(), "received websocket binary frame");
                return Ok(frame.payload.to_vec());
            }
            OpCode::Close => {
                return Err(AppError::WebSocket("websocket closed".to_owned()));
            }
            _ => {}
        }
    }
}

async fn write_ws_binary(ws: &mut WsStream, payload: Vec<u8>) -> Result<(), AppError> {
    tracing::trace!(len = payload.len(), "sending websocket binary frame");
    ws.write_frame(Frame::binary(payload.into())).await?;
    Ok(())
}

fn simple_response(status: StatusCode) -> Response<Empty<HttpBytes>> {
    Response::builder()
        .status(status)
        .body(Empty::<HttpBytes>::new())
        .unwrap_or_else(|_| Response::new(Empty::<HttpBytes>::new()))
}

fn owner_state_flags(state: OwnerState) -> u16 {
    match state {
        OwnerState::Live => 0,
        OwnerState::Stale => 1,
        OwnerState::DeadTombstone => 2,
    }
}

fn owner_state_from_flags(flags: u16) -> OwnerState {
    match flags {
        1 => OwnerState::Stale,
        2 => OwnerState::DeadTombstone,
        _ => OwnerState::Live,
    }
}

fn route_to_advertisement(route: &crate::router::RouteRecord) -> RouteAdvertisement {
    RouteAdvertisement {
        target_node_name: route.target_node_name.clone(),
        target_instance_id: route.target_instance_id.clone(),
        seqno: route.seqno,
        metric: route.metric,
        ttl: ROUTE_TTL,
        path_vector: route.path_vector.clone(),
    }
}

fn route_update_message(route: RouteAdvertisement) -> WireMessage {
    WireMessage::RouteUpdate {
        target_node_name: route.target_node_name,
        target_instance_id: route.target_instance_id,
        seqno: route.seqno,
        metric: route.metric,
        ttl: route.ttl,
        path_vector: route.path_vector,
    }
}

fn route_withdraw_message(withdraw: RouteWithdraw) -> WireMessage {
    WireMessage::RouteWithdraw {
        target_node_name: withdraw.target_node_name,
        target_instance_id: withdraw.target_instance_id,
        seqno: withdraw.seqno,
        reason_code: withdraw.reason_code,
    }
}

async fn forward_udp_channel(
    stream_id: u32,
    mut incoming_rx: mpsc::Receiver<Vec<u8>>,
    outbound: PeerOutbound,
    inbound_udp_packets: InboundUdpMap,
) -> Result<(), AppError> {
    tracing::debug!(stream_id, "udp forwarder started");
    while let Some(payload) = incoming_rx.recv().await {
        tracing::trace!(stream_id, len = payload.len(), "forwarding udp packet to peer");
        outbound
            .metrics
            .udp_packets_forwarded
            .fetch_add(1, Ordering::Relaxed);
        outbound
            .send(WireMessage::UdpPacket {
                stream_id,
                payload: Bytes::from(payload),
            })
            .await
            .map_err(|_| AppError::Protocol("peer session closed".to_owned()))?;
    }

    inbound_udp_packets.remove(&stream_id);
    let _ = outbound
        .send(WireMessage::CloseStream {
            stream_id,
            reason_code: STREAM_CLOSE_NORMAL,
        })
        .await;
    Ok(())
}

async fn send_wire_message(
    ws: &mut WsStream,
    session: &mut EstablishedSession,
    peer: &PeerHandle,
    message: WireMessage,
) -> Result<(), AppError> {
    tracing::trace!(peer = %peer.node_name, peer_instance = %peer.instance_id, outbound = ?message, "sending wire message");
    match outbound_priority(&message) {
        OutboundPriority::Control => peer.metrics.control_messages_sent.fetch_add(1, Ordering::Relaxed),
        OutboundPriority::Data => peer.metrics.data_messages_sent.fetch_add(1, Ordering::Relaxed),
    };
    let encoded = message.encode()?;
    let encrypted = session.encrypt_message(&encoded)?;
    tracing::trace!(peer = %peer.node_name, peer_instance = %peer.instance_id, plaintext_len = encoded.len(), ciphertext_len = encrypted.len(), "wire message encrypted");
    write_ws_binary(ws, encrypted).await
}

fn outbound_priority(message: &WireMessage) -> OutboundPriority {
    match message {
        WireMessage::StreamData { .. }
        | WireMessage::UdpPacket { .. }
        | WireMessage::CloseStream { .. } => OutboundPriority::Data,
        _ => OutboundPriority::Control,
    }
}

async fn open_connected_udp_socket(target_host: &str, target_port: u16) -> Result<OpenedUdpConnection, AppError> {
    let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    socket.connect((target_host, target_port)).await?;
    let bind = socket.local_addr()?;
    let (outgoing, outgoing_rx) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
    let (incoming_tx, incoming) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        if let Err(error) = bridge_udp_socket(socket, outgoing_rx, incoming_tx).await {
            tracing::warn!(%error, "connected udp socket bridge failed");
        }
    });
    Ok(OpenedUdpConnection {
        bind,
        outgoing,
        incoming,
    })
}

async fn bridge_udp_socket(
    socket: UdpSocket,
    mut outgoing_rx: mpsc::Receiver<Vec<u8>>,
    incoming_tx: mpsc::Sender<Vec<u8>>,
) -> Result<(), AppError> {
    let mut recv_buffer = vec![0_u8; 65_536];
    loop {
        tokio::select! {
            maybe_packet = outgoing_rx.recv() => {
                let Some(packet) = maybe_packet else {
                    break;
                };
                socket.send(&packet).await?;
            }
            result = socket.recv(&mut recv_buffer) => {
                let len = result?;
                if incoming_tx.send(recv_buffer[..len].to_vec()).await.is_err() {
                    break;
                }
            }
        }
    }

    Ok(())
}

fn canonical_connection_role(
    identity: &Identity,
    remote_node_name: &str,
    remote_instance_id: &str,
) -> SessionRole {
    let local = (identity.node_name(), identity.instance_id().as_hex());
    let remote = (remote_node_name, remote_instance_id.to_owned());
    if local < remote {
        SessionRole::Initiator
    } else {
        SessionRole::Responder
    }
}

async fn read_ws_binary_with_timeout(
    ws: &mut WsStream,
    timeout: Duration,
    max_size: usize,
    reason: SessionFailureReason,
    stage: &str,
) -> Result<Vec<u8>, AppError> {
    let payload = tokio::time::timeout(timeout, read_ws_binary(ws))
        .await
        .map_err(|_| reason.protocol_error(&format!("{stage} timed out")))??;
    if payload.len() > max_size {
        return Err(reason.protocol_error(&format!("{stage} exceeds size limit")));
    }
    Ok(payload)
}

async fn write_ws_binary_with_timeout(
    ws: &mut WsStream,
    payload: Vec<u8>,
    timeout: Duration,
    reason: SessionFailureReason,
    stage: &str,
) -> Result<(), AppError> {
    tokio::time::timeout(timeout, write_ws_binary(ws, payload))
        .await
        .map_err(|_| reason.protocol_error(&format!("{stage} timed out")))??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{NetworkDispatcher, RuntimeMetrics, build_proxy_command_request};
    use crate::{
        config::ProxyCommandConfig,
        router::{OwnerRecord, OwnerState, Router},
        tunnel::{EgressPath, OpenStreamKind, StreamTransport},
    };
    use dashmap::DashMap;
    use std::{sync::Arc, time::Duration};

    fn dispatcher() -> NetworkDispatcher {
        let router = Router::from_config(&crate::config::AppConfig {
            node_name: "node-a".to_owned(),
            token: "token".to_owned(),
            config_path: None,
            default_egress_node: None,
            proxy_command: None,
            listen_enabled: true,
            listen_addr: "127.0.0.1:7000".parse().expect("listen addr should parse"),
            peers: Vec::new(),
            socks5_listen: "127.0.0.1:1080".parse().expect("socks addr should parse"),
            http_proxy_listen: "127.0.0.1:8080".parse().expect("http addr should parse"),
            outbound_bind: None,
            log_level: "info".to_owned(),
            candidate_paths: 3,
            owner_tombstone_ttl: Duration::from_secs(10),
            max_frame_size: 64 * 1024,
            max_concurrent_streams: 4096,
            udp_focus: vec!["dns".to_owned()],
        });
        router.apply_owner_claim(OwnerRecord {
            node_name: "node-b".to_owned(),
            instance_id: "instance-b".to_owned(),
            claim_seq: 1,
            state: OwnerState::Live,
        });

        NetworkDispatcher {
            local_node_name: "node-a".to_owned(),
            peers: Arc::new(DashMap::new()),
            router,
            metrics: Arc::new(RuntimeMetrics::default()),
        }
    }

    #[test]
    fn proxy_command_targets_known_node_directly() {
        let request = build_proxy_command_request(
            &dispatcher(),
            &ProxyCommandConfig {
                target_host: "node-b".to_owned(),
                target_port: 22,
                via_node: Some("node-c".to_owned()),
            },
        )
        .expect("known node request should build");

        assert_eq!(
            request.kind,
            OpenStreamKind::DirectNode {
                node_name: "node-b".to_owned(),
                port: 22,
                transport: StreamTransport::Tcp,
            }
        );
    }

    #[test]
    fn proxy_command_uses_explicit_egress_for_non_node_targets() {
        let request = build_proxy_command_request(
            &dispatcher(),
            &ProxyCommandConfig {
                target_host: "ssh.example.com".to_owned(),
                target_port: 22,
                via_node: Some("node-b".to_owned()),
            },
        )
        .expect("egress request should build");

        assert_eq!(
            request.kind,
            OpenStreamKind::Egress {
                via: EgressPath::RemoteNode("node-b".to_owned()),
                host: "ssh.example.com".to_owned(),
                port: 22,
                transport: StreamTransport::Tcp,
            }
        );
    }
}