use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use clap::Parser;
use serde::Deserialize;

use crate::error::AppError;

const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0:7000";
const DEFAULT_SOCKS5_ADDR: &str = "127.0.0.1:1080";
const DEFAULT_HTTP_PROXY_ADDR: &str = "127.0.0.1:8080";
const DEFAULT_LOG_LEVEL: &str = "info";
const DEFAULT_CANDIDATE_PATHS: usize = 3;
const DEFAULT_TOMBSTONE_TTL_SECS: u64 = 10;
const DEFAULT_MAX_FRAME_SIZE: usize = 64 * 1024;
const DEFAULT_MAX_CONCURRENT_STREAMS: usize = 4096;
const DEFAULT_UDP_FOCUS: [&str; 2] = ["dns", "quic"];
const MAX_NODE_NAME_LEN: usize = 64;

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub node_name: String,
    pub token: String,
    pub config_path: Option<PathBuf>,
    pub default_egress_node: Option<String>,
    pub proxy_command: Option<ProxyCommandConfig>,
    pub listen_enabled: bool,
    pub listen_addr: SocketAddr,
    pub peers: Vec<String>,
    pub socks5_listen: SocketAddr,
    pub http_proxy_listen: SocketAddr,
    pub outbound_bind: Option<SocketAddr>,
    pub log_level: String,
    pub candidate_paths: usize,
    pub owner_tombstone_ttl: Duration,
    pub max_frame_size: usize,
    pub max_concurrent_streams: usize,
    pub udp_focus: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyCommandConfig {
    pub target_host: String,
    pub target_port: u16,
    pub via_node: Option<String>,
}

#[derive(Debug, Parser)]
#[command(
    name = "tinytier",
    about = "单二进制加密 TinyTier 节点",
    long_about = "启动一个 TinyTier 节点，可监听或主动连接 peer，提供本地 SOCKS5 / HTTP 代理，并支持一次性的 OpenSSH ProxyCommand stdio 桥接。",
    after_help = "配置优先级: CLI > TINYTIER_* 环境变量 > 配置文件\n\n示例:\n  tinytier -n node-a -t demo-token --peer ws://127.0.0.1:7002/\n  tinytier -n ssh-client -t demo-token --listen-enabled false -p ws://127.0.0.1:7002/ -x %h %p\n  tinytier -n ssh-client -t demo-token --listen-enabled false -p ws://127.0.0.1:7002/ -x %h %p -e edge-b",
    next_line_help = true
)]
struct Cli {
    #[arg(
        short = 'c',
        long,
        value_name = "PATH",
        help = "读取 TOML 配置文件",
        long_help = "读取 TOML 配置文件。文件中的配置优先级最低，会被环境变量和命令行参数覆盖。"
    )]
    config: Option<PathBuf>,
    #[arg(
        short = 'n',
        long,
        value_name = "NODE",
        help = "设置本地节点名",
        long_help = "设置当前进程在 TinyTier 网络中的节点名。若未通过环境变量或配置文件提供，则该参数必填。"
    )]
    node_name: Option<String>,
    #[arg(
        short = 't',
        long,
        value_name = "TOKEN",
        help = "设置共享 token",
        long_help = "设置集群共享 token。它会参与派生握手所需的 PSK 输入；若未通过环境变量或配置文件提供，则该参数必填。"
    )]
    token: Option<String>,
    #[arg(
        long,
        value_name = "BOOL",
        help = "是否启用 peer 监听",
        long_help = "控制是否启动本地 peer WebSocket 监听器。主动拨号节点可设为 false。"
    )]
    listen_enabled: Option<bool>,
    #[arg(
        long,
        value_name = "HOST:PORT",
        help = "设置 peer 监听地址",
        long_help = "设置本地 peer WebSocket 监听地址，默认值为 0.0.0.0:7000。"
    )]
    listen_addr: Option<String>,
    #[arg(
        short = 'p',
        long = "peer",
        value_name = "WS_URL",
        help = "添加一个主动连接的 peer",
        long_help = "添加一个主动连接的 peer WebSocket 地址，可重复传入多次，例如 ws://127.0.0.1:7002/。"
    )]
    peers: Vec<String>,
    #[arg(
        short = 'x',
        long = "proxy-command",
        num_args = 2,
        value_names = ["HOST", "PORT"],
        help = "进入单次 ProxyCommand 桥接模式",
        long_help = "进入单次 OpenSSH ProxyCommand 模式，将 stdin/stdout 与目标 TCP 流桥接。若 HOST 是节点名，则访问该节点上的 127.0.0.1:PORT；否则按出口流量逻辑处理。"
    )]
    proxy_command: Option<Vec<String>>,
    #[arg(
        short = 'e',
        long = "default-exit-node",
        value_name = "NODE",
        help = "设置默认出口节点",
        long_help = "设置默认出口节点。当 HTTP / SOCKS5 / ProxyCommand 请求没有显式指定出口节点，且目标也不是网络内节点名时，会回退到该节点代为出网。"
    )]
    default_exit_node: Option<String>,
    #[arg(
        short = 's',
        long,
        value_name = "HOST:PORT",
        help = "设置本地 SOCKS5 监听地址",
        long_help = "设置本地 SOCKS5 代理监听地址，默认值为 127.0.0.1:1080。"
    )]
    socks5_listen: Option<String>,
    #[arg(
        short = 'H',
        long,
        value_name = "HOST:PORT",
        help = "设置本地 HTTP 代理监听地址",
        long_help = "设置本地 HTTP/HTTPS 代理监听地址，默认值为 127.0.0.1:8080。"
    )]
    http_proxy_listen: Option<String>,
    #[arg(
        short = 'b',
        long,
        value_name = "HOST:PORT",
        help = "设置出站绑定地址",
        long_help = "保留的出站绑定地址配置。当前主要用于后续扩展，通常无需设置。"
    )]
    outbound_bind: Option<String>,
    #[arg(
        short = 'v',
        long,
        value_name = "LEVEL",
        help = "设置 tracing 日志级别",
        long_help = "设置 tracing 日志级别，例如 error、warn、info、debug、trace。默认值为 info。"
    )]
    log_level: Option<String>,
    #[arg(
        long,
        value_name = "N",
        help = "设置候选路径数量上限",
        long_help = "设置每个目标节点保留的候选路径数量上限。该参数主要用于路由行为调试。"
    )]
    candidate_paths: Option<usize>,
    #[arg(
        long,
        value_name = "SECS",
        help = "设置 owner tombstone 保留秒数",
        long_help = "设置 owner tombstone 的保留时长，单位为秒。该参数主要用于节点所有权收敛调试。"
    )]
    owner_tombstone_ttl_secs: Option<u64>,
    #[arg(
        long,
        value_name = "BYTES",
        help = "设置单帧最大字节数",
        long_help = "设置隧道与安全层使用的单帧最大字节数。数值过小会影响吞吐，过大则会增加内存与包体压力。"
    )]
    max_frame_size: Option<usize>,
    #[arg(
        long,
        value_name = "N",
        help = "设置最大并发逻辑流数量",
        long_help = "设置单个 peer 会话可接受的最大并发逻辑流数量。该参数主要用于容量边界控制。"
    )]
    max_concurrent_streams: Option<usize>,
    #[arg(
        short = 'u',
        long = "udp-focus",
        value_name = "LABEL",
        help = "添加 UDP 关注标签",
        long_help = "添加保留的 UDP 关注标签，可重复传入，例如 dns 或 quic。"
    )]
    udp_focus: Vec<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct FileConfig {
    node_name: Option<String>,
    token: Option<String>,
    listen_enabled: Option<bool>,
    listen_addr: Option<String>,
    peers: Option<Vec<String>>,
    socks5_listen: Option<String>,
    http_proxy_listen: Option<String>,
    outbound_bind: Option<String>,
    log_level: Option<String>,
    candidate_paths: Option<usize>,
    owner_tombstone_ttl_secs: Option<u64>,
    max_frame_size: Option<usize>,
    max_concurrent_streams: Option<usize>,
    udp_focus: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct EnvConfig {
    node_name: Option<String>,
    token: Option<String>,
    listen_enabled: Option<bool>,
    listen_addr: Option<String>,
    peers: Option<String>,
    socks5_listen: Option<String>,
    http_proxy_listen: Option<String>,
    outbound_bind: Option<String>,
    log_level: Option<String>,
    candidate_paths: Option<usize>,
    owner_tombstone_ttl_secs: Option<u64>,
    max_frame_size: Option<usize>,
    max_concurrent_streams: Option<usize>,
    udp_focus: Option<String>,
}

impl AppConfig {
    pub fn from_sources() -> Result<Self, AppError> {
        let cli = Cli::parse();
        let file = load_file(cli.config.as_deref())?;
        let env: EnvConfig = envy::prefixed("TINYTIER_")
            .from_env::<EnvConfig>()
            .unwrap_or_default();

        let node_name = cli
            .node_name
            .or(env.node_name)
            .or(file.node_name)
            .ok_or(AppError::MissingValue("node_name"))?;

        let token = cli
            .token
            .or(env.token)
            .or(file.token)
            .ok_or(AppError::MissingValue("token"))?;

        let listen_enabled = cli
            .listen_enabled
            .or(env.listen_enabled)
            .or(file.listen_enabled)
            .unwrap_or(true);

        let listen_addr = parse_socket_addr(
            cli.listen_addr
                .or(env.listen_addr)
                .or(file.listen_addr),
            DEFAULT_LISTEN_ADDR,
        )?;

        let peers = if !cli.peers.is_empty() {
            cli.peers
        } else if let Some(peers) = env.peers {
            split_csv(&peers)
        } else {
            file.peers.unwrap_or_default()
        };

        let default_egress_node = parse_default_egress_node(cli.default_exit_node)?;
        let proxy_command = parse_proxy_command(cli.proxy_command, default_egress_node.clone())?;

        let socks5_listen = parse_socket_addr(
            cli.socks5_listen
                .or(env.socks5_listen)
                .or(file.socks5_listen),
            DEFAULT_SOCKS5_ADDR,
        )?;

        let http_proxy_listen = parse_socket_addr(
            cli.http_proxy_listen
                .or(env.http_proxy_listen)
                .or(file.http_proxy_listen),
            DEFAULT_HTTP_PROXY_ADDR,
        )?;

        let outbound_bind = match cli
            .outbound_bind
            .or(env.outbound_bind)
            .or(file.outbound_bind)
        {
            Some(value) => Some(value.parse::<SocketAddr>()?),
            None => None,
        };

        let log_level = cli
            .log_level
            .or(env.log_level)
            .or(file.log_level)
            .unwrap_or_else(|| DEFAULT_LOG_LEVEL.to_owned());

        let candidate_paths = cli
            .candidate_paths
            .or(env.candidate_paths)
            .or(file.candidate_paths)
            .unwrap_or(DEFAULT_CANDIDATE_PATHS)
            .max(1);

        let owner_tombstone_ttl = Duration::from_secs(
            cli.owner_tombstone_ttl_secs
                .or(env.owner_tombstone_ttl_secs)
                .or(file.owner_tombstone_ttl_secs)
                .unwrap_or(DEFAULT_TOMBSTONE_TTL_SECS)
                .max(1),
        );

        let max_frame_size = cli
            .max_frame_size
            .or(env.max_frame_size)
            .or(file.max_frame_size)
            .unwrap_or(DEFAULT_MAX_FRAME_SIZE)
            .max(1024);

        let max_concurrent_streams = cli
            .max_concurrent_streams
            .or(env.max_concurrent_streams)
            .or(file.max_concurrent_streams)
            .unwrap_or(DEFAULT_MAX_CONCURRENT_STREAMS)
            .max(1);

        let udp_focus = if !cli.udp_focus.is_empty() {
            cli.udp_focus
        } else if let Some(udp_focus) = env.udp_focus {
            split_csv(&udp_focus)
        } else {
            file.udp_focus
                .unwrap_or_else(|| DEFAULT_UDP_FOCUS.iter().map(|value| value.to_string()).collect())
        };

        validate_node_name(&node_name)?;
        validate_peer_entries(&peers)?;
        validate_listener_conflicts(listen_enabled, listen_addr, socks5_listen, http_proxy_listen)?;

        Ok(Self {
            node_name,
            token,
            config_path: cli.config,
            default_egress_node,
            proxy_command,
            listen_enabled,
            listen_addr,
            peers,
            socks5_listen,
            http_proxy_listen,
            outbound_bind,
            log_level,
            candidate_paths,
            owner_tombstone_ttl,
            max_frame_size,
            max_concurrent_streams,
            udp_focus,
        })
    }
}

fn load_file(path: Option<&Path>) -> Result<FileConfig, AppError> {
    let Some(path) = path else {
        return Ok(FileConfig::default());
    };

    if !path.exists() {
        return Err(AppError::ConfigFileNotFound(path.to_path_buf()));
    }

    let contents = fs::read_to_string(path)?;
    Ok(toml::from_str::<FileConfig>(&contents)?)
}

fn parse_socket_addr(value: Option<String>, default: &str) -> Result<SocketAddr, AppError> {
    match value {
        Some(value) => Ok(value.parse::<SocketAddr>()?),
        None => Ok(default.parse::<SocketAddr>()?),
    }
}

fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(|item| item.to_owned())
        .collect()
}

fn parse_proxy_command(
    value: Option<Vec<String>>,
    via_node: Option<String>,
) -> Result<Option<ProxyCommandConfig>, AppError> {
    let Some(parts) = value else {
        return Ok(None);
    };

    let [target_host, target_port]: [String; 2] = parts.try_into().map_err(|_| {
        AppError::InvalidConfig("proxy-command requires HOST and PORT".to_owned())
    })?;
    let target_host = target_host.trim().to_owned();
    if target_host.is_empty() {
        return Err(AppError::InvalidConfig(
            "proxy-command host must not be empty".to_owned(),
        ));
    }

    let target_port = target_port.parse::<u16>().map_err(|_| {
        AppError::InvalidConfig(format!("invalid proxy-command port `{target_port}`"))
    })?;

    if let Some(node_name) = via_node.as_deref() {
        validate_node_name(node_name)?;
    }

    Ok(Some(ProxyCommandConfig {
        target_host,
        target_port,
        via_node,
    }))
}

fn parse_default_egress_node(value: Option<String>) -> Result<Option<String>, AppError> {
    if let Some(node_name) = value.as_deref() {
        validate_node_name(node_name)?;
    }

    Ok(value)
}

pub(crate) fn validate_node_name(node_name: &str) -> Result<(), AppError> {
    if node_name.is_empty() {
        return Err(AppError::InvalidConfig(
            "node_name must not be empty".to_owned(),
        ));
    }

    if node_name.len() > MAX_NODE_NAME_LEN {
        return Err(AppError::InvalidConfig(format!(
            "node_name must be at most {MAX_NODE_NAME_LEN} bytes"
        )));
    }

    let mut chars = node_name.chars();
    let Some(first) = chars.next() else {
        return Err(AppError::InvalidConfig(
            "node_name must not be empty".to_owned(),
        ));
    };

    if !first.is_ascii_alphanumeric() {
        return Err(AppError::InvalidConfig(
            "node_name must start with an ASCII letter or digit".to_owned(),
        ));
    }

    if !chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')) {
        return Err(AppError::InvalidConfig(
            "node_name may only contain ASCII letters, digits, '.', '-' and '_'"
                .to_owned(),
        ));
    }

    Ok(())
}

fn validate_peer_entries(peers: &[String]) -> Result<(), AppError> {
    for peer in peers {
        if peer.trim().is_empty() {
            return Err(AppError::InvalidConfig(
                "peer entries must not be blank".to_owned(),
            ));
        }
    }

    Ok(())
}

fn validate_listener_conflicts(
    listen_enabled: bool,
    listen_addr: SocketAddr,
    socks5_listen: SocketAddr,
    http_proxy_listen: SocketAddr,
) -> Result<(), AppError> {
    if socks5_listen == http_proxy_listen {
        return Err(AppError::InvalidConfig(
            "socks5_listen and http_proxy_listen must not use the same address"
                .to_owned(),
        ));
    }

    if listen_enabled && (listen_addr == socks5_listen || listen_addr == http_proxy_listen) {
        return Err(AppError::InvalidConfig(
            "listen_addr must not conflict with proxy listener addresses".to_owned(),
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        parse_default_egress_node, parse_proxy_command, validate_listener_conflicts, validate_node_name,
        validate_peer_entries,
    };

    #[test]
    fn accepts_valid_node_name() {
        validate_node_name("node-a_01.example").expect("node name should pass");
    }

    #[test]
    fn rejects_invalid_node_name_characters() {
        let error = validate_node_name("node a").expect_err("space should be rejected");
        assert!(matches!(error, crate::error::AppError::InvalidConfig(_)));
    }

    #[test]
    fn rejects_invalid_node_name_prefix() {
        let error = validate_node_name("-node-a").expect_err("leading dash should be rejected");
        assert!(matches!(error, crate::error::AppError::InvalidConfig(_)));
    }

    #[test]
    fn rejects_blank_peer_entries() {
        let error = validate_peer_entries(&[" ".to_owned()]).expect_err("blank peer should fail");
        assert!(matches!(error, crate::error::AppError::InvalidConfig(_)));
    }

    #[test]
    fn rejects_conflicting_listener_addresses() {
        let error = validate_listener_conflicts(
            true,
            "127.0.0.1:7000".parse().expect("listen should parse"),
            "127.0.0.1:7000".parse().expect("socks should parse"),
            "127.0.0.1:8080".parse().expect("http should parse"),
        )
        .expect_err("conflicting listeners should fail");
        assert!(matches!(error, crate::error::AppError::InvalidConfig(_)));
    }

    #[test]
    fn parses_proxy_command_target() {
        let command = parse_proxy_command(
            Some(vec!["node-b".to_owned(), "22".to_owned()]),
            None,
        )
        .expect("proxy command should parse")
        .expect("proxy command should be present");

        assert_eq!(command.target_host, "node-b");
        assert_eq!(command.target_port, 22);
        assert_eq!(command.via_node, None);
    }

    #[test]
    fn rejects_invalid_proxy_command_port() {
        let error = parse_proxy_command(
            Some(vec!["node-b".to_owned(), "abc".to_owned()]),
            None,
        )
        .expect_err("invalid port should fail");

        assert!(matches!(error, crate::error::AppError::InvalidConfig(_)));
    }

    #[test]
    fn parses_default_egress_node() {
        let node_name = parse_default_egress_node(Some("edge-a".to_owned()))
            .expect("default egress node should parse");

        assert_eq!(node_name.as_deref(), Some("edge-a"));
    }
}
