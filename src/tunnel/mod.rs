#![allow(dead_code)]

use crate::config::AppConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiplexingMode {
    CustomLightweight,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTransport {
    Tcp,
    Udp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressPath {
    LocalNode,
    RemoteNode(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenStreamKind {
    DirectNode {
        node_name: String,
        port: u16,
        transport: StreamTransport,
    },
    Egress {
        via: EgressPath,
        host: String,
        port: u16,
        transport: StreamTransport,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TunnelOpenRequest {
    pub kind: OpenStreamKind,
}

#[derive(Debug, Clone)]
pub struct TunnelPlan {
    pub max_frame_size: usize,
    pub max_concurrent_streams: usize,
    pub udp_focus: Vec<String>,
    pub multiplexing: MultiplexingMode,
}

impl TunnelPlan {
    pub fn from_config(config: &AppConfig) -> Self {
        Self {
            max_frame_size: config.max_frame_size,
            max_concurrent_streams: config.max_concurrent_streams,
            udp_focus: config.udp_focus.clone(),
            multiplexing: MultiplexingMode::CustomLightweight,
        }
    }

    pub fn describe(&self) -> String {
        format!(
            "max_frame_size={} max_streams={} udp_focus={} mux={:?}",
            self.max_frame_size,
            self.max_concurrent_streams,
            self.udp_focus.join("/"),
            self.multiplexing,
        )
    }
}
