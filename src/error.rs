#![allow(dead_code)]

use std::{net::AddrParseError, path::PathBuf};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid socket address: {0}")]
    AddrParse(#[from] AddrParseError),
    #[error("url parse error: {0}")]
    Url(#[from] url::ParseError),
    #[error("config parse error: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid environment: {0}")]
    Envy(#[from] envy::Error),
    #[error("unsupported peer scheme `{scheme}` in {url}")]
    UnsupportedPeerScheme { scheme: String, url: String },
    #[error("invalid proxy uri: {0}")]
    InvalidProxyUri(String),
    #[error("invalid basic authorization header")]
    InvalidProxyAuthorization,
    #[error("explicit egress node is required for non-node targets")]
    MissingEgressNode,
    #[error("websocket error: {0}")]
    WebSocket(String),
    #[error("noise error: {0}")]
    Noise(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("duplicate peer connection for remote node `{0}`")]
    DuplicatePeerConnection(String),
    #[error("missing required configuration value `{0}`")]
    MissingValue(&'static str),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("configuration file not found: {0}")]
    ConfigFileNotFound(PathBuf),
}

impl From<fastwebsockets::WebSocketError> for AppError {
    fn from(value: fastwebsockets::WebSocketError) -> Self {
        Self::WebSocket(value.to_string())
    }
}

impl From<snow::Error> for AppError {
    fn from(value: snow::Error) -> Self {
        Self::Noise(value.to_string())
    }
}
