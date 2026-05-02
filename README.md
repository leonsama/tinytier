# TinyTier

TinyTier 是一个单二进制的加密节点程序，用一条复用的 peer 会话承载节点直连访问、远端出口访问、本地 SOCKS5/HTTP 代理，以及 OpenSSH `ProxyCommand`。

## 当前能力

- 使用共享 `token` 参与 `Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s` 握手
- 支持 `ws://` 和 `wss://` peer 连接
- 支持本地 SOCKS5 与 HTTP/HTTPS 代理入口
- 支持把 `node_name:port` 映射到远端节点上的 `127.0.0.1:port`
- 支持通过远端节点代为建立对外 TCP 连接
- 支持 OpenSSH `ProxyCommand` 的单次 stdio 桥接

## 构建

```powershell
cargo build
```

默认调试二进制位于 `target\debug\tinytier.exe`。

## 快速启动

先启动节点 B：

```powershell
.\target\debug\tinytier.exe `
  -n node-b `
  -t demo-token `
  --listen-addr 127.0.0.1:7002 `
  -s 127.0.0.1:11082 `
  -H 127.0.0.1:18082 `
  -v debug
```

再启动节点 A，并主动连到节点 B：

```powershell
.\target\debug\tinytier.exe `
  -n node-a `
  -t demo-token `
  -p ws://127.0.0.1:7002/ `
  -s 127.0.0.1:11081 `
  -H 127.0.0.1:18081 `
  -v debug
```

## 常用命令

查看帮助：

```powershell
.\target\debug\tinytier.exe --help
```

通过 HTTP 代理访问远端节点本地服务：

```powershell
curl.exe --proxy http://127.0.0.1:18081 http://node-b:9001/
```

通过 SOCKS5 指定出口节点访问公网：

```powershell
curl.exe --proxy socks5h://node-b@127.0.0.1:11081 http://example.com/
```

作为 OpenSSH `ProxyCommand`：

```powershell
ssh -o ProxyCommand=".\target\debug\tinytier.exe -n ssh-client -t demo-token --listen-enabled false -p ws://127.0.0.1:7002/ -x %h %p" user@node-b
```

如果目标不是网络内节点名，可指定默认出口节点：

```powershell
ssh -o ProxyCommand=".\target\debug\tinytier.exe -n ssh-client -t demo-token --listen-enabled false -p ws://127.0.0.1:7002/ -x %h %p -e node-b" user@127.0.0.1
```

## 关键参数

- `-n, --node-name <NODE>`: 本地节点名
- `-t, --token <TOKEN>`: 集群共享 token
- `-p, --peer <WS_URL>`: 主动连接一个 peer，可重复传入
- `-x, --proxy-command <HOST> <PORT>`: 进入单次 ProxyCommand 桥接模式
- `-e, --default-exit-node <NODE>`: 设置默认出口节点
- `-s, --socks5-listen <HOST:PORT>`: 本地 SOCKS5 监听地址
- `-H, --http-proxy-listen <HOST:PORT>`: 本地 HTTP 代理监听地址
- `-v, --log-level <LEVEL>`: 日志级别

更完整的开发说明、测试步骤和场景说明见 `README.dev.md` 与 `docs/`。