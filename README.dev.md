# TinyTier 里程碑开发说明

## 范围

这个里程碑交付的是一个最小可用的双节点闭环：

- 每个 peer 之间复用一条 `ws` 连接
- 使用共享 `token` 派生得到的 PSK 输入执行 Noise `XXpsk3` 握手
- 握手完成后，节点间消息全程加密
- 在同一条节点连接上复用多个 TCP 逻辑流
- 在同一条节点连接上复用 TCP 逻辑流和面向单目标的 UDP 逻辑关联
- 支持节点直连访问：`node_name:port` 会映射到目标节点上的 `127.0.0.1:port`
- 支持远端出口访问：一个节点可以要求另一个节点代为建立对外 TCP 连接
- 支持 SOCKS5 `UDP ASSOCIATE`，并通过节点间加密会话转发 UDP 载荷
- 本地提供 SOCKS5 和 HTTP/HTTPS 代理监听

这个里程碑当前的限制：

- 实际拨号只实现了 `ws://`，`wss://` 仍留待后续阶段
- 当前 UDP 仍复用底层 websocket 可靠有序载体，更偏向 DNS / QUIC 探测类场景，而不是真正的原生 UDP 语义
- 当前实现的 UDP 转发以单个逻辑关联绑定一个目标地址为主，没有扩展到完整的多目标 SOCKS5 UDP 中继表
- 节点直连访问当前固定访问远端节点上的回环地址 `127.0.0.1`

## CLI 参数

当前二进制支持以下 CLI 参数：

- `--config <path>`：可选的 TOML 配置文件路径
- `--node-name <value>`：本地节点名；若未通过环境变量或配置文件提供，则必填
- `--token <value>`：集群共享 token；若未通过环境变量或配置文件提供，则必填
- `--listen-enabled <true|false>`：是否启用 peer 监听
- `--listen-addr <host:port>`：peer websocket 监听地址
- `--peer <ws-url>`：新增一个主动连接的 peer，可重复传入
- `--proxy-command <host> <port>`：进入单次 stdio 桥接模式，供 OpenSSH `ProxyCommand` 传入 `%h %p`
- `--default-exit-node <node_name>`：设置默认出口节点；当 HTTP/SOCKS5/`--proxy-command` 请求未显式指定出口且目标不是节点名时，回退使用它
- `--socks5-listen <host:port>`：本地 SOCKS5 代理监听地址
- `--http-proxy-listen <host:port>`：本地 HTTP/HTTPS 代理监听地址
- `--outbound-bind <host:port>`：保留的出站绑定地址
- `--log-level <value>`：tracing 日志级别
- `--candidate-paths <n>`：保留的路由参数
- `--owner-tombstone-ttl-secs <n>`：保留的路由参数
- `--max-frame-size <n>`：tunnel/security 使用的单帧上限
- `--max-concurrent-streams <n>`：保留的 tunnel 容量参数
- `--udp-focus <value>`：可重复传入的保留 UDP 关注标签

环境变量统一使用 `TINYTIER_` 前缀，例如：

- `TINYTIER_NODE_NAME`
- `TINYTIER_TOKEN`
- `TINYTIER_LISTEN_ADDR`
- `TINYTIER_PEERS`

其中 `TINYTIER_PEERS` 和 `TINYTIER_UDP_FOCUS` 采用逗号分隔。

## 本地双节点运行方式

下面的命令假设你已经**自行完成编译**，并且在 Windows PowerShell 中从仓库根目录运行可执行文件。

节点 B：作为监听端和远端目标节点。

```powershell
.\target\debug\tinytier.exe `
  --node-name node-b `
  --token demo-token `
  --listen-addr 127.0.0.1:7002 `
  --socks5-listen 127.0.0.1:11082 `
  --http-proxy-listen 127.0.0.1:18082 `
  --log-level debug
```

节点 A：作为本地客户端节点，主动连接节点 B。

```powershell
.\target\debug\tinytier.exe `
  --node-name node-a `
  --token demo-token `
  --listen-addr 127.0.0.1:7001 `
  --peer ws://127.0.0.1:7002/ `
  --socks5-listen 127.0.0.1:11081 `
  --http-proxy-listen 127.0.0.1:18081 `
  --log-level debug
```

如果希望节点 A 只作为主动模式运行，不监听 peer，可以额外加上：

```powershell
--listen-enabled false
```

## 通过 SSH `ProxyCommand` 访问节点

如果你希望直接让 OpenSSH 通过 TinyTier 访问某个节点机器上的本地 SSH 服务，可以把 `%h %p` 交给 tinytier：

```powershell
ssh -o ProxyCommand=".\target\debug\tinytier.exe --node-name ssh-client --token demo-token --listen-enabled false --peer ws://127.0.0.1:7002/ --proxy-command %h %p" user@node-b
```

这里 `user@node-b` 中的 `node-b` 会被识别为节点名，并映射到目标节点上的 `127.0.0.1:22`。

如果 `%h` 不是节点名，而是普通主机名或 IP，可以配置一个默认出口节点：

```powershell
ssh -o ProxyCommand=".\target\debug\tinytier.exe --node-name ssh-client --token demo-token --listen-enabled false --peer ws://127.0.0.1:7002/ --proxy-command %h %p --default-exit-node node-b" user@127.0.0.1
```

## 实际测试步骤

### 1. 在节点 B 上启动一个本地服务

比如启动一个简单的 HTTP 服务：

```powershell
py -m http.server 9001 --bind 127.0.0.1
```

这会在节点 B 上暴露 `127.0.0.1:9001`。

### 2. 通过节点 A 的 HTTP 代理测试“节点直连访问”

在节点 A 所在机器上执行：

```powershell
curl.exe --proxy http://127.0.0.1:18081 http://node-b:9001/
```

预期路径：

- 节点 A 的 HTTP 代理识别到 `node-b` 是已知节点
- 节点 A 在现有 peer 会话上打开一个复用的 `DirectNode` 逻辑流
- 节点 B 收到该逻辑流后连接到本机 `127.0.0.1:9001`
- 节点 B 的本地测试服务响应会通过加密隧道返回给节点 A 的代理客户端

### 3. 测试经由节点 B 的远端出口访问

构造一个标准的 Basic 认证头，其中用户名为出口节点名，密码留空：

```powershell
$auth = [Convert]::ToBase64String([Text.Encoding]::ASCII.GetBytes("node-b:"))
curl.exe --proxy http://127.0.0.1:18081 -H "Proxy-Authorization: Basic $auth" http://example.com/
```

预期路径：

- 节点 A 的 HTTP 代理把 `node-b` 识别为指定出口节点
- 节点 A 在现有 peer 会话上打开一个复用的 `Egress` 逻辑流
- 节点 B 代表节点 A 去连接 `example.com:80`
- 远端响应会通过同一条加密隧道回到节点 A 的代理客户端

### 4. 通过 SOCKS5 测试经由节点 B 的远端出口访问

```powershell
curl.exe --proxy socks5h://node-b@127.0.0.1:11081 http://example.com/
```

预期路径：

- SOCKS5 用户名 `node-b` 被用作远端出口节点选择
- 目标主机不是节点名，因此节点 A 会向节点 B 发送远端出口打开请求
- 节点 B 建立真实的出站 TCP 连接，并通过共享的加密 peer 会话把数据回传

## 这个里程碑的说明

- 同一个 peer 会话会通过分配不同的逻辑 `stream_id` 来复用多个代理请求
- websocket 升级完成后，节点间消息由 Noise transport state 负责保护
- token 本身不会被直接发送；它只用于派生 Noise 握手所需的 PSK 输入
- 如果某个 peer 当前未连接，需要依赖该 peer 的代理请求会立即失败
- 如果你后续需要访问远端节点的局域网地址，而不是远端节点的回环地址，这属于后续扩展；本里程碑刻意把 direct-node 目标限制为本地严格语义

## `test` 目录的使用方式

仓库现在提供了一组 Python 测试脚本，放在 `test/` 目录下，用来自动拉起多个 tinytier 进程并验证一对一、UDP、长连接、多跳、多候选路径和重连检测场景。

### 测试前提

- 你需要**自行先编译** tinytier，可执行文件默认假设位于：

```powershell
.\target\debug\tinytier.exe
```

- 测试脚本不会替你编译 Rust 项目；它们只会启动已经存在的编译产物
- 测试脚本会自动分配本地端口，并在测试结束、失败或超时时自动清理进程
- 测试期间每个 tinytier 进程的 stdout / stderr 都会实时回显，输出前会带进程名前缀，便于观察时序
- `scenario_long_connections.py` 和 `run_all.py` 需要额外的 `websocket-client` 依赖，建议统一通过 `uv run --with-requirements test/requirements-longconn.txt ...` 执行

### 可执行文件定位规则

测试脚本按下面顺序寻找 tinytier 可执行文件：

1. CLI 传入的 `--binary`
2. 环境变量 `TINYTIER_BIN`
3. 默认路径 `target/debug/tinytier.exe`（Windows）或 `target/debug/tinytier`（非 Windows）

如果你把 `--binary` 指向目录，脚本会自动在该目录下补上平台对应的可执行文件名。

例如：

```powershell
py -3 .\test\run_all.py --binary .\target\debug\tinytier.exe
```

或者：

```powershell
$env:TINYTIER_BIN = ".\target\debug\tinytier.exe"
py -3 .\test\run_all.py
```

如果你要运行长连接场景或包含它的整套测试，建议使用：

```powershell
uv run --with-requirements test/requirements-longconn.txt python .\test\run_all.py --binary .\target\debug\tinytier.exe
```

### 公共参数

`test/run_all.py` 以及各个单独场景脚本都支持这些公共参数：

- `--binary <path>`：指定 tinytier 可执行文件或所在目录
- `--token <value>`：测试节点统一使用的 token，默认 `demo-token`
- `--log-level <value>`：传给 tinytier 的日志级别，默认 `debug`
- `--startup-timeout <seconds>`：等待节点监听就绪的超时
- `--request-timeout <seconds>`：等待代理请求成功的超时
- `--settle-seconds <seconds>`：节点建链后额外等待的收敛时间

### 单独场景脚本

#### 1. 一对一场景

```powershell
py -3 .\test\scenario_pair.py --binary .\target\debug\tinytier.exe
```

这个脚本会验证：

- 未显式指定出口节点时，非节点目标不会被错误放行出网
- `node-a -> node-b` 的 direct-node 访问可用
- 通过显式 `Proxy-Authorization` 指定 `node-b` 作为出口节点时，remote-egress 可用

#### 2. UDP 场景

```powershell
uv run --with-requirements test/requirements-longconn.txt python .\test\scenario_udp.py --binary .\target\debug\tinytier.exe
```

这个脚本会构造 `node-a -> node-b` 的 UDP 代理链路，并验证：

- 通过 SOCKS5 `UDP ASSOCIATE` 访问 `node-b` 上的 direct-node UDP 目标是否成功
- 通过 SOCKS5 用户名显式指定 `node-b` 作为出口节点时，remote-egress UDP 是否成功
- 当前协议中的 `UdpPacket` 封装、关联建立和回包路径是否正常

#### 3. SSH `ProxyCommand` 场景

```powershell
py -3 .\test\scenario_ssh_proxy_command.py --binary .\target\debug\tinytier.exe
```

这个脚本会直接拉起 `tinytier --proxy-command ...` 子进程，并验证：

- 当目标主机是 `node_name` 时，是否能走 direct-node 打开远端节点上的本地 TCP 服务
- `stdin -> remote -> stdout` 的单次字节桥接在当前实现下是否完整可用

#### 4. ws / sse 长连接场景

```powershell
uv run --with-requirements test/requirements-longconn.txt python .\test\scenario_long_connections.py --binary .\target\debug\tinytier.exe
```

这个脚本会构造 `node-a -> node-b` 的直连链路，并验证：

- 通过 `node-a` 的 HTTP 代理访问 `node-b` 上的 SSE 源时，是否能持续收到多条事件
- 通过 `node-a` 的 HTTP 代理访问 `node-b` 上的 WebSocket 源时，是否能完成升级、收到欢迎消息并继续收发后续消息
- `ws` 与 `sse` 这两类长连接在当前实现下是否能作为普通长寿命 TCP 流被稳定转发

#### 5. 多跳场景

```powershell
py -3 .\test\scenario_multihop.py --binary .\target\debug\tinytier.exe
```

这个脚本会自动构造 `node-a -> node-b -> node-c` 的链路，并验证：

- 通过多跳路由访问 `node-c` 的 direct-node 请求
- 通过多跳路由把 `node-c` 作为出口节点的 remote-egress 请求

#### 6. 多候选路径与切换场景

```powershell
py -3 .\test\scenario_multipath.py --binary .\target\debug\tinytier.exe
```

这个脚本会构造一个菱形拓扑，让 `node-a` 到 `node-d` 同时存在两条等长路径，并验证：

- 初始访问可成功
- 会从 `debug` 日志中识别当前被选中的下一跳
- 杀掉当前下一跳后，请求是否能切换到另一条候选路径继续成功

#### 6. 断线重连检测场景

```powershell
py -3 .\test\scenario_reconnect.py --binary .\target\debug\tinytier.exe
```

这个脚本会先验证断线前访问成功，然后杀掉并重启远端节点，再观察请求是否恢复。

默认模式下，它是“能力检测脚本”：

- 如果恢复成功，会输出 `RECONNECT-SCENARIO: PASS`
- 如果没有恢复，会输出 `RECONNECT-SCENARIO: GAP DETECTED (...)`

如果你希望它在“没有恢复”时直接作为失败退出，可以开启强校验模式：

```powershell
py -3 .\test\scenario_reconnect.py --binary .\target\debug\tinytier.exe --expect-recovery
```

#### 7. 三条不等长路径与逐级 fallback 场景

```powershell
py -3 .\test\scenario_shortest_fallback.py --binary .\target\debug\tinytier.exe
```

这个脚本会构造三条到同一目标节点的不等长路径：

- 最短路径：`node-a -> node-b -> node-e`
- 中等路径：`node-a -> node-c -> node-d -> node-e`
- 最长路径：`node-a -> node-f -> node-g -> node-h -> node-e`

它会验证：

- 初始访问是否优先走最短路径 `node-b`
- 杀掉最短路径后是否 fallback 到中等路径 `node-c`
- 再杀掉中等路径后是否继续 fallback 到最长路径 `node-f`

路径判定会结合 `node-a` 的 `debug` 日志中 `opening remote stream` 的下一跳信息完成。

### 整套执行

如果你想一次跑完所有脚本，可以使用：

```powershell
uv run --with-requirements test/requirements-longconn.txt python .\test\run_all.py --binary .\target\debug\tinytier.exe
```

默认情况下：

- 一对一、UDP、长连接、多跳、多候选路径切换、最短路径 fallback 必须通过
- 重连场景默认只做能力检测，不会因为“尚未恢复”而让整套脚本失败

如果你希望把“重连恢复”也纳入强通过项，可以使用：

```powershell
uv run --with-requirements test/requirements-longconn.txt python .\test\run_all.py --binary .\target\debug\tinytier.exe --require-reconnect
```

### 输出与清理行为

- 每个 tinytier 进程都会以 `进程名:stdout` 或 `进程名:stderr` 的前缀实时输出
- 内置 origin HTTP 服务也会带前缀输出请求日志
- 不论测试是成功、失败还是超时，脚本都会主动关闭已启动的 tinytier 进程与测试服务
- Windows 下会使用进程树清理，避免遗留子进程占端口

### 调试建议

- 如果你想优先观察“路由是否更新、下一跳是否切换”，建议保持 `--log-level debug`
- 如果你想观察更底层的帧收发、wire message 或逐 chunk 转发，可以改成：

```powershell
py -3 .\test\scenario_multihop.py --binary .\target\debug\tinytier.exe --log-level trace
```

- 当脚本输出 `GAP DETECTED` 时，优先查看对应节点前缀日志中的：
  - `owner claim accepted/ignored`
  - `route update accepted/ignored`
  - `peer disconnect switched route`
  - `opening remote stream`
