# TinyTier Rust P2P 代理计划

## 1. 目标

实现一个基于 Rust 的高性能 P2P 代理程序，节点在网络中地位平等，支持：

- 编译产物为单个可执行文件，内部保持模块化设计
- 节点名 `node_name` 注册与全网唯一性校验
- 基于 WebSocket 的节点互联，后续可扩展其他传输实现
- 监听模式、主动模式、监听+主动混合模式
- 本地提供 SOCKS5 代理与 HTTP/HTTPS 代理
- 基于节点名的跨节点访问与出口节点转发
- 节点间路由表维护，支持经中继节点访问未直连节点
- 面向高并发、长连接、TCP/UDP 代理场景的实现

## 2. 硬约束

- 所有节点必须配置 `node_name`，且在网络内不能重名
- 所有节点必须配置相同 token 才能建立可信连接
- token 不能出现在传输层明文内容中，也不能直接作为协议字段发送
- 节点间 WebSocket 承载的数据必须加密，需支持持续流式加解密
- 默认启用监听模式并监听端口；可额外配置主动连接的 peers；也可关闭监听仅主动连接
- 主动模式允许连接 `ws://` 和 `wss://` peer；监听端自身只按 `ws` 设计
- 代理侧必须支持 TCP/UDP 转发，能够承载 HTTP、HTTPS、WS 等流量
- 当代理显式指定目标节点名时，非节点名目标应通过该节点作为出口继续访问公网
- 初版不要求 NAT 穿透，但架构要为后续扩展预留接口
- `node_name` 冲突收敛必须是去中心化的，不能依赖中心节点裁决
- 不能依赖传输层是否加密；即使底层是明文传输，也必须由协议层保证认证、加密、前向安全与抗中间人
- 程序运行时与认证直接相关的用户输入只有 `node_name` 和 `token`

## 3. 总体架构

建议采用单二进制架构：对外只有一个可执行文件，内部按模块拆分，避免后续部署复杂度上升。

建议模块：

1. `config`
   - CLI 参数、环境变量、配置文件加载

2. `identity`
   - 运行时实例标识、`node_name` 管理、冲突收敛

3. `transport`
   - 传输抽象层
   - 首个实现为 `ws`

4. `security`
   - 握手状态机
   - 会话密钥派生
   - 帧级加解密

5. `router`
   - 邻居管理
   - 路由学习、撤销、选路、失效收敛
   - `node_name` 冲突检测与去中心化收敛

6. `proxy`
   - SOCKS5 server
   - HTTP/HTTPS proxy server
   - 出口节点选择与节点名目标识别

7. `tunnel`
   - 节点间逻辑流多路复用
   - TCP/UDP 数据封装与转发

8. `runtime`
   - 监听、拨号、保活、重连、背压与调度

## 4. 技术选型

### 4.1 初版定案

- Rust：stable toolchain，edition 2024
- 异步运行时：`tokio`
- CLI：`clap`
- 配置加载：`serde` + `toml` + `envy`
- 日志与观测：`tracing` + `tracing-subscriber`
- 错误模型：`thiserror`，仅在进程入口层补 `anyhow`
- WebSocket 传输：`fastwebsockets`
- HTTP Upgrade / 客户端握手辅助：`hyper` + `hyper-util`
- 主动模式 `wss://` 拨号：`rustls` + `tokio-rustls` + `webpki-roots`
- 握手协议：`snow`，固定采用 `Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s`
- 会话密钥派生：`hkdf`
- 数据面加密：`aes-gcm` + `chacha20poly1305`
- 能力检测：`cpufeatures`
- 二进制协议编解码：`bytes` + 手写 codec
- 并发表结构：`dashmap`
- 代理实现：SOCKS5 手写状态机，HTTP/HTTPS 使用 `httparse` 做轻量解析
- 多路复用：首版自定义轻量流复用层，不引入 `yamux` / `smux`

### 4.2 选型理由

- 选 `tokio`：生态成熟，网络栈完整，适合长连接与高并发代理
- 选 `fastwebsockets`：首版 `ws` 传输优先吞吐与低额外开销
- 选 `snow`：可以直接落标准 Noise 握手，避免自拼密码协议
- 选 `rustls` 仅做主动 `wss://` 客户端：满足外层反代场景，不把 TLS 监听引入节点服务端
- 选手写 SOCKS5/轻量 HTTP 解析：避免为代理核心路径引入过重抽象
- 选自定义流复用：可以按代理语义精确控制 `stream_id`、credit、优先级和重置语义

### 4.3 暂不采用

- `tokio-tungstenite`
   - 更易上手，但首版以更低 ws 开销为优先
- `quinn`
   - 初版不做 NAT 穿透，也不把 QUIC 复杂度提前引入
- `yamux` / `smux`
   - 通用复用库灵活性不够，难以完全贴合当前代理和路由语义
- 自实现 Noise 握手
   - 风险高，收益低，不值得在首版承担协议正确性成本

说明：

- 传输层初版只做 `ws`，但接口上保留后续接入 `quic`、`tcp`、`kcp` 的位置
- 节点进程本身不处理 TLS/WSS；若部署上需要 `wss://`，由 nginx 等外层反向代理提供

## 5. 安全设计

握手流程、密钥派生和算法协商的细节设计见 [handshake.md](handshake.md)。

### 5.1 总结

- `token` 只作为协议层握手的 PSK 输入，不在网络上传输
- 节点进程默认按 `ws` 监听；主动模式可连接 `ws://` 或 `wss://` peer
- 所有控制帧和数据帧都必须在协议层完成认证与加密
- 用户可见身份只有 `node_name`，运行期再生成仅内存存在的 `instance_id`
- 数据面加密支持 `AES-GCM` 和 `ChaCha20-Poly1305`，由握手后安全协商决定

## 6. 连接与组网模型

### 6.1 节点模式

- 监听模式
  - 启动 `ws` WebSocket server，等待其他节点连入
- 主动模式
  - 根据配置的 peer 列表主动发起连接，peer URL 支持 `ws://` 与 `wss://`
- 混合模式
  - 同时监听并主动连接

### 6.2 连接管理

- 与同一远端 `node_name` 允许保留一条主连接，必要时可以扩展为多连接链路聚合
- 连接建立后立即进入：鉴权 -> 节点信息交换 -> 邻居表同步 -> 路由传播
- 必须有心跳与空闲超时机制
- 必须支持指数退避重连

### 6.3 长连接策略

- 控制面和数据面可共享一个底层连接，但需要逻辑多路复用
- 每条逻辑流分配唯一 `stream_id`
- 流控采用窗口或背压传播，避免单条慢流拖垮整个连接

## 7. 路由设计

如果目标是“任意中继可达 + 尽量稳定 + 尽量最优 + 去中心化收敛”，初版最合适的不是纯距离向量，也不是全量链路状态，而是 **Babel 思路的序号距离向量 + 路径感知增强**。

原因：

- 纯距离向量实现快，但容易绕路、抖动和短暂环路
- 链路状态收敛质量高，但在动态 P2P 里广播成本更高，复杂度也明显上升
- Babel 类方案对动态 mesh 更稳健，收敛快，且实现成本比完整链路状态低

路由项至少包含：

- 目标 `node_name`
- 下一跳 `next_hop`
- 目标实例 `instance_id`
- 目标序号 `seqno`
- 综合代价 `metric`
- 路径摘要 `path_vector`
- 更新时间 `last_seen`
- 路由来源 `origin`

### 7.1 路由代价建议

若追求“最稳定优先，其次再快”，建议采用综合代价，而不是只看 hop 数：

`metric = hop_penalty + rtt_ewma * a + loss_ewma * b + jitter_ewma * c + instability_penalty * d`

建议原则：

- hop 数只是基础惩罚，防止无意义绕路
- RTT 用 EWMA 平滑，避免瞬时尖峰导致抖动
- loss/jitter 权重要高于纯带宽，优先选稳定链路
- 链路短时间频繁断开时增加 `instability_penalty`
- 切换路径时必须达到“显著更优”阈值，避免来回抖动

### 7.2 `node_name` 冲突与重启收敛

- 每个实例在建链后广播 `NodeNameClaim(node_name, instance_id, claim_seq)`
- 直接邻居在检测到旧实例断开后，必须广播 `NodeNameWithdraw` 和相关 `RouteWithdraw`
- 所有节点都需要为旧 `(node_name, instance_id)` 建立短期 tombstone，默认保留 `10s`，并允许通过配置覆盖
- 若同名新实例上线且旧实例只剩 tombstone 或 stale 路径，则允许新实例接管
- 若两个同名实例同时 live，则按连接活性、`claim_seq`、`instance_id` 的固定顺序裁决

### 7.3 选路与切换规则

- 保留每个目标的前 `k` 条候选路径，默认 `3`，可配置；主路径失效时快速切换
- 使用 `seqno` 保证新旧路径可比较
- 使用 `path_vector` 或显式已访问节点列表避免环路
- 引入 hysteresis 与 route dampening，抑制链路抖动造成的频繁切路
- 候选路径只有在 `metric` 明显更优或主路径失活时才切主

### 7.4 `node_name` 冲突裁决已定

- 已定案为“**先看活性，再按 `instance_id` 裁决；`claim_seq` 只用于同一实例的新旧消息判定**”
- 若旧 owner 已进入 tombstone 或只剩 stale 路径，新 live 实例可直接接管
- 若冲突双方都处于 live 状态，则较小 `instance_id` 获胜
- `claim_seq` 仅用于同一 `(node_name, instance_id)` 的刷新与去重，不参与不同实例之间的所有权竞争
- 协议层的精确处理见 [protocol.md](protocol.md)

## 8. 代理行为设计

### 8.1 SOCKS5

- 支持 `CONNECT` 与 `UDP ASSOCIATE`
- 用户名字段承载“指定出口节点名”的语义
- `socks5://{node_name}@127.0.0.1:{port}` 表示把该节点作为出口节点

### 8.2 HTTP/HTTPS 代理

- 支持普通 HTTP 转发与 `CONNECT` 隧道模式
- `http://{node_name}@127.0.0.1:{port}` 与 `https://{node_name}@127.0.0.1:{port}` 表示指定出口节点
- 客户端若通过 URL 认证块指定 `node_name`，服务端按标准 `Proxy-Authorization` 头读取该值
- 若未通过 URL 认证块或 `Proxy-Authorization` 指定出口节点，则可回退到 CLI 配置的默认出口节点
- 若目标主机本身是节点名，则按内部节点路由优先处理

### 8.3 SSH ProxyCommand

- 提供 CLI `--proxy-command <host> <port>`，进入单次 `stdin/stdout` 桥接模式，供 OpenSSH `ProxyCommand` 调用
- 当 `host` 本身是已知 `node_name` 时，按 direct-node 语义访问目标节点上的 `127.0.0.1:<port>`
- 提供 CLI `--default-exit-node <node_name>` 作为默认出口节点；当 `host` 不是节点名时，ProxyCommand 与本地 HTTP/SOCKS5 代理都可回退到该默认出口节点
- 推荐用法形态为 `ssh -o ProxyCommand="tinytier ... --proxy-command %h %p" user@node_name`

## 9. 节点间协议草案

节点间控制帧、数据帧和帧结构的细节设计见 [protocol.md](protocol.md)。

### 9.1 总结

- 全部使用二进制帧，避免 JSON 开销
- 控制面和数据面共享单条长连接，但在协议层逻辑分层
- 帧头固定长度，整数统一网络字节序
- 协议需要覆盖建链、保活、`node_name` 声明、路由传播、逻辑流、UDP 和异常关闭

## 10. 性能设计要点

- 使用单进程异步模型，避免线程爆炸
- 使用 `Bytes`/零拷贝切片降低复制成本
- 对每个节点连接做多路复用，避免每个代理请求都建立新链路
- 控制面与数据面分优先级，避免路由心跳被大流量淹没
- 使用有界 channel 与背压控制，避免内存无限增长
- 路由表、会话表、连接表使用分片并发结构
- UDP 转发要避免每包都触发堆分配
- 对热点路径尽量避免 `Arc<Mutex<_>>` 粗粒度锁
- 逻辑流尽量使用 slab 或分代句柄管理，降低 hashmap 热点争用
- 写路径尽量使用批量 flush 和 coalescing，减少系统调用次数
- 控制面探测与数据面转发解耦，避免高流量压制路由更新

## 11. 配置草案

建议支持 CLI + 环境变量 + 配置文件三种来源。

核心配置项：

- `node_name`
- `token`
- `listen.enabled`
- `listen.addr`
- `peers[]`
- `transport = "ws"`
- `socks5.listen`
- `http_proxy.listen`
- `outbound.bind`
- `log.level`
- `proxy_command.node`

示例方向：

- 默认监听节点端口 + 本地 socks5/http 代理端口
- `TOKEN` 可由环境变量注入
- `PEERS` 可由 CLI 多次传入
- 单个可执行文件启动时自动同时拉起节点服务与本地代理服务

## 12. 开发阶段

### 第一阶段：最小可用骨架

- 建立单二进制项目结构与模块目录
- 完成 CLI、配置加载、节点生命周期骨架
- 完成 ws listener / dialer
- 完成 Noise PSK 握手与加密通道
- 完成 `node_name` 宣告与直连邻居管理

### 第二阶段：代理最小闭环

- 实现 SOCKS5 CONNECT
- 实现 HTTP proxy + HTTPS CONNECT
- 支持通过节点名访问直连节点
- 支持通过指定出口节点访问公网目标

### 第三阶段：多跳路由

- 实现带 `seqno` 的路由传播与撤销
- 支持经中继节点访问非直连节点
- 加入候选路径、环路保护、迟滞切换、失效回收

### 第四阶段：UDP 与性能优化

- 实现 UDP ASSOCIATE 与节点间 UDP 封装，首期优先覆盖 DNS/QUIC
- 优化内存分配、批处理与背压
- 补充监控指标与压测支撑

### 第五阶段：可扩展传输层

- 抽象 transport trait
- 在 `ws` 之外预留 `quic` 实现位点

## 13. 风险与决策点

需要尽早确认的点：

1. `node_name` owner tombstone 的默认保留时长是否固定 `10s` 还是按网络规模分层配置

## 14. 最稳定、最快、最高效的实现建议

如果按“先尽快做出来，同时尽量不把架构做死”的原则，建议初版直接定这组组合：

1. 安全层用 `Noise_XXpsk3`
   - 这是比“自拼 token + ECDH”更稳妥的选择，安全边界更清晰，而且不依赖 TLS/WSS

2. 传输层先只做 WebSocket
   - 先解决正确性与多路复用，后续再扩展 QUIC，不要一开始把复杂度拉满

3. 路由层采用 Babel 风格增强方案
   - 用 `seqno + metric + 候选路径 + hysteresis + tombstone`，在稳定性、复杂度、收敛速度之间最均衡

4. 数据面坚持“单连接多路复用”
   - 节点对节点之间保留长连接，代理请求映射为逻辑流，避免频繁建连

5. 代理层先覆盖高频路径
   - 先做 SOCKS5 CONNECT、HTTP、HTTPS CONNECT，再补 UDP ASSOCIATE

6. 内部结构保持单二进制、强模块化
   - 部署简单，同时不阻碍后续拆分

这组方案的核心优点：

- 最稳定：路由不容易震荡，连接也不依赖传输层额外特性
- 最快实现：不引入 NAT 穿透、不引入 QUIC、不引入中心控制面
- 最高效：长连接复用 + 二进制帧 + 零拷贝 + 有界背压，能直接支撑高并发

## 15. 建议的下一步

按优先级推进：

1. 搭建单二进制 Rust 项目与模块骨架
2. 定义 Noise 握手、控制帧、数据帧二进制协议
3. 先打通两节点直连加密通信
4. 再接入本地 SOCKS5/HTTP 代理
5. 最后补多跳路由与 UDP

## 扩展 TodoList：长连接切路平滑恢复

说明：本扩展只描述期望的功能效果，不展开实现方案。

- [ ] 已建立的长连接在当前多跳路径失效后，优先尝试切到其他可用路径，而不是立刻对业务侧报错
- [ ] 路径切换期间允许出现额外延迟，但应尽量避免让上层连接直接中断
- [ ] 对 WebSocket、SSE、长 TCP 流这类持续连接，切路前后的业务语义应尽量保持连续
- [ ] 路径切换对代理使用者应尽量透明，不要求应用层主动感知并立刻重连
- [ ] 单条中继失效、短暂抖动、候选路径切换等常见网络波动应优先表现为恢复而不是失败
- [ ] 若网络状态已经无法继续维持该长连接，也应快速、明确地失败，避免长时间卡住无响应
- [ ] 扩展完成后的验证标准应覆盖“切路后继续收到后续数据”“长连接不中断或尽量少中断”“恢复失败时及时报错”这三类效果