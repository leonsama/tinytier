# TinyTier 握手与算法协商设计

## 1. 目标

本设计只解决三件事：

- 在不传输 token 的前提下完成节点鉴权
- 在底层是明文 `ws://` 时仍保证机密性、完整性、前向安全和抗中间人
- 在连接建立后自动协商数据面加密算法：`AES-GCM` 或 `ChaCha20-Poly1305`

## 2. 基本原则

- 用户输入只有 `node_name` 和 `token`
- 不引入持久化节点唯一 ID
- 进程启动后生成仅驻留内存的运行时密钥材料
- 监听端只按 `ws` 设计
- 主动端可以拨号 `ws://` 或 `wss://` peer
- 若远端是 `wss://`，TLS 由远端前置代理或网关终止，不作为节点信任基础

## 3. 角色与运行时状态

每条连接涉及两个角色：

- `initiator`：主动拨号方
- `responder`：接收连接方

每个进程启动后生成：

- `instance_id`：128-bit 随机值，仅用于运行时冲突裁决和连接跟踪
- `session_static_keypair`：本次运行期间使用的握手静态密钥，仅驻留内存
- `capabilities`：功能位、支持的数据面加密算法、是否具备 AES 加速
- `connection_nonce_seed`：用于为每条连接派生唯一 nonce 前缀的随机种子

## 4. 握手总流程

建议按下面 6 个阶段实现。

### 阶段 1：传输建立

- 监听端接受 `ws` 连接
- 主动端根据配置的 peer URL 拨号，可为 `ws://` 或 `wss://`
- 传输层只负责承载字节流，不承担认证含义

### 阶段 2：明文前导协商

发起方发送最小 `ClientHello`，字段建议如下：

- `protocol_version`
- `handshake_suite`
- `reserved_flags`

要求：

- 不允许带 token
- 不允许带 `node_name`
- 不允许带数据面算法列表

这一步只解决版本兼容与快速拒绝，不承担身份表达。

### 阶段 3：Noise PSK 握手

固定模式：

- `Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s`

建议原因：

- 不要求事先知道对端静态公钥
- 可把 `token` 作为 PSK 注入握手
- 能在明文传输之上建立认证加密通道
- 有前向安全性，适合动态对等网络

执行要点：

- `token` 仅作为 PSK 输入握手，不上网
- 握手过程使用运行时静态密钥 + 临时密钥完成密钥交换
- 握手完成后得到控制面安全通道密钥材料

### 4.1 推荐状态机

建议把握手状态明确分为：

- `TransportOpen`
- `HelloReceived`
- `NoiseInProgress`
- `SecureControlReady`
- `AuthContextExchanged`
- `CipherNegotiated`
- `Established`
- `Closing`
- `Closed`

要求：

- 任一状态都必须有明确的进入条件和超时处理
- 除 `Established` 外，任一状态失败都应尽快释放连接占用的资源
- 状态切换必须是单向前进，不允许“回退到早期状态”

### 4.2 超时与资源保护

建议至少配置以下超时：

- `transport_idle_timeout = 5s`
- `hello_timeout = 3s`
- `noise_handshake_timeout = 10s`
- `auth_context_timeout = 5s`
- `establish_timeout = 5s`

建议至少配置以下上限：

- `max_client_hello_size = 256B`
- `max_auth_context_size = 4KB`
- `max_pending_handshakes_global`
- `max_pending_handshakes_per_ip`

措施：

- 超时后立即关闭连接，不做无限等待
- 明文阶段收到超大包或畸形包，直接丢弃连接
- 达到待处理握手上限时，优先拒绝新的可疑来源，避免 slowloris 拖垮监听端

## 5. 握手后控制面交换

Noise 握手成功后，双方立刻进入加密控制通道，并发送 `AuthContext`。

### 5.1 `AuthContext` 建议字段

- `node_name`
- `instance_id`
- `connection_nonce`
- `supported_data_ciphers`
- `aes_accel`
- `feature_bits`
- `max_frame_size`
- `heartbeat_interval`

### 5.2 为什么 `node_name` 放到这里发送

- `node_name` 是网络内唯一名称，不应出现在明文握手阶段
- 放到加密控制通道里发送，可避免被中间人直接观测与篡改
- 后续的 `NodeNameClaim`、路由通告都以这里建立的安全上下文为基础

## 6. 数据面算法协商

为了兼顾实现稳定性和运行效率，建议把“握手算法”和“数据面算法”分开。

### 6.1 固定握手路径

- 握手阶段使用固定的 Noise 安全套件完成建链
- 不在握手过程中切换 AEAD 算法

这样可以减少实现复杂度和互操作问题。

### 6.2 数据面算法选择规则

双方在加密控制通道中交换：

- `supported_data_ciphers = [aes-256-gcm, chacha20-poly1305]`
- `aes_accel = true | false`

协商规则：

1. 若双方都支持 `AES-GCM` 且都声明 `aes_accel = true`，选择 `AES-GCM`
2. 否则回退到 `ChaCha20-Poly1305`
3. 若双方支持列表没有交集，立即返回 `CipherNegotiationFailed`

推荐原因：

- 有 AES 加速时，`AES-GCM` 往往吞吐更高
- 没有 AES 加速时，`ChaCha20-Poly1305` 更稳、更快
- 决策简单，便于排障和跨平台一致性

### 6.3 连接生命周期内的限制

- 同一条节点连接在建立后固定使用一个数据面算法
- 不在连接存活期间频繁切换算法
- 若本地能力变化，等待重连后重新协商
- 算法协商结果必须绑定到当前连接，不允许跨连接复用旧结果

## 7. 会话密钥建议

建议从握手主密钥材料派生出至少 4 组用途不同的子密钥：

- `control_tx_key`
- `control_rx_key`
- `data_tx_key`
- `data_rx_key`

可选再派生：

- `rekey_secret`
- `session_resumption_secret`

要求：

- 控制面和数据面密钥分离
- 发送方向和接收方向密钥分离
- 不同连接之间密钥严格隔离

建议再增加两条规则：

- nonce 空间必须按方向和用途分片，避免控制面与数据面冲突
- 长连接达到重放窗口或字节阈值时，允许触发连接级 rekey 或重连

## 8. 建链完成条件

只有满足以下条件，连接才进入 `Established`：

- Noise 握手成功
- `AuthContext` 成功交换
- 数据面算法完成协商
- 本地接受对端的 `node_name` 声明
- 初始心跳参数和窗口参数同步完成

若任一条件失败，应立即断开连接并记录失败原因。

## 9. 边缘场景与措施

### 9.1 认证超时或半开连接

- 若连接建立后长期不发送 `ClientHello`，按 `hello_timeout` 关闭
- 若 Noise 握手卡住，按 `noise_handshake_timeout` 关闭
- 若握手成功但迟迟不发 `AuthContext`，按 `auth_context_timeout` 关闭
- 若对端在任一步骤主动关闭，则本地必须立刻回收握手上下文和 nonce 状态

### 9.2 重复连接与双向同时拨号

两个节点都处于主动模式时，可能同时建立两条连接。为避免双连接长期并存，建议：

- 等 `AuthContext` 交换完成后，双方都能拿到 `(local_node_name, local_instance_id, remote_node_name, remote_instance_id)`
- 定义一个确定性的“规范发起方”：比较 `(node_name, instance_id)` 字典序，较小的一方应当作为保留连接的发起方
- 若当前连接不满足这个规则，则关闭并标记 `DuplicateConnection`

这样无论两端同时拨号多少次，最终都只会保留一条主连接。

### 9.3 节点突然下线后又上线

这是 `node_name` 冲突里最容易误判的情况。建议措施：

- 节点重启后生成新的 `instance_id`
- 旧连接的直接邻居在检测到断开后，立即广播旧 `(node_name, instance_id)` 的 `NodeNameWithdraw` 和 `RouteWithdraw`
- 所有节点为旧实例保留一个短期 tombstone，防止延迟到达的旧路由把它“复活”
- 若新实例的 `node_name` 与 tombstone 中的旧实例同名，但旧实例已无 live 路径，则接受新实例成为新的 owner
- 若旧实例仍被某些节点视为 live，则交给协议层的冲突裁决规则统一收敛

### 9.4 降级攻击与能力伪造

- 明文阶段不允许发送算法列表，避免中间人直接篡改能力信息
- `supported_data_ciphers` 和 `aes_accel` 只能在加密控制通道中发送
- 协商结果绑定到本次握手 transcript，禁止脱离当前连接上下文使用

### 9.5 非法输入与资源滥用

- `node_name` 长度、字符集、编码必须在 `AuthContext` 阶段校验
- 未知功能位可拒绝，也可按“忽略但不启用”处理，但必须有明确策略
- 同一来源在短时间内多次 `HandshakeAuthFailed` 时，应进入速率限制或指数退避
- 若收到超出允许大小的 `AuthContext`，直接以 `ProtocolViolation` 关闭

### 9.6 时钟与排序问题

- 冲突裁决不要依赖远端墙上时间，避免节点时钟漂移导致分裂
- 运行时冲突裁决优先使用连接活性、tombstone 状态和 `instance_id` 的确定性顺序

## 10. 失败场景处理

建议至少区分以下失败：

- `VersionMismatch`
- `HandshakeAuthFailed`
- `CipherNegotiationFailed`
- `InvalidNodeName`
- `NodeNameConflict`
- `FeatureMismatch`

处理原则：

- 握手前失败：尽早断开，少占资源
- 握手后失败：发 `Disconnect` 原因码，再关闭传输
- 同一 peer 多次失败：进入指数退避

## 11. 实现建议

- 把握手状态机做成显式枚举，不要散落在多处布尔标志里
- `ClientHello` 和 `AuthContext` 分层实现，不要混成一个“大包”
- 加密算法协商单独抽象成函数，便于后续新增算法
- 所有握手超时、重试、关闭原因都进入 `tracing` 字段化日志