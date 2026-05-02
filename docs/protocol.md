# TinyTier 节点间协议设计

## 1. 目标

本协议用于承载两类内容：

- 控制面消息：建链、保活、节点名声明、路由传播、断开原因
- 数据面消息：逻辑流建立、流数据、UDP 数据包、关闭通知

要求：

- 全部使用二进制帧
- 避免 JSON 带来的编码和分配开销
- 能在单条节点长连接上复用大量逻辑流

## 2. 总体结构

建议把节点协议分成两层：

- 控制层：低频、小包、强一致语义
- 数据层：高频、流式、强调吞吐和背压

底层承载可以是 WebSocket 二进制帧，但协议本身不依赖 WebSocket 特性。

## 3. 通用帧头

建议每个协议帧都带固定长度头部：

- `version: u8`
- `frame_type: u8`
- `flags: u16`
- `stream_id: u32`
- `payload_len: u32`
- `reserved: u32`

说明：

- 控制帧的 `stream_id` 固定为 `0`
- 数据帧使用非零 `stream_id`
- 所有整数采用网络字节序

## 3.1 解析规则与上限

建议至少定义这些解析规则：

- `payload_len` 超过本地 `max_frame_size` 时，直接拒绝该连接
- 未知 `version`：立即返回 `ERR_VERSION_MISMATCH`
- 未知 `frame_type`：按 `ERR_UNSUPPORTED_FEATURE` 或 `ERR_PROTOCOL_VIOLATION` 处理
- 控制帧若携带非零 `stream_id`，视为协议违规
- 数据帧若携带零 `stream_id`，视为协议违规

建议至少定义这些上限：

- `max_frame_size`
- `max_control_frame_size`
- `max_path_vector_len`
- `max_node_name_len`
- `max_concurrent_streams`

## 4. 控制帧类型

建议的控制帧：

- `ClientHello`
- `NodeNameClaim`
- `NodeNameWithdraw`
- `RouteUpdate`
- `RouteWithdraw`
- `Ping`
- `Pong`
- `Disconnect`

### 4.1 `ClientHello`

用途：

- 版本前导协商
- 指定握手方案编号

字段建议：

- `protocol_version`
- `handshake_suite`
- `reserved_flags`

### 4.2 `NodeNameClaim`

用途：

- 声明当前连接所代表的 `node_name`
- 在全网传播 `node_name` 所有权状态

字段建议：

- `node_name`
- `instance_id`
- `claim_seq`
- `flags`

要求：

- 只能在握手后的加密控制通道中发送
- 若发生冲突，必须参与去中心化裁决

### 4.3 `NodeNameWithdraw`

用途：

- 撤销某个运行时实例对 `node_name` 的所有权声明
- 在节点掉线、重启、主动退出时加速收敛

字段建议：

- `node_name`
- `instance_id`
- `withdraw_seq`
- `reason_code`

要求：

- 只有确认旧实例失活的邻居才能发出该消息
- 收到后应为 `(node_name, instance_id)` 建立短期 tombstone

### 4.4 `RouteUpdate`

用途：

- 广播对目标节点名的可达性

字段建议：

- `target_node_name`
- `target_instance_id`
- `seqno`
- `metric`
- `path_vector`
- `ttl`

### 4.5 `RouteWithdraw`

用途：

- 主动撤销失效路由

字段建议：

- `target_node_name`
- `target_instance_id`
- `seqno`
- `reason_code`

### 4.6 `Ping` / `Pong`

用途：

- 心跳保活
- RTT 采样

字段建议：

- `timestamp`
- `nonce`

### 4.7 `Disconnect`

用途：

- 主动关闭连接并带上原因

字段建议：

- `reason_code`
- `detail_code`

## 5. 数据帧类型

建议的数据帧：

- `OpenStream`
- `OpenResult`
- `StreamData`
- `WindowUpdate`
- `CloseStream`
- `StreamReset`
- `UdpPacket`

### 5.1 `OpenStream`

用途：

- 请求在目标节点或出口节点上建立新的逻辑流

字段建议：

- `stream_id`
- `open_kind`：`direct_node` | `egress_tcp` | `egress_udp`
- `target_node_name`
- `target_host`
- `target_port`
- `metadata_flags`

规则：

- 若目标是节点内访问，则 `target_node_name` 有值
- 若目标是公网出口，则由入口代理按上下文指定出口节点
- 若 `open_kind` 与目标字段组合不合法，直接返回失败，不进入半开流状态

### 5.2 `OpenResult`

用途：

- 返回逻辑流打开结果

字段建议：

- `stream_id`
- `status_code`
- `bound_addr`
- `bound_port`

### 5.3 `StreamData`

用途：

- 承载 TCP 字节流分片

字段建议：

- `stream_id`
- `sequence`
- `payload`

要求：

- 大 payload 允许分片
- 接收端必须有背压控制

### 5.4 `WindowUpdate`

用途：

- 按逻辑流维度发放新的发送额度

字段建议：

- `stream_id`
- `credit`

要求：

- 发送端只有持有足够 credit 才能继续发 `StreamData`
- 若未实现 credit 机制，单条慢流可能拖垮整条节点连接，不建议省略

### 5.5 `CloseStream`

用途：

- 关闭逻辑流

字段建议：

- `stream_id`
- `reason_code`

要求：

- `CloseStream` 必须是幂等的，重复收到只做一次资源释放

### 5.6 `StreamReset`

用途：

- 在协议违规、出口连接失败、路由切断等情况下强制中止逻辑流

字段建议：

- `stream_id`
- `reason_code`

### 5.7 `UdpPacket`

用途：

- 承载 UDP 数据包

字段建议：

- `stream_id`
- `target_host`
- `target_port`
- `payload`

## 5.8 `stream_id` 分配与复用规则

建议规则：

- 连接发起方使用奇数 `stream_id`
- 连接接收方使用偶数 `stream_id`
- `stream_id` 一旦关闭，在同一连接生命周期内不复用
- 超过 `max_concurrent_streams` 时，新流直接拒绝

这样可以避免并发开流时的 ID 冲突和状态歧义。

## 6. 路由传播规则

控制面中的路由消息建议遵守：

- 只传播当前已激活或可切换的候选路径
- 更新必须带 `seqno`
- 同一 `target_node_name` 最多保留前 `k` 条候选路径，默认 `3`，可配置
- 收到下一跳失活事件后立即发 `RouteWithdraw`

环路保护建议：

- 使用 `path_vector` 显式记录已访问节点
- 若收到的 `path_vector` 已包含自己，直接丢弃

## 6.1 `node_name` owner 表与 tombstone

建议每个节点维护一张 `node_name owner table`，至少记录：

- `node_name`
- `instance_id`
- `owner_state`：`Live` | `Suspect` | `DeadTombstone`
- `last_live_via`
- `claim_seq`
- `tombstone_expire_at`

默认值建议：

- `owner_tombstone_ttl = 10s`
- `max_candidate_routes_per_target = 3`

推荐规则：

- `NodeNameClaim` 到达后，若当前没有 owner，直接建立 `Live`
- 若 owner 已存在且是同一 `instance_id`，只更新活性和 `claim_seq`
- 若 owner 不同但旧 owner 已进入 `DeadTombstone`，允许新实例接管
- 若两个不同实例都处于 `Live`，按确定性规则裁决胜者

## 6.2 节点突然下线又上线的处理

这是必须单独处理的边缘情况：

1. 旧实例掉线
	- 直接邻居检测到连接断开
	- 立刻发送 `NodeNameWithdraw(old_instance_id)` 和相关 `RouteWithdraw`
	- 本地把旧实例标成 `DeadTombstone`

2. 新实例上线
	- 新实例使用同一 `node_name` 但新的 `instance_id`
	- 若网络里旧实例只剩 tombstone 或 stale 路径，则新实例直接接管
	- 若网络里仍然存在对旧实例的 live 视图，则进入冲突裁决流程

3. 延迟旧包到达
	- 若路由或 claim 指向 tombstone 中的旧实例，直接丢弃
	- tombstone 过期后才允许完全忘记该旧实例

## 6.3 冲突裁决规则

固定规则如下：

1. 若当前 owner 已进入 `DeadTombstone` 或只剩 stale 路径，而新实例具有 live 路径，则新实例接管
2. 若当前 owner 与竞争实例都具有 live 路径，则较小 `instance_id` 获胜
3. `claim_seq` 只用于同一 `(node_name, instance_id)` 的刷新、去重和旧包淘汰，不参与不同实例之间的所有权竞争

若最终当前实例败诉：

- 不把它写入激活 owner 表
- 它携带的路由不进入可转发状态
- 对本地代理请求返回 `ERR_NODE_NAME_CONFLICT`

已定案：

- 裁决顺序固定为：`owner live/tombstone 状态 -> instance_id`
- `claim_seq` 只用于同一实例的新旧消息判定
- 对旧 owner 配置默认 `10s` tombstone，用于吸收延迟旧包与重启抖动

## 6.4 接受或拒绝路由更新的条件

收到 `RouteUpdate` 时，至少检查：

- `ttl > 0`
- `path_vector` 未包含自己
- `target_node_name` 当前没有被别的 live owner 占据
- `(target_node_name, target_instance_id)` 不在 tombstone 中
- `seqno` 与 `metric` 满足本地接受策略

任一条件失败时，丢弃更新且不改变当前激活路由。

## 7. 代理到协议层的映射

### 7.1 SOCKS5

- `socks5://{node_name}@127.0.0.1:{port}`
- 若目标主机本身是节点名，则走 `direct_node`
- 若目标主机不是节点名，但 userinfo 指定了 `node_name`，则走 `egress_tcp` 或 `egress_udp`
- `egress_udp` 首期优先覆盖 DNS 与 QUIC 场景

### 7.2 HTTP / HTTPS

- `http://{node_name}@127.0.0.1:{port}`
- `https://{node_name}@127.0.0.1:{port}`
- `CONNECT` 隧道最终映射为 `egress_tcp`
- 若客户端通过代理 URL userinfo 指定出口节点，HTTP/HTTPS 服务端通过标准 `Proxy-Authorization: Basic ...` 头提取 `node_name`

## 7.3 边缘代理场景

- 若代理指定的出口 `node_name` 当前处于冲突失败状态，应立即拒绝请求
- 若出口节点在流建立后失联，应把对应逻辑流转成 `StreamReset`
- 若入口节点本地可直达目标节点名，应优先走内部节点路由，不进入公网出口模式

## 8. 性能要求

- 控制帧尽量小而固定，避免频繁堆分配
- 数据帧负载尽量基于 `Bytes` 或切片传递
- 尽量减少 header 解析分支
- 单条连接上支持大量并发 `stream_id`

## 8.1 背压与公平性

建议至少保证：

- 每条逻辑流有独立发送额度
- 控制帧优先级高于普通数据帧
- 单条大流不能长期独占发送队列

若本地发送队列过长：

- 优先丢弃低优先级新请求
- 对已建立流触发背压，而不是无限缓存

## 9. 错误码建议

建议先定义一组稳定错误码，至少包括：

- `ERR_VERSION_MISMATCH`
- `ERR_AUTH_FAILED`
- `ERR_NODE_NAME_CONFLICT`
- `ERR_ROUTE_NOT_FOUND`
- `ERR_EGRESS_CONNECT_FAILED`
- `ERR_STREAM_RESET`
- `ERR_UNSUPPORTED_FEATURE`

建议再补充：

- `ERR_PROTOCOL_VIOLATION`
- `ERR_DUPLICATE_CONNECTION`
- `ERR_CIPHER_NEGOTIATION_FAILED`
- `ERR_STREAM_LIMIT_EXCEEDED`
- `ERR_TOMBSTONE_CONFLICT`

## 10. 实现建议

- 帧编解码统一放在单独模块中，不要散落在路由和代理逻辑里
- 协议头和 payload 解码尽量走零拷贝
- 控制帧和数据帧优先级分离，防止路由更新饿死
- 帧结构尽量从一开始就留 `flags` 和 `reserved`，方便后续兼容扩展

再补 4 条实现约束：

- 未知但可忽略的 `flags` 与未知不可忽略的 `frame_type` 要区别处理
- 路由表、owner 表、tombstone 表不要混成同一份状态结构
- `CloseStream` 与 `StreamReset` 的资源回收路径要统一，避免泄漏
- 协议违规一律有明确 reason code，便于跨节点排查