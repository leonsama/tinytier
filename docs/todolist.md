# TinyTier 功能实现清单

说明：本清单依据 `plan.md`、`handshake.md`、`protocol.md` 整理，勾选状态以当前仓库代码为准。

## 1. 项目骨架与配置

- [x] 提供单二进制 Rust 工程结构，并按 `config / identity / transport / security / router / proxy / tunnel / runtime` 拆分模块
- [x] 支持通过 CLI 读取 `node_name`、`token`、监听地址、代理地址、peer 列表等核心参数
- [x] 支持通过环境变量读取配置，并与 CLI 合并
- [x] 支持通过 TOML 配置文件读取配置，并与 CLI / 环境变量合并
- [x] 对关键必填参数缺失给出明确错误
- [x] 提供覆盖所有核心配置项的完整配置文件样例
- [x] 提供针对配置冲突、非法参数和值域边界的更细校验
- [ ] 将 `outbound_bind` 真正接入 peer 拨号与本地 egress socket 的 `bind` 逻辑，或删除该预留参数以避免误导

## 2. 身份与节点模型

- [x] 为每个进程启动生成仅驻留内存的 `instance_id`
- [x] 在运行时区分本地 `node_name` 与远端 `node_name`
- [x] 建立完整的 `node_name` owner 表并跟踪所有权状态
- [x] 支持 `node_name` 冲突检测与去中心化裁决
- [x] 支持旧实例 tombstone 保留、过期和接管流程
- [x] 在节点重启、掉线、重连后正确收敛 `node_name` 所有权

## 3. 传输层

- [x] 支持监听模式下启动 `ws` 服务端并接受 peer 连接
- [x] 支持主动模式下按 peer 列表发起 `ws://` 连接
- [x] 支持混合模式下同时监听和主动拨号
- [x] 支持主动模式下发起 `wss://` 连接
- [x] 抽象出可扩展的 transport 接口，为后续 `quic / tcp / kcp` 预留接入位点
- [x] 支持连接断开后的自动重连与指数退避
- [x] 支持重复连接识别、保留主连接并淘汰重复连接

## 4. 握手与安全

- [x] 在明文阶段发送最小 `ClientHello` 并完成版本/套件前导协商
- [x] 使用 `Noise_XXpsk3_25519_ChaChaPoly_BLAKE2s` 完成节点间握手
- [x] 仅将 `token` 用作 PSK 派生输入，而不在网络上传输 token 本身
- [x] 在握手完成后进入加密控制通道
- [x] 在加密控制通道中交换 `AuthContext`
- [x] 在会话建立时协商数据面算法偏好并形成协商结果
- [x] 在同一节点连接上对后续协议消息进行加密保护
- [x] 为握手各阶段加入显式超时控制
- [x] 为握手失败、认证失败、版本不兼容等场景定义稳定 reason code
- [x] 为降级攻击、能力伪造、超大握手包和恶意半开连接加入防护
- [x] 为长连接提供 rekey / 重连策略

## 5. 协议帧与编解码

- [x] 定义固定头部的二进制帧结构
- [x] 支持 `OpenStream / OpenResult / StreamData / CloseStream / StreamReset / Ping / Pong / Disconnect` 的最小编解码
- [x] 支持 `direct_node` 与 `egress_tcp` 的最小打开请求表达
- [x] 支持 `NodeNameClaim / NodeNameWithdraw / RouteUpdate / RouteWithdraw` 控制帧编解码
- [ ] 支持 `WindowUpdate` 流控帧编解码
- [x] 支持 `UdpPacket` 数据帧编解码
- [ ] 对未知 `frame_type`、非法 `stream_id`、超长 payload 提供完整协议违规处理
- [ ] 建立稳定的错误码体系并映射到协议关闭原因

## 6. 连接复用与隧道

- [x] 在单条节点连接上复用多个逻辑 `stream_id`
- [x] 按连接方向分配奇偶 `stream_id`
- [x] 为每个逻辑流维护独立的打开、收发与关闭流程
- [x] 支持 TCP 字节流在节点间进行双向转发
- [x] 支持在逻辑流结束时发送关闭通知并回收流状态
- [ ] 保证 `stream_id` 关闭后在同一连接生命周期内绝不复用
- [ ] 为每个逻辑流提供 credit-based 背压控制
- [x] 为控制面与数据面提供优先级区分
- [ ] 在高并发下限制最大并发流数量并拒绝超限开流
- [x] 为 UDP 流建立节点间封装与转发能力

## 7. 本地代理入口

- [x] 实现 SOCKS5 `CONNECT`
- [x] 实现 HTTP 代理普通请求解析与转发头重写
- [x] 实现 HTTPS `CONNECT`
- [x] 支持从 SOCKS5 用户名提取指定出口节点名
- [x] 支持从 HTTP `Proxy-Authorization` 提取指定出口节点名
- [x] 当目标主机本身是已知节点名时优先走节点直连逻辑
- [x] 当目标主机不是节点名且显式指定出口节点时走远端出口逻辑
- [x] 实现 SOCKS5 `UDP ASSOCIATE`
- [x] 支持 UDP 代理转发 DNS / QUIC 等目标
- [x] 提供 `--proxy-command <host> <port>` CLI 模式，供 OpenSSH `ProxyCommand` 通过 `stdin/stdout` 建立单次 TCP 桥接
- [x] 支持通过 `--default-exit-node <node_name>` 配置默认出口节点，并在 HTTP / SOCKS5 / ProxyCommand 未显式指定出口时回退使用
- [ ] 为代理侧非法输入、认证异常和不可达出口节点提供稳定错误响应

## 8. 双节点最小闭环

- [x] 支持两个节点之间建立一条加密的 `ws` 隧道
- [x] 支持通过节点名访问对端节点机器上的 `127.0.0.1:port`
- [x] 支持通过远端节点作为 TCP 出口访问公网目标
- [x] 支持在一个 peer 会话上复用多个代理请求
- [ ] 支持 peer 断开后的自动恢复与流量恢复
- [ ] 支持对端不可用时回退到候选路径或其他可用连接

## 9. 路由与组网

- [x] 建立邻居表并维护邻居活性
- [x] 传播 `NodeNameClaim` 并在网络内同步节点所有权视图
- [x] 传播 `RouteUpdate` 与 `RouteWithdraw`
- [x] 为每个目标节点维护候选路径集合
- [x] 基于 `seqno + metric + path_vector` 进行选路
- [x] 在新邻居建链完成后同步当前 owner 与激活路由快照
- [x] 在下一跳断开时撤销失效路由并向其他邻居广播替代路径或撤销信息
- [ ] 处理路径切换的 hysteresis 与 dampening
- [x] 在下一跳失效时快速切换候选路径
- [x] 支持经中继节点访问非直连节点
- [x] 支持多跳路由下的 direct-node 与 remote-egress 访问

## 10. 性能与健壮性

- [x] 在实现层面使用异步 I/O 和单连接多流复用，避免每个请求都新建节点连接
- [x] 在数据转发路径上使用有界 channel，避免无界积压
- [x] 为控制面和数据面拆分调度优先级，避免控制面被大流量饿死
- [ ] 为热路径减少不必要分配、复制和锁竞争
- [ ] 为写路径增加批量 flush / coalescing
- [x] 建立连接、会话、路由、流量等关键运行指标
- [ ] 建立压测基线并验证高并发长连接表现

## 11. 文档与开发支持

- [x] 优化 CLI `--help`，补充简写参数、用途说明和命令示例
- [x] 提供根目录 `README.md`，说明基础用法、典型参数和快速启动方式
- [x] 提供 `README.dev.md`，说明 CLI 参数、本地双节点运行方式和实际测试步骤
- [x] 提供 GitHub Actions，在 `push` 时编译 x64 Windows、x64 Linux 和 aarch64 macOS 目标
- [x] 提供基于 Python 标准库的测试工具包，可自动拉起节点、超时清理进程并实时回显各程序输出
- [x] 提供覆盖一对一、多跳、多候选路径切换和断线重连检测的场景测试脚本
- [x] 提供覆盖 SSH `ProxyCommand` direct-node 行为的 Python 场景测试
- [x] 在 `docs` 中补充配置文件示例
- [ ] 在 `docs` 中补充常见故障排查说明
- [ ] 补充覆盖握手、协议帧、连接复用和路由规则的测试清单
- [ ] 补充覆盖双节点闭环和后续多跳场景的集成测试说明
