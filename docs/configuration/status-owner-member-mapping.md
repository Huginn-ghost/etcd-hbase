# Status owner member ID 映射

`Status.leader` 投影当前提交 owner 的 etcd `member_id`。本服务不是 Raft 集群；owner 无法验证时返回 `0`，并在 `errors` 中报告 `current commit owner member mapping unavailable`。

本地 owner 只在当前有效 Owner token 与控制行中的 instance、epoch 同时匹配时映射为本机 `member_id`。远程 owner 通过 owner forwarding 配置验证：

- **动态身份**：Status 使用 owner instance 中的 member ID 和 route key 强读成员目录，并要求当前 binding 的 incarnation 与 owner instance 一致且包含已验证的 owner route。过期、撤销、缺失或不匹配的 binding 不提供 `leader`。
- **静态 peer**：要让 peer 为 Status 提供 member ID，`owner_forwarding.peers[].peer_identity` 的 TLS DNS SAN 必须以规范的 `m<member_id>.` 开头，`member_id` 是非零 uint64 十进制值。例如 `m42.replica.example`。member ID 按 mTLS peer 配置验证；旧 peer 名称仍可用于 forwarding，但不能证明 Status 的 member ID，因此对应 owner 会报告不可用。

静态配置中 peer 身份没有可解析的 member ID、多个 peer 映射到同一个 member ID，或 owner instance 编码的 member ID 与 peer 身份不一致时，Status 不猜测映射并返回不可用。owner 移动时，所有静态 peer 配置应使用各自稳定、唯一的 member ID SAN；提交控制行中的当前 owner 决定 Status 返回哪个成员。
