# Status owner member ID 映射

`Status.leader` 投影当前提交 owner 的 etcd `member_id`。本服务不是 Raft 集群；owner 无法验证时返回 `0`，并在 `errors` 中报告 `current commit owner member mapping unavailable`。

本地 owner 只在当前有效 Owner token 与控制行中的 instance、epoch 同时匹配时映射为本机 `member_id`。远程 owner 通过 owner forwarding 配置验证：

- **动态身份**：Status 使用 owner instance 中的 member ID 和 route key 强读成员目录，并要求当前 binding 的 incarnation 与 owner instance 一致且包含已验证的 owner route。过期、撤销、缺失或不匹配的 binding 不提供 `leader`。
- **静态 peer**：可在 `owner_forwarding.peers[]` 显式配置非零 uint64 十进制字符串 `member_id`，用于把该 peer 映射到 etcd 成员。显式值必须在 peer 配置中唯一；若 `peer_identity` 是可解析的 `m<member_id>.<dns>` TLS DNS SAN，其 member ID 必须与显式值一致。例如 `peer_identity: replica.example` 可搭配 `member_id: "42"`，`peer_identity: m42.replica.example` 也可显式配置 `member_id: "42"`。

  未配置 `member_id` 时继续兼容旧格式：Status 仅从规范的 `m<member_id>.<dns>` SAN 读取非零 uint64 member ID。旧 peer 名称仍可用于 forwarding，但不能证明 Status 的 member ID，因此对应 owner 会报告不可用。身份认证仍由 mTLS peer 配置负责；服务不会从 Pod ordinal、地址或其他名称推导 member ID。

静态配置中 peer 没有显式 member ID 且身份没有可解析的 member ID、多个旧格式 SAN 映射到同一个 member ID，或 owner instance 编码的 member ID 与 peer 映射不一致时，Status 不猜测映射并返回不可用。owner 移动时，提交控制行中的当前 owner 决定 Status 返回哪个成员；显式 member ID 可在 SAN 不携带 member ID 时保持该映射稳定。
