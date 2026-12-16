# Status owner member ID 映射

`Status.leader` 投影当前提交 owner 的 etcd `member_id`。本服务不是 Raft 集群；owner 无法验证时返回 `0`，并在 `errors` 中报告 `current commit owner member mapping unavailable`。

本地 owner 只在当前有效 Owner token 与控制行中的 instance、epoch 同时匹配时映射为本机 `member_id`。远程 owner 通过 owner forwarding 配置验证：

- **动态身份**：Status 使用 owner instance 中的 member ID 和 route key 强读成员目录，并要求当前 binding 的 incarnation 与 owner instance 一致且包含已验证的 owner route。过期、撤销、缺失或不匹配的 binding 不提供 `leader`。
- **静态 peer**：`owner_forwarding.peers[].member_id` 可显式配置非零 uint64 十进制字符串。该字段与同一 peer 的 `instance_id` 和 mTLS `peer_identity` 一起构成受信任映射；证书 DNS 名称无需编码 member ID。本机 peer 若显式配置该字段，必须与顶层 `member_id` 一致，否则启动配置被拒绝。旧配置可省略该字段，但无法为该 peer 解析 Status owner ID。

映射缺失、多个 peer 声明同一 member ID，或 owner instance 编码的 member ID 与配置不一致时，Status 不猜测并报告不可用。配置生成方需为静态 peers 提供稳定且唯一的 member ID。
