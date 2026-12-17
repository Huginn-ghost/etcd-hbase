# J59 本地开发 Quickstart

本指南只用于单机本地开发。该配置显式关闭认证，gRPC 只绑定 `127.0.0.1`，HBase quorum 也限制在 loopback。不要在共享网络、生产数据或生产凭据上使用它；它不提供 TLS 或用户认证。

## 1. 前置条件

- JDK 21，并按项目工具链说明设置 `ETCD_HBASE_JDK21_HOME`。
- 本机可访问的开发 HBase/ZooKeeper，示例地址为 `127.0.0.1:2181`。
- `etcdctl` v3 可执行文件，用于下方的 Put/Get 示例。

示例配置位于 [`config/examples/j59/development-initialize.json`](../../../config/examples/j59/development-initialize.json)、[`development-server.json`](../../../config/examples/j59/development-server.json) 和 [`development-activation.json`](../../../config/examples/j59/development-activation.json)。它们使用独立的 `etcd_candidate` namespace 和单表组 `local`；按需调整本地 HBase 参数时，初始化与服务配置必须保持一致。

## 2. 初始化并启动

先生成初始化计划，检查 namespace、表布局和权限意图：

```bash
scripts/dev/m3-admin.sh init plan \
  --config config/examples/j59/development-initialize.json \
  --table-group local --pin-registry 2:16:60000
```

确认目标是空的本地开发 namespace 后，将计划输出中 `confirmation_fingerprint:` 后的完整值复制到下方命令，替换单引号内的整个占位符（包括 `sha256:` 前缀）：

```bash
scripts/dev/m3-admin.sh init apply \
  --config config/examples/j59/development-initialize.json \
  --confirm-table-group local --confirm-plan 'sha256:<64位小写十六进制摘要>' \
  --pin-registry 2:16:60000
```

初始化只适用于新表组。若 apply 返回失败或结果不确定，先检查实际 HBase 表和元数据，不要直接重试或删除表。

在终端启动服务：

```bash
scripts/dev/runtime-server.sh \
  --config config/examples/j59/development-server.json \
  --m3-config config/examples/j59/development-activation.json
```

服务会绑定 `127.0.0.1:23790`。终端输出 `data_readiness=READY` 才表示本地表组完成恢复检查；监听器绑定成功本身不代表数据已就绪。运行 `scripts/dev/runtime-server.sh` 会从当前 checkout 构建开发运行时，不等于默认发行包验收。

## 3. 无认证 KV 冒烟

在另一个终端执行：

```bash
ETCDCTL_API=3 etcdctl --endpoints=http://127.0.0.1:23790 put j59/hello local
ETCDCTL_API=3 etcdctl --endpoints=http://127.0.0.1:23790 get j59/hello
```

响应应包含键 `j59/hello` 和值 `local`。此开发 profile 不签发或模拟 token；没有实现的 RPC 仍返回 `UNIMPLEMENTED`。

按 `Ctrl-C` 关闭服务。运行时先停止接收请求，再等待在途请求并释放组资源。HBase 表和其中的数据会保留，需由操作者按本地环境策略单独处置。
