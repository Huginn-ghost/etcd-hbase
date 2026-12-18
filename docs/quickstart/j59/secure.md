# J59 安全 Quickstart

本指南展示已配置安全 HBase 环境上的单实例 TLS listener 与 J50 Authenticate 路径。样例只使用仓库中已有的运行配置字段；它不创建 HBase 用户、发放 ACL、生成 token 或替代 KDC/证书验证。该运行配置将 listener 限制在 `127.0.0.1`，供本机验证客户端使用。

## 1. 需要预先准备的安全环境

此页以现成、受控的 HBase/Kerberos 开发环境为前提：

- HBase 以 Kerberos/SASL 运行；服务端 `hbase-site.xml` 及其信任材料由部署方提供。`kerberos-password` 适配器向实际 Kerberos 后端认证，不表示标准 HBase 原生接受任意用户名/密码 DIGEST。服务端不会启用 SIMPLE fallback。
- 业务表组和 `auth-control` 表已由有权限的部署流程创建，表描述、盐配置及实际 HBase ACL 与 [`secure-server.json`](../../../config/examples/j59/secure-server.json) 一致。J50 的 `HBaseAuthControlInitializer.initializeFresh` 只创建全新控制表，拒绝接管已有表；普通 `m3-admin init apply` 的公开开发入口不能代替安全 bootstrap。
- 持久认证部署状态已按 J50 配置。其 auth-control 服务身份与后台身份只拥有完成对应任务所需的表权限。
- server TLS 证书、私钥、HBase client 配置、Kerberos keytab、用户凭据和 credential-encryption key 通过部署方 secret mount 提供。配置中的 `secret://` 只是相对于 `secret_directory` 的引用；文件内容不进仓库。`CREDENTIAL_REFERENCE` 的密码凭据文件采用第一行完整 principal、换行后密码的格式；`KERBEROS_KEYTAB` 引用指向原始 keytab 文件，不采用此文本格式。credential-encryption key 是恰好 32 个随机字节的原始 key。引用文件需只对 owner 可读。
- listener 证书包含 `127.0.0.1` 的 IP SAN；客户端信任对应 CA。安全配置的 host、端口、namespace、cluster ID、principal、realm、文件路径和 ACL 均须替换为实际隔离环境中的值。

[`secure-server.json`](../../../config/examples/j59/secure-server.json) 是配置模板，不是可直接启动的环境清单。[`secure-inventory.json`](../../../config/examples/j59/secure-inventory.json) 也是模板；将它的 `configuration_file` 改成服务配置的绝对路径，并把 `cluster_id` 改成该业务表组的持久身份。该值必须是非零 unsigned 64-bit ID 的十进制表示；使用已完成的受控 bootstrap 输出中的 `cluster_id`，已有表组则沿用其持久身份，不要重新生成、随机指定或硬编码。

清单中的 `groups[].cluster_id` 与 endpoint client profile 的 `cluster_id` 含义不同。前者是业务表组持久身份；`AuthRegistryInventory` 使用 `Long.parseUnsignedLong` 解析并拒绝 0。运行时也从表组持久身份记录读取此值，并将它用于认证 dataset。后者是 HBase 后端集群 ID，必须与 HBase `ClusterMetrics.Option.CLUSTER_ID` 返回值相同。不要把 HBase 后端 ID 复制到清单，也不要用清单值替换 endpoint 配置。`table_group_id`（本例中的 `local`）是另一项逻辑名称。

`secure-server.json` 中的 `replace-with-actual-hbase-cluster-id` 和 `secure-inventory.json` 中的 `replace-with-actual-nonzero-uint64-decimal-table-group-id` 是不同字段的占位值，均须替换。模板没有任何真实口令、keytab、私钥或加密 key。认证字段遵循当前服务配置 schema；不要添加 `advertise`、`auth_mode` 或其他不存在的路由字段。

完成新环境所需的受控 HBase bootstrap 后，在启动 listener 前检查并初始化认证部署清单。若 `status` 返回 `initialized=true`，不要重复初始化。`auth-registry initialize` 是一次性写操作；只有状态未初始化且 `plan` 输出与实际单表组一致时才执行。若写入返回失败或结果未知，先运行 `status` 检查，不要直接重试：

```bash
scripts/dev/launch-server.sh auth-registry status \
  --config config/examples/j59/secure-server.json \
  --m3-config config/examples/j59/secure-activation.json

scripts/dev/launch-server.sh auth-registry plan \
  --config config/examples/j59/secure-server.json \
  --m3-config config/examples/j59/secure-activation.json \
  --inventory config/examples/j59/secure-inventory.json

scripts/dev/launch-server.sh auth-registry initialize \
  --config config/examples/j59/secure-server.json \
  --m3-config config/examples/j59/secure-activation.json \
  --inventory config/examples/j59/secure-inventory.json

scripts/dev/launch-server.sh auth-registry status \
  --config config/examples/j59/secure-server.json \
  --m3-config config/examples/j59/secure-activation.json
```

## 2. 启动安全 listener

在运行节点挂载模板引用的文件，确保 `secret_directory` 和 `hbase_site_file` 对服务进程可读，并使用 JDK 21。然后运行：

```bash
scripts/dev/runtime-server.sh \
  --config config/examples/j59/secure-server.json \
  --m3-config config/examples/j59/secure-activation.json
```

服务在 `https://127.0.0.1:23790` 提供 TLS gRPC。listener 的 table group 固定选择 endpoint binding；客户端不能通过请求选择另一身份或 table group。启动需成功恢复认证状态和业务组，失败时服务不报告数据就绪。

## 3. 使用 Authenticate 后访问 KV

下面的独立客户端示例用 [`testkit/go/go.mod`](../../../testkit/go/go.mod) 中锁定的 etcd client v3 版本。它从终端读取凭据、以 TLS 连接、Put 后再 Get；密码不会出现在命令行、源文件或 shell 历史中。先把程序写入系统临时目录，再从 Go module 目录运行：

```bash
(
set -eu
cd testkit/go
temporary_directory="$(mktemp -d)"
program="$temporary_directory/quickstart.go"
trap 'rm -rf "$temporary_directory"; unset ETCD_QUICKSTART_USER ETCD_QUICKSTART_PASSWORD ETCD_QUICKSTART_CA' EXIT
read -r -p 'Kerberos principal: ' ETCD_QUICKSTART_USER
read -r -s -p 'Kerberos password: ' ETCD_QUICKSTART_PASSWORD
printf '\n'
read -r -p 'Trusted CA bundle path: ' ETCD_QUICKSTART_CA
export ETCD_QUICKSTART_USER ETCD_QUICKSTART_PASSWORD ETCD_QUICKSTART_CA
cat > "$program" <<'GO'
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Quickstart request failed")
		os.Exit(1)
	}
}

func run() error {
	caPEM, err := os.ReadFile(os.Getenv("ETCD_QUICKSTART_CA"))
	if err != nil {
		return errors.New("trusted CA bundle is unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return errors.New("trusted CA bundle is invalid")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{"https://127.0.0.1:23790"},
		Username:    os.Getenv("ETCD_QUICKSTART_USER"),
		Password:    os.Getenv("ETCD_QUICKSTART_PASSWORD"),
		DialTimeout: 5 * time.Second,
		TLS:         &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	})
	if err != nil {
		return errors.New("TLS client could not be created")
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.Put(ctx, "j59/secure-hello", "authenticated"); err != nil {
		return errors.New("authenticated Put failed")
	}
	response, err := client.Get(ctx, "j59/secure-hello")
	if err != nil || len(response.Kvs) != 1 {
		return errors.New("authenticated Get failed")
	}
	fmt.Printf("%s=%s\n", response.Kvs[0].Key, response.Kvs[0].Value)
	return nil
}
GO
go run "$program"
)
```

用户凭据必须与 endpoint client profile 的 `credential_versions` 中该 principal 对应的 secret 引用一致，且通过实际 Kerberos 和 HBase 表权限验证后才会签发 opaque token。认证失败应得到错误，不应退回匿名模式。示例通过 shell trap 删除临时源文件并清除本地凭据变量；客户端进程退出后按部署策略清理临时 secret mount。

这条 Quickstart 只演示 Authenticate 和已实现的基础 KV 请求。未由当前构建实现的 RPC 仍返回 `UNIMPLEMENTED`；本指南不宣称真实 KDC/HBase 验收、跨副本验收或发行包验收。用 `Ctrl-C` 关闭进程，运行时会停止准入并排空请求后关闭资源；秘密挂载由部署方在进程退出后按其生命周期清理。
