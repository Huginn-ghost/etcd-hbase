# J55 表组 bootstrap

此入口使用预置的外部 registry，创建并恢复同一表组代次，直到发布 `ACTIVE`。先准备安全 HBase 客户端配置、初始化配置和以下两份输入。该流程不接管已有的同名业务表，也不创建或修改 registry 表。

## 1. 操作配置

初始化配置中的目标、registry 和 auth-control profile 必须是 `CREDENTIAL_REFERENCE`。registry 使用独立 profile；目标表组的 `identity_provider_id` 必须等于下面 management 的 `provider_id`。auth-control 使用单独的 namespace、salt profile 和表。HBase 配置文件必须使用绝对路径，启用 Kerberos/SASL，不能回退 SIMPLE。

bootstrap 输入示例：

```json
{"schema_version":1,"request_id":"initialize-example","generation":1}
```

操作身份配置示例（profile ID、表名、namespace 和凭据引用须按环境替换）：

```json
{
  "schema_version": 1,
  "registry": {
    "registry_profile_id": "registry",
    "registry_table_name": "bootstrap_registry",
    "descriptor_reader_credential_reference": "env://REGISTRY_READER",
    "registry_writer_credential_reference": "env://REGISTRY_WRITER",
    "target_table_ddl_credential_reference": "env://TARGET_DDL"
  },
  "clients": [
    {"id":"registry-client", "hbase_profile_id":"registry", "hbase_site_file":"/etc/hbase/hbase-site.xml", "authenticator_id":"kerberos-password"},
    {"id":"target-client", "hbase_profile_id":"target", "hbase_site_file":"/etc/hbase/hbase-site.xml", "authenticator_id":"kerberos-password"},
    {"id":"auth-client", "hbase_profile_id":"auth", "hbase_site_file":"/etc/hbase/hbase-site.xml", "authenticator_id":"kerberos-password"}
  ],
  "registry_reader": {"provider_id":"registry-reader", "client_profile_id":"registry-client", "source":"CREDENTIAL_REFERENCE", "credential_reference":"env://REGISTRY_READER"},
  "registry_writer": {"provider_id":"registry-writer", "client_profile_id":"registry-client", "source":"CREDENTIAL_REFERENCE", "credential_reference":"env://REGISTRY_WRITER"},
  "target_ddl": {"provider_id":"target-ddl", "client_profile_id":"target-client", "source":"CREDENTIAL_REFERENCE", "credential_reference":"env://TARGET_DDL"},
  "management": {"provider_id":"management", "client_profile_id":"target-client", "source":"CREDENTIAL_REFERENCE", "credential_reference":"env://MANAGEMENT"},
  "auth_control_administrator": {"provider_id":"auth-admin", "client_profile_id":"auth-client", "source":"CREDENTIAL_REFERENCE", "credential_reference":"env://AUTH_ADMIN"},
  "auth_control_service": {"provider_id":"auth-service", "client_profile_id":"auth-client", "source":"CREDENTIAL_REFERENCE", "credential_reference":"env://AUTH_SERVICE"},
  "auth_control": {"hbase_profile_id":"auth", "salt_profile_id":"auth-salt", "table_name":"auth_control", "trust_domain":"example"}
}
```

每个角色使用独立的凭据引用，并与运行数据身份分开。`CREDENTIAL_REFERENCE` 的 `env://NAME` 或 `secret://relative-path` 内容是 UTF-8 principal、换行、凭据。`secret://` 需要配置绝对路径 `secret_directory`，文件仅允许 owner 访问。也可配置 `KERBEROS_KEYTAB` 或 `KERBEROS_TICKET_CACHE`，此时提供 `principal` 和指向私有文件的 `secret://` 引用。客户端的可选 `cluster_id` 会在连接时核验。不要将凭据值写入 JSON、日志或命令行。

registry 必须预先存在，只有 family `b`、单版本、无 TTL 和 `SYNC_WAL`。reader 必须能读取 descriptor 和 ACL；writer 必须对 `b:r` 有读写权限，且不能有该表更宽的权限。目标 DDL 身份负责表创建和校验；management 身份需要目标表的 READ、WRITE、CREATE 权限，以读取 descriptor 和初始化元数据。auth-control 管理身份需要 CREATE、ADMIN，服务身份需要 READ、WRITE、ADMIN。具体 ACL 还须满足 HBase 对 namespace、descriptor 和所选身份机制的要求。

## 2. 执行与恢复

```bash
scripts/dev/m3-admin.sh init plan --config /path/init.json --table-group example \
  --pin-registry 2:16:60000 --bootstrap-input /path/bootstrap.json

scripts/dev/m3-admin.sh init apply --config /path/init.json --confirm-table-group example \
  --confirm-plan 'sha256:<bootstrap_plan_digest>' --pin-registry 2:16:60000 \
  --bootstrap-input /path/bootstrap.json --bootstrap-operator-config /path/operator.json

scripts/dev/m3-admin.sh init status --config /path/init.json --table-group example \
  --pin-registry 2:16:60000 --bootstrap-input /path/bootstrap.json \
  --bootstrap-operator-config /path/operator.json

scripts/dev/m3-admin.sh init resume --config /path/init.json --confirm-table-group example \
  --confirm-plan 'sha256:<bootstrap_plan_digest>' --pin-registry 2:16:60000 \
  --bootstrap-input /path/bootstrap.json --bootstrap-operator-config /path/operator.json
```

`plan` 离线输出 `bootstrap_plan_digest`，apply 和 resume 使用该摘要确认精确计划。`apply` 可认领、建表并继续到 ACTIVE；`resume` 不执行 DDL，仅从 `TABLES_CREATED` 及之后的阶段继续。`status` 只读取状态；`ACTIVE_MARKER_PUBLISHED` 表示 marker 已写入而 registry 还需恢复。若结果未知，先运行 status 并检查目标与 registry，再按实际阶段选择同计划的 apply 或 resume。不得通过删除表或更换计划覆盖已有任务。
