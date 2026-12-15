# Java 测试执行归属

本文说明普通单元测试（UT）与真实依赖集成测试（IT）的执行边界，供开发者选择验证入口、reviewer 核对覆盖使用。工具链版本沿用 [M0 工具链](m0-toolchain.md)，CI 的任务选择见 [影响范围矩阵](ci-impact-matrix.md)。

## 1. 默认执行边界

普通 UT 使用 Surefire；需要真实 KDC、HBase 进程或恢复运行时的场景使用 Failsafe。生产部署不使用 Kerberos，独立的 Kerberos 用户上下文集成检查采用显式 profile，不由普通 UT 或默认 CI 启动。仍有其他安全集成场景使用 Kerberos 集群作为夹具，本调整不关闭这些混合场景，也不删除其权限、身份隔离或 fencing 断言。

**表 1 相关测试的执行归属**

| 测试入口 | 执行方式 | 保留的覆盖 |
|---|---|---|
| `KerberosUserContextTest` | 普通 UT | 缺少凭据文件、无密码及未限定 realm 的拒绝行为，不启动 KDC |
| `KerberosUserContextIT` | 显式 `kerberos-user-context-it` profile | 真实密码、keytab、ticket cache、Subject 隔离、官方 HBase GSSAPI 握手和错误密码拒绝 |
| `SecureHBaseAuthenticationIT` | J04 的 `j04-hbase-local` profile | 完整认证、令牌及 ACL 场景；J36 另保留单独的权限撤销场景 |
| `BackupRestoreLeaseIT` | J09 的 `m0-public` profile | 真实导出导入、过期 Lease 清理、DELETE 事件、存活 Lease 与运行时启动；600 秒超时不变 |
| `OwnerPeerIdentityInterceptorTest` 与证书 fixture 清理测试 | 普通 UT | 在同一张生成证书上先验证 SAN 内容再验证身份拒绝；进程回收和中断状态仍单独校验 |
| `AuthSessionServiceTest` 的恢复身份场景 | 普通 UT | 旧 token/转发引用拒绝和目标身份重新认证重试；直接使用该测试类的独立临时目录 |

J09 的构建报告及汇总均要求 `BackupRestoreLeaseIT.runtimeOpensAfterExpiredLeaseKeysAndDeleteEventsAreCommitted` 的真实 XML。迁移测试类型不等于删去恢复覆盖；其他 profile 继续验证各自任务，不再因运行所有 UT 而附带启动这套 HBase 恢复场景。

证书内容的前置断言与身份拒绝共用同一张证书，省去为 fixture 自测重复生成的两张证书。J42 清单仍要求四项 owner 身份校验，并显式要求进程强制终止、回收和中断状态检查；没有删除用于防止错误夹具造成假通过的前置断言。

## 2. Kerberos 专项入口

已配置锁定 JDK 21 后，可显式运行独立 KDC 场景：

```sh
scripts/dev/mvn21.sh -B -ntp -pl hbase -am verify -Pkerberos-user-context-it
```

该 profile 的 IT 选择仅包含 `KerberosUserContextIT`，使用一个不复用的 Failsafe JVM，避免进程级 Kerberos 配置与其他 IT 共用同一 JVM。所有原有正向、拒绝及清理断言保留。未运行此入口时，不将其记录为测试通过。

`SecureHBaseAuthenticationIT` 集中由 J04 执行，不再作为 HBase 默认 profile、J03、J05、J06、J08、J09 或 J11/M1 的附带集成检查。J04 门禁显式要求现有全部十一项真实安全场景；其他任务仍验证各自的 UT 和真实 HBase 契约。J36 的缓存组件证明仍按方法执行权限撤销场景，保留其独立证明，不依赖另一个 job 的结果。该混合场景包含令牌与 ACL 等共享安全契约，本次不删除；默认 CI 仍会在选择 J04 时启动其 Kerberos 夹具。

## 3. 验证证据

以上入口根据 POM、runner 和报告校验器核对。此次调整未在本地编译或执行 Java 测试，实际执行及耗时由 GitHub CI 验证；独立 Kerberos profile 的真实验证仍需显式运行，不据默认 CI 结果宣称该专项通过。
