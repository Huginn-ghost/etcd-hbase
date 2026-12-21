# Maven CI 离线依赖包

常规 Maven CI 只消费同一 `pom.xml`、Wrapper、公开 settings、依赖锁与 Maven 准备入口计算出的 Linux/JDK 21 指纹。主干 `maven-cache-warm.yml` 在 main 更新、每日定时或受维护者触发后验证 Maven 依赖，再以 14 天有效期发布独立 GitHub Actions Artifact。共享 CI 消费者使用准备任务指定的精确缓存；缓存未命中或不完整时，改用成功的上游 main 预热任务发布的同指纹 Artifact。两条路径最终都执行同一项离线完整度检查。Artifact API 的 workflow/run、ref、成功状态、过期标记与 SHA-256 digest 均须匹配，包 manifest 和每个文件的摘要再经验证后才写入 Maven repository。

包仅收录公共 release POM、JAR、ZIP、平台工具等 Maven 文件；排除 `io.etcdhbase`、任何 `SNAPSHOT`、仓库元数据、失败状态文件和 checksum sidecar。包也包含与 Wrapper 配置 SHA-256 一致的 Maven 发行 ZIP。Wrapper 缓存和依赖缓存仍分别恢复。消费入口通过 `scripts/dev/mvn21.sh` 强制 Maven `-o`；缓存和 Artifact 缺失、过期、身份不符、digest 错误或离线解析失败都会停止任务，不会回退 Maven Central。

## 1. 首次合入

当 PR 指向尚未包含离线包入口的上游基线时，GitHub API 必须先确认该基线提交存在，PR 才能沿用原先的有界联网准备。这让本改动本身可以完成 CI。主干更新会启动专门的预热工作流。包含离线包入口的基线一旦生效，PR 就要使用通过校验的缓存或相同指纹的可信主干包。API 鉴权、包缺失或包已过期都会报告失败。主干预热在新缓存未命中时，分别尝试恢复旧 setup-java 的 Maven 依赖与当前版本 Wrapper，校验后再写入新版缓存。

## 2. 新增依赖的预热

常规主干 producer 会在当前 main 输入上自动生成 bundle。依赖变更 PR 尚未进入 main 时，维护者可在 `maven-cache-warm.yml` 的 main 分支运行 `workflow_dispatch`，填写 PR checkout 得到的完整 `hashFiles` 指纹和经审阅的公共 Maven 坐标（每行一个 `group:artifact:version[:type[:classifier]]`）。指纹显示在 Maven 准备 job 的 `生成不可变 Maven 快照 key` 日志中。该入口只在可信 main 上解析坐标，不 checkout 或运行 PR 工作流/代码；Maven `dependency:get` 会取回坐标及传递依赖。PR consumer 随后仍会以真实 POM 和 profiles 在离线模式验证 bundle，任何缺少的依赖都会失败。

只填写指纹和坐标两项，且拒绝 `SNAPSHOT`。指纹取自 PR 的 Maven preparation job 日志，且必须与消费者通过相同 `hashFiles` 集合得到的值一致。此流程不授予 PR workflow Artifact 发布权限，也不把未合并分支或 fork 的 Artifact 作为可信来源。

## 3. 证据边界

主干 Artifact 由受信托管 runner 的 clean repository 离线检查、实际 `server` test、`j04-hbase-local` profile 解析后发布。首次部署时首个可信 Artifact 要由 main 更新或 warm workflow 运行产生；首次跨工作流恢复需要对应指纹的主干 Artifact 已经发布。PR 任务的 Maven 依赖检查和离线失败路径由 `scripts/verify/test_maven_resilience.py`、CI 影响选择器测试和托管 runner 验证覆盖。
