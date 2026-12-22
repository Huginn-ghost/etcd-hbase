# 公开构建与第三方依赖策略

## 1. 公开仓库边界

- 默认构建仅依赖公开源码、公开 Maven Central 制品和锁定的公开工具归档。
- Maven settings 固定镜像到 Maven Central；构建和 CI 不应要求访问私有仓库、扩展工程、内部镜像或目标环境。
- 目标 HBase 地址、身份材料、证书、账号、私有制品坐标及容量数据不进入仓库、公开样例或 PR 日志。
- 公开开发候选和目标环境组合分别记录。缺少 B02 时，公开候选不能被写成目标兼容或验收证据。

## 2. 项目许可状态

项目许可选择仍等待维护者输入 I07。当前 [机器可读发行决定](../../build/release-decisions.json) 中 `I07.state=waiting_input`、`license_spdx=null`、`third_party_notice_reviewed=false`、`approval_reference=null`。本 PR 不推定项目许可，不新增根目录 `LICENSE` 或正式发行 `NOTICE`。维护者确认许可后，应同时审阅源码、生成代码、proto 来源、依赖及发行打包边界，再补齐许可证和发行材料。

## 3. 依赖、生成物和制品

- 每项直接依赖和构建工具使用精确版本、公开来源、SHA-256 和选择理由；不得使用 `LATEST`、版本范围或第三方 SNAPSHOT。
- 新增或升级依赖时更新 `build/dependency-lock.json`，运行 Maven dependency convergence，并检查上游 license/notice 文件及传递依赖变化。
- 固定上游 proto tag/commit、原始文件摘要和许可证；生成物保留来源注释，不手工编辑生成代码。具体协议输入由对应 J 任务维护。
- `THIRD_PARTY_NOTICES.md` 当前是锁定工具和直接依赖的跟踪清单，不是完整传递依赖公告，也不构成项目许可声明。发布前须从最终发行依赖树生成并审查完整 SBOM 与 notices。
- 当前机器决定中 `I08.state=waiting_input`，`coordinates`、`publication_destination`、`authorization_rules` 和 `approval_reference` 均为 `null`。公开 artifact 名称和发布目的地仍待决定；M0 不发布生产制品，也不写入私有仓库地址。源码编译或本地运行包验证不填补 I07/I08，也不授予发布授权。

## 4. 配置与日志

公开示例只能使用可丢弃的本地配置。生产凭据由目标环境的受控身份系统提供；不得存入 Git、测试报告、Maven settings、命令行参数或日志。公开 CI 不使用目标环境密钥，也不以跳过集成检查的方式报告目标验收通过。

## 5. 可执行检查

[J09 交付入口](j09-public-delivery.md) 在无目标凭据、扩展工程或私有包源的条件下执行两次完整构建、依赖/协议检查、真实运行包及镜像检查。许可与发布决定记录于 `build/release-decisions.json`；`scripts/verify/release-readiness.py --require-decisions` 只能检查决定是否完整，不授予发布权限。
