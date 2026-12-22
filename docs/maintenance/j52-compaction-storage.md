# J52 逻辑压缩与历史回收的当前边界

## 1. 交付范围

本次提供内部逻辑 Compact 选择器、KV 历史回收许可、系统记录引用闭包和 HBase 精确退休原语。`CompactionService` 复用现有控制行与 system 记录，`GcCoordinator` 复用持久 snapshot pin 注册表。`KV.Compact` 的授权及逻辑选择通过 `CompactGateway` 装配到既有 owner lane，与发布和恢复串行执行；完成等待在离开该 lane 后执行。独立后台 worker 持续回收 KV 历史，J52 保持进行中。

既有 KV 历史切片的范围见[评审结论](https://github.com/Reidddddd/etcd-hbase/pull/68#issuecomment-7210841766)。J52.2c 将 `physical=true` 扩展为等待 KV 和全部十个系统记录域的持久完成回执，对应[设计 §6.1](../specs/2026-11-20-m5-auth-gc-lifecycle-design.md#61-逻辑压缩与物理任务)中的精确删除投影。HFile 空间归还仍由 HBase compaction 异步执行；实现和定向测试不等于正式 review 或真实目标环境验收。

`physical=false` 在逻辑边界与选定操作身份持久化后返回；`COMPACTION` 记录和控制行的选定身份共同登记可恢复工作，各 bucket 检查点由后台延迟创建。`physical=true` 在请求自己的目标 revision 和 baseSequence 均被所有 KV bucket 及 INVOCATION、EVENT_INDEX、RESULT、CANDIDATE、MANIFEST、DECISION、EVENT、AUXILIARY、LEASE_STATE、LEASE_BINDING 的所有 bucket 持久完成回执覆盖后返回。取消或超时只结束本次等待，不撤销逻辑边界或后台任务；原操作继续执行，同一 revision 重试仍返回 `ErrCompacted`。更强的后续 Compact 任务可以覆盖旧目标，但不能仅凭更高逻辑边界报告旧目标物理完成。

启用会话认证时，网关从当前 RPC 的 token 解析用户身份。创建 COMPACTION 记录前和逻辑边界 CAS 前，均复核同一会话及授权代次，并使用该用户的真实 HBase 连接检查表组内 system、history/native 和 current 表的 `ADMIN` 权限。缺失、无效或已撤销的会话，以及管理权限不足的请求，在准入时不创建操作记录，也不改变控制行；权限检查不受支持或不可用时同样拒绝执行。会话认证关闭时，配置的后端身份仍须通过相同的 `ADMIN` 检查，不因使用服务身份而豁免。

已获授权并创建 PREPARED 记录后，会话或管理权限若在选择前失效，CAS 前复核阻止推进逻辑边界，已创建的准备记录保留原身份。取消只结束请求结果；用户身份借用仍持有到实际连接或权限 RPC 排空，不取消共享连接 future。HBase 外部 ACL 与控制行 CAS 不属于同一事务；这里的实际权限复核不能宣称提供外部权限系统的原子撤销保证。

新的操作先以 `COMPACTION` 类别持久保存请求身份、授权范围、目标 revision 和完整控制状态摘要，再用控制行 CAS 选择逻辑边界。控制行的 `compact_operation_id` 使丢失 ACK 的操作可以按原身份恢复；替换该身份前，必须先持久确认前一操作的逻辑结论。逻辑压缩不增加 KV revision 或 sequence。控制状态未启用授权发布屏障时拒绝选择；控制行含 Compact 身份但 descriptor 未声明能力时拒绝读取。

初始 `Compact(0)` 与已压缩到零不同。固定 etcd v3.5.23 的原生对照覆盖初始零、负数、重复、未来 revision，以及 Compact 后 Range/Watch 的 C−1、C、C+1 边界。重复与未来 revision 在网关中投影为 `OUT_OF_RANGE`。Go 测试提供原生行为依据；Java RPC 另有真实 Kerberos MiniCluster 验证，尚不代表完整 Java/Go 客户端互操作验收。

`Compact(0, physical=false)` 的 protobuf 编码可以为空，网关仍以一个最小计量单位提交 owner lane。队列因关闭或容量限制拒绝请求时，网关会投影该错误。已派发工作使用队列拥有的服务 scope 完成；成功响应等待该 scope 清理结束，清理失败不会被投影为成功。是否可以返回成功仍由原 RPC scope 决定，客户端取消或清理失败不等于回滚已选择的逻辑边界。

历史 Watch 回放的寻址、控制行复核和事件读取使用普通请求预算，各自保留有界读取 scope；不占用 Lease 到期处理和共享 tailer 的后台保留容量。普通预算不足仍按资源错误终止对应订阅，不扩大配置容量或丢弃事件。取消后，读取预算及历史保护继续持有至实际 producer 排空。

## 2. KV 历史回收约束

回收许可绑定 profile、pin 注册表、逻辑操作及本轮 scope。所有分片的 revision/sequence 注册 floor 确认后，活动 pin 继续分别限制两个边界。回收器重新核对 owner 和控制身份；HBase 适配器再次核对本表组实际 pin 注册表。`HistoryGcPermit` 只允许处理冗余 KV 物化版本；系统记录使用独立许可。

HISTORY 每个 key 保留 safe revision 处的最后基线、墓碑和更高版本。旧行用完整 guard 条件，在同一 `RowMutations` 中写入 RETIRED guard 并精确删除 `m/v`，随后强一致确认。退休证明继续阻止迟到 materializer 重插。

NATIVE 同样保留基线和更高版本。删除明确 timestamp 的 `m/v/f`，并用最新 fence 的完整内容 CAS 安装维护代次。并发新写先获胜时重新读取并计算计划；ACK 丢失先强读，不给旧计划换条件重发。取消结束调用结果，在途 HBase producer 仍须排空；本页未确认时调用方不能推进游标。

每次 HISTORY 页最多处理 64 个版本，NATIVE 页最多删除 64 个版本。Native 选页前读取 descriptor 允许的全部 metadata/fence 版本，内存预留按实际版本上限计算。枚举每次只寻找一个 bucket 内的下一个 key，不读取业务 value；游标排除该 key 的完整物理前缀，不跨 salt bucket 比较逻辑 key。

后台每轮只推进一个持久 key 意图、一个版本页或一次 bucket EOF，随后轮转 bucket，并使用独立的维护 scope、deadline 和常规预算。没有 Lease 运行时也会在启用 Compact 能力时装配 KV worker。删除前持久保存 active key，删除及强读确认后才用精确旧值 CAS 推进版本游标；key 完整处理前不能越过它。owner 接管保留已确认游标，并以 owner epoch 与操作代次约束后续进度；未知结果下一轮重读，不推断成功。

检查点分别保存本轮冻结的 safe revision/sequence 和已完成 revision/sequence。旧 pin 导致的保守低水位只表示部分回收，不能完成更高请求目标；安全边界扩大后，下一轮从 bucket 开始重新检查。只有后端 EOF 且所有 key 页确认后才发布该轮完成水位。正的 completed generation 证明至少完成过一轮，默认 `0/0` 计数不能证明 `Compact(0)` 已完成。本轮冻结的 safe revision 为零时，没有可删除的 KV 版本，各 bucket 直接持久确认空 sweep，保留 sequence 和正完成代次校验，不逐 key 枚举非空业务表。较强任务开始时保留旧完成回执，取消、进程终止和 owner 接管均不清除它。

请求等待方以有界 point read 检查各 bucket；等待不占用 owner lane，pin 尚未解除时 Put 仍能执行。请求与后台独立，取消后等待方仍持有准入和实际读取资源直至 producer 排空，成功响应还须等待清理结果。运行时关闭或失去 owner 时停止 worker 和等待方，排空后再释放底层连接及自有 timer。保留的最小 guard 会持续占用空间，不能把它描述为常数磁盘容量。

## 3. 系统记录退休与结果窗口

`GcCoordinator.authorizeSystemRecords` 先确认事件及 backfill 保护，再推进 KV 注册 floor。签发的不可变许可绑定 profile、两个 sealed 注册表及配置、event namespace、owner 与授权屏障、选定 Compact 操作、独立 revision/sequence 边界、确切根保护和本轮带 deadline 的 scope。普通调用方不能自行构造许可。消费端从目标 HBase 表重新读取控制行、LOGICAL 操作、实际注册表与已收尾 backfill checkpoint；缺失、损坏或身份变化均停止本页，不把原调用方提供的端口当作持久权威。

事件 revision 和内部维护 sequence 的准入分开。历史 Watch 与按 revision 索引的 live 事件读取持有 revision pin；其持久 sequence 要求取 `Long.MAX_VALUE`，表示不请求旧的辅助 sequence 历史。读取器仍保存实际事件 sequence，逐次核对索引、决定、事件根及授权；根提升使用同一 pin CAS，保留确切事务/root 引用。这样维护 sequence floor 推进不会阻断仍处于 Compact 边界 C 及之后的事件。legacy backfill 继续使用原来的双维度保护，KV/辅助及结果查询的准入规则不变，不新增 pin 编码格式。

空闲 live tailer 落后于 Compact 时，从强读控制行的 C 和事件索引定位 C 对应 sequence，只跳过 C 之前已压缩的前缀，保留 C 的事件。读取提案携带恢复后的 sequence/revision，由 owner lane 在应用时再次核对旧游标；已完成创建的订阅仍需要旧前缀时失败关闭，不能静默丢事件。新 Watch 在创建屏障读取前先安装订阅，屏障确定后在同一 tailer 锁内完成 minimum revision 与创建阶段的切换；屏障前排队的旧事件随之释放，避免 idle 恢复与 Watch 创建竞争导致错误关闭或重复交付。

`HBaseSystemRecordClosure` 绑定实际 store 及其路由，保留 invocation 的不可重放证明。其余域按真实身份解码，检查存活 invocation、decision、事件 revision 索引、manifest root/directory/page、result directory 和 auxiliary directory/page/record 的引用；PREPARING/SEALED 事务在后续引用写出前也受保护。确切 pin 根和事务独立于两个 floor 保留。证明扫描完整分页，单条记录的引用证明到达本页预算时，在同一 shard checkpoint 保存源扫描进度；未完成证明不授权退休，也不发布完成回执。损坏、存储错误和真实请求预算不足仍使本页失败。分页沿实际 HBase 行序推进，墓碑与 lookahead 仍计入物理工作量。

`InvocationResultResolver` 在读取可回收的决定、manifest 或结果前，通过同一 `SnapshotPinManager` 注册确切事务保护，再向 invocation 行 CAS 写入本次查询的随机 nonce。结果重放不依赖旧业务 KV 历史，因此 pin 的 revision/sequence 要求均取 `Long.MAX_VALUE`，只保护绑定的事务；已推进的 KV floor 不再提前阻断仍开放的结果窗口。GC 先读取绑定，再复核实际 pin：它或者观察到该事务的保护，或者因查询 nonce 改变而无法使用旧绑定完成关窗，不能仅凭注册和一次重读推断并发安全。

结果查询不再要求 deadline 短于 `pin_lease_ms`。每个查询持有一个虚拟续租 worker，使用独立服务 scope 和同一存储费用账本，在 lease 的三分之一间隔续租；请求取消后，续租持续到实际后端 producer 排空。每次读取可回收对象前仍校验并续租，包括结果目录和每一页；若进程暂停过久导致 pin 过期或被撤销，不能继续发送下一次读取，已发出的读取也不能交付成功结果。worker 的停止等待当前续租 IO 排空，不中断正在执行的维护请求。

完整结果加载到受预算约束的内存后，先停止并排空续租 worker，再以 pin 完成 CAS 核实保护仍有效，才交付字节；此后传输只依赖内存。失败查询的保护归请求 scope 所有；取消后等实际 producer 排空才释放，不能以可取消 future 已结束代替物理排空。窗口停止准入或已关闭时返回 `FAILED_PRECONDITION: invocation result is no longer queryable`；保护不可用返回 `UNAVAILABLE`；缺页和损坏仍是内部错误。查询失败不能解释为原写未执行。

`HBaseSystemRecordClosure` 的 INVOCATION 页调用 `InvocationWindowCloser`。仍处于 PREPARING 或无法确认提交结果的绑定继续保留；已收尾但仍停在 SEALED 的绑定先从实际决定及 manifest 确认结果。保留期限到达后，先以完整绑定、窗口证据、墓碑缺失和当前 `gc:g` 的同行 CAS 设置 `query_window_closing`，停止新查询准入，同时保留全部正文引用。随后重新核实确切事务 pin，已有查询排空后才同行 CAS 到 `WINDOW_CLOSED`。已准入查询不因 closing 标记失败，新的查询不能持续续开到期窗口。关闭保留摘要及不可重放绑定，未知 ACK 在后续扫描重读确认；RESULT 页另行按引用闭包回收正文，仍被 manifest 或其他目录引用的结果继续保留。

最短结果保留期由激活配置 `result_window_retention_ms` 指定，默认 `1800000`（30 分钟），允许 1 毫秒至 30 天。首次满足回收的逻辑边界与可确认终态后，GC 先以同行 fence 和完整绑定 CAS 在 `gc:w` 登记版本化的保留时长及 `notBefore`，本轮不关窗。期限从该次健康可信时间的上界开始计算，因此它是从首次回收准入观察起至少保留一段时间，不承诺从业务响应恰好 30 分钟后立即删除。旧记录没有证据时同样先获得完整新窗口，不把 revision/sequence floor 当作时间证据。

后续必须取得健康可信时间，且下界达到持久 `notBefore`，才能在比较同一窗口证据、完整绑定和当前 `gc:g` 的同行 CAS 中停止准入；已有查询保护排空后才最终关闭。时钟不可信、时间溢出或证据缺失都不能作为已到期；损坏证据使该页失败。增加配置时长会先持久扩展仍开放窗口中不足的旧证据；减少配置不会缩短已声明窗口。已停止准入或已关闭的窗口不会因配置变化重新开放。生产复用 Lease 的有界可信时间源；未装配可信时间源的独立 closure 不自动关窗。

完整物理回收等待必须包含结果保留窗口，故 `physical=true` 可能等待 30 分钟或更久；到达请求 deadline 返回超时，后台按原操作继续，不能为了及时回复而提前回收结果。这里不将等待结束称为 HFile 磁盘空间归还。窗口证据写在既有单版本、FOREVER 的维护 family 内；invocation 新增 nonce/closing 字段，事务独立 pin 使用显式 shard 格式 3，旧解码器拒绝这些新增状态；旧维护实现也拒绝新增列。不支持混跑或直接回退 writer，受控迁移仍遵循第 4 节要求。

不增加 KV revision 的辅助提交，其 decision 也按 `baseRevision + 1` 判断结果窗口，与 invocation、manifest 和 result 保持一致；计数上限饱和为 `Long.MAX_VALUE`。该保守下界避免将仍处于合法结果窗口的 decision 计入前一 revision 的待回收范围，不提前关闭查询窗口。真正增加 KV revision 的 decision 仍使用其发布 revision。


退休用同一 `CheckAndMutate(RowMutations)` 比较完整旧值和墓碑缺失，移除旧 value，并保留 `r={0}` guard 与严格编码的 `t` 墓碑。两者使用保留的内部 timestamp `Long.MAX_VALUE - 1`，使迟到的旧 absent-CAS 不能让记录复活；它不是 KV revision 或应用墙钟。目标 HBase 的 future timestamp 策略必须允许该保留值；拒绝时退休失败，不声明已删除。MiniCluster 覆盖此协议，真实目标环境的 timestamp 配置尚未验收。

## 4. 系统记录后台检查点

启用 Lease/事件运行时后，系统记录 GC 在独立的常规准入中运行；它不占用恢复、续约和到期处理的 reserve。没有选定 Compact 或正在发布时等待；授权、证明和存储失败会记录 GC failure 并有界重试，准入不足记录 GC backlog。页计数、已检查记录数和退休记录数与 Lease expiry 指标分开统计。

每次调度最多处理一个 `recordDomain + bucket` 页，随后轮转到下一分片；游标沿各 bucket 的物理行序独立推进。检查点绑定实际 Compact operation/generation、owner epoch、盐桶拓扑、本轮 revision/sequence 边界，以及 profile、KV 注册表身份、事件注册表身份和 namespace；同一许可下接管保留进度，绑定变化或行值身份不一致则拒绝恢复。整页成功后才用精确值 CAS 推进。旧 worker 持有的字节不能覆盖接管后的检查点，未知结果可以有界重做。

调度覆盖 `INVOCATION`、`EVENT_INDEX`、`RESULT`、`CANDIDATE`、`MANIFEST`、`DECISION`、`EVENT`、`AUXILIARY`、`LEASE_STATE` 和 `LEASE_BINDING` 十个域。辅助目录、页和 prepared record 按实际入边逐层解除；Lease state 按 lease ID、binding 按 lease ID/incarnation/key 保留 safeSequence 处的最后基线和全部更高版本，较旧版本仍被辅助记录指向时计为 pending。基线本身合法保留，不阻塞完成回执；Lease 枚举入口、expiry 陈旧索引及永久 guard 的长期治理仍属于 J53。

证明游标包含目标身份与值摘要、源域阶段、源 bucket、最后完整检查的源身份和已确认的 revision/sequence 下界。外层游标停在尚未处理完的目标之前；单页证明最多使用 4096 次扫描、32768 个物理行和 64 MiB 已解码记录字节，并为 lookahead 及完整下一次扫描留出额度。每次源扫描最多 1024 行、16 MiB；辅助记录外层页也允许 16 MiB，以容纳 8 MiB payload 之外的 envelope。证明进度沿用页级 producer/清理排空后的 checkpoint CAS 和同一 owner fencing，不另建永久状态。相同冻结计划的接管在完整重新 fence 后继续源游标，新操作或新 sweep 清空证明进度。目标已退休而上次 checkpoint CAS 未确认时，先强读确认缺失，再丢弃旧证明；损坏不能按缺失处理。

检查点分别保存本轮累计 `pendingRecords` 和最近一次已完成的 revision、sequence、generation。冻结边界内仍受精确保护或存活引用约束、窗口尚未关闭，以及退休条件未命中的记录均计为 pending；冻结边界之外的较新记录合法保留，不计 pending。manifest 子页和未携带 KV revision 的辅助正文统一使用同事务 root 或永久 invocation 的准备计数判断范围；辅助正文自身的 sequence 不会使仍处于较新 KV 范围的父目录和正文被拆成不同回收义务。两者都不存在时按保守下界处理，并继续核对全部存活引用。尚未决出的 PREPARING/SEALED 不会因扫描结束变成已完成，陈旧准备的后续处理仍属于 J53。

只有 `SCANNING` 到达 EOF 且整轮 pending 为零，才写入正 generation 的完成回执；前页 pending 不会被后页的空 EOF 清除。未完成 sweep 的接管保留累计 pending，重扫才清零；既有完成回执在重扫、较强 Compact 和 owner 接管期间保留。每条回执表示该物理身份下已完成的单调下界，消费方须核对冻结目标及全部域/bucket、profile、注册表和拓扑，不能拿当前逻辑边界或单个域的 EOF 替代其余证明；跨域组合由 J52.2c 接入。初始 `0/0/0` 不证明 `Compact(0)` 已完成。域之间存在引用链时，需要多轮 sweep 逐步解除依赖，再确认每个域和 bucket。

每页读写使用独立子 scope，先关闭并等待实际 producer 和清理均成功，再用父 scope 重新准入检查点操作、重读当前 owner/profile/Compact 身份并执行精确值 CAS；producer 或清理失败不会推进 fence、扫描游标或完成回执。退休 mutation 获得成功 ACK 后，仍须强一致读回并核验退休 guard/墓碑，不能仅以 ACK 作为删除证明。

首次领取、owner 接管或 Compact 操作切换先持久进入 `FENCING`，此时只持有元数据租约，不能开始退休。fence 游标与原扫描游标分别保存；同 owner 中断可继续 fence 游标，新 owner 必须重新覆盖整个目标分片。全部有界物理页确认并 CAS 转为 `SCANNING` 后，才激活新的回收者。

每个 live 系统记录在独立维护 family `gc` 中保留严格编码的 `g` Cell，内容是 owner epoch 和 Compact generation，使用保留 timestamp `Long.MAX_VALUE - 2`。安装只允许单调提升；退休在同一目标行的 `CheckAndMutate` 中同时比较完整旧值、墓碑缺失及确切 `g`，不能在失败后换上更高 fence 重发。接管前已校验的目标行必然已存在；永久 guard/墓碑保留物理行，使完整 fence 遍历能够覆盖这些迟到请求的目标。fencing 期间仍可能结束的旧请求，与新 holder 激活后被同行条件拒绝的旧请求分别验证。已退休行由永久 `r`/`t` guard 阻断旧写，不重复安装 `g`；新行在实际退休前也安装当前 fence。

未知 fence ACK 不推进游标；重读确认同一 fence 后可有界重做。损坏、缺页、scope 关闭或较高 fence 均不能被解释为已完成。业务 point/scan 只请求原 payload family，live 仍是唯一 `r`，retired 仍是 `r`/`t`；业务条件写也不覆盖维护 family。GC 独立读取并严格校验 `gc:g`，退休请求读回已退休行时核对 Compact generation，两个 family 的退休条件仍在同一 HBase 行上原子执行。维护字段不进入旧 reader 的 Get/Scan 投影，也不是 KV revision。

GC 要求持久 descriptor 声明 `etcdhbase.m5.gc-fence-format=1`，并存在非过期、单版本的 `gc` family。family 数量、名称、格式或保留策略不符会拒绝绑定；仅有原 Compact 能力时，普通记录仍可读取，但 GC closure、退休入口及配置了 Compact 的 M4 运行时拒绝激活 GC，不自动增加 family 或改写 descriptor。未声明 Compact 的 M4 表不启动这个 worker。启动时的能力快照只作初始门禁；每次 GC 权威核验及 fence 写入入口还从实际 HBase Admin 重读当前 descriptor，观察到 marker 缺失、未知/损坏版本、缺少 family、错误保留策略或 Compact 能力撤销时，拒绝扫描与维护 mutation。该读取绑定 RequestScope 的取消和真实 producer 排空，不以旧缓存继续写入。

当前 descriptor 读取不是 DDL 与数据行的跨操作事务。schema 变更前仍须停止并排空维护 writer；不支持一边修改 descriptor、一边让已经获准的维护请求继续执行。

该 descriptor 由独立的 provisioning helper 显式构造，本 PR 没有在线 schema 升级或回退命令。已启动旧 reader 继续使用原 family，真实基线 reader 的读取和扫描已单独验证；旧二进制的新启动会因 descriptor 不再是单 family 而拒绝绑定。不能靠删除 `gc` family、去掉 marker 或运行旧维护 writer 实现在线回退；启用及后续迁移须停止旧维护 writer，不支持混跑不检查同行 fence 的维护实现。J55 的受控迁移与真实目标环境的滚动升级/回退验收仍未交付。

每个 Compact 在逻辑选择时冻结目标 revision 和 `baseSequence`；许可分别携带该任务目标与当前保护机制允许的安全双界。新 sweep 取两者逐项较小值，后续前台或 Lease 发布不会扩大本任务。已有 sweep 保留持久边界；若它比任务目标更宽，必须取得仍覆盖该范围的真实许可才能继续，不能回退游标、完成事实或同行 fence。派生许可保留任务目标、全部权威、根保护及 scope，拒绝放宽授权边界。

完成回执已覆盖当前受 pin 限制的任务范围时，调度器跳到下一分片，不重新领取或重开该 sweep。pin 释放后，尚未达到冻结目标的分片才提高工作边界；仍有 pending 的完整 sweep 必须增加 sweep 编号并重扫，逐层排空引用。操作或代次变化也建立新 sweep。`completedPages` 保持累计，避免检查点 ABA；记录退休仍由后端独立复核实际授权。

系统记录页最多读取 64 条物理记录；引用证明沿用上述逐页预算，不因高更新量扩大预算。已完成前缀可在证明预算耗尽时单独确认，避免同一未完成大页阻止后续调度。每页另有扫描字节及总时长上限，并保留整轮粗粒度 I/O、scanner、清理和内存额度。取消后额度继续占用到实际 producer 排空，调度器还等待清理结果；排队任务在停止后不再启动回收。当前不是逐条 HBase RPC 的完整费用核算，也未交付 GC 导致的前台尾延迟和长期空间收敛验收。

J52.2a 的运行时结果窗口保护与关闭、J52.2b 的系统记录分域完成回执已分别通过 PR #71/#72 合并；当前组合版本的验证和汇总验收由 J52.2c 单列。

## 5. 完整物理等待与剩余能力

`PhysicalGcSummaryCycle` 复用既有 history worker，先排空 history 页的实际 producer 和清理，再按页核验全部 KV 与系统记录回执。一次核验固定 operation/generation、当前 owner 和授权屏障，要求各行属于该 operation 和正完成代次、分别覆盖目标 revision/baseSequence，并核对 profile、两个注册表、namespace 和各自桶数。每次最多读取一个分片回执；页的 producer 和清理成功后，才将该观察计入本轮摘要。滚动 SHA-256 绑定源行编码及域/bucket，包含其计划、sweep 和已完成下界；不保留全量回执数组。owner、operation 或授权屏障变化时重新核验。这里的核验轮次由固定的操作与持有者界定，各 bucket 的私有 sweep 序号保留在对应行摘要中。源回执允许来自较早 owner，或处于后续 `FENCING` 阶段；同一 operation/generation 的正完成事实不因接管或重新 fence 失效。未来 owner、其他 operation/generation、默认零值或不足目标的回执仍被拒绝；接受旧事实不授予旧 worker 新的写权限。

全部回执齐备后，重读控制行并核对当前持有者及操作，由同一控制行的精确值 fencing CAS 发布单个不可变 `PhysicalCompactionSummary`。汇总绑定 operation/generation、当前 owner、授权屏障、目标及最小已完成双水位、全部域集合、两个注册表和 KV/系统表各自拓扑。HBase 写入边界拒绝清除或同代次改写汇总，也拒绝把新汇总与 owner 切换合并成未核验的替换。未知 ACK 通过强读控制行中的原汇总确认，不假装回滚。

`PhysicalGcCompletionReader` 每次只强读控制行的已发布汇总；逐行观察、EOF、默认零值或尚未发布的核验结果均不能完成 RPC。汇总发布不改变 KV revision/sequence，也不改写正在选择中的 publication。已发布汇总在后继操作和 owner 接管期间保留；较新汇总覆盖旧等待须同时满足更高代次、双目标下界支配和相同 profile/注册表/域集合/拓扑，同代次还须为同一 operation。后台核验游标为有界内存状态，中途重启重新核验持久分片回执；已经发布的汇总可直接强读恢复。

完整证明依赖已装配的事件注册表、回填和系统记录 GC。只启用 KV 的旧装配仍可登记逻辑 Compact 并运行 KV worker，但 `physical=true` 返回 `UNAVAILABLE`；已登记的逻辑工作保留，不以 KV 完成响应冒充完整证明。启用 Lease/事件运行时与 GC 格式的公开临时环境用于正向验证。该装配要求不等于已解除生产 Lease/身份能力门禁。

J52.2d 复用既有 mTLS owner 通道，将 Compact 的有界 revision/physical 命令送至权威 owner。接收端在同一 mutation lane 中复查表组、hop、deadline、owner epoch、可信 peer 和安全身份引用，并在准备记录及控制行 CAS 前复查实际用户的会话与 ADMIN 权限。Compact 使用独立 COMPACTION 回执，不创建普通提交的 INVOCATION 绑定；返回值严格匹配操作身份、请求、授权范围、profile、revision 和终态。物理等待留在入口副本，响应 header 使用入口 member；转发选择使用独立子 scope，成功或失败都等待入口侧身份借用、在途传输和清理实际排空，清理失败不能发布成功回执。发送结果未知时不换 invocation 重发。发送前的 owner 变更由既有 relay 最多重新定位一次，发送后的取消、未知结果及 owner 接管保留已登记的持久任务。

真实目标环境的管理权限验收仍待补齐。未决旧准备记录继续按引用与保护保留，可能阻止物理完成；J53 负责其判定与清理，不以本轮扫描结束跳过。

## 6. 格式与验证入口

系统记录 GC 检查点值使用格式 4，编码 fence/扫描游标、未完成的引用证明游标、phase、profile 与两个注册表绑定、本轮累计 pending 及独立完成回执；格式 1、2、3 会被严格拒绝，不自动回退或丢弃旧进度。身份仍为 `GCC/1`；部署前须停止并排空旧维护 writer，已有格式 1、2、3 检查点不能由新 writer 直接恢复。新旧维护格式的受控升级仍待 J55。KV 历史检查点使用独立的 `RECOVERY_CHECKPOINT` 身份 `HGC/1` 和值 `HGV/1`，不复用系统记录扫描游标；编码绑定 profile、16 字节 pin 注册表身份、owner epoch、操作代次、bucket 拓扑和完成回执。

system descriptor 需显式包含 `COMPACTION` 类别和 `etcdhbase.m5.compaction-format=1`。没有该能力的 store 拒绝读写 Compact 记录或安装控制身份。系统记录 GC 还要求第 4 节的独立维护 family 和持久 fence 能力；不将原 Compact 标记解释为可直接写入新的维护布局。已有控制格式增加 optional `compact_operation_id` 和 `physical_compaction_summary`。后者为格式 1、固定 204 字节的有界二进制汇总；缺失表示尚无汇总，错误长度、版本或不完整域集合会被拒绝。旧版严格解码器会拒绝未知字段，不能混启旧控制 writer，也不能把启用后的 writer 回退称为兼容。J55 仍需接入受控升级与启动能力校验。

完整公开存储门禁可通过以下命令运行。

```sh
scripts/verify/m5.sh --scope public --task J52 --artifact-root .artifacts/m5/j52-storage-run
```

该入口运行确定性逻辑、pin、许可、扫描和完成汇总单测，HISTORY/NATIVE MiniCluster，系统记录及结果窗口 MiniCluster，以及固定 v3.5.23 原生 oracle。报告要求所登记的方法实际执行，且没有失败、错误或跳过。门禁构建至 `server`，保留原 HBase 集成套件。Kerberos 测试按 JVM 隔离。

`J52PhysicalCompactIT` 与 `J52PhysicalCompactRecoveryIT` 使用实际管理身份、生产 runtime、gRPC、两桶配置和真实 Lease 时钟，共同覆盖以下路径：

- 旧 pin 阻塞期间 owner lane 仍可写入；释放后确认目标版本精确删除、基线保留和控制行汇总。
- RPC 取消并强杀 owner JVM 后，接管者继续同一任务；逻辑 Compact 也持久登记后台工作。
- KV 已完成时，事件 pin 仍可阻止完整物理完成；逐域逐桶核对全部系统回执。
- 非空表上的零 revision Compact 持久完成，随后仍能执行正 revision Compact；缺少完整运行时装配返回 `UNAVAILABLE`。
- 通过双副本 mTLS owner 通道转发 Compact；等待期间入口仍可写入，取消后接管保留原操作，后续 Compact 使用新 owner，响应 header 保留入口 member。

这 8 个场景分为两个类入口：原 `J52PhysicalCompactIT` 保留 6 个协议、零 revision 和读保护边界场景；`J52PhysicalCompactRecoveryIT` 执行 2 个跨副本接管、取消与进程恢复场景。共同的真实操作与断言放在 `J52PhysicalCompactScenario`，每个入口为当前用例创建独立 scenario，不以继承共享可变状态。各用例继续覆盖原有两种 layout、独立临时目录、UUID namespace 和资源排空。

J52 server 的 Failsafe profile 固定一个 worker JVM，且 `reuseForks=false`；测试类依次执行，每类使用独立 JVM，避免多个临时 HBase 和运行时子进程同时竞争同一 runner，并隔离 Kerberos/Hadoop 全局状态。HBase 模块也使用一个 fork。串行后的实际耗时和检查结果以当前候选 CI 为准。

任务登记表、精确 Maven selector、profile include 及必选报告集合同时登记两组。任一恢复场景或入口被遗漏、profile 丢失入口、fork 数偏离上述约定或 JVM 被复用，门禁均拒绝通过。

普通 PR 可把 J52 按测试类分为三个 runner。storage 执行注册的 UT、其余 IT 和原生 oracle，physical 和 recovery 分别执行 6 个物理压缩场景和 2 个接管恢复场景。每个分片保留原 profile 的 JVM 隔离，并保存独立报告。报告中的 `shard-passed` 仅表示单个分片通过，CI 要求三个分片全部成功。直接运行脚本、阶段验收和含额外测试计划的运行保持完整入口。

确定性回归还覆盖冻结任务目标与当前授权双界的区别、后续发布不扩大任务、pin 释放后的继续、已完成分片不被重开、既有较宽 sweep 的授权约束，以及旧 owner 完成事实与当前 owner 汇总发布的分工。producer 或清理失败、取消、未知 CAS、混合 operation/generation、缺失域或 bucket、两种独立桶拓扑均有反例；门禁要求这些方法不能被遗漏。

授权回归由 `CompactGatewayAuthorizationTest` 覆盖请求身份、逐表 `ADMIN` 权限、gRPC token 传递、CAS 前失效和取消排空；真实 Kerberos/HBase 的 `ADMIN` 授予与撤销由 J04 验证。结果窗口回归覆盖 5 分钟请求 deadline 与 10 秒 pin lease、取消后的持续保护、floor 推进后的重放、查询 nonce 与关窗 CAS 的竞争，以及停止新准入后已有查询排空。Watch 回放与 GC 后台容量隔离由 server 单测覆盖，真实双布局回放及断流恢复由 J46/J47 验证。

J52.2c 已通过 PR #73 合并，合并前 CI 的真实 RPC 回归覆盖任务边界和完成事实复用。J52.2d 在其上增加跨副本用例，并保留全部既有断言和门禁；本轮未在本地编译或运行测试，当前组合版本的结果以对应 head/base 的 GitHub CI 为准。该门禁不构成 16 桶完成延迟、生产前台尾延迟、长期空间收敛、HFile 空间归还、正式 review 或真实目标环境验收。

正在选择中的发布仍禁止新的退休 mutation。若它在 collection 页处理途中出现，已完整确认的前缀可返回非 EOF 页面，由原有 owner/profile/Compact 校验、producer/清理排空和精确 checkpoint CAS 持久保存；被打断的目标不越过。若当前目标已实际扫描引用源记录，发布竞争也保存该目标的证明阶段和源游标；即使尚无完整目标，也能通过原有非 EOF 证明页继续。所有阶段已结束时保守重做最后一个源域，不增加终态格式。没有已确认记录或实际源扫描进度时，发布竞争在 producer 和清理成功排空后间隔 100 毫秒重试，仍记录 GC failure；存在附带失败时按普通故障处理。owner、授权屏障、注册表和操作变化继续失败，不作为可忽略的发布竞争处理。这样辅助发布不会反复抹去已完成的整页前缀，也不能由部分进度产生完成回执。

Lease 到期 worker 在不超过 16 个系统记录桶的布局中，打开下一个空闲时间窗前逐桶做有界只读探测。所有桶均无候选时，owner 可用本轮完整探测完成启动就绪检查。空窗口沿 owner lane 及时发布经过 fencing 的持久检查点，供 standby 验证启动就绪；探测完成后须重新确认 owner 身份。读到候选或无法从一页确认桶为空时，沿用 owner lane 的完整扫描、可见性检查和逐桶游标推进。已打开的窗口及更大桶数沿用原有处理方式。
