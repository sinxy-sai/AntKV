# Raft 怎样决定一条写入能不能返回成功

[架构对照](architecture.md) · [实验手册](lab.md) · [状态机](mvcc.md)

把三台机器想成各持一份操作日志。目标是让所有机器**已经执行的日志前缀一致**，允许某台落后，允许尚未提交的尾部被新 Leader 改写。网络可以丢包、延迟、重复或乱序，机器可以崩溃后从完整磁盘恢复。Raft 不处理恶意节点伪造消息，也无法保证在网络一直不稳定时仍有进展。

AntKV 默认使用[自研 Raft](../internal/antraft)，也可以用 `-raft etcd` 切换到 [etcd-io/raft v3.6.0](https://github.com/etcd-io/raft/tree/v3.6.0)。本篇讲两套实现共同遵循的原理，另有[源码与实验对照](raft-comparison.md)。原始设计可从 [Raft 论文](https://raft.github.io/raft.pdf) 的图 2、图 7、图 8 和第 8 节读起。

## 先分清四个数字

| 观察字段 | 含义 | 什么会让它改变 |
| --- | --- | --- |
| `term` | 当前任期。一个任期最多出现一个当选的 Leader，也可能没有 | 开始正式选举或得知更高任期 |
| `commit` | 本机已知不会被未来 Leader 改写的日志前缀末端 | Leader 确认多数派复制或 Follower 得知新的提交位置 |
| `applied` | 本机状态机已经处理到的日志索引 | 顺序执行已提交条目或安装快照 |
| `revision` | 全部键共享的 KV 修订号 | 一批操作确实生成了至少一个键值变更事件 |

初始快照占用索引 1、任期 1，保存固定投票集合，修订号为 0。新 Leader 通常会追加一条空日志。假设没有其他请求，第一次选举完成后，可以看到 `commit = applied = 2` 且 `revision = 0`。写一个键后，前两个数字变成 3，修订号变成 1。CAS 比较失败且失败分支为空时，前两个数字还能增长，修订号保持 1。

在同一节点上，`snapshot ≤ applied ≤ commit ≤ lastIndex`。`lastIndex` 含未提交尾部。AntKV 在同一事件循环内处理整批 Ready 和状态查询，所以实验台常看到 `applied` 与 `commit` 相等。跨节点采样没有原子性。

## 选举与多数派

一个包含 N 个投票成员的组，达到多数派需要 `floor(N/2) + 1` 票。三台机器任意两组多数派至少共享一个成员。每个成员在同一任期最多投一票，且投票决定需要持久化。因此同一任期内不可能有两位候选人都获得多数票。

| 投票成员数 | 多数派 | 最多同时失去几台仍可能取得进展 |
| ---: | ---: | ---: |
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

[节点配置](../internal/cluster/node.go) 每 100 ms 调用一次 `Tick`，心跳间隔为 1 个 tick，选举基础超时为 10 个 tick。Follower 的随机选举阈值在 10 至 19 个 tick 之间。不同成员不太容易同时拉票。调度、磁盘和网络延迟会影响实际选举时间。

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> PreCandidate: 选举超时
    PreCandidate --> Candidate: 预投票达到多数
    Candidate --> Leader: 正式投票达到多数
    Candidate --> PreCandidate: 再次超时
    PreCandidate --> Follower: 确认已有 Leader
    Candidate --> Follower: 收到合法 Leader 的消息
    Leader --> Follower: 更高任期或失去多数派活跃确认
```

- **PreVote** 先询问其他成员是否可能支持下一任期，再决定是否真的提高任期。一个长期隔离的节点不会仅靠反复超时就持续抬高任期。
- **投票的新旧判断** 先比较末条日志的任期，任期相同时再比较末条索引。候选人的日志至少要和投票者一样新。仅比较日志条数会让保留旧任期分叉的长日志误占优势。
- **CheckQuorum** 使无法联系到多数派的 Leader 在检查时退位。退位前也必须靠多数派确认来处理强一致读写，不能把本机仍显示 Leader 当成安全证明。

自研版可以从 [Tick 和 Step](../internal/antraft/node.go) 跳到 [campaign、upToDate 和 win](../internal/antraft/election.go)。再在[上游 raft.go](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go) 中查找 `tickElection`、`campaign`、`Step` 和 `becomeLeader`。官方库投票时的日志比较在 [log.go](https://github.com/etcd-io/raft/blob/v3.6.0/log.go) 的 `isUpToDate`。

## 日志复制与冲突修复

Leader 为每个 Follower 跟踪两个数字。`Match` 是已确认复制到的位置，`Next` 是下次尝试发送的起点。追加请求携带前一条日志的索引和任期。接收者检查前缀，匹配才能继续追加。

例如两个节点在索引 4 之前一致，旧 Leader 在网络隔离时留下了未提交的 X、Y。新的 Leader 已在索引 5 写入 Z。

| 日志索引 | 4 | 5 | 6 |
| --- | --- | --- | --- |
| 新 Leader | 任期 2 · A | 任期 4 · Z | 空 |
| 旧节点恢复前 | 任期 2 · A | 任期 3 · X | 任期 3 · Y |
| 旧节点修复后 | 任期 2 · A | 任期 4 · Z | 空 |

前缀不匹配时，Leader 根据拒绝消息里的提示调整发送位置。匹配到 4 后，Follower 用 Z 替换冲突位置 5，并截断从 5 开始的整个旧尾部。**即使这次只收到一个新条目，也必须丢弃旧的第 6 条。** [Disk.Save](../internal/raftstore/disk.go) 对 bbolt 做同样的后缀替换，[存储测试](../internal/raftstore/disk_test.go) 验证关机重开后旧尾部不会复活。

Leader 不能直接按副本数提交任意旧任期条目。例如三台机器的 `Match` 是 9、8、6，多数派位置是 8。只有第 8 条属于当前任期，Leader 才能根据这次计数直接把提交位置推到 8。若第 8 条来自旧任期，应等待本任期的条目达到多数，连同它的前缀一起提交。这也是新 Leader 追加空条目的原因之一。参见 [maybeCommit](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go) 和[论文图 8](https://raft.github.io/raft.pdf)。

## Ready 是协议和磁盘之间的接口

两种共识内核都把需要宿主完成的工作打包为 `Ready`。读 [Node.run](../internal/cluster/node.go) 时，可以把它简化为以下流程。

```text
事件 = 定时器 / 收到的消息 / 客户端请求 / 网络发送结果
处理事件
只要 engine.HasReady()
    rd = engine.Ready()
    在同一个 bbolt 事务中保存快照、待写日志和 HardState
    如有入站快照，替换本机状态机
    编码并投递发送队列
    顺序处理 CommittedEntries，通知等待结果的写请求
    记录 ReadStates，释放已达到安全位置的读请求
    engine.Advance(rd)
    达到检查点间隔时，生成本地快照
```

`HardState` 保存当前任期、已投票对象和提交位置。想象 Follower 先告诉 Leader 自己已经复制，随后在落盘前崩溃。Leader 可能把一个实际上不够持久副本数的条目算作已提交。AntKV 因此在发送 Ready 中的消息前完成磁盘事务。如果持久化失败，节点退出，不能继续回复成功。

[transport.go](../internal/cluster/transport.go) 在事件循环中完成序列化，每个对端有一条容量为 64 的 FIFO 队列。网络请求在独立 goroutine 运行。失败时报告不可达，快照发送还会报告成功或失败。HTTP 204 仅表示接收方接纳了这条网络消息，日志复制确认要看 Raft 自己的 `MsgAppResp`。队列满时允许丢包，转发中的客户端请求可能超时。

对照 [Raft 库的使用约定](https://github.com/etcd-io/raft/tree/v3.6.0#usage) 与 [etcd 的 raftNode.start](https://github.com/etcd-io/etcd/blob/v3.6.0/server/etcdserver/raft.go) 阅读。etcd 在满足协议顺序约束的前提下让部分工作并行，AntKV 将关键步骤串起来以便调试。

## 读请求如何越过安全位置

考虑三节点网络分裂。节点 1 仍自认是 Leader，节点 2 和 3 已经选出新 Leader 并成功写入 `blue`。此后向 1 查询，如果它直接返回内存中的 `orange`，就违反了「后发起的读必须看到先前已完成的写或更新状态」这一要求。

AntKV 的默认查询使用多数派确认。自研版由 [read.go](../internal/antraft/read.go) 独立维护每个读请求的确认集合，官方版启用 `ReadOnlySafe`。两者都通过 [Node.accept](../internal/cluster/request.go) 和 [Node.process](../internal/cluster/node.go) 连接到 KV 层。

1. 接入节点为本次读生成唯一上下文，调用 `ReadIndex`。Follower 会把请求交给 Leader。
2. 多成员组的 Leader 需要先有本任期已提交的条目。它为读记录提交位置 R，并通过携带上下文的探测消息获得多数派确认。单成员组可以直接确认。
3. 接入节点收到 `ReadState{Index: R, RequestCtx: id}`。这只说明应当至少读到哪个位置。
4. 等本机 `applied ≥ R` 后执行查询。在等待期间，节点可能通过日志或快照追赶。最新读允许看到等待期间已提交的新值。

**多数派确认解决 Leader 是否仍有权协调读，本机追赶解决数据有没有真正应用。** [TestReadIndexWaitsForLocalApply](../internal/cluster/node_test.go) 人为拆开 ReadState、写盘和应用三步，验证前两步都不能提前返回。指定 `-local` 会跳过这个过程，适合观察副本落后，不适合据此决定谁持有锁。

## 崩溃恢复与快照追赶

`raft.db` 中的 `meta` 桶保存成员身份、HardState 和快照，`log` 桶用 8 字节大端序索引作为键。启动时恢复快照、加载连续日志并检查提交边界。两套内核都把初始应用位置设为快照索引。只有未应用的已提交部分会交给状态机，未提交的尾部仍留给 Raft 处理。

假设快照索引为 100，持久化的 `commit` 为 106，磁盘日志一直到 109。重启时只重放 101 到 106。107 到 109 以后可能提交，也可能被替换。

- **本地检查点** 按实际应用位置创建快照，原子保存快照和删除旧前缀，保留尚未应用的后缀。然后压缩内存日志。
- **入站快照** 当 Follower 的下一条所需日志早已被 Leader 压缩，Leader 发送包含完整状态机与成员信息的快照。Follower 安装后再接收缺失的尾部。
- **历史压缩** `antkv compact` 删减的是可查询的 KV 历史，与丢弃 Raft 日志前缀是两项独立操作。下一篇用[一张版本表](mvcc.md)说明原因。
