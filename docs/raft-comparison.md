# 两套 Raft，怎样做出同一个决定

[首页](../README.md) · [Raft 基础](raft.md) · [架构对照](architecture.md) · [故障实验](lab.md)

设节点 1 在任期 2 当选，确认写入 `before`。现在把它和 2、3 之间的网络切断，但保留进程。客户端向 1 提交 `minority`，同时 2 和 3 选出新 Leader，成功提交 `majority`。

**当网络恢复，哪条日志会留下？为什么节点 1 仍然自认为是 Leader，却无法回答一次新的强一致读？** 本文沿着这个场景，比较 AntKV 自己实现的 Raft 和 [etcd-io/raft v3.6.0](https://github.com/etcd-io/raft/tree/v3.6.0)。最后有一条命令可以在两个内核上重现它。

## 先确认究竟切换了什么

| | `-raft antkv`（默认） | `-raft etcd` |
| --- | --- | --- |
| 共识状态机 | [internal/antraft](../internal/antraft)，只导入 Go 标准库 | 官方 [RawNode](https://github.com/etcd-io/raft/blob/v3.6.0/rawnode.go) |
| 启动路径 | 从持久化状态、快照边界和日志尾部构造 `antraft.New` | 用 `raft.Config` 和 `MemoryStorage` 构造 `raft.NewRawNode` |
| 逻辑时钟 | `Node.Tick` 驱动选举、复制重试和读探测 | `RawNode.Tick` 驱动库内部状态机 |
| 成员范围 | 仅支持固定投票集合 | 官方库还支持学习者和联合共识，AntKV 接入层仍固定成员 |
| 共同使用 | 两者均使用 AntKV 的 HTTP 服务、bbolt、MVCC、CLI 和实验台 | 同左 |

```mermaid
flowchart TD
    host["节点循环 · Tick / Step / Propose / ReadIndex"] --> choice{"启动参数 -raft"}
    choice -->|antkv| native["antraft.Node · 自研状态机"]
    choice -->|etcd| official["etcd-io/raft · RawNode"]
    native --> bridge["native 适配器 · 转换消息与 Ready"]
    bridge --> rd["统一 Ready 批次"]
    official --> rd
    rd --> disk["Disk.Save · 原子落盘"]
    disk --> out["发送消息、应用已提交日志、释放等待读"]
    out --> advance["Advance 与本地检查点"]
```

打开 [engine.go](../internal/cluster/engine.go) 可以看到分界。自研内核使用自己的 `Message`、`Entry`、`Snapshot` 和 `Ready`。适配器把它们转换成已有的 `raftpb` 和 `raft.Ready` 数据结构，供宿主发包、写盘和应用。自研版的选举、判断多数派、修复日志、读确认均不调用 RawNode。整个可执行文件仍包含官方依赖和共用的 `MemoryStorage` 日志缓存。可用下面的命令核实算法包本身的依赖。

```sh
go list -f '{{.Imports}}' ./internal/antraft
```

两个内核的心跳、拒绝提示和转发语义不同。即使网络外壳相同也不能混组运行。[cluster.Start](../internal/cluster/node.go) 使用不同的协议标识生成集群指纹，同时校验磁盘身份与对端请求。原始版本使用的指纹保留给 `-raft etcd`。第一次启动自研版请另选新目录。

## 1. 选主时，哪一步必须写盘

**自研版**　从 [Tick、Step](../internal/antraft/node.go) 跟进 [campaign、vote、tally、win](../internal/antraft/election.go)。选举计时器在 10 到 19 个 tick 之间随机取值。预投票询问下一任期能否获得多数支持，不修改当前任期和投票。正式拉票才递增任期、记录投给自己。统计赞成票时按节点 ID 去重，只有不同投票成员才能增加票数。

投票规则比较 `(lastTerm, lastIndex)`。假设候选人的末条是任期 2、索引 200，投票者的末条是任期 3、索引 2。即使候选人拥有更多条目，仍应拒绝。进入更高任期时清空旧票，同一任期内失去多数派而退位则保留已投的票。否则旧 Leader 退位后可以在原任期重复投票。

**官方版**　[raft.go](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go) 的 `Step` 先处理任期与通用消息，再按角色调用对应的处理函数。`campaign` 区分预选、普通选举与领导权转移，投票统计由 [ProgressTracker](https://github.com/etcd-io/raft/blob/v3.6.0/tracker/tracker.go) 和 quorum 包完成。自研版只有一种投票集合，收不到足够赞成票时等待下次随机超时，官方实现还能识别已经失去胜选可能的投票结果。

**共同的约束**　节点 2 在任期 3 答应投给节点 3，必须在发出赞成消息前持久化 `Term=3, Vote=3`。若刚发完消息就断电，它重启后仍必须拒绝同任期的另一位候选人。两条路径都由 [Node.process](../internal/cluster/node.go) 先调用 `Disk.Save`，再释放这一批的消息。见 [TestVoteSurvivesRestartAndLogFreshness](../internal/antraft/node_test.go)。

## 2. 分区期间，两条新日志为什么命运不同

以下是一种可能的索引分布。初始快照占索引 1，第一次选主的空日志占 2，已确认的 `before` 占 3。

| 时刻 | 节点 1 | 节点 2、3 |
| --- | --- | --- |
| 刚刚分区 | 已提交到 3 | 已提交到 3 |
| 1 接受新提案 | 索引 4 为任期 2 的 `minority`，仅在本机落盘 | 两个副本都缺少这个提案 |
| 多数派重新选主 | 本机仍可能显示 Leader | 新 Leader 在索引 4 写入任期 3 的空日志 |
| 多数派写入 | 仍然只能应用到 3 | 索引 5 的 `majority` 已提交 |
| 恢复通信 | 发现更高任期，回退并替换从 4 开始的旧尾部 | 保留任期 3 的前缀 |

### 如何找到共同前缀

[自研复制代码](../internal/antraft/replication.go) 用 `progress.match` 表示已确认位置，`next` 表示下次尝试的起点。假设新 Leader 先尝试从 5 之后追加。旧节点只有 4 条，拒绝并提示下一位置 5。再尝试以 4 为前缀时，索引相同，任期不同。旧节点给出自己这段冲突任期的起点，Leader 向前探测，直到找到任期和索引都匹配的前缀。

找到索引 3 后，节点 1 将从 4 开始的新条目交给 `replace`。[Disk.Save](../internal/raftstore/disk.go) 在同一事务里删去原来的后缀，再写入新条目。延迟到达的旧拒绝会检查是否仍对应当前的 `next-1`，而且不能使 `next` 退到 `match+1` 之前。

### 短消息为什么不能提交整条本地日志

假设节点 1 在本地保留 4、5 两条分叉记录，此时收到的追加消息只验证了前缀 3，没有携带后续条目。即便来信说 Leader 已提交到 5，这次也没有证明本机的 4 和 5 正确。自研版按下面的公式更新接收方的提交位置。

```text
matched = prevIndex + 本批条目数
commit  = max(当前 commit, min(matched, leaderCommit))
```

空追加不会单凭 Leader 的提交位置应用一条分叉记录，也不会主动清除未验证尾部。只有收到真正的冲突条目才发生替换。参见 [TestShortAppendCannotCommitDivergentTail](../internal/antraft/node_test.go)。

### 官方库的复制速度为什么能更高

| 问题 | AntKV 自研版 | 官方库版 |
| --- | --- | --- |
| 怎样保持心跳 | 周期发送空 Append，也检查前驱索引与任期 | 独立 `MsgHeartbeat`，发送的提交位置限制在该副本的已知 Match 和 Leader 的 commit 之内 |
| 如何发下一批 | 每个对端围绕一个未确认起点工作，确认后推进。最多 64 条，按估算约 1 MiB 分批，单条允许单独发送 | [Progress](https://github.com/etcd-io/raft/blob/v3.6.0/tracker/progress.go) 在 Probe、Replicate、Snapshot 间切换，稳定时允许多个批次同时在途 |
| 消息丢失 | 普通批次下个 tick 可重发，快照等待 5 个 tick 再试 | 利用进度状态、在途窗口和宿主的不可达、快照发送反馈调度 |
| 冲突时如何少走弯路 | 提示末尾加一，或本地冲突任期的起点 | [raft.go](https://github.com/etcd-io/raft/blob/v3.6.0/raft.go) 与 [log.go](https://github.com/etcd-io/raft/blob/v3.6.0/log.go) 结合 RejectHint 和冲突任期跳过不可能匹配的区间 |

这解释了两者在高延迟链路上可能出现的差别。下面的实验检测正确性，没有测量吞吐量。不能根据测试耗时给两种实现排性能名次。

## 3. 多数派计数还缺少一个条件

例如 5 台机器，当前任期 8。按升序排列各副本已确认的索引，得到 `[6, 8, 9, 9, 12]`。至少 3 台已到 9，因此候选提交位置是 9。

- 若索引 9 来自任期 8，Leader 可以直接提交到 9。
- 若它来自任期 7，当前的计数不足以证明它已经安全。要等任期 8 的一条日志取得多数确认，再把旧前缀一起提交。新 Leader 的空日志正好可以承担这个作用。

自研版的 `commitMajority` 对固定集合排序，取 `len(matched) - majority` 位置，再检查条目的任期。官方版由 [MajorityConfig.CommittedIndex](https://github.com/etcd-io/raft/blob/v3.6.0/quorum/majority.go) 算出多数派位置，通过 `maybeCommit` 校验任期，并能组合两个多数派以支持联合配置。两者遵守 [Raft 论文第 5.4.2 节及图 8](https://raft.github.io/raft.pdf) 的同一条规则。

## 4. 为什么旧 Leader 仍然无法回答读

让节点 1 的逻辑时钟暂时停止。它没有机会运行 CheckQuorum，内存中仍是 Leader。多数派却已经提交了 `majority`。现在对 1 发起默认查询，若只检查角色就会返回旧值。

在自研版 [read.go](../internal/antraft/read.go) 中，按以下顺序追踪一个请求。

1. `beginRead` 为唯一上下文建立确认集合，先计入自己。若尚无本任期已提交的日志，暂不发起确认。
2. `probe` 记录当前提交位置 R，并向其他成员发送携带该上下文的探测。重试保持 R 不变。
3. `confirmRead` 只接纳本任期匹配此次上下文的不同成员确认。普通日志确认、旧读请求回复、同一台机器的重复回包都凑不出额外票数。
4. `finishRead` 在多数派确认后发出读位置。若请求来自 Follower，就把位置送回它。宿主还会等接入节点的 `applied ≥ R` 才查询 KV。

节点 1 与多数派隔离，卡在第 3 步。若角色变化，旧任期未完成的读会被清除。自研版每 3 个 tick 向尚未回复的成员重发探测，至多保留 50 个 tick。外层 HTTP 等待期限仍是 4 秒。

官方库启用 `ReadOnlySafe`。[read_only.go](https://github.com/etcd-io/raft/blob/v3.6.0/read_only.go) 同时维护请求表和有序队列。较晚上下文取得多数确认后，`advance` 可以一起释放排在它之前的读。自研版独立统计每个读请求，逻辑较直观，但并发读时会产生更多探测。两者都需要最后的本机应用检查。

## 5. 从快照到新的复制起点

自研版把 `base.Index` 当作日志数组的坐标原点。快照在 9，数组第一条日志的索引就是 10。重启时若磁盘 `commit=12`、日志末端为 14，第一次 Ready 只交付 10 到 12，13 和 14 等待后续决定。

当 Follower 请求的位置已经被 Leader 压缩，`replicate` 改发完整快照。接收方的 `receiveSnapshot` 有三条路径。

| 接收方观察 | 动作 |
| --- | --- |
| 快照索引不超过本机 commit | 忽略旧快照并回复当前提交进度 |
| 本地保留了该位置，任期也相同 | 通过本地日志推进到该位置，保留后缀 |
| 找不到可用的匹配位置 | 让宿主原子替换持久快照与旧日志，恢复 MVCC 后继续接收尾部 |

官方库使用 [raftLog](https://github.com/etcd-io/raft/blob/v3.6.0/log.go) 协调稳定存储与 [unstable](https://github.com/etcd-io/raft/blob/v3.6.0/log_unstable.go)，通过宿主提供的存储读取已持久化部分。自研版在内核中维护快照后的日志切片与待落盘后缀的起点 `dirty`。本地检查点落盘后，适配器还要调用 `Compact` 释放内核旧前缀。两套实现共用的 bbolt 写盘顺序见[存储章节](raft.md#ready-是协议和磁盘之间的接口)。

## 6. 用同一组断言检查两个内核

在仓库根目录运行以下命令。带 `/antkv` 和 `/etcd` 的子测试使用相同的场景与断言。`-count=1` 避免复用测试缓存。

```sh
go test -v -count=1 ./internal/cluster -run TestLivePartitionAndRepair
go test -v -count=1 ./internal/server
go test -v -count=1 ./internal/antraft
go test -race -count=1 ./...
```

只想看其中一种内核时，可运行 `go test -v -count=1 ./internal/server -run 'TestFailoverSnapshotAndQuorum/antkv$'`，再把 `antkv` 换为 `etcd`。

| 实测场景 | 自研版 | 官方库版 | 实验真正检查的条件 |
| --- | --- | --- | --- |
| [保留旧 Leader 的网络分区](../internal/cluster/partition_test.go) | 通过 | 通过 | 旧 Leader 冻结时钟仍不能确认新读。修复后仅应用 before、majority，磁盘没有多余尾部 |
| [三成员故障转移与快照](../internal/server/cluster_test.go) | 通过 | 通过 | 停机期间完成 12 次更新，重启的旧节点追到修订 13，历史修订 1 仍然可读 |
| [丢失多数派和全组重启](../internal/server/cluster_test.go) | 通过 | 通过 | 单独的 Leader 不确认新写与强一致读，本地读不暴露未提交值 |
| [并发创建](../internal/server/cluster_test.go) | 通过 | 通过 | 18 个客户端跨三个入口竞争同一个键，只有一个成功，修订为 1 |
| [Watch、TTL 和历史压缩](../internal/server/cluster_test.go) | 通过 | 通过 | 历史与实时事件衔接，租约到期产生删除，过期游标返回 410 |
| [三个独立进程强制退出](lab.md#两套内核的独立进程故障记录) | 通过 | 通过 | Windows 上强制终止 Leader 后继续写，随后全部强制终止并重启，都读到修订 9 的 `after-8` |

第一项使用可控消息投递和真实 bbolt 文件，第二至第五项使用 TCP，最后一项是独立进程实验。自研版还有[协议单元测试](../internal/antraft/node_test.go)和[五成员模拟网络](../internal/antraft/network_test.go)。模拟器使用四组固定种子，制造乱序、丢包、复制消息、网络分割与重启，再恢复通信，检查同任期选主唯一性、投票及提交单调性、已应用前缀一致性与最终收敛。

这些测试能重现具体的错误场景，不能穷尽所有网络调度，也不构成形式化证明。AntKV 当前只适合固定成员的小型学习集群。
