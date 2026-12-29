# 从 AntKV 读懂 etcd 的架构

[首页](../README.md) · [Raft 详解](raft.md) · [MVCC 详解](mvcc.md) · [实验手册](lab.md)

本文以 **etcd v3.6** 为对照，源码链接固定到 `v3.6.0`。先跟踪一条写请求，再返回各个模块看它们各自解决的问题。

## 为什么从一个 Raft 组开始

假设要保存一份开关配置，键是 `/flags/search`。如果三台机器都能独立修改它，两个客户端分别写入 `on` 和 `off`，机器之间又出现延迟，谁来决定最终值？

AntKV 把所有键放在同一个复制组中。组内的 Leader 为操作安排统一顺序，各副本按相同顺序执行同一份状态机代码。这样就能把问题分开研究。

1. **Raft 决定哪些操作按什么顺序生效。** 它知道第 8 条日志已提交，并不理解 `/flags/search`。
2. **状态机决定每条操作的含义。** 它判断条件是否成立、如何修改值、产生哪个修订号。
3. **服务层决定怎样让用户观察到结果。** 它负责请求超时、读一致性、错误码和 Watch 流。

[Redis Cluster 的架构](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)把键空间分成 16,384 个槽位，多个主节点分别管理其中的一部分。理解它还需要追踪路由、槽位迁移和各分片的故障转移。学习单个 Raft 组可以先集中研究顺序、一致性和恢复。完整 etcd 还包含并发控制、成员变更和运维机制，不能据此说它在所有方面都更简单。

## 一个节点的内部结构

```mermaid
flowchart TB
    client["CLI / 浏览器 / HTTP 客户端"] --> api["HTTP 服务层"]
    api -->|"写入 Propose"| rn["可选共识内核 · AntKV 或 etcd-io/raft"]
    api -->|"默认读 ReadIndex"| rn
    api -->|"本地读与 Watch 后续窗口"| sm["内存 MVCC 状态机"]
    tick["每 100 ms 一次 Tick"] --> rn
    rn -->|"Ready"| loop["AntKV 节点循环"]
    loop -->|"1. 同步持久化"| disk[("bbolt · raft.db")]
    loop -->|"2. 发送 protobuf 消息"| tx["每个成员一条发送队列"]
    tx -->|"HTTP POST /raft"| peer["其他节点"]
    peer -->|"Step"| rn
    loop -->|"3. 按序应用已提交日志"| sm
    loop -->|"4. Advance"| rn
    sm -->|"写结果、查询或事件"| api
    sm -->|"定期保存完整状态"| disk
```

每个进程可以只服务一个节点。`demo` 把三个实例放在同一进程，仍使用独立的共识内核、TCP 监听器、发送队列、版本索引和 bbolt 文件。它们没有共享键值表。一个节点内部由单个 goroutine 串行访问 Raft 和状态机，HTTP 处理和网络发送可以并发进行。

[engine.go](../internal/cluster/engine.go) 把同一个节点循环接到两种实现。`-raft antkv` 运行只依赖标准库的[自研算法](../internal/antraft)，在适配层转换消息格式。`-raft etcd` 调用官方 RawNode。两者共享 bbolt 和日志缓存，使用独立集群标识防止混用。详见[逐步对照](raft-comparison.md)。

## 和 etcd 逐层对照

| 职责 | etcd v3.6 | AntKV 的实现与取舍 |
| --- | --- | --- |
| 客户端入口 | [v3 gRPC 服务与网关](https://etcd.io/docs/v3.6/learning/api/)，以字节串表示键值 | [HTTP 服务](../internal/server/api.go) 使用 UTF-8 字符串、JSON 和 NDJSON，命令行直接调同一套 API |
| 请求协调 | [EtcdServer](https://github.com/etcd-io/etcd/blob/v3.6.0/server/etcdserver/v3_server.go) 区分读、提案和等待应用 | [request.go](../internal/cluster/request.go) 用请求 ID 关联提案与返回结果。默认读必须通过 ReadIndex |
| 共识 | [etcd 的 Raft 驱动](https://github.com/etcd-io/etcd/blob/v3.6.0/server/etcdserver/raft.go) 消费 Ready，协调持久化、发包与应用 | [node.go](../internal/cluster/node.go) 串行处理两种内核输出的 Ready，默认使用 AntKV 自研内核 |
| 成员通信 | [rafthttp](https://github.com/etcd-io/etcd/tree/v3.6.0/server/etcdserver/api/rafthttp) 有独立的对等通信与快照传输机制 | [transport.go](../internal/cluster/transport.go) 把一条 Raft 消息编码成 protobuf 后用 HTTP 发送，与用户 API 共用端口 |
| 数据持久化 | [WAL、快照元数据、bbolt 后端](https://etcd.io/docs/v3.6/learning/persistent-storage-files/) 各有职责，可通过后端的一致性索引衔接恢复 | [disk.go](../internal/raftstore/disk.go) 在一个 bbolt 文件中保存 Raft 状态、日志和全量快照，重启时重放快照之后的已提交日志 |
| 多版本索引 | [内存索引与持久化的 revision 记录](https://etcd.io/docs/v3.6/learning/data_model/)，可做有序范围查询 | [store.go](../internal/mvcc/store.go) 保存基线、按修订排列的批次和每键版本数组。单键二分查找，前缀扫描后排序 |
| 事务 | [Txn](https://etcd.io/docs/v3.6/learning/api/) 支持多类比较、读写分支和嵌套 | 只支持多个修改修订号相等条件取 AND，选择一个写分支，每个键最多改一次 |
| 事件订阅 | [watchableStore](https://github.com/etcd-io/etcd/blob/v3.6.0/server/storage/mvcc/watchable_store.go) 处理实时订阅和落后订阅者 | 同一份历史批次既用于回放，也用于实时追赶。每条 HTTP 流维护自己的游标 |
| 租约 | [lessor](https://github.com/etcd-io/etcd/blob/v3.6.0/server/lease/lessor.go) 管理主租约服务、过期调度及剩余 TTL 等状态 | [lease.go](../internal/mvcc/lease.go) 保存绝对截止时间和续期代数。Leader 扫描并提议过期，删除时检查代数 |
| 集群配置 | 支持[运行时成员变更](https://etcd.io/docs/v3.6/op-guide/runtime-configuration/)和学习者 | 成员表固定，所有节点从相同的初始配置快照启动。修改配置后无法复用旧目录 |

## 沿着一次写入读代码

假设 2 是 Leader，客户端却连接了 1。执行 `antkv -addr 127.0.0.1:7411 put /flags/search on`。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant F as 节点 1 · Follower
    participant L as 节点 2 · Leader
    participant R as 节点 3 · Follower
    C->>F: PUT /v1/kv
    F->>L: MsgProp 携带请求 ID 和命令
    L->>L: 分配日志索引并持久化
    L->>F: MsgApp
    L->>R: MsgApp
    R->>R: 持久化
    R-->>L: MsgAppResp
    L->>L: 本机与节点 3 已满足多数派，推进 commit
    F->>F: 持久化收到的条目
    F-->>L: MsgAppResp
    L->>F: 通过追加消息或心跳通知提交位置
    F->>F: Apply 后用请求 ID 找到等待者
    F-->>C: 返回 revision 与 events
```

图中故意让节点 3 先确认。**集群已经提交，接入客户端的节点仍可能没应用到那个位置。** 客户端连的是 1，它等 1 本地应用后才拿到结果。假如 1 在此时宕机，客户端可能超时，但写入依然可能保留。重新读取或使用带条件的幂等业务操作，不能把超时直接当作回滚。

按下面的顺序打开源码，可以从请求走到响应。

1. [parseCommand 与 write](../internal/server/api.go) 把单键 PUT 也改写成一个只有成功分支的事务。
2. [Node.accept](../internal/cluster/request.go) 生成请求 ID，调用 `engine.Propose` 并记录等待者。Follower 转发由所选内核处理。图中的消息名是适配层使用的 protobuf 类型。
3. [Node.run 与 process](../internal/cluster/node.go) 消费 Ready，调用 [Disk.Save](../internal/raftstore/disk.go)，处理消息和已提交条目。
4. [Store.Apply](../internal/mvcc/store.go) 决定修订号并生成事件。节点通过请求 ID 把结果交还给原来的 HTTP 处理函数。

## 实现边界

- **使用范围**　适合本机小数据集与可信网络实验。HTTP 明文传输，没有 TLS、用户认证或 RBAC。集群指纹只检查名称与地址表是否一致，不能认证对端身份。访问者可能读写所有数据或干扰共识，请勿对公网开放端口。
- **可用性**　一个 Raft 组复制全部数据，三成员需要两票，五成员需要三票。没有分片、动态加入、移除、领导权转移命令或自动灾难恢复。重启要复用原目录，不能用空目录替代丢盘成员并假设仍然安全。
- **容量**　状态机和未压缩历史全部驻留内存。日志检查点不会自动丢弃历史版本。输入 JSON 上限 128 KiB，对等消息上限 64 MiB，快照也受后者限制。过大的快照会让落后节点无法追赶。请主动压缩旧历史并保持实验数据规模小。
- **性能**　默认读单独请求 ReadIndex，快照序列化与持久化会暂停该节点的事件循环。前缀扫描、租约过期扫描、全量状态快照都以可读性优先。没有磁盘配额、自动压缩、在线碎片整理或负载保护。
- **协议**　没有 etcd gRPC 兼容性、客户端自动重试或跨请求去重。Watch 提供有序的本地应用事件，网络中断后由客户端用修订号续订。租约使用墙上时钟，不能替代有严格时钟与隔离要求的生产锁。

下一步可以阅读 [Raft 详解](raft.md)，或直接运行[故障实验](lab.md)。
