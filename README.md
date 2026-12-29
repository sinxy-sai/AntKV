<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/antkv/AntKV-Dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="./assets/antkv/AntKV-Light.svg">
    <img src="./assets/antkv/AntKV-Light.svg" alt="AntKV" width="128" height="128">
  </picture>
</p>

<h1 align="center">AntKV</h1>
<p align="center">用 Go 搭一个三节点键值数据库，跟着一次写入学习 etcd。</p>

<p align="center">
  <a href="./docs/lab.md">动手实验</a> ·
  <a href="./docs/architecture.md">对照 etcd</a> ·
  <a href="./docs/raft.md">Raft 原理</a> ·
  <a href="./docs/raft-comparison.md">双内核对照</a> ·
  <a href="./docs/mvcc.md">MVCC 与 Watch</a> ·
  <a href="./docs/api.md">命令与 API</a>
</p>

把 `/demo/color` 写成 `orange`，收到成功响应后立刻停掉 Leader。新 Leader 还能读出这个值吗？如果再停一台，为什么本地还能看到键，集群却不能确认一次新的写入？

AntKV 用一个可运行的实验回答这些问题。每个成员通过 TCP 通信，在独立目录保存日志和快照。默认使用从零实现的 [AntKV Raft](internal/antraft)，也可切换到 [etcd-io/raft v3.6.0](https://github.com/etcd-io/raft/tree/v3.6.0)。两套实现共用同一套 KV 状态机、网络、持久化、客户端和实验台。运行时无需安装 etcd。

> **从第一版升级**　已有的数据目录请继续指定 `-raft etcd`。两种内核使用不同的集群标识，不能在同一个集群内混用，也不能直接切换旧目录的内核。

## 启动三节点

安装 Go 1.23 或更新版本。在仓库根目录运行以下命令，Windows、macOS 和 Linux 通用。

```sh
go run ./cmd/antkv demo
```

打开 [节点 1](http://127.0.0.1:7411/)、[节点 2](http://127.0.0.1:7412/) 或 [节点 3](http://127.0.0.1:7413/)。等选出 Leader 后，在页面里点击「写入」。观察三台机器的提交位置、应用位置和 KV 修订号，再看右侧 Watch 收到的事件。

也可以另开终端操作。以下例子假设从空目录启动，尚未使用网页写入。

```sh
go run ./cmd/antkv cluster
go run ./cmd/antkv -addr 127.0.0.1:7412 put /demo/color orange
go run ./cmd/antkv -addr 127.0.0.1:7413 get /demo/color
go run ./cmd/antkv cas /demo/color 1 blue
go run ./cmd/antkv get /demo/color 1
```

最后一条读的是历史修订 1，结果仍是 `orange`。省略修订号则读到 `blue`。重复执行同一条 CAS 会返回 `"succeeded":false`，因为上次成功写入后修改修订号已变成 2。

回到运行 `demo` 的终端，输入 `status`，找到 `"role":"Leader"`。假设它是节点 2，输入 `stop 2`，等待其余两个节点选出新 Leader。从存活节点继续读写，再输入 `start 2` 观察旧节点追赶。输入 `quit` 或按 Ctrl+C 退出。再次启动会复用 `antkv-demo/` 下的数据，想从头实验可指定一个新目录。

> `demo` 在同一进程内运行三个成员，适合快速实验。要验证进程崩溃或分机运行，请按[三个独立进程](docs/lab.md#独立进程)启动 `serve`。仅运行 `go run ./cmd/antkv serve` 会启动单节点。

## 同时观察两套 Raft

在两个终端各启动一组新集群。使用不同端口和目录，可以并排比较两套内核的表现。

```sh
go run ./cmd/antkv demo -raft antkv -port 7411 -dir antkv-demo/native
go run ./cmd/antkv demo -raft etcd  -port 8411 -dir antkv-demo/official
```

分别打开 [AntKV 自研版](http://127.0.0.1:7411/) 和 [etcd 官方库版](http://127.0.0.1:8411/)。`status` 和 `cluster` 输出中的 `raft` 字段也会标明当前内核。两组实验数据独立。可以对两边执行相同的写入，分别停掉它们的 Leader，再检查已经确认的值是否保留。

[双内核源码对照](docs/raft-comparison.md) 从投票、日志修复、ReadIndex 一直讲到快照，附有可复现的网络分区测试和独立进程故障记录。

## 建议的阅读顺序

| 想弄明白的问题 | 对应文档与代码 |
| --- | --- |
| 为什么先学一个 Raft 组，和 Redis Cluster 有什么区别？ | [架构对照](docs/architecture.md) · [进程入口](cmd/antkv/main.go) |
| Follower 如何接收写入，何时能回复成功？ | [选举、日志复制与恢复](docs/raft.md) · [节点主循环](internal/cluster/node.go) |
| 为什么 Leader 不能只查本机内存就保证强一致？ | [ReadIndex](docs/raft.md#读请求如何越过安全位置) · [请求排队](internal/cluster/request.go) |
| 自研内核如何处理乱序回包，官方库如何控制复制速度？ | [实现对照](docs/raft-comparison.md) · [自研复制逻辑](internal/antraft/replication.go) |
| 一个事务改两个键，Watch 会收到几次通知？ | [版本、条件事务与租约](docs/mvcc.md) · [状态机](internal/mvcc/store.go) |
| 如何复现丢失多数派、重启和快照追赶？ | [实验手册](docs/lab.md) · [真实 TCP 集成测试](internal/server/cluster_test.go) |

## 构建与检查

```sh
go build -o antkv ./cmd/antkv
go test ./...
go vet ./...
go test -race ./...
```

Windows 编译可用 `go build -o antkv.exe ./cmd/antkv`，随后运行 `.\antkv.exe demo`。竞态检测需要支持 cgo 的本机工具链。构建、校验和测试也由 [GitHub Actions](.github/workflows/test.yml) 在 Linux 与 Windows 执行。

## 适用范围

AntKV 是教学数据库。所有节点保存同一份键空间，支持固定成员、多数派提交、默认线性一致读、可选本地读、历史版本、条件多键事务、前缀 Watch、租约和手动历史压缩。客户端使用自定义 HTTP/JSON 协议，无法直接使用 `etcdctl` 或 Kubernetes 客户端。

**仅在本机或隔离的可信实验网络运行。** 服务没有 TLS、鉴权和权限控制。投票成员固定，历史版本驻留内存，快照整包传输。请勿存放敏感数据或用于生产。详见[实现边界](docs/architecture.md#实现边界)。

## 许可

代码和文档采用 [MIT 许可证](LICENSE)。AntKV 的 [SVG 和 PNG 图标](assets/antkv/README.md) 单独保留全部权利。所用第三方依赖遵循各自的许可证。
