# 实验手册

[首页](../README.md) · [架构对照](architecture.md) · [API](api.md)

每个实验都能在一台机器上完成。下面用 `antkv` 代表编译好的程序。Windows PowerShell 在仓库根目录执行 `go build -o antkv.exe ./cmd/antkv`，把命令里的 `antkv` 写成 `.\antkv.exe`。Linux 和 macOS 使用 `go build -o antkv ./cmd/antkv` 和 `./antkv`。也可以直接替换成 `go run ./cmd/antkv`。

## 准备三个节点

所有实验默认使用 AntKV 自研内核。要把同一组实验换到官方库运行，使用 `antkv demo -raft etcd -dir antkv-demo/lab-etcd -snapshot-every 4`。先退出上一组实验，或者同时改用 `-port 8411` 并相应修改客户端地址。第一版旧目录只能使用 `-raft etcd`。详见[双内核对照](raft-comparison.md)。

在第一个终端运行以下命令。为了更容易触发快照，设置每 4 条已应用的日志做一次检查点。

```sh
antkv demo -dir antkv-demo/lab1 -snapshot-every 4
```

首次实验使用新目录，重启同一集群时保留原目录。默认占用回环端口 7411、7412、7413。若端口冲突，使用 `-port 8411`，同时把下面的入口地址改成 8411、8412、8413。

- **终端 A** 运行 demo。只在这里输入 `status`、`stop 2`、`start 2` 或 `quit`。
- **终端 B** 运行客户端命令。默认访问节点 1，也可在动词前用 `-addr` 选择其他成员。
- **终端 C** 运行 Watch。也可以在[实验台](http://127.0.0.1:7411/)查看事件。

## 实验一　一次写入，三个副本

先在终端 C 运行以下命令，等它输出第一行 `next_revision`。

```sh
antkv -addr 127.0.0.1:7413 watch /demo/
```

在终端 B 依次执行。

```sh
antkv cluster
antkv -addr 127.0.0.1:7412 put /demo/color orange
antkv -addr 127.0.0.1:7413 get /demo/color
antkv cas /demo/color 1 blue
antkv cas /demo/color 1 red
antkv get /demo/color 1
antkv get /demo/color
antkv cluster
```

**预期**　新集群里，第一次 CAS 成功，第二次条件过期。历史读得到 `orange`，最新读得到 `blue`。终端 C 只显示两次 put。对照两次 `cluster`，三次写提案都可能推进日志，KV 修订号只增长 2。若使用了旧目录或先通过网页写过，请按实际 `mod_revision` 修改 CAS 参数。

## 实验二　一次事务产生几个事件

在 PowerShell 中将下列 JSON 通过标准输入送入命令行。

```powershell
'{"compare":[{"key":"/demo/owner","mod_revision":0}],"success":[{"type":"put","key":"/demo/owner","value":"A"},{"type":"put","key":"/demo/ready","value":"yes"}]}' | .\antkv.exe txn
```

在 Bash 中使用同一条 JSON。

```sh
echo '{"compare":[{"key":"/demo/owner","mod_revision":0}],"success":[{"type":"put","key":"/demo/owner","value":"A"},{"type":"put","key":"/demo/ready","value":"yes"}]}' | ./antkv txn
```

**预期**　终端 C 同一行出现两个事件，两个键的 `mod_revision` 相同。再运行一次，条件失败，无新增事件。想观察并发竞争，可运行 `go test -v ./internal/server -run TestConcurrentCreateOnly -count=1`。

## 实验三　停掉 Leader，再让它追赶

1. 在终端 A 输入 `status`。找到 `role` 为 `Leader` 的成员，记下它的 `id`、`term`、`applied` 和 `revision`。
2. 假设它是节点 2，输入 `stop 2`。若实际是其他节点，替换下文的编号，并始终把请求发到存活节点。
3. 等待几秒，输入 `status`。观察另外两个成员的任期与 Leader ID。旧 Leader 显示 `Unreachable`。若浏览器原来连着旧 Leader，手动切换到存活地址。
4. 在终端 B 连续写入，确保新 Leader 至少完成一次超过旧节点应用位置的检查点。

```sh
antkv -addr 127.0.0.1:7411 get /demo/color
antkv -addr 127.0.0.1:7411 put /demo/step one
antkv -addr 127.0.0.1:7411 put /demo/step two
antkv -addr 127.0.0.1:7411 put /demo/step three
antkv -addr 127.0.0.1:7411 put /demo/step four
antkv -addr 127.0.0.1:7411 put /demo/step five
antkv -addr 127.0.0.1:7411 cluster
```

5. 在终端 A 输入 `start 2`。观察快照恢复日志。等状态收敛后，从重新上线的成员执行本地读。

```sh
antkv -addr 127.0.0.1:7412 -local get /demo/step
antkv -addr 127.0.0.1:7412 get /demo/color 1
```

**预期**　返回 `five` 和 `orange`。新 Leader 的快照代替了一段日志，其中仍包含旧版本。如果只停机几秒，没有足够的新写入触发检查点，通常只会进行日志补齐。

## 实验四　只剩一台

在终端 A 查看 `status` 后停掉两个 Follower。例如 Leader 是节点 1 时，依次输入 `stop 2` 和 `stop 3`。在终端 B 测试剩下的成员。

```sh
antkv -addr 127.0.0.1:7411 get /demo/color
antkv -addr 127.0.0.1:7411 put /demo/minority maybe
antkv -addr 127.0.0.1:7411 -local get /demo/color
```

**预期**　前两条不能获得成功确认，可能返回 503 或等待超时。最后一条可返回本机已经应用的值。若在 Leader 尚未退位时发出写入，它可能留下一条未提交日志。恢复两台节点后，重新读取 `/demo/minority` 核对最终结果，不能假定超时一定没有执行。

在终端 A 输入 `start 2`、`start 3`，等集群再度选主。Watch 所连节点如果曾停机，要重新连接。

## 实验五　租约和断线补看

Windows 下可以用 PowerShell 取回租约 ID 并绑定一个键。

```powershell
$lease = (.\antkv.exe lease grant 15 | ConvertFrom-Json).lease.id
.\antkv.exe put /demo/worker online $lease
.\antkv.exe lease keepalive $lease
.\antkv.exe watch /demo/worker
```

也可以在任意平台逐条操作。把 `LEASE_ID` 替换成 `grant` 返回的 `lease.id`。

```sh
antkv lease grant 30
antkv put /demo/worker online LEASE_ID
antkv lease keepalive LEASE_ID
antkv watch /demo/worker
```

停止续期，等订阅收到删除事件，再按 Ctrl+C 停止 Watch。假设最后看到的删除修订是 12，执行 `antkv watch /demo/worker 12` 会再次收到这个事件。客户端完整处理修订 12 之后，应从修订 13 开始续订。

## 实验六　重启与历史压缩

先在终端 A 输入 `quit`，再使用原命令和原目录启动。查看 `antkv list /demo/`，确认重启保留了已提交的键。下面的命令会让这个实验集群丢弃修订 1 和 2 的查询历史。

```sh
antkv compact 2
antkv get /demo/color 1
antkv watch /demo/ 2
antkv get /demo/color
```

**预期**　两个旧修订请求都返回 410。即使颜色在修订 2 之后一直没有变化，最新查询仍能读到 `blue`，因为压缩保留了当时的存活键。`compact` 不会主动缩小 bbolt 文件。

## 独立进程

先关闭 demo，随后在三个不同的终端各运行一条命令。三条命令中的 `-peers` 和 `-cluster` 必须完全一致。节点 ID、监听地址和数据目录各自独立。

```sh
antkv serve -id 1 -cluster lab -peers "1=127.0.0.1:7411,2=127.0.0.1:7412,3=127.0.0.1:7413" -dir antkv-data/n1 -snapshot-every 4
antkv serve -id 2 -cluster lab -peers "1=127.0.0.1:7411,2=127.0.0.1:7412,3=127.0.0.1:7413" -dir antkv-data/n2 -snapshot-every 4
antkv serve -id 3 -cluster lab -peers "1=127.0.0.1:7411,2=127.0.0.1:7412,3=127.0.0.1:7413" -dir antkv-data/n3 -snapshot-every 4
```

停止任一进程，再用原命令恢复。跨机器演示时，在**隔离的可信网络**上把回环地址换成各机器能互相访问、各自能绑定的固定主机地址。所有成员都必须使用同一份新地址表和新的实验目录。不要混用独立进程与 demo 的目录。

### 两套内核的独立进程故障记录

在 Windows 上分别用 `-raft antkv` 和 `-raft etcd` 启动三个独立 `serve` 进程，使用各自的新目录，快照间隔为 4。先写 `/crash=before`，得到成功后强制终止 Leader 1。两次实验中都是节点 3 接任，读到 `before` 并继续确认 8 次更新。节点 1 用原目录重启后，两次实验均观察到下列位置。

| 节点 | 角色 | term | commit | applied | snapshot | revision |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Follower | 3 | 12 | 12 | 9 | 9 |
| 2 | Follower | 3 | 12 | 12 | 9 | 9 |
| 3 | Leader | 3 | 12 | 12 | 9 | 9 |

随后同时强制停止三个进程，再使用原目录重启。默认读返回 `after-8`，修订为 9。选举次序与具体索引可能因调度变化。复现实验时，应检查已经确认的值、修订和副本收敛情况，无需追求相同的 Leader 编号。
