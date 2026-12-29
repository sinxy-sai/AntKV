# 命令行与 HTTP API

[首页](../README.md) · [操作实验](lab.md) · [架构对照](architecture.md)

所有成员接受客户端请求，默认地址为 `127.0.0.1:7411`。在动词之前指定 `-addr HOST:PORT`。命令示例中的 `antkv` 是可执行文件名。客户端只请求指定地址，目标进程不可用时请切换入口。

## 命令对照

| 命令 | HTTP 方法与路径 | 请求体或说明 |
| --- | --- | --- |
| `status` | `GET /v1/status` | 当前节点的角色和进度，无需多数派 |
| `cluster` | `GET /v1/cluster` | 并发采样所有成员，无法访问的标为 `Unreachable` |
| `put KEY VALUE [ID]` | `PUT /v1/kv?key=KEY` | `{"value":"v","lease":"ID"}`，租约字段可选 |
| `del KEY` | `DELETE /v1/kv?key=KEY` | 删除不存在的键不会推进修订号 |
| `get KEY [REV]` | `GET /v1/kv?key=KEY&revision=REV` | 缺失的键返回空数组 |
| `list [PREFIX [REV]]` | `GET /v1/kv?prefix=PREFIX&revision=REV` | 空前缀匹配全部键，按键升序 |
| `-local get KEY` | `GET /v1/kv?key=KEY&consistency=local` | 可能读到旧值，`list` 也支持 |
| `cas KEY MOD_REV VALUE` | `POST /v1/txn` | 修改修订号相等时写入，不相等时保持原值 |
| `txn` | `POST /v1/txn` | 从标准输入读取一个 JSON 对象 |
| `watch [PREFIX [FROM]]` | `GET /v1/watch?prefix=PREFIX&from=FROM` | NDJSON 流，正数起点包含指定修订 |
| `compact REV` | `POST /v1/compact` | `{"revision":12}`，放弃截至该位置的旧历史 |
| `lease grant TTL` | `POST /v1/lease/grant` | `{"ttl":30}`，范围 1 至 86400 秒 |
| `lease keepalive ID` | `POST /v1/lease/keepalive` | `{"id":"ID"}`，单次续期 |
| `lease revoke ID` | `POST /v1/lease/revoke` | `{"id":"ID"}`，撤销并删除仍与之关联的所有键 |

`GET /` 返回自带的实验台。`POST /raft` 只用于成员间传输 protobuf 二进制消息。它和 HTTP API 一样只适用于可信实验网络。

### 请求约定

- 客户端请求体使用 UTF-8 JSON 对象，最大 128 KiB。键是非空字符串，路径中的斜杠没有层级语义。URL 查询参数应按标准百分号编码，尤其要处理 `+`、`&`、`#` 和空格。
- `get` 与 `list` 默认使用 `consistency=linearizable`。修订号缺省或为 0 时读取最新值。指定正数时返回该修订的视图，响应中的 `revision` 也是该视图的修订号。
- 写入默认会替换之前的租约绑定。要保留绑定，请提供现有租约 ID。`deadline_ms` 是 Unix 毫秒数，`generation` 是防止过期提案误删续期租约的代数。
- 读取最新状态、写入、首次 Watch 的服务端等待上限为 4 秒。普通 CLI 请求的整体超时为 6 秒。CLI 不会自动重试，`watch` 持续输出到断开或 Ctrl+C。

## 一次读写

使用 curl 时，Windows PowerShell 可以显式调用 `curl.exe`。下面的结果假设初始数据库为空。

```sh
curl -X PUT 'http://127.0.0.1:7411/v1/kv?key=%2Fdemo%2Fcolor' -H 'Content-Type: application/json' -d '{"value":"orange"}'
curl 'http://127.0.0.1:7412/v1/kv?key=%2Fdemo%2Fcolor'
```

写入响应包含实际产生的事件。没有事件时省略 `events`。

```json
{"revision":1,"succeeded":true,"events":[{"type":"put","kv":{"key":"/demo/color","value":"orange","create_revision":1,"mod_revision":1,"version":1}}]}
```

另一个成员的查询响应如下。

```json
{"revision":1,"kvs":[{"key":"/demo/color","value":"orange","create_revision":1,"mod_revision":1,"version":1}]}
```

## 事务

`compare`、`success`、`failure` 三个数组合计最多 128 项。多个条件按 AND 判断，空条件视为真。每个分支内键必须唯一。类型只支持 `put` 与 `delete`。下面的事务在预期修订号仍匹配时更新颜色并删除待办标志，否则写入冲突记录。

```json
{
  "compare": [{"key": "/demo/color", "mod_revision": 1}],
  "success": [
    {"type": "put", "key": "/demo/color", "value": "blue"},
    {"type": "delete", "key": "/demo/pending"}
  ],
  "failure": [{"type": "put", "key": "/audit/conflict", "value": "color changed"}]
}
```

`succeeded` 表示条件判断结果。条件不满足也返回 200，失败分支同样可以产生事件。`mod_revision=0` 测试键不存在。`cas` 命令生成单条件、单次成功写入和空失败分支的事务。

## 订阅与续订

```sh
curl -N 'http://127.0.0.1:7411/v1/watch?prefix=%2Fdemo%2F&from=1'
```

首行声明包含在内的起始游标，之后一行对应一个有匹配事件的修订。下面展示初次写入与一次删除。

```jsonl
{"next_revision":1}
{"revision":1,"events":[{"type":"put","kv":{"key":"/demo/color","value":"orange","create_revision":1,"mod_revision":1,"version":1}}]}
{"revision":2,"events":[{"type":"delete","kv":{"key":"/demo/color","value":"","create_revision":0,"mod_revision":2,"version":0}}]}
```

删除事件是墓碑，携带键和删除修订，值为空。缺省 `from` 或传 0 从建立订阅后的新变化开始。正数起点可以大于当前修订。中断时使用最后一个完整处理的修订号加一续订。已建立的流如果赶不上压缩，会收到 `{"error":"revision compacted"}` 并结束。此时需重新获取最新列表再续订。

## 失败时怎样处理

| 状态 | 常见原因 | 客户端处理 |
| --- | --- | --- |
| 200 且 `succeeded=false` | CAS 或事务比较失败 | 检查失败分支，重新读取键的修改修订号 |
| 400 | 参数错误、超过体积限制、未来修订、无效租约或非法压缩 | 查看 `error` 字段，修改请求 |
| 410 | 指定的读取或订阅起点已经被压缩 | 重新列出前缀，从返回修订的下一条开始跟踪 |
| 503 | 尚未选主、节点停止或提案被放弃 | 查看集群状态与多数派，确认可用后再请求 |
| 504 或连接中断 | 在等待期内无法确认完成 | 写入可能已提交，先查最终状态再决定是否重试 |

## 启动参数

| 参数 | `serve` 默认值 | `demo` 默认值 |
| --- | --- | --- |
| `-raft` | `antkv`，可选 `etcd` | `antkv`，三个成员使用同一内核 |
| `-id` | `1` | 自动使用 1、2、3 |
| `-peers` | `1=127.0.0.1:7411` | 根据首端口自动生成 |
| `-cluster` | `antkv` | 固定为 `antkv-demo` |
| `-dir` | `antkv-data` | `antkv-demo`，各成员独立子目录 |
| `-snapshot-every` | 256 条应用日志 | 64 条应用日志 |
| `-port` | 由 `-peers` 决定 | 首端口 7411 |

`serve` 的固定成员表语法为 `1=HOST:PORT,2=HOST:PORT,3=HOST:PORT`。所有投票成员都应使用相同名称、地址表与内核。`-snapshot-every` 必须大于 0。重新使用数据目录时，集群名称、地址表、内核和本机 ID 必须和原先一致。

`-raft antkv` 运行自研内核，`-raft etcd` 运行 etcd 官方 Raft 库。两者都提供同一套 AntKV API。`status` 与 `cluster` 的可达成员记录包含 `"raft":"antkv"` 或 `"raft":"etcd"`。第一版的目录必须使用 `-raft etcd`。参见[双内核对照](raft-comparison.md)。
