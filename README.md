# ZooKeeper Session Watch Authority Validator

零第三方依赖的 Node.js 确定性校验器，用进程内状态机复现 ZooKeeper leader 切换期间的会话重连、会话过期、临时节点清理、一次性 watch 延迟触发、快照回放和跨 namespace 事件串扰。仓库同时提供安全权威引擎、无围栏朴素故障对照、12 项不变量检查、12,000 次确定性普通请求、硬内存上限统计和 JSON 验收报告。

这不是完整的 ZooKeeper 网络协议实现，而是可重复运行的权威语义回归基线：`src/safe-engine.js` 实现会话墓碑、连接 CAS、zxid/节点代次围栏、幂等临时节点清理、watch 注册状态匹配和 namespace 精确路由；`src/naive-engine.js` 按缺少这些约束的常见错误写法复现事故。

## 一分钟运行

```bash
npm test
bash run_checks.sh
node validate.js demo
node validate.js acceptance --quick --output artifacts/acceptance-quick.json
node validate.js validate examples/leader-failover.json --strict
```

当前环境为 Node.js `v24.16.0`。最近一次完整 `bash run_checks.sh` 的结果是 19/19 测试通过、12/12 安全不变量通过；完整负载 12,000 个普通请求成功率为 100%，leader 锁移交耗时 500 ms，朴素负对照复现 8 类故障。报告写入 `artifacts/zookeeper-authority-acceptance.json`，快速报告写入 `artifacts/acceptance-quick.json`，检查日志写入 `artifacts/run-checks.log`。

## 题面约束与拦截机制

| 题面场景 | 安全引擎规则 | 关键位置 |
| --- | --- | --- |
| 旧客户端恢复后用过期 session 继续创建同名临时节点 | 会话过期时写入持久墓碑；重连、创建和 follower 请求都先检查 `session.state` 与墓碑 | `AuthorityZkEngine.connect()`、`authorize()`、`createNodeInternal()` |
| 新客户端已经取得 `/ns-a/leader-lock` | 锁是绑定当前 active session/connection 的 ephemeral node；旧代次创建返回 `SESSION_EXPIRED`，同名新锁只允许一个当前 owner | `createNodeInternal()`、`handover` |
| Follower 应用旧快照后重新激活过期会话 | 快照回放逐条经过过期墓碑、清理台账和当前节点屏障；过期 session/ephemeral/watch 全部阻止恢复 | `applySnapshot()` |
| 临时节点被重复清理或延迟清理再次删除新锁 | 清理键为 `cleanup:<session>:<path>`，旧节点代次只记录一次 receipt；重复命令幂等返回，不会删除 generation 2 的新锁 | `expireSession()`、`cleanupEphemeral()`、`cleanupLedger` |
| 延迟 watch 按旧 znode 版本触发 | watch 绑定注册时的 `nodeGeneration`、`version`、`registeredZxid` 和节点存在状态；事件必须从同一注册状态转换 | `registerWatchInternal()`、`evaluateWatch()`、`deliverWatch()` |
| 一次性 watch 被重复通知 | 成功投递后立即删除 active watch 并记录 delivery；迟到的同一 `watchId` 通知命中已投递记录并阻断 | `dispatchWatchNotificationInternal()`、`deliveredWatchEvents` |
| 另一个 namespace 的同名路径收到错误事件 | watch 的 `namespace + path` 是精确键；事件路径或 namespace 不一致直接返回 `CROSS_NAMESPACE_WATCH` | `evaluateWatch()`、`namespaceOf()` |
| Leader 锁移交必须在 3 秒内完成 | 从 `leader_failure.at=1500` 到新锁提交 `at=2000` 计算 `durationMs=500`，门禁 `3000` ms | `handleLeaderFailure()`、`createNodeInternal()`、`LOCK-01` |
| 正常请求成功率不低于 99.9% | 对两个 namespace 的 4 个有效 actor 运行 12,000 个确定性读写；全部成功，报告计算 `successRate` 和延迟分位 | `src/performance.js`、`SLO-01`、`RUN-01` |
| session、watch、临时节点、等待请求内存有硬上限 | 所有主要状态使用 `BoundedMap`，同时限制条目数和 JSON 记账字节；超限抛出 `CAPACITY_EXCEEDED` | `src/bounded.js`、`src/config.js`、`MEM-01` |
| 未受影响 namespace 保持读写 | `/ns-b/leader-lock`、`/ns-b/health/state` 和 `/ns-a/other/state` 在切换后继续更新；负载按 namespace 分别统计 | `src/scenario.js`、`NS-01` |

## 确定性时间线

剧本使用虚拟毫秒，不依赖真实定时器或网络：

- `t=400..800`：健康客户端写入 `/ns-b/health/state`；`namespace-b-owner` 创建 `/ns-b/leader-lock`；`other-client` 创建 `/ns-a/other/state`；`old-client` 创建 `/ns-a/leader-lock`（node generation 1）。
- `t=900..1250`：`watch-client` 注册 `watch-b-init`、`watch-a-old`、`watch-a-delete` 和 `watch-b-current`，分别绑定注册时的节点代次与版本；两次正常数据变更触发对应一次性投递。
- `t=1500`：`leader-1` 故障/分区，移交计时开始，旧连接标记为 `dead`。
- `t=1700`：`follower-2` 当选 epoch 2 leader，zxid 高位代次切换；`sess-other` 使用新连接合法重连。
- `t=1800`：`sess-old` 过期，提交 `zxid=0x200000002`，旧锁 generation 1 被清理一次，并向 `watch-a-delete` 投递 `NodeDeleted`。
- `t=1900`：来自 `/ns-a/leader-lock` 的跨 namespace 延迟事件试图投递给 `/ns-b/leader-lock` 上的 `watch-b-current`，被精确路径校验阻断；该 watch 仍保持有效。
- `t=1950..2000`：`new-client` 建立 `sess-new/conn-new-1`，创建 `/ns-a/leader-lock` generation 2，移交耗时 500 ms。
- `t=2050`：`/ns-b/leader-lock` 正常更新，`watch-b-current` 收到与注册版本 `v1 -> v2` 匹配的事件。
- `t=2100..2150`：旧客户端用过期 `sess-old` 重连、创建锁、经 follower 发起延迟创建，三次均返回 `SESSION_EXPIRED`。
- `t=2200`：延迟快照包含 `sess-old` 和旧锁 generation 1；快照屏障阻止会话和临时节点复活。
- `t=2250..2350`：旧数据事件和旧删除事件重复投递到已消费 watch，被 `WATCH_ALREADY_FIRED` 阻断。
- `t=2280..2300`：`watch-a-new` 绑定新锁 generation 2/version 0；携带 generation 1/version 0 的旧事件被 `WATCH_STATE_VERSION_MISMATCH` 阻断，watch 保持有效。
- `t=2450`：旧 session 的延迟清理命令命中清理台账，幂等返回，不触碰 generation 2 新锁。
- `t=2500..2750`：新 owner 更新 A 锁并触发 `watch-a-new`；B namespace 健康写和 A namespace 其他路径写继续成功。
- 剧本后运行 2,000（quick）或 12,000（full）个混合读写请求。

同一事件序列也发送给 `NaiveZkEngine`。负对照稳定观察到全部 8 类故障：过期会话重连接受、过期创建覆盖 leader 锁、快照复活会话、旧版本 watch 投递、跨 namespace watch 投递、临时节点重复清理、一次性 watch 多次投递和旧 follower 请求绕过权威。

## 不变量检查

`src/verify.js` 输出 12 个检查：

- `RUN-01`：无内部错误，普通负载达到成功率门禁。
- `AUTH-01`：活动 session、ephemeral node、watch 与唯一有效连接绑定。
- `SESSION-01`：过期会话不能通过重连、创建、follower 或快照复活。
- `LOCK-01`：leader 锁移交在 3 秒内完成且 owner 唯一。
- `EPH-01`：旧临时节点代次只清理一次，新代次不受延迟清理影响。
- `WATCH-01`：5 个预期 watch 各投递一次，事件类型、路径、zxid、node generation 和版本全部匹配。
- `WATCH-02`：跨 namespace、旧版本和重复延迟通知均被阻断。
- `NS-01`：两个 namespace 的路径和负载桶均成功。
- `SLO-01`：成功率 ≥ `0.999`，移交 ≤ `3000 ms`。
- `MEM-01`：所有有界容器峰值不超过条目和字节上限。
- `ZXID-01`：已接受节点写入的 zxid/版本单调。
- `FOLLOWER-01`：旧 follower 写被拒，正常 follower 转发成功。

## 内存上限

默认限制位于 `src/config.js`；`BoundedMap` 在新键或替换导致条目/字节越界时立即抛错，`BoundedRing` 仅用于可淘汰审计/延迟样本并始终保持在天花板内。

| 结构 | 条目上限 | 字节上限 |
| --- | ---: | ---: |
| `sessions` | 64 | 512 KiB |
| `connections` | 128 | 1 MiB |
| `ephemeralNodes` | 256 | 1 MiB |
| `persistentNodes` | 256 | 1 MiB |
| `watches` | 512 | 2 MiB |
| `pendingRequests` | 1024 | 4 MiB |
| `cleanupLedger` | 1024 | 2 MiB |
| `sessionTombstones` | 256 | 512 KiB |
| `auditEvents` ring | 2000 | 2 MiB |
| `deliveredWatchEvents` ring | 2000 | 1 MiB |
| `latencySamples` ring | 20000 | 4 MiB |

字节按 `JSON.stringify({ key, value })` 的 UTF-8 长度记账；测试会把 session/pending 上限调到 1，确认超限在写入点抛出而不是静默增长。

## 作为库使用

```js
import { runCampaign } from "./src/scenario.js";
import { verifySafeCampaign, verifyNegativeControl } from "./src/verify.js";
import { runNormalLoad } from "./src/performance.js";

const campaign = runCampaign({ quick: false });
console.log(campaign.pass, campaign.checks.every((check) => check.pass));
console.log(campaign.load.successRate, campaign.safe.handover.durationMs);

const engine = campaign.safe;
engine.processEvent({
  type: "register_watch",
  at: 5000,
  watchId: "custom-watch",
  path: "/ns-a/leader-lock",
  kind: "data",
  sessionId: "sess-new",
  connectionId: "conn-new-1"
});
```

也可以回放自定义 JSON/JSONL 事件脚本：

```bash
node validate.js validate examples/leader-failover.json --strict --load-count 500
```

事件类型包括 `cluster_start`、`leader_failure`、`elect_leader`、`connect`、`reconnect`、`expire_session`、`cleanup_ephemeral`、`register_watch`、`watch_notification`、`create_node`、`set_data`、`get_data`、`apply_snapshot` 和 `follower_request`。

## 目录

- `src/config.js`：SLO、namespace、路径和内存上限。
- `src/bounded.js`：有界 Map/Ring 与字节记账。
- `src/identity.js`：zxid 编码、路径/namespace 校验、确定性随机和百分位。
- `src/errors.js`：权威错误和容量错误。
- `src/safe-engine.js`：安全集群权威状态机。
- `src/naive-engine.js`：无围栏负对照状态机。
- `src/performance.js`：确定性普通负载和延迟统计。
- `src/scenario.js`：37 个核心事件和完整剧本编排。
- `src/verify.js`：12 项不变量与负对照验收。
- `src/acceptance.js`：JSON 报告编排。
- `src/loader.js`：JSON/JSONL 事件回放。
- `validate.js`：`demo`、`acceptance`、`validate` CLI。
- `test/`：19 个 Node 内置测试。
- `examples/leader-failover.json`：可严格回放的有序核心事件。
- `run_checks.sh`：语法、测试、示例、quick/full 报告和门禁检查。

## 生产映射

本仓库验证的是必须在真实 ZooKeeper 或兼容协调系统中落地的权威规则：会话过期要形成持久屏障，快照/日志回放必须经过会话与临时节点墓碑过滤；临时节点清理需要按 `(session, path, incarnation)` 幂等；watch 应绑定注册时的 data version/node generation 和会话连接代次；事件分发使用完整路径和 namespace，而不是 basename 后缀匹配；leader 切换预算和请求成功率应通过真实混沌网络、JVM/进程指标和端到端压测复测。
