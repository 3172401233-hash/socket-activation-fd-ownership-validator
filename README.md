# Socket Activation FD Ownership Validator

面向监听端点热替换、进程滚动重启和失败回滚的**描述符代次所有权状态机与验收器**。
仓库用 Python 标准库把“启动器、旧进程组、恢复实例共享监听 FD 和 accept 队列”的竞态
压缩成可重复执行的确定性事故剧本，同时提供真实 Linux socket/`SCM_RIGHTS` 语义检查、
旧实现负对照、随机混沌战役、严格 SLO 门禁和有界内存记账。

它不是真实服务框架，也不修改内核或 systemd；它交付的是可运行的安全协议参考、回归
测试 oracle 和机器可读验收报告。生产移植要点见 [`docs/DESIGN.md`](docs/DESIGN.md)。

## 一分钟运行

要求 Python 3.10+，无第三方依赖：

```bash
python3 --version
python3 -m unittest discover -s tests -p 'test_*.py' -v

./run_checks.sh

python3 validate.py acceptance \
  --seeds 7,42,101,20261210 \
  --chaos-cases 8 \
  --connections 12000 \
  --output artifacts/listener-acceptance.json \
  --strict

python3 -m socket_activation_fd_ownership demo \
  --seed 7 --output artifacts/listener-demo-report.json
python3 -m socket_activation_fd_ownership os-lab \
  --output artifacts/listener-os-lab.json
python3 -m socket_activation_fd_ownership check-slo \
  --input examples/slo-measurement.json
```

`run_checks.sh` 会依次执行编译、28 个 `unittest`、四 seed 严格验收和真实 OS socket
实验室。最近一次完整运行日志在 `artifacts/run-checks.log`。

## 当前验收结果

最近一次 `./run_checks.sh` 在本机（Ubuntu/WSL2，Linux 6.18，Python 3.14.4）通过：

- `29/29` 个单元/集成/并发/CLI/真实 socket 测试通过。
- 四 seed 主剧情各 `25/25` 门禁通过，合计 `100/100`。
- `32` 个随机混沌案例全部通过，结构审计违规 `0`，预期陈旧句柄/越权拒绝 `459` 次。
- 旧实现负对照稳定复现题面全部病理，`legacy.passed=true`。
- 真实 Linux socket 实验室 `4/4` 检查通过。
- 验收报告指纹：`6f906528e12e438ff248ef40`；seed 7 主剧情指纹：
  `0d6861bf14bfa2ae703f5768`。

| 合同 | 阈值 | 四 seed 实测最差值 | 结果 |
| --- | ---: | ---: | --- |
| 故障/回滚恢复时间 | `<= 2000 ms` | `40 ms` 逻辑时间（fault `t=210` → recovery active `t=250`） | 通过 |
| 连接建立吞吐比 | `>= 0.85` | `0.94518`（四 seed 相同模型值） | 通过 |
| P99 延迟增幅 | `<= 10%` | 最差 `1.035259`（+3.5259%，seed 7） | 通过 |
| 审计结构违规 | `0` | `0` | 通过 |
| 已到达队列连接 | 全部接受且唯一 | seed 7：`101/101`，队列剩余 `0` | 通过 |
| 未受影响监听 | 全程可用 | `listener:billing:8444` 代次不变，回滚后继续接受 12 个连接 | 通过 |
| 内存上限 | 条目/字节双限制 | 所有 store 当前与峰值均未越界，`rejected=0` | 通过 |

这些毫秒和 RPS 来自固定种子的确定性协议开销模型，用于语义回归和发布门禁；真实压测应把
实测 JSON 交给 `check-slo`。`artifacts/listener-os-lab.json` 中的 FD/inode 是本机真实
内核结果；确定性报告中的性能数字不是 loopback 压测结果。

## 核心不变量

- **一个逻辑端点同时只有一个当前接受代次**。每个端点维护单调 `generation_id` 和
  `endpoint_current`；只有 `ACTIVE + current + 有效 AcceptLease` 的句柄能调用安全
  `accept_connection()`。
- **FD 整数不是身份**。句柄携带 `(namespace, process_id, fd, fd_epoch, socket_id,
  endpoint_id, generation_id)`。FD 号复用后 epoch/inode 身份变化，陈旧句柄解析或关闭
  当前槽位都会被拒绝。
- **切换顺序是先栅栏旧引用，再激活新代次**。旧 lease 撤销、旧 acceptor 关闭监听 FD 后，
  G2 才提交并获得 lease；因此 G2 开始接受后，G1 不能再接受、移交或关闭该端点。
- **回滚是新的恢复代次，不是复活旧 fence**。G3 使用与最后良好 G1 相同内容摘要的完整
  快照，事务性撤销 G2、关闭 G2 监听引用并成为唯一 active 代次；恢复时间受 2 秒截止时间
  检查。
- **队列连接 exactly-once 登记**。安全路径在同一把锁内 FIFO 出队并创建
  `AcceptedConnection`；若下游容量失败，连接回到队首，不会重复、静默消失或跨租户。
- **连接控制永远路由到实际 owner**。每条连接记录 `accepted_generation_id` 和
  `owner_process_id`；背压/取消进入 owner inbox，处理时再次校验归属。回滚不把 G2 活连接
  移交给 G3。
- **进程退出只释放自己的 FD 和连接租约**。`process_exit()` 不删除端点注册表或当前监听
  状态；旧子进程的 `delete_listener_state()` 调用会被安全注册表拒绝。
- **所有长期状态都有硬上限**。端点、监听 socket、FD 绑定、进程、代次、重启状态、pending
  队列、已接受连接、等待请求、控制 inbox 和诊断环均有条目数/估算字节限制。

## 事故与防护映射

| 题面故障 | 旧实现负对照 | 安全实现与测试证据 |
| --- | --- | --- |
| 旧实例收到停止信号后子进程仍从共享队列取连接 | `old_accept_after_stop=2` | `start_cutover()` 撤销 lease；`test_generation_transaction.py` 验证 fence 后 accept 抛 `STALE_GENERATION`；随后关闭旧 FD |
| FD 编号被控制通道复用，新实例误把控制 socket 当业务监听器 | `wrong_endpoint_after_fd_reuse=1`、`cross_tenant_misaccept=1` | `HandleRef` epoch + `socket_id`/endpoint 校验；`test_descriptor_fencing.py` 和真实 `os_lab` 验证 fd 3 复用时 inode 不同 |
| 陈旧句柄关闭了新代次仍使用的监听端点 | `stale_close_kills_new_listener=1` | `safe_close_handle()` 解析失败即拒绝，不触碰新槽位；测试断言复用控制 FD 仍 open |
| 旧子进程退出删除新代次监听状态 | `listener_state_deleted_by_old_child=1`、`queued_connections_dropped=2` | `process_exit()` 只释放本进程绑定；`delete_listener_state()` 拒绝；主剧情验证 G3 随后仍可 accept |
| 回滚期间新旧两代同时接受 | `rollback_dual_generation_accept=1` | `execute_rollback()` 单事务撤销 G2 lease/FD 并激活 G3；`audit()` 检查每端点恰有一个 active generation/lease |
| 取消和背压落到不同/错误进程 | `control_misrouted_to_non_owner=2` | 每连接 owner 路由 + inbox 归属校验；`test_rollback.py`、`test_connection_ownership.py` 验证 G2 控制不交给 G3 |
| 队列连接重复、丢失或切换租户 | `duplicate_queue_accept=1`、`queued_connections_dropped=2`、跨租户误接受 | FIFO 原子出队/登记、容量失败回插、endpoint tenant 固定；主剧情 `101/101` 且审计无 tenant mismatch |
| 内存状态无限增长 | 旧对照保留 `10000` 条无界记录 | `MemoryLimits` + `BoundedMap/BoundedQueue` 双上限；`test_memory_limits.py` 逐类触发 `CapacityExceeded` |
| 故障恢复超过 2 秒、性能跌破门禁 | SLO 报告显式判定 | 主剧情恢复 `40 ms`；`metrics.py` 门禁 2000ms/0.85/1.10；`test_slo.py` 锁定阈值 |
| 未受影响监听被重启波及 | 全局指针/全局队列会串扰 | `listener:billing:8444` 独立 endpoint/generation/queue；pay 回滚期间持续接受并完成流量 |

## 内存上限与 seed 7 峰值

下表是 seed 7 完整主剧情中的显式记账高水位；字节数是模型记录的递归估算成本，不是 Python
RSS。默认预算均可通过 `MemoryLimits(...)` 调整。

| 容器 | 峰值条目 | 条目上限 | 峰值字节 | 字节上限 |
| --- | ---: | ---: | ---: | ---: |
| `listener_endpoints` | 2 | 64 | 716 | 1 MiB |
| `listener_sockets` | 3 | 512 | 1,067 | 4 MiB |
| `descriptor_bindings` | 8 | 512 | 4,885 | 4 MiB |
| `processes` | 8 | 256 | 4,824 | 1 MiB |
| `generations` | 4 | 512 | 5,422 | 8 MiB |
| `restart_states` | 4 | 256 | 2,982 | 8 MiB |
| `accepted_connections` | 101 | 100,000 | 88,559 | 64 MiB |
| `waiting_requests` | 60 | 100,000 | 34,256 | 64 MiB |
| `pending_accept:payments` | 16 | 4,096 | 6,176 | 16 MiB |
| `pending_accept:billing` | 1 | 4,096 | 390 | 16 MiB |
| `control_events` ring | 11 | 65,536 | 6,251 | 16 MiB |
| `event_log` ring | 416 | 32,768 | 781,099 | 8 MiB |
| `security_findings` ring | 14 | 10,000 | 18,669 | 4 MiB |

协议 Map/Queue 超限时 fail-closed；诊断 Ring 写满后淘汰最旧事件并累计 `evicted`。

## 故障剧本时间线（seed 7）

| 逻辑时间 | 事件 | 安全行为 |
| ---: | --- | --- |
| `0 ms` | 注册 payments 与 billing 端点；G1 启动两个 pay acceptor；billing 独立启动 | 建立稳定 endpoint、canonical socket、FD epoch 和 accept lease |
| `10–95 ms` | pay 32 个基线连接、billing 24 个基线连接 | 全部 FIFO 接受、创建请求并完成 |
| `100 ms` | 准备 G2 和两个新 acceptor | 新 FD 引用已打开但无 lease；G1 继续服务 |
| `132–139 ms` | G1 两个活连接进入背压/控制 | 背压由 `proc-pay-old-acceptor-1` 处理 |
| `140–155 ms` | 16 个连接进入共享 accept 队列 | 队列保持 FIFO，等待新代次 |
| `142 ms` | 开始 cutover，撤销 G1 lease 并发送 fence | 旧 acceptor 随后 accept 被拒 |
| `145 ms` | 关闭 G1 所有监听 FD | FD 7 在旧进程被控制 socket 复用；陈旧 epoch 句柄被拒 |
| `150 ms` | G2 原子提交并获得 lease | 唯一 current active generation |
| `151 ms` | G2 接受全部 16 个积压连接 | 连接 owner 为 G2，租户仍为 `tenant-a` |
| `178–181 ms` | G1 活连接取消 | 由 G1 实际 owner inbox 处理 |
| `204–209 ms` | G2 两个活连接产生背压/取消 | 控制事件进入 G2 进程邮箱 |
| `210 ms` | G2 readiness 失败 | 保留 G1 最后良好快照 |
| `210–250 ms` | 准备并执行 G3 回滚 | G3 快照摘要等于 G1；G2 lease/FD 被撤销；恢复耗时 `40 ms` |
| `225–252 ms` | 回滚队列 12 个连接 | G3 成为唯一接受者并全部接受 |
| `255–260 ms` | 尝试把 G2 连接控制发给 G3 | `OWNER_MISMATCH`；G2 owner 自己处理背压/取消 |
| `270–281 ms` | G2 worker 异常退出；G1 旧进程被回收；旧清理尝试删状态 | 活跃连接显式标记 `OWNER_LOST`；端点和 G3 监听状态不受影响；G3 继续接受新连接 |
| `290–310 ms` | billing 回滚后新增 12 连接 | 未受影响租户/监听持续可用 |
| `1000 ms` | 排空所有 inbox 和连接 | `audit()` 返回 `[]` |

## 编程接口

```python
from socket_activation_fd_ownership import (
    ListenerOwnershipCoordinator,
    MemoryLimits,
    run_canonical_incident,
    run_chaos_campaign,
    run_legacy_incident,
)

coordinator = ListenerOwnershipCoordinator(MemoryLimits(accepted_connections=10_000))
coordinator.register_endpoint("listener:payments:8443", "payments", "tenant-a", at_ms=0)
generation = coordinator.bootstrap_initial_generation(
    "listener:payments:8443", ["acceptor-1", "acceptor-2"], at_ms=0
)

binding = coordinator.bindings[generation.listener_handle_ids[0]]
coordinator.arrive_connection("listener:payments:8443", connection_id="conn-1", at_ms=1)
connection = coordinator.accept_connection(binding.as_handle(), at_ms=2)
coordinator.open_request(connection.connection_id, at_ms=3)
coordinator.apply_backpressure(connection.connection_id, at_ms=4)
coordinator.process_inbox(connection.owner_process_id, at_ms=5)

report = run_canonical_incident(seed=7)
assert report["passed"]
assert coordinator.audit() == []
print(run_chaos_campaign(seeds=(7,), cases_per_seed=4)["passed"])
print(run_legacy_incident()["passed"])
```

## 模块结构

- `socket_activation_fd_ownership/errors.py`：稳定错误码和异常层级。
- `socket_activation_fd_ownership/bounded.py`：`MemoryLimits`、`BoundedMap`、
  `BoundedQueue`、`BoundedRing`、递归字节估算和高水位统计。
- `socket_activation_fd_ownership/models.py`：端点、快照、socket、HandleRef、绑定、代次、
  pending/accepted 连接、请求、控制事件、重启状态和审计记录。
- `socket_activation_fd_ownership/coordinator.py`：线性化状态机、FD epoch CAS、
  cutover/abort/rollback 事务、accept 队列、owner 路由、进程退出和审计。
- `socket_activation_fd_ownership/legacy.py`：故意保留裸 FD、指针回滚和无界状态的负对照。
- `socket_activation_fd_ownership/metrics.py`：百分位、确定性 SLO 模型、外部测量门禁和指纹。
- `socket_activation_fd_ownership/scenario.py`：seed 7 主剧本、随机混沌战役、多 seed 验收
  和 JSON 报告。
- `socket_activation_fd_ownership/os_lab.py`：真实 Linux socket FD 复用、共享 accept 队列、
  dup 引用和 `SCM_RIGHTS` 检查。
- `socket_activation_fd_ownership/cli.py`、`__main__.py`、根 `validate.py`：命令行入口。
- `tests/`：29 个 `unittest`，覆盖容量、FD 栅栏、事务、回滚、连接所有权、并发 accept、
  场景、SLO、CLI 和真实内核语义。
- `docs/DESIGN.md`：完整协议时序、不变量和真实生产系统映射。
- `artifacts/`：验收 JSON、演示报告、SLO 报告、OS lab 结果和检查日志。

## 真实部署应该怎么做

1. 由 supervisor/launcher 创建并持有规范监听 socket，服务代次只获得带身份的 dup/`SCM_RIGHTS`
   引用；不要把裸 FD 数字或“fd=7”持久化到重启状态。
2. 句柄和控制消息携带稳定 endpoint UUID、generation token、socket `st_dev/st_ino` 和
   本地 FD epoch；所有 close/accept/cleanup 做身份 CAS。
3. 采用“先撤 lease 和关闭旧监听引用，再提交新代次 lease”的顺序；旧进程组只 drain 已接受
   连接，不再调用业务 accept。
4. 回滚提交一个新的恢复代次和最后良好配置快照，而不是把旧当前指针改回去；每端点始终只有
   一个 active acceptor lease。
5. 连接表以稳定 connection ID 为主键，FD/五元组只作索引；取消和背压按 owner PID/代次
   路由；worker 崩溃必须显式终结或通过受控 FD 交接，不能让旧清理删除新注册表。
6. 对 backlog、连接数、等待请求、重启状态、FD 和事件环设置硬上限；容量压力转换为背压或
   明确失败。
7. 用真实故障注入测量恢复时间、连接建立 RPS、P99、FD/内存峰值，并以本仓库的
   2000 ms / 85% / 110% 门禁作为发布红线。

## 边界

本仓库验证可移植的状态机和验收方法，不声称已经在真实生产进程组、systemd socket activation、
内核 `SO_REUSEPORT` 或 eBPF/sockmap 中完成部署。`os_lab` 已验证当前 Linux 内核的基础
socket/FD 语义；真实滚动升级还需补充进程信号、cgroup、systemd、网络压测和长连接 drain 策略。
