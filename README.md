> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 高校食堂错峰推荐实验平台（`campus_canteen_ab`）

面向高校餐饮运营实验负责人的纯后端 A-B 实验分流、档口互斥治理、流量偏移（SRM）审计与排队时长/退单率 SLA 自动熔断服务。全仓仅使用 Python 3.11 标准库（零第三方依赖），内置 SQLite WAL 持久化、确定性盐值正交分桶、原子 JSON 曝光账本导出、CLI 工具与 `ThreadingHTTPServer` HTTP API。

## 架构与模块划分（有向无环 DAG）

8 个物理独立业务子包位于 `src/campus_canteen_ab/`，跨模块仅经由公开契约（`contracts.py`）与服务门面（`service.py`）通信：

- `canteen_exp_catalog`：食堂错峰实验目录、正交分层配额（最大余额法守恒分配）、SQLite WAL 存储与版本号乐观锁，以及餐段级护栏覆盖（`meal_overrides`）与整批版本原子提交。
- `salt_bucket_router`：基于盐值哈希的确定性分桶与层间正交分配，按食堂分区维护事件水位线与迟到宽容窗标记，并在分流路径直接执行餐段护栏覆盖（局部停推标记 / 餐段联动回切控制流）。
- `slot_conflict_matrix`：食堂楼栋 × 餐次 × 档口三维互斥矩阵检测、依赖图三色 DFS 环检测与上游配置摘要驱动的缓存失效。
- `traffic_skew_auditor`：卡方拟合优度 SRM 审计、数值稳定 LogSumExp/Softmax 权重校准、空桶与空正样本安全二分类评测。
- `queue_sla_monitor`：严格历史时间窗截断 + Out-of-Fold 防穿越基线拟合、排队/退单 SLA 护栏判定，以及 Z-Score/RRF + IPS 多通道去偏排序。
- `auto_kill_switch`：SRM 严重偏移、排队恶化或连续告警自动触发熔断回切基线臂，递增实验版本号并拒绝陈旧状态回写。
- `ab_exposure_ledger`：幂等写入的 SQLite WAL 曝光账本，强制绑定实验版本、互斥矩阵哈希与熔断状态，支持 `fsync + os.replace` 原子 JSON 导出。
- `guardrail_disposition`：**餐段 × 档口粒度排队证据裁定（TRAP-55）**——按仍可核实的样本量/基线/时效证据在 `LOCAL_PUSH_STOP`（局部停推，保住同餐段其他档口并校验排序/取餐倒计时依据）与 `COORDINATED_ROLLBACK`（联动回切，沿层依赖图覆盖同食堂同餐段下游）之间裁决；**批次级预期版本乐观锁（TRAP-56）**——任一受影响实验被并发调权改版本则整批拒收、零写入；**幂等处置键（TRAP-57）**——同一 `idempotency_key` 重试只生效一次并回放原回执；每个实验的前后版本与修订轨迹可查。午餐处置只写餐段覆盖，不改动共享实验晚餐的基线桶切片。

## 快速运行（纯 Python 3.11 标准库）

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. CLI 场景演示（正常午高峰 / 脏数据 / 排队恶化熔断 / SRM 偏移）

```bash
# 初始化 SQLite WAL 实验目录并检查档口互斥矩阵
PYTHONPATH=src python3 -m campus_canteen_ab.cli init
PYTHONPATH=src python3 -m campus_canteen_ab.cli audit-conflicts

# 正常午高峰错峰推荐实验与护栏巡检（预期 KEEP_RUNNING）
PYTHONPATH=src python3 -m campus_canteen_ab.cli run-scenario --input sample_data/lunch_peak_traffic.json

# 脏数据场景（乱序迟到点餐、极端 Logits +-500、空正样本与空流量分桶）
PYTHONPATH=src python3 -m campus_canteen_ab.cli --db /tmp/canteen_dirty.sqlite3 run-scenario --input sample_data/dirty_out_of_order_events.json

# 午高峰排队恶化与退单率飙升自动熔断回切基线演示
PYTHONPATH=src python3 -m campus_canteen_ab.cli --db /tmp/canteen_burst.sqlite3 run-scenario --input sample_data/queue_degradation_burst.json

# 单档口午高峰暴涨被整场均值掩盖：餐段×档口证据裁定局部停推 S2-02，
# 午餐路由带停推标记，共享实验(exp_south_lunch_eta_v1, lunch+dinner)晚餐仍 50/50
PYTHONPATH=src python3 -m campus_canteen_ab.cli --db /tmp/canteen_stall_spike.sqlite3 run-scenario --input sample_data/stall_spike_lunch_shared.json

# 查询某实验前后版本修订与护栏处置历史
PYTHONPATH=src python3 -m campus_canteen_ab.cli --db /tmp/canteen_stall_spike.sqlite3 guardrail-history --experiment-id exp_south_lunch_eta_v1
```

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m campus_canteen_ab.cli serve --host 0.0.0.0 --port 8000
```

核心端点：

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/healthz` | 服务存活状态、层数/实验数与目录摘要 |
| `GET` | `/routes` | 输出全部可用 HTTP 路由清单 |
| `GET` | `/api/experiments` | 查询实验配置、桶切片与当前版本 |
| `POST` | `/api/experiments/weights` | 带 `expected_version` 乐观锁更新实验配额与目标档口 |
| `POST` | `/api/route` | 执行校园就餐请求的正交盐值分桶并写入曝光账本 |
| `POST` | `/api/conflicts/audit` | 检查档口互斥冲突矩阵、拓扑序与缓存命中状态 |
| `POST` | `/api/srm/audit` | 执行实验 SRM 卡方检验与极端 Logits 数值稳定校准 |
| `POST` | `/api/sla/evaluate` | 按历史截断窗评估窗口排队时长与退单率 SLA 护栏 |
| `POST` | `/api/stalls/rank` | 执行多通道异构得分校准（Z-Score/RRF）与 IPS 位置去偏重排 |
| `POST` | `/api/kill-switch/evaluate` | 综合 SRM 与 SLA 结果执行自动熔断回切与版本号递增 |
| `POST` | `/api/guardrail/stall-evaluate` | 按餐段×档口评估可核实排队证据，给出局部停推/联动回切裁决（不写状态） |
| `POST` | `/api/guardrail/adjudicate` | 裁定并应用幂等处置批次（`idempotency_key` + 每实验 `expected_version`） |
| `POST` | `/api/guardrail/apply` | 应用客户端构造的处置批次；任一实验版本漂移则整批 `409 BATCH_VERSION_CONFLICT` 拒收 |
| `GET` | `/api/guardrail/actions` | 查询护栏处置流水与各实验前后版本（可按 `experiment_id`/`meal_period`/`idempotency_key` 过滤） |
| `GET` | `/api/guardrail/active` | 查询当前生效的餐段停推档口与联动回切覆盖 |
| `GET` | `/api/experiments/revisions` | 查询实验配额/熔断/餐段覆盖的前后版本修订轨迹（`?experiment_id=`） |
| `GET` | `/api/ledger/consistency` | 核验曝光账本准时/迟到守恒与熔断期零串流不变量 |
| `POST` | `/api/ledger/export` | 原子导出带 SHA-256 校验和的曝光账本 JSON 快照 |

## 容器构建与部署

镜像基于 `python:3.11-slim`，无需联网装包，默认映射宿主机 `18336` 端口至容器 `8000` 端口：

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18336/healthz
```

## 详细文档

- [docs/DEPTH.md](docs/DEPTH.md)：功能模块映射、8 项关键工程与算法陷阱登记、不变量规则。
- [docs/SPEC.md](docs/SPEC.md)：数学公式、数值容限、SQLite WAL 表结构与退化状态码契约。
