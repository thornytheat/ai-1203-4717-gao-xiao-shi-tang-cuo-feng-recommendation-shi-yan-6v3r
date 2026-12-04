# 技术规格说明 · 高校食堂错峰推荐实验平台

## 1. 业务域与核心实体契约

本系统服务高校食堂午晚高峰错峰推荐 A-B 实验，核心实体定义位于各子包的 `contracts.py`：

- `ExperimentLayerConfig`：正交实验层定义，包含 `layer_id`、确定性哈希盐 `salt`、总桶数 `total_buckets`（默认 `10000`）和互斥域标识 `mutex_group`。
- `CanteenExperiment`：食堂实验配置，绑定 `canteen_id`、`meal_periods`、`target_stalls`、`control_arm`、连续桶切片 `bucket_slices`、状态枚举 `ExperimentStatus` 与单调递增整数 `version`。
- `DiningRequest` / `BucketAssignment`：校园就餐请求与分桶分配回执，显式携带 `bucket_id`、`experiment_version`、`is_fallback`、`is_late`、`lateness_sec`、`watermark_ts`、`routing_status` 与 `reason_code`。
- `MatrixAuditReport`：档口互斥审计报告，包含 `matrix_hash`、`hard_conflicts`、`orthogonal_overlaps`、`topological_order` 与缓存元信息 `CacheMetadata`。
- `SrmAuditResult` / `StableSoftmaxResult` / `BinaryEvalReport`：流量偏移统计、极值稳定概率校准与二分类安全指标报告。
- `SlaGuardrailResult` / `DebiasedRankItem`：窗口排队时长与退单率 SLA 护栏评估结论、历史防穿越基线及多通道 IPS 去偏排序项。
- `KillSwitchDecision` / `ExposureLedgerEntry` / `AtomicExportReceipt`：自动熔断裁决、曝光账本记录与原子导出回执。

## 2. 数学公式与数值容限

### 2.1 最大余额法分桶守恒（TRAP-24）

给定非负权重 $w_1, \dots, w_k$（$\sum w_i > 0$）与总桶数 $B \in \mathbb{Z}^+$：

$$q_i = \frac{w_i}{\sum_j w_j} \cdot B, \quad c_i^{(0)} = \lfloor q_i \rfloor, \quad r_i = q_i - c_i^{(0)}$$

余量 $R = B - \sum_i c_i^{(0)}$ 按 $(r_i\text{ 降序}, \text{arm\_name 升序})$ 逐一分配 $+1$，最终切片 $[s_i, e_i)$ 严格满足 $\sum_i c_i = B$ 且连续无空隙。

### 2.2 数值稳定 LogSumExp 与 Softmax（TRAP-31）

设 $m = \max_i z_i$：

$$\operatorname{LSE}(z) = m + \ln\left(\sum_{i=1}^k \exp(z_i - m)\right), \quad p_i = \exp(z_i - \operatorname{LSE}(z))$$

数值容限：在 $z_i \in [-500, 500]$ 范围内，相对 60 位精度参考解满足 $|\Delta \operatorname{LSE}| < 10^{-6}$ 且 $\max_i |\Delta p_i| < 10^{-6}$，$\left|\sum p_i - 1\right| < 10^{-9}$。

### 2.3 卡方 SRM 拟合优度检验与退化状态码（TRAP-43）

设活跃臂期望占比 $e_i = c_i / B$，总观测数 $N = \sum_i o_i$，期望计数 $E_i = N e_i$：

$$\chi^2 = \sum_{i=1}^k \frac{(o_i - E_i)^2}{E_i}, \quad \text{df} = k - 1, \quad p = Q\left(\frac{\text{df}}{2}, \frac{\chi^2}{2}\right)$$

正则上不完全伽马函数 $Q(a, x)$ 由纯标准库级数展开（$x < a + 1$）与 Lentz 连分式（$x \ge a + 1$）求解，收敛容限 $\varepsilon = 10^{-13}$。

退化与健康状态码表：

| 模块 | 状态码 | 触发条件 |
|---|---|---|
| SRM 审计 | `EMPTY_TRAFFIC` | 所有活跃臂观测总流量为 `0` |
| SRM 审计 | `EMPTY_BUCKET` | 样本达标且存在期望占比 `> 0` 但观测为 `0` 的实验臂 |
| SRM 审计 | `INSUFFICIENT_SAMPLE` | 观测总流量低于 `min_total_samples`（默认 `100`） |
| SRM 审计 | `SRM_CRITICAL` | `p_value < 0.001` 且最大相对偏移 `>= 8.0%` |
| SRM 审计 | `SRM_WARNING` | `p_value < 0.01`（未达严重阈值） |
| SRM 审计 | `HEALTHY` | 通过卡方一致性检验 |
| 二分类评测 | `EMPTY_DATASET` | 输入样本数为 `0`，所有比率返回 `None` |
| 二分类评测 | `EMPTY_POSITIVES` | 样本全负（正样本数为 `0`），`pr_auc`/`f1_positive` 返回 `None` 且记录空集计数 `1` |
| 二分类评测 | `EMPTY_NEGATIVES` | 样本全正，`macro_f1` 退化为正类 F1 |

### 2.4 防穿越历史基线与多通道 IPS 去偏（TRAP-42 / TRAP-50）

- 历史拟合集严格限定 $\mathcal{H} = \{e \mid e.\text{event\_ts} < \text{cutoff\_ts}\}$；评估窗 $\mathcal{E} = \{e \mid e.\text{event\_ts} \ge \text{cutoff\_ts}\}$ 不得参与基线均值、标准差、P90 或 K-Fold Out-of-Fold 均值拟合。
- 多通道融合：排队惩罚（取负）、菜品偏好、出餐吞吐三通道分别经 Z-Score 标准化或降序秩 RRF 融合，单通道正缩放不改变排序。
- IPS 逆倾向加权：对于展示位 $p$ 对应倾向分 $\pi(p) \in [0.05, 1.0]$，权重 $w_{\text{ips}} = \min(w_{\text{clip}}, 1 / \pi(p))$，综合去偏得分：

$$S_{\text{final}} = S_{\text{calibrated}} + 0.35 \cdot \ln\bigl(1 + \text{click\_rate} \cdot w_{\text{ips}}\bigr)$$

## 3. SQLite WAL 持久化与乐观锁状态机（TRAP-26）

所有持久化连接启用 `PRAGMA journal_mode=WAL` 与 `PRAGMA synchronous=NORMAL`，核心数据表：

1. `experiment_layers`：正交分层盐值、总桶数与互斥域。
2. `canteen_experiments`：实验配置、桶切片 JSON、状态与 `version` 乐观锁列。
3. `experiment_revisions`：每次配额变更、熔断回切、人工恢复的版本修订轨迹。
4. `layer_dependencies`：层间依赖有向边，供三色 DFS 环检测使用。
5. `kill_switch_events` / `kill_switch_warning_streak`：熔断动作日志、连续告警计数与陈旧写入拦截记录。
6. `ab_exposure_ledger`：以 `exposure_id = sha256(request_id::layer_id::experiment_id::vN)[:24]` 为主键的幂等曝光账本，绑定 `experiment_version`、`conflict_matrix_hash`、`kill_switch_state` 与迟到标记。

## 4. 水位线与缓存失效规则（TRAP-13 / TRAP-54）

- 路由水位线按 `canteen_id` 独立维护：`event_ts >= watermark_ts` 推进水位线并记 `ON_TIME`；`0 < watermark_ts - event_ts <= allowed_lateness_sec` 正常分流并显式标注 `is_late=True`、`LATE_ACCEPTED`；超窗事件计入 `LATE_DROPPED` 审计队列。
- 互斥矩阵缓存键：`sha256({code_version, catalog_digest, rule_digest, upstream_digest})`；上游实验档口、权重、状态、独占规则或依赖边发生任一变更，均触发缓存失效并重新计算 `matrix_hash`。

## 5. 餐段 × 档口护栏处置（TRAP-55 / TRAP-56 / TRAP-57）

### 5.1 档口证据与裁决

- 遥测事件 `QueueTelemetryEvent` 新增可选 `meal_period`；餐段评估先按 `(experiment_id, meal_period)` 选事件（未打标事件在提供 `meal_time_windows` 时按时间窗归属，否则视为调用方已预过滤）。
- 每个 `(meal_period, stall_id)` 产出 `StallQueueEvidence`：评估窗样本数、历史基线样本数、`avg/p90/cancel_rate`、相对本档口历史基线的 `wait_residual_sec` 与 `cancel_delta`、硬/软触发原因、`verifiable` 门禁、原始 `event_ids` 与 `evidence_sha256`。
- **可核实门禁**（`GuardrailDispositionPolicy`，默认）：评估样本 `>= min_stall_eval_events=3`、历史基线样本 `>= min_stall_history_events=3`、评估事件跨度 `<= evidence_max_span_sec=3600`。仅通过门禁的硬违约证据可支撑精确的局部停推；有极端信号但证据不可核实的档口按“无法圈定爆炸半径”升级联动回切。
- 硬阈值复用 `GuardrailThresholds`：基线等待残差 `>= max_avg_wait_delta_sec=90`、`p90 >= max_p90_wait_sec=720`、退单率相对基线增量 `>= max_cancel_rate_delta=0.035`、绝对退单率 `>= max_absolute_cancel_rate=0.12`。
- 裁决码：
  - `LOCAL_PUSH_STOP`（局部停推）：违约且可核实的目标档口数占比 `< coordinated_breach_ratio=0.5`、数量 `<= max_local_stop_stalls=2`，且停推之后仍有 `>= min_remaining_ranking_stalls=2` 个可核实未违约档口作为排序/取餐倒计时依据；处置按 `(experiment_id, meal_period, stall_id)` 落为餐段覆盖。
  - `COORDINATED_ROLLBACK`（联动回切）：任一条件成立——存在不可核实违约信号、违约档口占比/数量超阈、停推后排序依据不足、或 SRM 硬状态（`SRM_CRITICAL`/`EMPTY_BUCKET`）。主实验写餐段 `control_only` 覆盖，并沿 `layer_dependencies` 下游闭包把**同食堂、同餐段、ACTIVE** 的下游实验（如 `layer_stagger_rank → layer_pickup_eta` 的取餐倒计时层）纳入同一批次联动回切。
  - `NO_ACTION`：无硬违约（仅告警或健康）。

### 5.2 餐段作用域与晚餐隔离

- `canteen_experiments` 新增 `meal_overrides_json`（旧库启动时 `ALTER TABLE` 补列，默认 `'{}'`），结构为 `{meal_period: MealSplitOverride{control_only, blocked_stalls[], action_key, updated_at}}`。
- 路由 `SaltBucketRouter._assign_single_experiment` 在全局 `KILLED_FALLBACK_CONTROL` 之后读取 `experiment.meal_overrides[request.meal_period]`：
  - `control_only=true`：该餐段所有请求命中 `control_arm`，`is_fallback=True`，`reason_code=GUARDRAIL_MEAL_COORDINATED_ROLLBACK`，`guardrail_action=COORDINATED_ROLLBACK`；
  - `blocked_stalls` 命中请求候选档口：正常按盐值桶分臂，回执带 `guardrail_action=LOCAL_PUSH_STOP`、`guardrail_blocked_stalls` 与 `reason_code=GUARDRAIL_LOCAL_PUSH_STOP_ENFORCED`。
- 覆盖只作用于指定餐段，**不重写 `bucket_slices`**：共享实验（如 `exp_south_lunch_eta_v1` 覆盖 lunch+dinner）的晚餐请求仍按基线 5000/5000 切片分桶，臂分布不变；晚餐无覆盖时 `guardrail_action` 为空、`reason_code=BUCKET_MATCH`。
- 账本把 `GUARDRAIL_MEAL_COORDINATED_ROLLBACK` 与 `KILL_SWITCH_CONTROL_FALLBACK` 一样绑定 `kill_switch_state=KILLED_FALLBACK_CONTROL`，纳入“熔断/回切零串流”一致性校验。

### 5.3 整批乐观锁、幂等与版本可查（TRAP-56 / TRAP-57）

- 处置批次 `DispositionBatchRequest` 携带 `idempotency_key`（缺省时由规范化请求内容派生 `gr_<sha256前24位>`）与每个 item 的 `expected_version`（也支持顶层 `expected_versions` 映射）。
- `CanteenExperimentCatalog.apply_meal_overrides_batch` 在单个 `BEGIN IMMEDIATE` 事务内校验全部受影响实验版本：任一不匹配即抛 `BatchStaleVersionError`（含全部 `VersionConflictDetail`）并回滚，**整批零写入**；全部匹配时逐个更新 `meal_overrides_json`、`version = expected_version + 1` 并写 `experiment_revisions`（reason 以 `guardrail_LOCAL_PUSH_STOP` / `guardrail_COORDINATED_ROLLBACK` 开头，payload 含餐段、档口、`action_key` 与覆盖快照）。
- `guardrail_disposition_batches`（`idempotency_key` 主键，存请求/回执 JSON 与 `replay_count`）与 `guardrail_actions`（每个 item 一行，`action_key` 唯一，存 `expected/before/after_versions`、证据摘要、状态）。同键重试直接回放原回执并标记 `replayed=True`，不再调用目录写；被拒收的键重试会确定性地再次抛出 `BatchVersionConflictError`。
- HTTP 契约：`POST /api/guardrail/stall-evaluate`（只评估）、`POST /api/guardrail/adjudicate`（评估+应用）、`POST /api/guardrail/apply`（应用客户端批次）、`GET /api/guardrail/actions`、`GET /api/guardrail/active`、`GET /api/experiments/revisions?experiment_id=`（另支持 `/api/experiments/<id>/revisions`）。批次版本冲突返回 `409 {"code":"BATCH_VERSION_CONFLICT","conflicts":[...]}`。

### 5.4 新增不变量

- 餐段隔离不变量：对含 `lunch` 与 `dinner` 的共享实验应用午餐处置后，`bucket_slices` 逐片不变；晚餐路由回执不携带任何 `guardrail_*` 处置标记，且各臂均有流量。
- 整批原子不变量：批次中任一实验版本漂移时，批次内所有实验的 `version` 与 `meal_overrides` 均保持提交前状态，且 `guardrail_actions` 留下整批 `REJECTED_STALE` 审计。
- 幂等不变量：同一 `idempotency_key` 任意次重试后，`experiment_revisions` 中该批次对应的修订行数与 `guardrail_actions` 中 `APPLIED` 行数恒为 1（每个 item）。
- 证据可核实不变量：只有 `verifiable=True` 的档口证据能进入 `LOCAL_PUSH_STOP.stall_ids`；处置回执与动作记录内嵌 `evidence_sha256` 与 `event_ids`，可回溯到原始遥测。
