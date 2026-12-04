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
