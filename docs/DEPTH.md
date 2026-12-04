# 深度登记 · 高校食堂错峰推荐实验平台（`campus_canteen_ab`）

- 领域：AI/ML - 搜索与推荐
- 规模：精简
- 核心机制：围绕高校食堂午晚高峰错峰推荐 A-B 实验，实现最大余额守恒分桶目录、盐值正交分流与水位线迟到窗、档口三维互斥矩阵与配置变更缓存失效、卡方 SRM 与数值稳定 LogSumExp 审计、严格历史截断防穿越的排队 SLA 护栏与多通道 IPS 去偏排序、版本乐观锁自动熔断回切基线，以及绑定版本与矩阵哈希的 SQLite WAL 曝光账本。
- 使用者与场景：高校餐饮实验负责人编排多食堂正交错峰策略，拦截同档口串流冲突，并在排队时长或退单率恶化、流量分布失配时自动回切基线且留存可复核曝光账本。

## 功能模块

| 模块 | 使用者动作 | 入口 | 核心文件 | 测试 |
|---|---|---|---|---|
| M1 食堂错峰实验目录与配额存储 | 创建与调整实验分层配额、以乐观锁提交版本更新并导出目录摘要 | `POST /api/experiments/weights` | `src/campus_canteen_ab/canteen_exp_catalog/contracts.py` `src/campus_canteen_ab/canteen_exp_catalog/service.py` | `tests/test_canteen_exp_catalog.py` |
| M2 盐值正交分桶与水位线路由 | 对校园就餐请求执行确定性盐值分桶，按食堂分区标注迟到事件 | `POST /api/route` | `src/campus_canteen_ab/salt_bucket_router/contracts.py` `src/campus_canteen_ab/salt_bucket_router/service.py` | `tests/test_salt_bucket_router.py` |
| M3 食堂档口互斥矩阵与缓存失效 | 检测同层或同互斥域档口重叠串流、拦截依赖环并随上游变动失效缓存 | `POST /api/conflicts/audit` | `src/campus_canteen_ab/slot_conflict_matrix/contracts.py` `src/campus_canteen_ab/slot_conflict_matrix/service.py` | `tests/test_slot_conflict_matrix.py` |
| M4 流量偏移 SRM 与安全统计审计 | 执行卡方流量偏移检验、极值稳定 Softmax 校准与空集安全告警评测 | `POST /api/srm/audit` | `src/campus_canteen_ab/traffic_skew_auditor/contracts.py` `src/campus_canteen_ab/traffic_skew_auditor/math_stats.py` `src/campus_canteen_ab/traffic_skew_auditor/service.py` | `tests/test_traffic_skew_auditor.py` |
| M5 窗口排队 SLA 护栏与多通道去偏 | 仅用历史窗拟合防穿越基线、评估排队退单恶化并执行多通道 IPS 去偏排序 | `POST /api/sla/evaluate` | `src/campus_canteen_ab/queue_sla_monitor/contracts.py` `src/campus_canteen_ab/queue_sla_monitor/service.py` | `tests/test_queue_sla_monitor.py` |
| M6 自动熔断开关与版本控制 | 在排队恶化或 SRM 严重偏移时回切基线、递增版本并拒绝陈旧状态回写 | `POST /api/kill-switch/evaluate` | `src/campus_canteen_ab/auto_kill_switch/contracts.py` `src/campus_canteen_ab/auto_kill_switch/service.py` | `tests/test_auto_kill_switch.py` |
| M7 曝光账本与原子快照导出 | 幂等落盘绑定版本、矩阵哈希与熔断状态的曝光记录并原子导出 JSON | `POST /api/ledger/export` | `src/campus_canteen_ab/ab_exposure_ledger/contracts.py` `src/campus_canteen_ab/ab_exposure_ledger/service.py` | `tests/test_ab_exposure_ledger.py` |

## 陷阱登记

| TRAP | 现象 | 朴素实现会怎样 | 本项目处理 | 处理位置 | 测试 |
|---|---|---|---|---|---|
| TRAP-31 | 实验臂对数权重/赔率出现 `±500` 极端 Logits | 直接 `math.exp(x)` 触发上溢、下溢或 `NaN` | 减去局部极值 `max(logits)` 计算数值稳定 LogSumExp 与 Softmax，并与高精度参考对账 | `src/campus_canteen_ab/traffic_skew_auditor/math_stats.py:7` | `tests/test_traffic_skew_auditor.py::TestTrafficSkewAuditor::test_trap31_extreme_logits_logsumexp_softmax_stability` |
| TRAP-42 | 排队 SLA 基线拟合误把 `cutoff_ts` 之后评估窗数据混入历史均值或自身标签泄露 | 未来时刻数据改动导致历史基线和特征漂移 | 严格按 `event_ts < cutoff_ts` 截断并执行确定性 K-Fold 折外（Out-of-Fold）基线拟合 | `src/campus_canteen_ab/queue_sla_monitor/service.py:53` | `tests/test_queue_sla_monitor.py::TestQueueSlaMonitor::test_trap42_no_future_leakage_in_queue_baseline` |
| TRAP-43 | 告警评测集全为负样本或某活跃实验臂实际流量为 0 | 精确率/召回率/PR-AUC/卡方分母触发除零崩溃或准确率虚高 | 显式返回 `EMPTY_POSITIVES`、`EMPTY_DATASET`、`EMPTY_BUCKET` 状态码并报告空集计数与 PR-AUC | `src/campus_canteen_ab/traffic_skew_auditor/math_stats.py:106` | `tests/test_traffic_skew_auditor.py::TestTrafficSkewAuditor::test_trap43_empty_positive_and_zero_bucket_safe_metrics` |
| TRAP-50 | 排队惩罚（分钟级）、菜品偏好（-1..1）与出餐吞吐直接相加且忽略首屏位置偏置 | 大量纲通道垄断排序，尾部低排队优质档口被压制 | 提供 Z-Score 标准化与 RRF 秩融合（单通道正缩放排序不变）并叠加截断 IPS 逆倾向加权纠偏 | `src/campus_canteen_ab/queue_sla_monitor/service.py:135` | `tests/test_queue_sla_monitor.py::TestQueueSlaMonitor::test_trap50_scale_invariant_fusion_and_ips_debiasing` |
| TRAP-54 | 修改实验档口范围或独占规则后冲突矩阵仍复用旧缓存，或层级依赖存在有向环 | 下游继续按陈旧冲突表放行串流，或拓扑遍历死循环 | 三色 DFS 环检测并在缓存键绑定 `code_version + catalog_digest + rule_digest + upstream_digest` 自动失效 | `src/campus_canteen_ab/slot_conflict_matrix/service.py:94` | `tests/test_slot_conflict_matrix.py::TestSlotConflictMatrix::test_trap54_config_change_invalidates_conflict_cache_and_detects_cycle` |
| TRAP-13 | 食堂弱网扫码导致点餐曝光事件乱序或迟到 10 分钟到达 | 水位线前推后直接丢弃迟到事件导致曝光漏记 | 按食堂维护单调水位线与 `allowed_lateness_sec=600` 宽容窗，窗内迟到事件正常分流并显式标注 `is_late=True` 与 `LATE_ACCEPTED` | `src/campus_canteen_ab/salt_bucket_router/service.py:78` | `tests/test_salt_bucket_router.py::TestSaltBucketRouter::test_trap13_late_out_of_order_event_accepted_and_marked` |
| TRAP-24 | 10,000 个哈希桶按 `1/3, 1/3, 1/3` 等非整除比例划分 | 各臂各自四舍五入后总桶数出现 9,999 或 10,001 漏桶/越界 | 采用最大余额法（Largest Remainder）并加总守恒断言，保证连续切片精确覆盖 `[0, total_buckets)` | `src/campus_canteen_ab/canteen_exp_catalog/service.py:29` | `tests/test_canteen_exp_catalog.py::TestCanteenExpCatalog::test_trap24_largest_remainder_bucket_conservation` |
| TRAP-26 | 熔断回切后，并发滞后的运营端或旧任务拿旧版本号回写配额或重新激活 | 陈旧提交静默覆盖熔断态导致故障流量重新放量 | SQLite 事务内执行 `WHERE experiment_id=? AND version=?` 乐观锁更新，版本不匹配立即抛出 `StaleVersionError` 并记审计 | `src/campus_canteen_ab/auto_kill_switch/service.py:128` | `tests/test_auto_kill_switch.py::TestAutoKillSwitch::test_trap26_kill_switch_version_bump_rejects_stale_write` |

## 对账与不变量规则

- 桶配额守恒：任意实验所有 `bucket_slices` 的 `bucket_count` 之和恒等于 `total_buckets`，相邻切片满足 `prev.end_bucket == next.start_bucket`，且 `slices[0].start_bucket == 0`、`slices[-1].end_bucket == total_buckets`。
- 数值稳定性：`±500` 极端 Logits 输入下，`stable_logsumexp` 与 `stable_softmax` 结果全部有限，概率和误差 `< 1e-9`，相对 60 位高精度 `Decimal` 参考值最大绝对误差 `< 1e-6`。
- 防穿越不变量：修改或追加任何 `event_ts >= cutoff_ts` 的排队遥测记录，历史基线均值、标准差、P90 及 Out-of-Fold 均值全部逐位保持不变。
- 尺度不变不变量：对任一推荐评分通道整体乘以任意正常数（如 `1000x`），Z-Score 与 RRF 融合排序结果完全不变。
- 熔断零串流不变量：曝光账本中所有 `kill_switch_state == "KILLED_FALLBACK_CONTROL"` 的记录必须全部命中 `control_arm`，且 `total_entries == on_time_entries + late_accepted_entries`。
- 原子导出校验：曝光账本导出先写临时文件并 `fsync`，再经 `os.replace` 替换目标文件，导出目录无残留 `.tmp` 文件且内嵌 `sha256_checksum` 与记录序列化结果一致。

## 已知不覆盖

- 本服务聚焦单机/单院区 SQLite WAL 持久化与纯标准库 HTTP 服务端，不包含跨机房分布式共识、实时流式 Kafka 消费客户端及图形化前端页面。
