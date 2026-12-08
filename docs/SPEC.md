# curling_sheet_rank 技术规格与数学契约

## 1. 数据与特征契约

### 1.1 队长预约上下文 (`SkipBookingContext`)
- `request_id`: 非空规范化字符串（去除 `\ufeff`、零宽字符与多余空白）。
- `team_tier`: 枚举 `{recreational, club_league, provincial, championship}`，按级别设定最小冰道长度下限。
- `frost_tolerance`: 枚举 `{low, medium, high}`，对应结霜上限 `{0.25, 0.45, 0.75}`。
- `session_start_utc` / `session_end_utc`: 整数 UTC Epoch 秒，必须满足 `session_end_utc > session_start_utc`。
- `target_slots`: 整数目标排单数，区间 `[1, 32]`。

### 1.2 冰道遥测特征向量 (`DEFAULT_ICE_FEATURES`)
固定 6 维顺序：`("ice_surface_c", "humidity_pct", "hog_to_hog_sec", "curl_feet", "frost_index", "pebble_age_min")`，类型均为 IEEE-754 双精度有限浮点数，缺失或非有限值将被隔离。

## 2. 核心算法公式与数值容限

### 2.1 单趟 Welford 在线标准化
对有效样本（`valid=True`）第 $k$ 个通道逐条更新：
$$\mu_n = \mu_{n-1} + \frac{x_n - \mu_{n-1}}{n}, \qquad M_{2,n} = M_{2,n-1} + (x_n - \mu_{n-1})(x_n - \mu_n)$$
总体方差 $\sigma^2 = \max(0, M_{2,N} / N)$，标准差 $\sigma_{\varepsilon} = \sqrt{\sigma^2 + \varepsilon}$（默认 $\varepsilon = 10^{-8}$），标准化输出 $z = (x - \mu) / \sigma_{\varepsilon}$。全常数特征输出严格为 `0.0`；`1e5` 偏置与微小扰动场景不产生负方差或 `NaN`。

### 2.2 平移稳定 Softmax 与 Helmholtz 自由能 OOD 拒判
- 平移 LogSumExp：给定向量 $x$ 与最大值 $m = \max_i x_i$，计算 $m + \ln \sum_i \exp(x_i - m)$。相对 50 位有效数字 `Decimal` 参考值绝对误差要求 $< 10^{-6}$。
- 温度缩放校准：给定温度 $T > 0$，校准概率 $p_i = \text{Softmax}(x / T)_i$。
- 自由能拒判：构造稳定度辅助头 $h_{\text{stab}} = 1.5 - 1.15 \cdot \|z\|_2$，计算 Helmholtz 自由能：
  $$E = -T \cdot \text{LogSumExp}\left(\frac{[\ell, h_{\text{stab}}]}{T}\right)$$
  当 $\|z\|_2 > \tau_z$ 或 $E > \tau_E$ 时触发显式 OOD 拒判（原因码 `OOD_TELEMETRY_ZNORM` / `OOD_FREE_ENERGY_BREACH`）。

### 2.3 批不变性不变量
推理阶段锁定拟合态统计量，并在 `score_batch` 内按请求逐条剥离 `valid=False` 填充槽位。`batch=1` 单条请求与混长短补齐 `batch=8`（含极端填充噪声）对应相同有效请求的概率、logit 与自由能差值严格 $< 10^{-9}$。

### 2.4 Hamilton 最大余额滑度配额分配
使用 `decimal.Decimal` 计算精确配额 $q_i^* = w_i \cdot S / \sum_j w_j$，下取整 $f_i = \lfloor q_i^* \rfloor$ 后按余数 $r_i = q_i^* - f_i$ 降序（桶名升序打破平局）分配剩余 $S - \sum_i f_i$ 个名额，保证 $\sum_i q_i = S$ 精确守恒。

### 2.5 半开修冰窗拦截与离线评测原因码
- 半开区间 `[a_start, a_end)` 与 `[b_start, b_end)` 相交当且仅当 `a_start < b_end and b_start < a_end`。
- 离线评测状态码：`OK`、`EMPTY_RELEVANT_SET`（无相关标签，不计入均分分母）、`EMPTY_PREDICTIONS`（预测为空，记 0 分且不除零）、`ALL_NEGATIVE_BUCKET`（Top-k 零命中）。

### 2.6 降级回执与恢复对账契约 (`degraded_receipt`)
- **回执标识与幂等键**：每条临时回执含 `receipt_id`（`TRC-<hex16>`）、业务单号 `order_id`（即排单/预约号，暂存表 `UNIQUE`）、`status`、规范化 `slate`（按给出的 `position` 排序的冰道记录）、签发时刻 `issued_utc`、策略 `policy_version`/`config_hash` 与 `receipt_hash = SHA-256(canonical_json({receipt_id, order_id, slate, policy_version, config_hash, issued_utc}))`；另有只增审计事件表 `receipt_events`。
- **生命周期状态码**：`TEMPORARY`（降级已签发、待恢复；`PENDING/STAGED/DEGRADED/ISSUED` 为同义输入）→ 认领后 `RECONCILING` → 终态 `CONVERTED`（原样转正或与既有正式单同序引用 `FORMAL_MATCH`）、`CONVERTED_ADJUSTED`（保序过滤后转正）、`SUPERSEDED`（同单号已存在**不同排序**的正式单，正式结果生效）、`REJECTED`（新冰况限制下幸存数 `< min_kept_slots`，默认 1，不写正式台账）。
- **新策略冰况限制 `IceRestrictionPolicy`**：可选门限 `max_frost_index`、`max_humidity_pct`、`ice_temp_min_c`/`ice_temp_max_c`（闭区间数值比较）、`max_pebble_age_min`、`min_sheet_length_ft`、`blocked_sheet_ids`、`allowed_halls`、`min_kept_slots`；可来自策略快照对象、扁平策略字段或嵌套 `ice_restrictions`/`ice_limits`/`ice_constraints` 段。违限原因码依次为 `ICE_FROST_INDEX_EXCEEDED`、`ICE_HUMIDITY_PCT_EXCEEDED`、`ICE_TEMP_BELOW_MIN`、`ICE_TEMP_ABOVE_MAX`、`ICE_PEBBLE_AGE_EXCEEDED`、`ICE_SHEET_LENGTH_TOO_SHORT`、`ICE_SHEET_ID_BLOCKED`、`ICE_HALL_NOT_ALLOWED`。
- **保序过滤不变量**：过滤后幸存冰道的相对次序与暂存排序严格一致；新 `position` 从 1 连续编号，原名次保留在 `staged_position`；被剔除记录携带 `staged_position` 与全部违限明细。
- **并发与冲突**：恢复 worker 以 `UPDATE degraded_receipts SET status='RECONCILING' WHERE order_id=? AND status IN (CLAIMABLE)` 的 rowcount 做 CAS 认领，失败者等待终态后回读；对账先经 `FormalLedgerGateway.find_formal(order_id)` 检查主账。已存在正式单时绝不追加：排序签名（按序 `sheet_id` 元组）相同则 `FORMAL_MATCH` 引用其 `seq/entry_hash`；不同则 `SUPERSEDED`，`destination` 记录 `outcome="superseded_by_formal"`、`formal_seq`、`formal_entry_hash` 与正式 `slate`。
- **持久化与重试**：暂存库为 SQLite WAL 文件（默认 `$CURLING_RECEIPT_DB` 或主库同目录 `receipt_staging.sqlite`），父路径被文件阻塞时退化为系统临时目录下按请求路径摘要命名的确定性库；新进程以同一路径打开即可按 `order_id`/`receipt_id` 查询回执与 `destination`。同一 `order_id` 的重复签发返回已存回执对象，`count_receipts()` 不增加、审计事件不重复。
