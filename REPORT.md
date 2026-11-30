# 双库异步备库交接演练报告

本报告由 `python3 -m objstore` 从真实运行生成；所有版本号均为内容哈希前缀，无时间戳参与判定。

## 一、三轮演练 × 两种策略

### 演练：`declared-but-unreplicated`

#### 策略 `conservative`

| 步骤 | 动作 | 观测 |
| ---- | ---- | ---- |
| 1 | commit declared-v3 | r03 accepted  v=859963dba3 declared (declared, replication pending) |
| 2 | crash before replication | p03 epoch=0 v=['859963dba3'] in-flight |
| 3 | takeover | epoch 1, mode conservative, gate=closed |
| 4 | outage write | r04 rejected  v=---------- replicated (unreconciled: refusing the write rather than forking history) |
| 4b | late packet arrives while gated | p03 fast_forward installed=['859963dba3'] dup=[] |
| 4c | gate lifted, write | r05 accepted  v=ad5964d84d replicated (accepted under epoch 1; parent=859963dba3) |
| 5 | replication caught up | new primary can reproduce the pre-outage head: it is an ancestor of the new head |
| 6 | old primary returns | resync_other: second store is behind first; copy first's history to second |
| 7 | automatic heal | versions=1 blobs=1 dup=3 quarantined=0 |

- 结束时头：current=`ad5964d84d5a` other=`ad5964d84d5a`
- 可恢复版本数：4（`13655a0841`, `859963dba3`, `ad5964d84d`, `b8b51659c4`）

#### 策略 `fork`

| 步骤 | 动作 | 观测 |
| ---- | ---- | ---- |
| 1 | commit declared-v3 | r03 accepted  v=859963dba3 declared (declared, replication pending) |
| 2 | crash before replication | p03 epoch=0 v=['859963dba3'] in-flight |
| 3 | takeover | epoch 1, mode fork, gate=open |
| 4 | outage write | r04 accepted  v=8b378acb3b replicated (accepted under epoch 1; parent=b8b51659c4) |
| 4b | late packet arrives | p03 quarantined installed=['859963dba3'] dup=[] quarantined=859963dba3 |
| 5 | replication caught up | new primary can reproduce the pre-outage head: requiring human choice |
| 6 | old primary returns | blocked: diverged heads with opaque payloads: no merge version may be fabricated; choose one head and retain both versions by id |

- 结束时头：current=`8b378acb3b64` other=`859963dba313`
- 可恢复版本数：4（`13655a0841`, `859963dba3`, `8b378acb3b`, `b8b51659c4`）
- 移出视图（仍可按 id 恢复）：859963dba3
- 需要人工选择：
  - diverged heads with opaque payloads: no merge version may be fabricated; choose one head and retain both versions by id
- 回退范围（人工可选两条路径，均未执行）：
  - `keep_a`：丢弃版本 1 个（`859963dba3`），可回收 1 个 blob / 11 字节
  - `keep_b`：丢弃版本 1 个（`8b378acb3b`），可回收 1 个 blob / 12 字节
  - 人工选择之前，两侧版本与 blob 都完整保留


### 演练：`takeover-then-overwrite`

#### 策略 `conservative`

| 步骤 | 动作 | 观测 |
| ---- | ---- | ---- |
| 1 | takeover | epoch 1, mode conservative |
| 2 | outage write | r03 rejected  v=---------- replicated (unreconciled: refusing the write rather than forking history) |
| 2b | write after gate lift | r04 accepted  v=6de3f5fb81 replicated (accepted under epoch 1; parent=b8b51659c4) |
| 3 | old primary returns | resync_other: second store is behind first; copy first's history to second |
| 4 | naive overwrite applied | current ref 6de3f5fb81 -> b8b51659c4 |

- 结束时头：current=`b8b51659c4b7` other=`b8b51659c4b7`
- 可恢复版本数：3（`13655a0841`, `6de3f5fb81`, `b8b51659c4`）
- 移出视图（仍可按 id 恢复）：6de3f5fb81
- 需要人工选择：
  - overwritten head left the ref view but is still stored: re-adopt by id, or accept the rollback scope
- 回退范围：丢弃版本 1 个，可回收 blob 1 个，共 14 字节

#### 策略 `fork`

| 步骤 | 动作 | 观测 |
| ---- | ---- | ---- |
| 1 | takeover | epoch 1, mode fork |
| 2 | outage write | r03 accepted  v=8b378acb3b replicated (accepted under epoch 1; parent=b8b51659c4) |
| 3 | old primary returns | resync_other: second store is behind first; copy first's history to second |
| 4 | naive overwrite applied | current ref 8b378acb3b -> b8b51659c4 |

- 结束时头：current=`b8b51659c4b7` other=`b8b51659c4b7`
- 可恢复版本数：3（`13655a0841`, `8b378acb3b`, `b8b51659c4`）
- 移出视图（仍可按 id 恢复）：8b378acb3b
- 需要人工选择：
  - overwritten head left the ref view but is still stored: re-adopt by id, or accept the rollback scope
- 回退范围：丢弃版本 1 个，可回收 blob 1 个，共 12 字节


### 演练：`stale-epoch-late-ack`

#### 策略 `conservative`

| 步骤 | 动作 | 观测 |
| ---- | ---- | ---- |
| 1 | pre-outage commit | r03 accepted  v=a6b7373127 declared (declared, replication pending) |
| 2 | takeover | epoch 1, gate=closed |
| 3 | stale client request | r04 rejected  v=---------- replicated (stale token epoch=0 < 1) |
| 4 | late receipt while gated | p03 fast_forward installed=['a6b7373127'] dup=[] |
| 5 | gate lifted, write | r05 accepted  v=b270b6e59c replicated (accepted under epoch 1; parent=a6b7373127) |
| 6 | reconcile | resync_other: second store is behind first; copy first's history to second |
| 7 | automatic heal | versions=1 blobs=1 dup=3 quarantined=0 |

- 结束时头：current=`b270b6e59cc3` other=`b270b6e59cc3`
- 可恢复版本数：4（`13655a0841`, `a6b7373127`, `b270b6e59c`, `b8b51659c4`）

#### 策略 `fork`

| 步骤 | 动作 | 观测 |
| ---- | ---- | ---- |
| 1 | pre-outage commit | r03 accepted  v=a6b7373127 declared (declared, replication pending) |
| 2 | takeover | epoch 1, gate=open |
| 3 | stale client request | r04 rejected  v=---------- replicated (stale token epoch=0 < 1) |
| 4 | new-era write | r05 accepted  v=a9308cc6c1 replicated (accepted under epoch 1; parent=b8b51659c4) |
| 5 | late receipt | p03 quarantined installed=['a6b7373127'] dup=[] quarantined=a6b7373127 |
| 6 | reconcile | blocked: diverged heads with opaque payloads: no merge version may be fabricated; choose one head and retain both versions by id |

- 结束时头：current=`a9308cc6c1db` other=`a6b737312726`
- 可恢复版本数：4（`13655a0841`, `a6b7373127`, `a9308cc6c1`, `b8b51659c4`）
- 需要人工选择：
  - diverged heads with opaque payloads: no merge version may be fabricated; choose one head and retain both versions by id
- 回退范围（人工可选两条路径，均未执行）：
  - `keep_a`：丢弃版本 1 个（`a6b7373127`），可回收 1 个 blob / 13 字节
  - `keep_b`：丢弃版本 1 个（`a9308cc6c1`），可回收 1 个 blob / 13 字节
  - 人工选择之前，两侧版本与 blob 都完整保留


## 二、保守等待 vs 允许分叉

| 维度 | conservative（接管后先拒绝） | fork（接管后允许写并记录分叉） |
| ---- | ---- | ---- |
| 失联期间写入 | 拒绝（门闩关闭），客户端拿到可重试的明确失败 | 接受，写入归属新 epoch |
| 历史形状 | 线性；晚到包吸收在同一链上 | 可能分叉；晚到包成为兄弟分支 |
| 返回时自动处理 | 同步不变量成立即自动重同步，无需人工 | 分叉则 blocked，必须人工选头 |
| 需人工的冲突 | 演练中 0 次（仅覆盖式回切这类人为操作会产生） | 每个分叉对象 1 次选头 |
| 可恢复版本 | 全部保留 | 全部保留（含隔离与被覆盖版本） |
| 回退范围 | 无版本丢失；只有被拒绝写入的重试成本 | 被放弃一侧的版本退出视图，仍可按 id 取回 |
| 完整性风险 | 低；依赖写屏障与标记清扫 | 需保证隔离版本不被 GC 误删 |

## 三、结论

- 主库失联期间一律拒绝新写（conservative）可以消除分叉，代价是写入延迟；分叉策略只有在能保证隔离版本不被回收、且有人工裁决流程时才可接受。
- 晚到包从未被允许改写方向：只前移引用或列入隔离，历史不会被拼接。
- 覆盖式回切会让版本退出视图，但在内容寻址存储中字节仍然可恢复；回退范围据此可精确计算。

