# 漏索引复现报告 —— 模式: ONLINE（N=200）

## 时间线
- {"step": "T0 建表并构建初始索引 v < 50", "committed_seq": 1, "active_gen": 1}
- {"step": "T1 打开旧快照 S_old", "committed_seq": 1, "snapshot_seq": 1}
- {"step": "T2 后台构建在扫描检查点暂停", "committed_seq": 1, "building_gen": 2, "wal_lsn_at_build_start": 1}
- {"step": "T3 暂停期间并发提交：0..39 升入新条件，50..89 降入旧条件", "committed_seq": 2, "commit_seq": 2, "wal_last_lsn": 2}
- {"step": "T4 构建结束并切换", "committed_seq": 2, "gen_states": {"1": "frozen", "2": "active"}, "gen_trusted": {"1": true, "2": true}, "builder_stats": {"snapshot_rows": 200, "snapshot_adds": 150, "catchup_commits": 1, "catchup_passes": 2, "catchup_adds": 40, "final_under_lock_commits": 0, "activation_seq": 2}}
- {"step": "T5 打开新快照 S_new", "committed_seq": 2, "snapshot_seq": 2}

## 全表扫描 vs 查询计划结果（全表扫描为基准答案）
| 快照 | 谓词 | 全表扫描行数 | planner 决策 | 实际计划 | 候选/重检过滤 | 结果行数 | 与全表扫描一致 |
|---|---|---|---|---|---|---|---|
| S_new 新快照 | 新谓词 v>=50 | 150 | 索引代2 | INDEX | 190/40 | 150 | 是 |
| S_new 新快照 | 旧谓词 v<50 | 50 | 索引代1 | INDEX | 90/40 | 50 | 是 |
| S_old 旧快照 | 新谓词 v>=50 | 150 | 回退全表扫描 | FULL_SCAN | 0/0 | 150 | 是 |
| S_old 旧快照 | 旧谓词 v<50 | 50 | 索引代1 | INDEX | 90/40 | 50 | 是 |

## 强制走新一代（绕过 planner）
- 新一代 trusted=True
- 全表扫描基准行数: 150，强制索引返回行数: 150
- 漏索引 missing_ids 数量: 0，样例: []

## 持久化写字节
- WAL: 13846 B；堆表: 23850 B；索引合计: 6240 B {'1': 1970, '2': 4270}
