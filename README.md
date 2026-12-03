# condindex —— 支持条件索引（partial / conditional index）的本地表引擎

演示「在线修改索引条件」这一场景：旧版本查询仍按旧条件读，而更新过的记录可能
同时加入一个索引、退出另一个索引。引擎把三件事连接在一起：

1. **写入日志（WAL）**：所有 put/delete/commit 先追加日志，后台构建靠它追赶增量；
2. **后台构建（online index build）**：快照扫描 + WAL 追赶，构建期间不阻塞写入；
3. **查询计划切换（planner）**：按快照版本决定走新索引、旧索引，还是保守回退全表扫描。

## 目录

- `condindex/` 引擎源码（仅标准库）
  - `predicate.py` 条件谓词与覆盖关系判定
  - `recordio.py` 追加式长度前缀记录文件 + 写字节计数
  - `wal.py` 写入日志（LSN）
  - `heap.py` 多版本表存储（MVCC，仅提交版本带时间戳）
  - `index.py` 条件索引代（generation）：building / active / frozen / retired
  - `builder.py` 三种构建器：在线构建、朴素构建（带 bug）、整表重写构建
  - `planner.py` 查询计划：选索引代或保守回退
  - `engine.py` 事务、快照、提交时索引维护、审计
- `tests/test_condindex.py` 单元测试
- `demo/repro.py` 并发更新 + 扫描暂停，复现漏索引危险
- `demo/bench.py` 两种构建方式的写放大对比
- `out/` 已提交的可对比全表扫描结果与报告（数据目录为运行时产物，被 .gitignore 忽略）

## 快速开始

```bash
python3 -m unittest tests.test_condindex -v
python3 demo/repro.py --mode naive   # 朴素构建：漏索引，结果与全表扫描不一致
python3 demo/repro.py --mode online  # 在线构建：旧查询走旧索引，结果与全表扫描一致
python3 demo/bench.py                # 写放大对比
```

## 核心结论（详见 out/report.md）

- **重检（recheck）只能过滤过期条目，永远补不回缺失条目**：漏索引 = false negative，
  朴素构建在扫描暂停期间漏看的提交，靠查询时重检查不出来，答案直接错。
- 旧索引在切换后转为 **frozen** 代，旧快照查询继续走它（条目是旧时刻的超集）；
  构建中的索引不可用、快照比任何索引都老、谓词不被覆盖时，**保守回退全表扫描**。
- 在线构建只写索引条目（堆表 0 重写）；整表重写要把整张表重写一遍，
  写放大约等于「整表大小 / 索引大小 + 1」，且构建期间写入被阻塞。
