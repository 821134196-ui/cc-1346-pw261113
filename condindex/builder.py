"""索引构建器：在线构建 / 朴素构建（含缺陷，用于复现漏索引）/ 整表重写。

- OnlineBuilder：快照扫描 -> WAL 追赶（可暂停）-> 锁内最终追赶 -> 激活切换。
  构建期间写入不阻塞；旧 ACTIVE 代转 FROZEN，旧快照查询继续可用。
- NaiveBuilder：只扫一次堆表，不追赶 WAL，且立刻丢弃旧代。
  扫描暂停期间的提交会造成漏索引（false negative），查询重检无法补救。
- RewriteBuilder：阻塞写入后把整表重写一遍并在新表上建索引，写放大最大。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

from .engine import Engine
from .index import IndexGeneration
from .predicate import Predicate

if TYPE_CHECKING:
    pass


@dataclass
class BuildGate:
    """扫描暂停门：set() 放行；clear() 后构建线程在检查点挂起。"""

    name: str
    event: threading.Event = field(default_factory=threading.Event)
    reached: threading.Event = field(default_factory=threading.Event)

    def __post_init__(self) -> None:
        self.event.set()

    def check(self) -> None:
        self.reached.set()
        self.event.wait()

    def pause(self) -> None:
        self.reached.clear()
        self.event.clear()

    def resume(self) -> None:
        self.event.set()

    def wait_reached(self, timeout: float = 5.0) -> bool:
        return self.reached.wait(timeout)


class OnlineBuilder:
    """正确的在线构建：add-only 超集 + WAL 追赶，保证无 false negative。"""

    def __init__(self, engine, predicate: Predicate):
        self.engine = engine
        self.predicate = predicate
        self.scan_gate = BuildGate("快照扫描")
        self.catchup_gate = BuildGate("WAL 追赶")
        self.gen: Optional[IndexGeneration] = None
        self.snapshot_lsn = 0
        self.stats = {
            "snapshot_rows": 0,
            "snapshot_adds": 0,
            "catchup_commits": 0,
            "catchup_passes": 0,
            "catchup_adds": 0,
            "final_under_lock_commits": 0,
            "activation_seq": 0,
        }

    def start(self) -> IndexGeneration:
        self.gen = self.engine.new_generation(self.predicate)
        self.snapshot_lsn = self.gen.build_snapshot_lsn
        return self.gen

    # ---- 阶段 1：堆表快照扫描（可能在中途被暂停，期间写入继续）----
    def _scan_snapshot(self) -> None:
        e = self.engine
        scanned = e.heap.snapshot_scan()
        added = 0
        for i, (rid, version) in enumerate(scanned):
            if i and i % 25 == 0:
                self.scan_gate.check()       # 周期性检查点：演示在这里挂起
            if version is None or version.tombstone:
                continue
            if self.predicate.matches(version.row):
                if self.gen.add(rid, version.xmin):
                    added += 1
        self.stats["snapshot_rows"] = len(scanned)
        self.stats["snapshot_adds"] = added

    # ---- 阶段 2/3：WAL 追赶，幂等应用某 LSN 之后的提交 ----
    def _apply_commit(self, rec) -> None:
        touched = False
        for change in rec["changes"]:
            rid = change["row_id"]
            if change["op"] != "put":
                continue
            if self.predicate.matches(change["row"]):
                if self.gen.add(rid, rec["seq"]):
                    self.stats["catchup_adds"] += 1
                    touched = True
        return touched

    def _catchup(self, final: bool) -> bool:
        progress = False
        recs = self.engine.wal.read_after(self.snapshot_lsn)
        for rec in recs:
            if self._apply_commit(rec):
                progress = True
            self.snapshot_lsn = rec["lsn"]
            self.stats["catchup_commits"] += 1
        if final:
            self.stats["final_under_lock_commits"] += len(recs)
        else:
            self.stats["catchup_passes"] += 1
        return progress

    def run(self) -> IndexGeneration:
        if self.gen is None:
            self.start()
        e = self.engine
        self._scan_snapshot()

        # 追赶循环：每轮之间允许新提交进入；无新增的一轮之后，
        # 进锁做最后一轮并立即切换，提交与切换被同一把锁串行化，杜绝漏窗。
        while True:
            self.catchup_gate.check()
            progressed = self._catchup(final=False)
            with e.lock:
                again = self._catchup(final=True)
                if not progressed and not again:
                    break
        with e.lock:
            self.stats["activation_seq"] = e.activate(self.gen)
        return self.gen

    def run_in_thread(self) -> threading.Thread:
        t = threading.Thread(target=self.run, name="online-builder", daemon=True)
        t.start()
        return t


class NaiveBuilder:
    """朴素构建（反例）：单次扫描、不追赶 WAL、立刻丢弃旧代。"""

    def __init__(self, engine, predicate: Predicate):
        self.engine = engine
        self.predicate = predicate
        self.scan_gate = BuildGate("朴素快照扫描")
        self.gen: Optional[IndexGeneration] = None
        self.snapshot_lsn = 0
        self.stats = {"snapshot_rows": 0, "snapshot_adds": 0, "activation_seq": 0}

    def start(self) -> IndexGeneration:
        # 记录构建起点 LSN，但朴素构建根本不会用它追赶 —— 这正是缺陷之一
        self.gen = self.engine.new_generation(self.predicate)
        self.snapshot_lsn = self.gen.build_snapshot_lsn
        return self.gen

    def run(self) -> IndexGeneration:
        e = self.engine
        if self.gen is None:
            self.start()
        scanned = e.heap.snapshot_scan()
        added = 0
        for i, (rid, version) in enumerate(scanned):
            if i and i % 25 == 0:
                self.scan_gate.check()       # 暂停窗口：并发提交在此发生
            if version is None or version.tombstone:
                continue
            if self.predicate.matches(version.row):
                if self.gen.add(rid, version.xmin):
                    added += 1
        self.stats["snapshot_rows"] = len(scanned)
        self.stats["snapshot_adds"] = added
        # 两个缺陷同时存在：
        # 1) 扫描暂停期间的提交永远不会进入新索引（漏索引 / false negative）；
        # 2) 旧代被立刻 RETIRE，切换前打开的旧快照查询被迫保守回退或在强制
        #    走新代时直接丢结果。
        with e.lock:
            self.stats["activation_seq"] = e.activate(self.gen, retire_old=True)
        return self.gen

    def run_in_thread(self) -> threading.Thread:
        t = threading.Thread(target=self.run, name="naive-builder", daemon=True)
        t.start()
        return t


class RewriteBuilder:
    """整表重写构建：阻塞提交，把整张表在新目录重写一遍并同步建索引。

    用 engine.pause_writes()/resume_writes() 模拟重写锁；构建期间所有提交挂起，
    因此索引内容必然一致——代价是整表写放大和写入停摆。
    """

    def __init__(self, engine, predicate: Predicate, target_datadir: str):
        self.engine = engine
        self.predicate = predicate
        self.target_datadir = target_datadir
        self.gen: Optional[IndexGeneration] = None
        self.stats = {
            "rows_rewritten": 0,
            "index_adds": 0,
            "heap_rewrite_bytes": 0,
            "blocked_commit_waits": 0,
        }

    def run(self) -> IndexGeneration:
        e = self.engine
        e.pause_writes()
        try:
            # 独立目标引擎承担全部重写写入（旧目录保持不变，便于口径对比）
            target = Engine(self.target_datadir)  # noqa: F821 (上方已导入)
            try:
                self.gen = target.new_generation(self.predicate)
                txn = target.begin()               # 单事务批量重放：真实重写的 WAL 口径
                for rid, version in e.heap.snapshot_scan():
                    if version is None or version.tombstone:
                        continue
                    txn.put(rid, dict(version.row))
                    if self.predicate.matches(version.row):
                        self.gen.add(rid, version.xmin)
                        self.stats["index_adds"] += 1
                    self.stats["rows_rewritten"] += 1
                txn.commit()
                with target.lock:
                    self.stats["activation_seq"] = target.activate(self.gen)
                self.stats["heap_rewrite_bytes"] = target.heap.bytes_written
            finally:
                target.close()
        finally:
            e.resume_writes()
        return self.gen
