"""表引擎：事务 / 多版本快照 / 提交时索引维护 / 查询计划切换 / 审计。

线程模型：一把 RLock 保护所有共享状态。提交路径很短（追加 WAL + 追加堆版本 +
对 ACTIVE 代做 add-only 维护），后台构建在锁外做重活，只在处理增量和切换时短暂取锁。
"""

from __future__ import annotations

import json
import os
import threading
from dataclasses import dataclass, field
from typing import Any, Optional

from .heap import Heap
from .index import ACTIVE, BUILDING, FROZEN, RETIRED, IndexGeneration
from .predicate import Predicate, covers
from .wal import WAL

MANIFEST_FILE = "manifest.json"


@dataclass
class Plan:
    kind: str                 # INDEX / FULL_SCAN
    gen_id: Optional[int]
    reason: str
    candidates: int = 0       # 索引路径探测的候选数（含过期条目）
    rows_examined: int = 0    # 实际检查的行数
    result_rows: int = 0
    stale_filtered: int = 0   # 候选存在但重检不通过（过期条目，安全）


@dataclass
class Txn:
    """事务即快照：begin 时刻取已提交序号 snapshot_seq，读不到之后的提交。"""

    txn_id: int
    snapshot_seq: int
    read_only: bool
    pending: dict[int, tuple[str, Optional[dict]]] = field(default_factory=dict)
    closed: bool = False

    # 下面三个引用由 Engine 注入
    _engine: Optional["Engine"] = None

    def get(self, row_id: int) -> Optional[dict]:
        self._check_open()
        # 本事务未提交的写入对自身可见
        if row_id in self.pending:
            op, row = self.pending[row_id]
            return None if op == "del" else row
        return self._engine.heap.visible_at(row_id, self.snapshot_seq)

    def put(self, row_id: int, row: dict) -> None:
        self._check_open()
        if self.read_only:
            raise RuntimeError("只读事务不能写入")
        self.pending[row_id] = ("put", dict(row))

    def delete(self, row_id: int) -> None:
        self._check_open()
        if self.read_only:
            raise RuntimeError("只读事务不能写入")
        self.pending[row_id] = ("del", None)

    def scan(self) -> list[tuple[int, dict]]:
        """全表扫描：快照下所有存活行（基准答案来源）。"""
        self._check_open()
        out = []
        for rid in self._engine.heap.all_row_ids():
            row = self.get(rid)
            if row is not None:
                out.append((rid, row))
        return out

    def query(self, predicate: Predicate) -> tuple[list[tuple[int, dict]], Plan]:
        self._check_open()
        return self._engine.query(self, predicate)

    def commit(self) -> int:
        return self._engine.commit(self)

    def rollback(self) -> None:
        self._engine._end_txn(self)

    def close(self) -> None:
        self._engine._end_txn(self)

    def _check_open(self) -> None:
        if self.closed:
            raise RuntimeError("事务已关闭")


# 只读快照就是只读事务，对外起个语义化别名
Snapshot = Txn


class Engine:
    def __init__(self, datadir: str):
        os.makedirs(datadir, exist_ok=True)
        self.datadir = datadir
        self.lock = threading.RLock()
        self.heap = Heap.open(datadir)
        self.wal = WAL(datadir)
        self.generations: dict[int, IndexGeneration] = {}
        self.generation_order: list[int] = []   # 新 -> 旧
        self.active_gen_id: Optional[int] = None
        self.committed_seq = 0
        self.next_gen_id = 1
        self.next_txn_id = 1
        self.alive_txns: dict[int, Txn] = {}
        # 写入暂停（整表重写构建用）：暂停期间提交在锁外排队等待
        self._writes_paused = False
        self._write_cond = threading.Condition(self.lock)
        self.commit_waits = 0   # 提交因写入暂停而真正排队的次数
        self.counters = {
            "index_queries": 0,
            "fallback_full_scans": 0,
            "rows_examined_index": 0,
            "rows_examined_scan": 0,
            "stale_filtered": 0,
        }
        self._recover()

    # ---------------- 打开 / 恢复 / 清单 ----------------

    def _recover(self) -> None:
        mpath = os.path.join(self.datadir, MANIFEST_FILE)
        # 已提交序号以堆表中的最大 xmin 为准
        max_seq = 0
        for chain in self.heap.versions.values():
            for v in chain:
                max_seq = max(max_seq, v.xmin)
        self.committed_seq = max_seq
        if os.path.exists(mpath):
            with open(mpath, encoding="utf-8") as fh:
                m = json.load(fh)
            self.next_gen_id = m["next_gen_id"]
            for meta in m["generations"]:
                gen = IndexGeneration.open(
                    meta["gen_id"],
                    Predicate.from_dict(meta["predicate"]),
                    self.datadir,
                    state=meta["state"],
                )
                gen.activation_seq = meta.get("activation_seq", 0)
                gen.freeze_seq = meta.get("freeze_seq", 0)
                # 崩溃时未构建完的代不可用（WAL 追赶未完成，可能漏条目）
                if gen.state == BUILDING:
                    gen.state = RETIRED
                gen.trusted = meta.get("trusted", False)
                self.generations[gen.gen_id] = gen
            self.generation_order = m["generation_order"]
            self.active_gen_id = m.get("active_gen_id")
            if self.active_gen_id and self.generations[self.active_gen_id].state != ACTIVE:
                self.active_gen_id = None

    def _write_manifest(self) -> None:
        m = {
            "next_gen_id": self.next_gen_id,
            "active_gen_id": self.active_gen_id,
            "generation_order": self.generation_order,
            "generations": [
                {
                    **g.to_meta(),
                    "activation_seq": getattr(g, "activation_seq", 0),
                    "freeze_seq": getattr(g, "freeze_seq", 0),
                }
                for g in (self.generations[i] for i in self.generation_order)
            ],
        }
        tmp = os.path.join(self.datadir, MANIFEST_FILE + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(m, fh, ensure_ascii=False, indent=2)
        os.replace(tmp, os.path.join(self.datadir, MANIFEST_FILE))

    # ---------------- 事务 ----------------

    def begin(self, read_only: bool = False) -> Txn:
        with self.lock:
            txn = Txn(
                txn_id=self.next_txn_id,
                snapshot_seq=self.committed_seq,
                read_only=read_only,
                _engine=self,
            )
            self.next_txn_id += 1
            self.alive_txns[txn.txn_id] = txn
            return txn

    def snapshot(self) -> Snapshot:
        return self.begin(read_only=True)

    def _end_txn(self, txn: Txn) -> None:
        with self.lock:
            txn.closed = True
            self.alive_txns.pop(txn.txn_id, None)
            self._gc_generations()

    def pause_writes(self) -> None:
        """阻塞后续提交（整表重写构建持有「重写锁」期间使用）。"""
        with self._write_cond:
            self._writes_paused = True

    def resume_writes(self) -> None:
        with self._write_cond:
            self._writes_paused = False
            self._write_cond.notify_all()

    def _wait_writable(self, txn: Txn) -> None:
        """提交在重写锁外排队；统计等待次数供演示写停摆。"""
        with self._write_cond:
            while self._writes_paused and not txn.closed:
                self.commit_waits += 1
                self._write_cond.wait()

    def commit(self, txn: Txn) -> int:
        self._wait_writable(txn)
        with self.lock:
            if txn.closed:
                raise RuntimeError("事务已关闭")
            if txn.read_only:
                self._end_txn(txn)
                return txn.snapshot_seq
            if not txn.pending:
                self._end_txn(txn)
                return txn.snapshot_seq
            seq = self.committed_seq + 1
            changes = []
            for rid, (op, row) in sorted(txn.pending.items()):
                changes.append(
                    {"op": op, "row_id": rid, "row": row}
                )
            lsn = self.wal.append_commit(txn.txn_id, changes, seq)
            active = [
                g for g in self.generations.values() if g.state == ACTIVE
            ]
            for rid, (op, row) in sorted(txn.pending.items()):
                v = self.heap.commit_version(rid, row, seq, lsn)
                # 关键：ACTIVE 代只做 add-only 超集维护，永不就地删除。
                # 旧快照仍可能需要「过期但未删除」的条目，重检负责过滤。
                if op == "put":
                    for gen in active:
                        if gen.predicate.matches(row):
                            gen.add(rid, seq)
            self.committed_seq = seq
            self._end_txn(txn)
            return seq

    # ---------------- 索引代生命周期 ----------------

    def new_generation(self, predicate: Predicate) -> IndexGeneration:
        with self.lock:
            gid = self.next_gen_id
            self.next_gen_id += 1
            gen = IndexGeneration.open(gid, predicate, self.datadir, BUILDING)
            gen.activation_seq = 0
            gen.freeze_seq = 0
            gen.build_snapshot_lsn = self.wal.last_lsn
            self.generations[gid] = gen
            self.generation_order.insert(0, gid)
            self._write_manifest()
            return gen

    def activate(self, new_gen: IndexGeneration, *, retire_old: bool = False) -> int:
        """切换查询计划：新代 ACTIVE；旧 ACTIVE 代 FROZEN（或朴素模式直接 RETIRED）。"""
        with self.lock:
            seq = self.committed_seq
            old_id = self.active_gen_id
            if old_id is not None and old_id != new_gen.gen_id:
                old = self.generations[old_id]
                if retire_old:
                    # 朴素构建的做法：立刻丢弃旧索引 —— 旧快照查询将被迫回退/出错
                    old.state = RETIRED
                else:
                    old.state = FROZEN
                    old.freeze_seq = seq
            new_gen.state = ACTIVE
            new_gen.activation_seq = seq
            new_gen.trusted = not retire_old
            self.active_gen_id = new_gen.gen_id
            self._write_manifest()
            self._gc_generations()
            return seq

    def _gc_generations(self) -> None:
        """没有任何存活快照需要的 FROZEN 代可以回收。"""
        if not self.alive_txns:
            min_snap = self.committed_seq + 1
        else:
            min_snap = min(t.snapshot_seq for t in self.alive_txns.values())
        for gen in self.generations.values():
            if gen.state == FROZEN and gen.freeze_seq < min_snap:
                gen.state = RETIRED
                self._write_manifest()

    # ---------------- 查询计划 ----------------

    def choose_generation(
        self, snap: Txn, predicate: Predicate
    ) -> tuple[Optional[IndexGeneration], str]:
        """返回可用索引代；不可用时给出回退原因。"""
        with self.lock:
            for gid in self.generation_order:
                gen = self.generations[gid]
                if not gen.trusted:
                    # 残缺代（朴素构建/未完成追赶）绝不参与查询
                    continue
                if not covers(gen.predicate, predicate):
                    continue
                if gen.state == ACTIVE:
                    # 快照比索引还老：构建开始前就已删除/不同的行可能漏建，
                    # 不能用，保守回退（见 out/report.md 场景 C）。
                    if snap.snapshot_seq >= gen.activation_seq:
                        return gen, "active 覆盖查询谓词"
                    continue
                if gen.state == FROZEN:
                    # 旧索引只服务切换前的快照
                    if snap.snapshot_seq <= gen.freeze_seq:
                        return gen, "frozen 旧索引服务旧快照"
                    continue
                # BUILDING / RETIRED 不参与
            if any(g.state == BUILDING for g in self.generations.values()):
                return None, "目标索引仍在后台构建，构建中的代不可信，回退全表扫描"
            return None, "没有索引代覆盖该谓词或快照版本，保守回退全表扫描"

    def full_scan(
        self, snap: Txn, predicate: Predicate
    ) -> tuple[list[tuple[int, dict]], Plan]:
        all_rows = snap.scan()
        rows = [(rid, row) for rid, row in all_rows if predicate.matches(row)]
        examined = len(all_rows)
        self.counters["fallback_full_scans"] += 1
        self.counters["rows_examined_scan"] += examined
        plan = Plan(
            kind="FULL_SCAN",
            gen_id=None,
            reason="保守回退",
            rows_examined=examined,
            result_rows=len(rows),
        )
        return rows, plan

    def query(
        self, snap: Txn, predicate: Predicate
    ) -> tuple[list[tuple[int, dict]], Plan]:
        gen, reason = self.choose_generation(snap, predicate)
        if gen is None:
            return self.full_scan(snap, predicate)
        out = []
        stale = 0
        for rid in gen.candidate_ids():
            row = snap.get(rid)  # MVCC 可见性 + 本事务改动
            if row is None:
                stale += 1
                continue
            if not predicate.matches(row):
                stale += 1            # 过期条目：重检过滤（安全）
                continue
            out.append((rid, row))
        self.counters["index_queries"] += 1
        self.counters["rows_examined_index"] += gen_candidates_count(gen)
        self.counters["stale_filtered"] += stale
        plan = Plan(
            kind="INDEX",
            gen_id=gen.gen_id,
            reason=reason,
            candidates=gen_candidates_count(gen),
            rows_examined=gen_candidates_count(gen),
            result_rows=len(out),
            stale_filtered=stale,
        )
        return out, plan

    def force_query(
        self, snap: Txn, predicate: Predicate, gen: IndexGeneration
    ) -> tuple[list[tuple[int, dict]], Plan]:
        """强制走指定索引代（审计/演示用，绕过 planner）。"""
        out, stale = [], 0
        for rid in gen.candidate_ids():
            row = snap.get(rid)
            if row is None or not predicate.matches(row):
                stale += 1
                continue
            out.append((rid, row))
        plan = Plan(
            kind="INDEX_FORCED",
            gen_id=gen.gen_id,
            reason="强制使用（审计）",
            candidates=len(gen.candidate_ids()),
            rows_examined=len(gen.candidate_ids()),
            result_rows=len(out),
            stale_filtered=stale,
        )
        return out, plan

    def audit(
        self,
        snap: Txn,
        predicate: Predicate,
        gen: Optional[IndexGeneration] = None,
    ) -> dict[str, Any]:
        """对比索引结果与全表扫描基准，区分「漏索引」和「过期条目」。"""
        baseline, _ = self.full_scan(snap, predicate)
        base_ids = {rid for rid, _ in baseline}
        if gen is None:
            got, plan = self.query(snap, predicate)
        else:
            got, plan = self.force_query(snap, predicate, gen)
        got_ids = {rid for rid, _ in got}
        return {
            "gen_id": plan.gen_id,
            "plan_kind": plan.kind,
            "baseline_rows": len(base_ids),
            "index_rows": len(got_ids),
            "missing_ids": sorted(base_ids - got_ids),   # false negative：危险！
            "extra_ids": sorted(got_ids - base_ids),     # 正常情况下应为空
            "stale_filtered": plan.stale_filtered,       # false positive：重检可救
            "correct": base_ids == got_ids,
        }

    # ---------------- 统计 ----------------

    def reset_counters(self) -> None:
        for k in self.counters:
            self.counters[k] = 0

    def bytes_summary(self) -> dict[str, int]:
        """各部分持久化写入字节（写放大口径）。"""
        with self.lock:
            return {
                "wal_bytes": self.wal.bytes_written,
                "heap_bytes": self.heap.bytes_written,
                "index_bytes": sum(g.bytes_written for g in self.generations.values()),
                "index_bytes_by_gen": {
                    str(g.gen_id): g.bytes_written for g in self.generations.values()
                },
            }

    def close(self) -> None:
        with self.lock:
            if getattr(self, "_closed", False):
                return
            self._closed = True
            self._write_manifest()
            for gen in self.generations.values():
                gen.close()
            self.wal.close()
            self.heap.close()


def gen_candidates_count(gen: IndexGeneration) -> int:
    with gen.lock:
        return len(gen.members)
