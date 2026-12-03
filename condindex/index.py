"""条件索引代（index generation）。

一次索引条件变更会产生一个新的「代」。每代有独立的条目日志和生命周期状态：

- BUILDING：后台构建中，不对外提供查询；
- ACTIVE ：服务当前快照的查询；
- FROZEN：被新一代取代，但旧快照查询仍可能需要它（只接受构建器追赶写入，
          提交路径不再维护）；
- RETIRED：没有任何存活快照需要它，可以回收。

条目日志为 append-only，add/remove 都落盘，重放即可重建内存映射。
关键不变量：**在线构建只做 add（超集语义），过期条目交给查询时重检过滤**。
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field
from typing import Any, Optional

from .predicate import Predicate
from .recordio import CountingAppender, scan

BUILDING = "building"
ACTIVE = "active"
FROZEN = "frozen"
RETIRED = "retired"


@dataclass
class IndexGeneration:
    gen_id: int
    predicate: Predicate
    datadir: str
    state: str = BUILDING
    # 是否「可信」：完成全部追赶并切换的代才置 True。
    # 朴素构建产出的残缺代永远为 False，planner 据此拒绝使用并保守回退。
    trusted: bool = False
    # row_id -> 使其进入索引的版本提交序号（xmin）
    members: dict[int, int] = field(default_factory=dict)
    entries_added: int = 0
    entries_removed: int = 0
    bytes_written: int = 0
    lock: threading.RLock = field(default_factory=threading.RLock)
    _app: Optional[CountingAppender] = None

    @property
    def path(self) -> str:
        return os.path.join(self.datadir, f"gen{self.gen_id}", "entries.log")

    @classmethod
    def open(cls, gen_id: int, predicate: Predicate, datadir: str,
             state: str = BUILDING) -> "IndexGeneration":
        gen = cls(gen_id=gen_id, predicate=predicate, datadir=datadir, state=state)
        os.makedirs(os.path.dirname(gen.path), exist_ok=True)
        gen._app = CountingAppender(gen.path)
        for rec in scan(gen.path):
            rid = rec["row_id"]
            if rec.get("removed"):
                gen.members.pop(rid, None)
            else:
                gen.members[rid] = rec["seq"]
                gen.entries_added += 1
        gen.bytes_written = gen._app.bytes_written
        return gen

    def add(self, row_id: int, seq: int) -> bool:
        """幂等加入。已是成员则不重复写（追赶 WAL 会反复看到同一行）。"""
        with self.lock:
            if row_id in self.members:
                return False
            self.members[row_id] = seq
            self._app.append({"row_id": row_id, "seq": seq})
            self.entries_added += 1
            self.bytes_written = self._app.bytes_written
            return True

    def remove(self, row_id: int) -> bool:
        """物理移除（仅在确认没有旧快照需要该条目时安全）。"""
        with self.lock:
            if row_id not in self.members:
                return False
            del self.members[row_id]
            self._app.append({"row_id": row_id, "removed": True})
            self.entries_removed += 1
            self.bytes_written = self._app.bytes_written
            return True

    def contains(self, row_id: int) -> bool:
        with self.lock:
            return row_id in self.members

    def candidate_ids(self) -> list[int]:
        with self.lock:
            return sorted(self.members.keys())

    def to_meta(self) -> dict[str, Any]:
        return {"gen_id": self.gen_id, "predicate": self.predicate.to_dict(),
                "state": self.state, "trusted": self.trusted}

    def close(self) -> None:
        if self._app:
            self._app.close()
