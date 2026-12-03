"""多版本表存储（极简 MVCC 堆表）。

每个 row_id 维护一条版本链；只有提交后的版本会带上 [xmin, xmax) 提交序号区间：

- put 版本：xmin = 提交序号；被后来的 put/del 取代时把旧版本 xmax 置为新序号；
- del 版本：墓碑（tombstone=True），同样占一段区间。

快照看到的是满足 xmin <= snapshot_seq < xmax 的唯一版本（xmax 为 None 表示仍生效）。
未提交版本只活在事务对象里，提交时才进入版本链，因此扫描堆表不会读到脏数据。
"""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass, field
from typing import Optional

from .recordio import CountingAppender, scan

HEAP_FILE = "heap.log"


@dataclass
class Version:
    row_id: int
    row: Optional[dict]          # None 表示删除墓碑
    xmin: int                    # 生效提交序号
    xmax: Optional[int] = None   # 失效提交序号；None = 仍生效
    tombstone: bool = False
    lsn: int = 0                 # 写入该版本的 WAL LSN（后台构建按它取最新版）


@dataclass
class Heap:
    """row_id -> 版本链（按 xmin 升序）。"""

    datadir: str
    versions: dict[int, list[Version]] = field(default_factory=dict)
    lock: threading.RLock = field(default_factory=threading.RLock)
    bytes_written: int = 0
    _app: Optional[CountingAppender] = None

    @classmethod
    def open(cls, datadir: str) -> "Heap":
        os.makedirs(datadir, exist_ok=True)
        heap = cls(datadir=datadir)
        heap._app = CountingAppender(os.path.join(datadir, HEAP_FILE))
        # 重放堆文件：崩溃恢复时据此重建版本链（WAL 则继续服务后台追赶）
        for rec in scan(heap._app.path):
            v = Version(
                row_id=rec["row_id"],
                row=rec.get("row"),
                xmin=rec["xmin"],
                xmax=rec.get("xmax"),
                tombstone=rec.get("tombstone", False),
                lsn=rec.get("lsn", 0),
            )
            heap.versions.setdefault(rec["row_id"], []).append(v)
        heap.bytes_written = heap._app.bytes_written
        return heap

    def commit_version(
        self, row_id: int, row: Optional[dict], seq: int, lsn: int
    ) -> Version:
        """提交一个新版本（row=None 为删除），关闭旧版本的 xmax 区间。"""
        with self.lock:
            chain = self.versions.setdefault(row_id, [])
            if chain and chain[-1].xmax is None:
                chain[-1].xmax = seq
            v = Version(
                row_id=row_id,
                row=row,
                xmin=seq,
                tombstone=row is None,
                lsn=lsn,
            )
            chain.append(v)
            self._app.append(
                {
                    "row_id": row_id,
                    "row": row,
                    "xmin": seq,
                    "xmax": None,
                    "tombstone": v.tombstone,
                    "lsn": lsn,
                }
            )
            self.bytes_written = self._app.bytes_written
            return v

    def visible_at(self, row_id: int, snapshot_seq: int) -> Optional[dict]:
        """返回某快照下 row_id 的可见行；不可见或已删除返回 None。"""
        with self.lock:
            for v in reversed(self.versions.get(row_id, ())):
                if v.xmin <= snapshot_seq and (v.xmax is None or snapshot_seq < v.xmax):
                    return None if v.tombstone else v.row
            return None

    def latest_committed(self, row_id: int) -> Optional[Version]:
        """最新已提交版本（可能是墓碑）；不存在返回 None。供 WAL 追赶做重评估。"""
        with self.lock:
            chain = self.versions.get(row_id)
            return chain[-1] if chain else None

    def all_row_ids(self) -> list[int]:
        with self.lock:
            return sorted(self.versions.keys())

    def snapshot_scan(self) -> list[tuple[int, Optional[Version]]]:
        """当前时刻的一致性快照扫描：每个 row_id 的最新已提交版本。"""
        with self.lock:
            return [(rid, chain[-1]) for rid, chain in sorted(self.versions.items())]

    def count_live_at(self, snapshot_seq: int) -> int:
        return sum(
            1
            for rid in self.all_row_ids()
            if self.visible_at(rid, snapshot_seq) is not None
        )

    def close(self) -> None:
        if self._app:
            self._app.close()
