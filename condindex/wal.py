"""写入日志（Write-Ahead Log）。

所有已提交的变更按全局单调 LSN 追加到 WAL。后台索引构建分两步：

1. 先扫描某一时刻的堆表快照（可能落后于实时写入）；
2. 再从快照对应的 LSN 之后「追赶」WAL，把漏掉的提交补上。

WAL 同时也是后台构建能够在写入不暂停的情况下收敛的关键。
"""

from __future__ import annotations

import os

from .recordio import CountingAppender, scan

WAL_FILE = "wal.log"


class WAL:
    """append-only 日志。LSN 采用自增整数（首条为 1）。"""

    def __init__(self, datadir: str):
        self.path = os.path.join(datadir, WAL_FILE)
        self._app = CountingAppender(self.path)
        self._next_lsn = self._app.lines_written

    def append_commit(self, txn_id: int, changes: list[dict], seq: int) -> int:
        """追加一条提交记录，返回其 LSN。

        记录格式：
          {"lsn": lsn, "txn": txn_id, "seq": 提交序号,
           "changes": [{"op": "put"/"del", "row_id": ..., "row": ...}]}
        """
        self._next_lsn += 1
        lsn = self._next_lsn
        self._app.append(
            {"lsn": lsn, "txn": txn_id, "seq": seq, "changes": changes}
        )
        return lsn

    def read_after(self, lsn: int) -> list[dict]:
        """读取 LSN 严格大于 lsn 的全部提交记录（按 LSN 顺序）。"""
        return [rec for rec in scan(self.path) if rec["lsn"] > lsn]

    @property
    def last_lsn(self) -> int:
        return self._next_lsn

    @property
    def bytes_written(self) -> int:
        return self._app.bytes_written

    def close(self) -> None:
        self._app.close()
