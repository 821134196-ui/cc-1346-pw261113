"""追加式 JSON-lines 记录文件，并统计写入字节数（用于写放大测量）。

每个文件一行一个 JSON 记录，天然顺序追加、顺序扫描；写入字节按编码后的实际长度累计。
"""

from __future__ import annotations

import json
import os
from typing import Any, Iterator


class CountingAppender:
    """以追加模式打开的记录文件，维护 bytes_written 计数。"""

    def __init__(self, path: str):
        self.path = path
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._fh = open(path, "a", encoding="utf-8")
        self.bytes_written = os.path.getsize(path)
        self.lines_written = 0

    def append(self, record: dict[str, Any]) -> int:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
        data = line.encode("utf-8")
        self._fh.write(line)
        self._fh.flush()
        self.bytes_written += len(data)
        self.lines_written += 1
        return len(data)

    def close(self) -> None:
        self._fh.close()


def scan(path: str) -> Iterator[dict[str, Any]]:
    """顺序扫描一个记录文件，逐行 yield JSON 记录；文件不存在则为空。"""
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                yield json.loads(line)
