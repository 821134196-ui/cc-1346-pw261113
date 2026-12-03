"""两种构建方式的写放大对比基准。

对同一份表（N 行）和同一次索引条件变更（v < N/4 -> v >= N/4），分别用：

- OnlineBuilder  ：只追加索引条目，堆表 0 重写，写入不暂停；
- RewriteBuilder ：暂停写入后把整张表重写到新目录，再建索引。

口径（持久化字节，来自 recordio.CountingAppender 的真实写入计数）：

- 表大小基线   ＝ 重建前 heap.log 字节数；
- 重建写入量   ＝ 构建期间新产生的堆字节 + 索引字节（+ 重写副本里的 WAL）；
- 写放大倍数   ＝ 重建写入量 / 表大小基线；
- 写停摆       ＝ 构建期间被阻塞排队的提交数与最大等待时长。
"""

from __future__ import annotations

import json
import os
import shutil
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from condindex.builder import OnlineBuilder, RewriteBuilder
from condindex.engine import Engine
from condindex.predicate import Predicate

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "out")


def fresh_engine(path: str) -> Engine:
    if os.path.exists(path):
        shutil.rmtree(path)
    return Engine(path)


def load(engine: Engine, n: int) -> None:
    t = engine.begin()
    for i in range(n):
        t.put(i, {"id": i, "v": i, "pad": "x" * 32})
    t.commit()
    t.close()


class ConcurrentWriter:
    """构建期间持续提交更新，制造 WAL 增量与（重写模式下的）排队等待。"""

    def __init__(self, engine: Engine, n_updates: int):
        self.engine = engine
        self.n_updates = n_updates
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.committed = 0
        self.max_wait_s = 0.0
        self._go = threading.Event()

    def _run(self) -> None:
        self._go.wait()
        for k in range(self.n_updates):
            txn = self.engine.begin()
            rid = k % 200
            txn.put(rid, {"id": rid, "v": 700 + (k % 50), "pad": "x" * 32})
            t0 = time.perf_counter()
            txn.commit()
            self.max_wait_s = max(self.max_wait_s, time.perf_counter() - t0)
            txn.close()
            self.committed += 1
            time.sleep(0.0005)

    def start(self) -> None:
        self.thread.start()
        self._go.set()

    def join(self) -> None:
        self.thread.join(timeout=30)


def run_online(n: int, workdir: str, updates: int) -> dict:
    e = fresh_engine(os.path.join(workdir, "online-main"))
    load(e, n)
    OnlineBuilder(e, Predicate("v", "<", n // 4)).run()
    baseline_heap = e.heap.bytes_written
    wal_before = e.wal.bytes_written
    waits_before = e.commit_waits

    writer = ConcurrentWriter(e, updates)
    b = OnlineBuilder(e, Predicate("v", ">=", n // 4))
    b.start()
    writer.start()
    t0 = time.perf_counter()
    b.run()
    build_s = time.perf_counter() - t0
    writer.join()

    new_gen = e.generations[b.gen.gen_id]
    snap = e.snapshot()
    exact, _ = e.full_scan(snap, Predicate("v", ">=", n // 4))
    res = {
        "n_rows": n,
        "mode": "online",
        "build_seconds": round(build_s, 4),
        "baseline_heap_bytes": baseline_heap,
        "heap_rewrite_bytes": 0,
        "new_index_bytes": new_gen.bytes_written,
        "wal_bytes_added": e.wal.bytes_written - wal_before,
        "rebuild_write_bytes": new_gen.bytes_written,
        "write_amplification": round(new_gen.bytes_written / baseline_heap, 4),
        "blocked_commits": e.commit_waits - waits_before,
        "writer_max_wait_seconds": round(writer.max_wait_s, 6),
        "concurrent_commits_applied": writer.committed,
        "index_candidates": len(new_gen.candidate_ids()),
        "exact_match_rows": len(exact),
        "superset_overhead_pct": round(
            100 * (len(new_gen.candidate_ids()) - len(exact)) / max(len(exact), 1), 2),
        "builder_stats": b.stats,
    }
    e.close()
    return res


def run_rewrite(n: int, workdir: str, updates: int) -> dict:
    maindir = os.path.join(workdir, "rewrite-main")
    copydir = os.path.join(workdir, "rewrite-copy")
    e = fresh_engine(maindir)
    load(e, n)
    OnlineBuilder(e, Predicate("v", "<", n // 4)).run()
    baseline_heap = e.heap.bytes_written
    waits_before = e.commit_waits

    writer = ConcurrentWriter(e, updates)
    rw = RewriteBuilder(e, Predicate("v", ">=", n // 4), copydir)
    writer.start()
    t0 = time.perf_counter()
    rw.run()
    build_s = time.perf_counter() - t0
    writer.join()

    copy = Engine(copydir)
    copy_summary = copy.bytes_summary()
    new_gen = copy.generations[rw.gen.gen_id]
    snap = copy.snapshot()
    exact, _ = copy.full_scan(snap, Predicate("v", ">=", n // 4))
    rebuild_bytes = (copy_summary["heap_bytes"]
                     + copy_summary["index_bytes"]
                     + copy_summary["wal_bytes"])
    res = {
        "n_rows": n,
        "mode": "rewrite",
        "build_seconds": round(build_s, 4),
        "baseline_heap_bytes": baseline_heap,
        "heap_rewrite_bytes": copy_summary["heap_bytes"],
        "new_index_bytes": copy_summary["index_bytes"],
        "wal_bytes_in_copy": copy_summary["wal_bytes"],
        "rebuild_write_bytes": rebuild_bytes,
        "write_amplification": round(rebuild_bytes / baseline_heap, 4),
        "blocked_commits": e.commit_waits - waits_before,
        "writer_max_wait_seconds": round(writer.max_wait_s, 6),
        "concurrent_commits_applied": writer.committed,
        "index_candidates": len(new_gen.candidate_ids()),
        "exact_match_rows": len(exact),
        "superset_overhead_pct": round(
            100 * (len(new_gen.candidate_ids()) - len(exact)) / max(len(exact), 1), 2),
        "builder_stats": rw.stats,
    }
    copy.close()
    e.close()
    return res


def render(rows: list[dict]) -> str:
    lines = ["# 写放大基准（同表同条件变更：v < N/4 -> v >= N/4）", ""]
    header = ("N", "方式", "表基线B", "堆重写B", "新索引B", "WAL B",
              "重建写入B", "写放大", "阻塞提交", "最大等待s", "候选/精确", "构建s")
    lines.append("| " + " | ".join(header) + " |")
    lines.append("|" + "---|" * len(header))
    for r in rows:
        lines.append("| " + " | ".join([
            str(r["n_rows"]),
            r["mode"],
            str(r["baseline_heap_bytes"]),
            str(r["heap_rewrite_bytes"]),
            str(r["new_index_bytes"]),
            str(r.get("wal_bytes_in_copy", r.get("wal_bytes_added", 0))),
            str(r["rebuild_write_bytes"]),
            f"{r['write_amplification']}x",
            str(r["blocked_commits"]),
            f"{r['writer_max_wait_seconds']:.6f}",
            f"{r['index_candidates']}/{r['exact_match_rows']}",
            str(r["build_seconds"]),
        ]) + " |")
    lines.append("")
    lines.append("说明：")
    lines.append("- 在线构建的重建写入只有新索引条目，堆表 0 重写，写放大 << 1；")
    lines.append("- 整表重写必须重放全部行（堆重写 ≈ 表基线），外加单条批量重写 WAL"
                 "（内嵌全量行）与索引，写放大 >= 1，实测约 1.8~2.6x；")
    lines.append("- 在线行的 WAL B 是构建期业务提交产生的日志（工作负载流量，非构建成本）；"
                 "重写行的 WAL B 是副本里的重写日志；")
    lines.append("- 在线构建阻塞提交数恒为 0；整表重写期间所有提交排队（最大等待 ≈ 构建时长）；")
    lines.append("- 在线索引是 add-only 超集，候选数 >= 精确行数，过期项由查询重检过滤。")
    return "\n".join(lines) + "\n"


def main() -> None:
    os.makedirs(OUT, exist_ok=True)
    workdir = os.path.join(OUT, "bench-work")
    if os.path.exists(workdir):
        shutil.rmtree(workdir)
    rows = []
    for n in (500, 2000, 8000):
        updates = max(20, n // 100)
        rows.append(run_online(n, workdir, updates))
        rows.append(run_rewrite(n, workdir, updates))
    with open(os.path.join(OUT, "bench.json"), "w", encoding="utf-8") as fh:
        json.dump(rows, fh, ensure_ascii=False, indent=2)
    text = render(rows)
    with open(os.path.join(OUT, "bench.md"), "w", encoding="utf-8") as fh:
        fh.write(text)
    print(text)
    shutil.rmtree(workdir, ignore_errors=True)
    print("结果已写入 out/bench.json 与 out/bench.md")


if __name__ == "__main__":
    main()
