"""漏索引危险复现：并发更新 + 扫描暂停。

同一个场景跑两遍（naive / online），每个关键时点都用「全表扫描」作为基准答案，
再对比索引路径的结果，输出到 out/ 供对比。

场景时间线（N=200 行，row i 的 v=i）：
  T0  建表，初始索引代条件 v < 50
  T1  打开旧快照 S_old（之后一直持有，模拟长查询/长事务）
  T2  启动新条件 v >= 50 的后台构建，在扫描检查点暂停
  T3  并发提交：row 0..39  改成 v=600+i（退出旧索引、加入新索引）
              row 50..89 改成 v=-1-i （加入旧索引、退出新索引）
  T4  恢复构建；朴素构建不追赶 WAL，在线构建追赶后切换
  T5  打开新快照 S_new，分别按新/旧谓词做全表扫描基准与索引结果对比
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from condindex.builder import NaiveBuilder, OnlineBuilder
from condindex.engine import Engine
from condindex.predicate import Predicate
from condindex.planner import plan

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "out")

NEW_PRED = Predicate("v", ">=", 50)
OLD_PRED = Predicate("v", "<", 50)
N = 200


def build_scenario(mode: str, datadir: str) -> dict:
    if os.path.exists(datadir):
        shutil.rmtree(datadir)
    e = Engine(datadir)

    timeline = []

    def log(step, **kw):
        entry = {"step": step, "committed_seq": e.committed_seq, **kw}
        timeline.append(entry)
        return entry

    # T0 初始数据 + 初始索引
    t = e.begin()
    for i in range(N):
        t.put(i, {"id": i, "v": i})
    t.commit()
    g0 = OnlineBuilder(e, OLD_PRED).run()
    log("T0 建表并构建初始索引 v < 50", active_gen=g0.gen_id)

    # T1 旧快照
    s_old = e.snapshot()
    log("T1 打开旧快照 S_old", snapshot_seq=s_old.snapshot_seq)

    # T2 启动构建并暂停在扫描检查点
    builder_cls = NaiveBuilder if mode == "naive" else OnlineBuilder
    b = builder_cls(e, NEW_PRED)
    b.start()
    th = b.run_in_thread()
    gate = b.scan_gate
    gate.wait_reached(timeout=10)
    log("T2 后台构建在扫描检查点暂停", building_gen=b.gen.gen_id,
        wal_lsn_at_build_start=b.snapshot_lsn)

    # T3 并发提交：记录同时加入一个索引、退出另一个
    w = e.begin()
    for i in range(40):
        w.put(i, {"id": i, "v": 600 + i})
    for i in range(50, 90):
        w.put(i, {"id": i, "v": -1 - i})
    seq3 = w.commit()
    log("T3 暂停期间并发提交：0..39 升入新条件，50..89 降入旧条件",
        commit_seq=seq3, wal_last_lsn=e.wal.last_lsn)

    # T4 恢复
    gate.resume()
    if hasattr(b, "catchup_gate"):
        b.catchup_gate.resume()
    th.join(timeout=15)
    if th.is_alive():
        raise RuntimeError("构建线程未结束")
    states = {gid: g.state for gid, g in e.generations.items()}
    trusted = {gid: g.trusted for gid, g in e.generations.items()}
    log("T4 构建结束并切换", gen_states=states, gen_trusted=trusted,
        builder_stats=getattr(b, "stats", {}))

    # T5 新快照 + 四组对比
    s_new = e.snapshot()
    log("T5 打开新快照 S_new", snapshot_seq=s_new.snapshot_seq)

    comparisons = []
    for tag, snap in (("S_new 新快照", s_new), ("S_old 旧快照", s_old)):
        for pred_tag, pred in (("新谓词 v>=50", NEW_PRED),
                               ("旧谓词 v<50", OLD_PRED)):
            baseline, bplan = e.full_scan(snap, pred)
            base_ids = sorted(rid for rid, _ in baseline)
            decision = plan(e, snap, pred)
            got, qplan = snap.query(pred)
            got_ids = sorted(rid for rid, _ in got)
            comparisons.append({
                "snapshot": tag,
                "predicate": pred_tag,
                "full_scan_rows": len(base_ids),
                "full_scan_ids_sample": base_ids[:8],
                "planner": {"use_index": decision.use_index,
                            "gen_id": decision.gen_id,
                            "reason": decision.reason},
                "executed_plan": qplan.kind,
                "plan_gen_id": qplan.gen_id,
                "index_candidates": qplan.candidates,
                "stale_filtered_by_recheck": qplan.stale_filtered,
                "result_rows": len(got_ids),
                "result_ids_sample": got_ids[:8],
                "matches_full_scan": base_ids == got_ids,
            })

    # 强制走新代（绕过 planner）：朴素模式下直接暴露漏索引
    forced_new, fplan = e.force_query(s_new, NEW_PRED, b.gen)
    baseline_new, _ = e.full_scan(s_new, NEW_PRED)
    base_new = {rid for rid, _ in baseline_new}
    forced_audit = {
        "gen_id": b.gen.gen_id,
        "gen_trusted": b.gen.trusted,
        "full_scan_rows": len(base_new),
        "forced_index_rows": len(forced_new),
        "missing_ids": sorted(base_new - {rid for rid, _ in forced_new}),
        "note": "强制使用新代：missing 即漏索引(false negative)，重检无法补救",
    }

    bytes_summary = e.bytes_summary()
    e.close()
    s_old.close()
    return {
        "mode": mode,
        "n_rows": N,
        "timeline": timeline,
        "comparisons": comparisons,
        "forced_new_generation_audit": forced_audit,
        "bytes_written": bytes_summary,
    }


def render_text(report: dict) -> str:
    lines = []
    lines.append(f"# 漏索引复现报告 —— 模式: {report['mode'].upper()}（N={report['n_rows']}）")
    lines.append("")
    lines.append("## 时间线")
    for e_ in report["timeline"]:
        lines.append("- " + json.dumps(e_, ensure_ascii=False))
    lines.append("")
    lines.append("## 全表扫描 vs 查询计划结果（全表扫描为基准答案）")
    header = ("快照", "谓词", "全表扫描行数", "planner 决策", "实际计划",
              "候选/重检过滤", "结果行数", "与全表扫描一致")
    lines.append("| " + " | ".join(header) + " |")
    lines.append("|" + "---|" * len(header))
    for c in report["comparisons"]:
        dec = ("索引代" + str(c["planner"]["gen_id"])) if c["planner"]["use_index"] \
            else "回退全表扫描"
        cand = f"{c['index_candidates']}/{c['stale_filtered_by_recheck']}"
        lines.append("| " + " | ".join([
            c["snapshot"], c["predicate"], str(c["full_scan_rows"]),
            dec, c["executed_plan"], cand, str(c["result_rows"]),
            "是" if c["matches_full_scan"] else "否 !!",
        ]) + " |")
    lines.append("")
    a = report["forced_new_generation_audit"]
    lines.append("## 强制走新一代（绕过 planner）")
    lines.append(f"- 新一代 trusted={a['gen_trusted']}")
    lines.append(f"- 全表扫描基准行数: {a['full_scan_rows']}，"
                 f"强制索引返回行数: {a['forced_index_rows']}")
    lines.append(f"- 漏索引 missing_ids 数量: {len(a['missing_ids'])}，"
                 f"样例: {a['missing_ids'][:12]}")
    lines.append("")
    b = report["bytes_written"]
    lines.append("## 持久化写字节")
    lines.append(f"- WAL: {b['wal_bytes']} B；堆表: {b['heap_bytes']} B；"
                 f"索引合计: {b['index_bytes']} B {b['index_bytes_by_gen']}")
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["naive", "online", "both"], default="both")
    ap.add_argument("--keep-db", action="store_true")
    args = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    modes = ["naive", "online"] if args.mode == "both" else [args.mode]

    summaries = []
    for mode in modes:
        datadir = os.path.join(OUT, f"db-repro-{mode}")
        report = build_scenario(mode, datadir)
        with open(os.path.join(OUT, f"repro-{mode}.json"), "w",
                  encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2)
        text = render_text(report)
        with open(os.path.join(OUT, f"repro-{mode}.md"), "w",
                  encoding="utf-8") as fh:
            fh.write(text)
        print(text)
        a = report["forced_new_generation_audit"]
        summaries.append({
            "mode": mode,
            "forced_missing": len(a["missing_ids"]),
            "all_plans_match_scan": all(c["matches_full_scan"]
                                        for c in report["comparisons"]),
        })
        if not args.keep_db:
            shutil.rmtree(datadir, ignore_errors=True)
    with open(os.path.join(OUT, "repro-summary.json"), "w",
              encoding="utf-8") as fh:
        json.dump(summaries, fh, ensure_ascii=False, indent=2)
    print("结果已写入 out/repro-{naive,online}.{json,md} 与 out/repro-summary.json")


if __name__ == "__main__":
    main()
