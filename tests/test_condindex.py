"""condindex 单元测试：谓词覆盖、MVCC、在线构建、朴素缺陷、计划切换、恢复。"""

import os
import shutil
import tempfile
import threading
import time
import unittest

from condindex.builder import NaiveBuilder, OnlineBuilder, RewriteBuilder
from condindex.engine import Engine
from condindex.index import ACTIVE, FROZEN, RETIRED
from condindex.predicate import Predicate, covers
from condindex.planner import plan


class PredicateCoverTest(unittest.TestCase):
    def test_covers_basic(self):
        self.assertTrue(covers(Predicate("v", "<", 50), Predicate("v", "<", 30)))
        self.assertTrue(covers(Predicate("v", ">=", 10), Predicate("v", ">", 10)))
        self.assertTrue(covers(Predicate("v", "<=", 50), Predicate("v", "<=", 50)))
        # 反向不成立
        self.assertFalse(covers(Predicate("v", "<", 30), Predicate("v", "<", 50)))
        # 边界：严格不等式不能覆盖等号
        self.assertFalse(covers(Predicate("v", "<", 50), Predicate("v", "<=", 50)))
        self.assertTrue(covers(Predicate("v", "<=", 50), Predicate("v", "<", 50)))
        # 不同字段 / 不等式保守处理
        self.assertFalse(covers(Predicate("a", "<", 50), Predicate("b", "<", 30)))
        self.assertFalse(covers(Predicate("v", "!=", 3), Predicate("v", "<", 3)))


class EngineTestBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="condindex-test-")
        self._engines = []

    def tearDown(self):
        for eng in self._engines:
            try:
                eng.close()
            except Exception:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def engine(self, name: str = "db"):
        e = Engine(os.path.join(self.dir, name))
        self._engines.append(e)
        return e

    def load_rows(self, engine, n=200):
        """row i -> {"id": i, "v": i}，v 在 0..n-1 均匀分布。"""
        txn = engine.begin()
        for i in range(n):
            txn.put(i, {"id": i, "v": i})
        txn.commit()
        txn.close()


class MvcCTest(EngineTestBase):
    def test_snapshot_isolation(self):
        e = self.engine()
        self.load_rows(e, 10)
        old = e.snapshot()                       # seq=1 的旧快照
        txn = e.begin()
        txn.put(0, {"id": 0, "v": 999})
        txn.delete(1)
        seq = txn.commit()
        self.assertEqual(seq, 2)
        # 旧快照读旧值、已删行仍可见
        self.assertEqual(old.get(0)["v"], 0)
        self.assertEqual(old.get(1)["v"], 1)
        new = e.snapshot()
        self.assertEqual(new.get(0)["v"], 999)
        self.assertIsNone(new.get(1))
        e.close()

    def test_full_scan_baseline(self):
        e = self.engine()
        self.load_rows(e, 200)
        snap = e.snapshot()
        rows, p = e.full_scan(snap, Predicate("v", "<", 50))
        self.assertEqual(len(rows), 50)
        self.assertEqual(p.kind, "FULL_SCAN")
        self.assertEqual(p.rows_examined, 200)
        e.close()


class OnlineBuildTest(EngineTestBase):
    def test_online_build_catches_up_without_pause(self):
        e = self.engine()
        self.load_rows(e, 200)
        # 初始索引：v < 50
        b0 = OnlineBuilder(e, Predicate("v", "<", 50))
        g0 = b0.run()
        self.assertEqual(g0.state, ACTIVE)
        snap = e.snapshot()
        audit = e.audit(snap, Predicate("v", "<", 50))
        self.assertTrue(audit["correct"])
        self.assertEqual(audit["baseline_rows"], 50)

        # 改条件为 v >= 50（旧成员几乎整体退出、新成员加入）
        b1 = OnlineBuilder(e, Predicate("v", ">=", 50))
        g1 = b1.run()
        self.assertEqual(g0.state, FROZEN)          # 旧代保留
        self.assertEqual(g1.state, ACTIVE)
        snap2 = e.snapshot()
        audit = e.audit(snap2, Predicate("v", ">=", 50))
        self.assertTrue(audit["correct"])
        self.assertEqual(audit["baseline_rows"], 150)
        # 旧快照继续走 FROZEN 旧索引
        d = plan(e, snap, Predicate("v", "<", 50))
        self.assertTrue(d.use_index)
        self.assertEqual(d.gen_id, g0.gen_id)
        old_rows, old_plan = snap.query(Predicate("v", "<", 50))
        self.assertEqual(len(old_rows), 50)
        self.assertEqual(old_plan.gen_id, g0.gen_id)
        e.close()

    def test_online_build_with_concurrent_updates_during_pause(self):
        """核心场景：扫描暂停期间，更新让记录同时退出旧索引、加入新索引。"""
        e = self.engine()
        self.load_rows(e, 200)
        OnlineBuilder(e, Predicate("v", "<", 50)).run()

        b = OnlineBuilder(e, Predicate("v", ">=", 50))
        b.start()
        t = b.run_in_thread()
        self.assertTrue(b.scan_gate.wait_reached())
        # 构建线程已挂在检查点。并发提交：把 0..39 的 v 改成 600+（进入新索引），
        # 把 50..89 的 v 改成 -1（退出新索引、同时加入旧索引）。
        writer = e.begin()
        for i in range(40):
            writer.put(i, {"id": i, "v": 600 + i})
        for i in range(50, 90):
            writer.put(i, {"id": i, "v": -1 - i})
        writer.commit()
        b.scan_gate.resume()
        b.catchup_gate.resume()
        t.join(timeout=10)
        self.assertFalse(t.is_alive())

        snap = e.snapshot()
        # 新索引（v>=50）：原 150 行中 50..89 离开 -> 110；0..39 加入 -> 40，共 150
        audit_new = e.audit(snap, Predicate("v", ">=", 50))
        self.assertTrue(audit_new["correct"], audit_new)
        self.assertEqual(audit_new["baseline_rows"], 150)
        # 旧条件 v<50：0..39 离开 -> 0..49 剩 10；50..89 加入 -> 40，共 50
        audit_old = e.audit(snap, Predicate("v", "<", 50))
        self.assertTrue(audit_old["correct"], audit_old)
        self.assertEqual(audit_old["baseline_rows"], 50)
        # 新索引路径真正检查的行数应远小于全表 200
        self.assertLess(audit_new["index_rows"] + 0, 200)
        e.close()

    def test_random_concurrent_writers_stay_correct(self):
        """压力：多个写线程在在线构建期间随机跨界更新，审计必须始终正确。"""
        import random
        e = self.engine()
        rng = random.Random(42)
        self.load_rows(e, 300)
        OnlineBuilder(e, Predicate("v", "<", 80)).run()
        errors = []

        def writer(seed):
            r = random.Random(seed)
            for _ in range(60):
                txn = e.begin()
                for _ in range(r.randint(1, 5)):
                    rid = r.randrange(300)
                    txn.put(rid, {"id": rid, "v": r.randint(-50, 200)})
                txn.commit()
                txn.close()

        threads = [threading.Thread(target=writer, args=(s,))
                   for s in range(4)]
        b = OnlineBuilder(e, Predicate("v", ">=", 80))
        b.start()
        for th in threads:
            th.start()
        b.run()
        for th in threads:
            th.join(timeout=20)
            self.assertFalse(th.is_alive())
        snap = e.snapshot()
        for pred in (Predicate("v", ">=", 80), Predicate("v", "<", 80),
                     Predicate("v", ">=", 0), Predicate("v", "<", 150)):
            audit = e.audit(snap, pred)
            self.assertTrue(audit["correct"], (pred, audit))
            self.assertEqual(audit["missing_ids"], [])
        e.close()

    def test_frozen_generation_gc_after_snapshots_leave(self):
        e = self.engine()
        self.load_rows(e, 200)
        b0 = OnlineBuilder(e, Predicate("v", "<", 50)).run()
        old = e.snapshot()
        b1 = OnlineBuilder(e, Predicate("v", ">=", 50)).run()
        self.assertEqual(b0.state, FROZEN)
        old.close()                                  # 最后一个旧快照关闭
        b0 = e.generations[b0.gen_id]
        self.assertEqual(b0.state, RETIRED)
        e.close()


class NaiveBuildTest(EngineTestBase):
    def test_naive_builder_misses_commits_during_pause(self):
        e = self.engine()
        self.load_rows(e, 200)
        OnlineBuilder(e, Predicate("v", "<", 50)).run()

        b = NaiveBuilder(e, Predicate("v", ">=", 50))
        t = b.run_in_thread()
        self.assertTrue(b.scan_gate.wait_reached())
        writer = e.begin()
        for i in range(40):
            writer.put(i, {"id": i, "v": 600 + i})   # 扫描挂起期间进入新条件
        writer.commit()
        b.scan_gate.resume()
        t.join(timeout=10)
        self.assertFalse(t.is_alive())

        snap = e.snapshot()
        audit = e.audit(snap, Predicate("v", ">=", 50), gen=b.gen)
        self.assertFalse(audit["correct"])
        # 漏索引：这 40 行在全表基准里，却不在朴素索引里，且重检救不回来
        self.assertEqual(set(audit["missing_ids"]), set(range(40)))
        # planner 不会选已 RETIRE/有风险的代，保守回退后答案仍正确
        safe_audit = e.audit(snap, Predicate("v", ">=", 50))
        self.assertTrue(safe_audit["correct"])
        self.assertEqual(safe_audit["plan_kind"], "FULL_SCAN")
        e.close()


class PlannerFallbackTest(EngineTestBase):
    def test_building_generation_unusable(self):
        e = self.engine()
        self.load_rows(e, 200)
        b = OnlineBuilder(e, Predicate("v", "<", 50))
        b.start()
        b.scan_gate.pause()
        t = b.run_in_thread()
        self.assertTrue(b.scan_gate.wait_reached())
        snap = e.snapshot()
        d = plan(e, snap, Predicate("v", "<", 50))
        self.assertFalse(d.use_index)                 # 构建中 -> 回退
        rows, p = snap.query(Predicate("v", "<", 50))
        self.assertEqual(len(rows), 50)
        self.assertEqual(p.kind, "FULL_SCAN")
        b.scan_gate.resume()
        b.catchup_gate.resume()
        t.join(timeout=10)
        e.close()

    def test_predicate_not_covered_falls_back(self):
        e = self.engine()
        self.load_rows(e, 200)
        OnlineBuilder(e, Predicate("v", "<", 50)).run()
        snap = e.snapshot()
        d = plan(e, snap, Predicate("v", "<", 80))   # 查询范围更大
        self.assertFalse(d.use_index)
        rows, p = snap.query(Predicate("v", "<", 80))
        self.assertEqual(len(rows), 80)
        e.close()

    def test_old_snapshot_cannot_use_newer_active_gen(self):
        e = self.engine()
        self.load_rows(e, 200)
        OnlineBuilder(e, Predicate("v", "<", 50)).run()
        old = e.snapshot()                            # seq=1 的快照
        # 新代激活后又有提交，activation_seq 超过旧快照序号
        b2 = OnlineBuilder(e, Predicate("v", ">=", 50))
        b2.start()
        t = b2.run_in_thread()
        self.assertTrue(b2.scan_gate.wait_reached())
        w = e.begin()
        for i in range(40):
            w.put(i, {"id": i, "v": 600 + i})
        w.commit()                                    # seq=2
        b2.scan_gate.resume()
        b2.catchup_gate.resume()
        t.join(timeout=10)
        self.assertGreater(e.generations[b2.gen.gen_id].activation_seq,
                           old.snapshot_seq)
        d = plan(e, old, Predicate("v", ">=", 50))
        self.assertFalse(d.use_index)                 # 快照比索引老 -> 回退
        rows, p = old.query(Predicate("v", ">=", 50))
        self.assertEqual(len(rows), 150)              # 旧快照看不到 seq=2
        self.assertEqual(p.kind, "FULL_SCAN")
        e.close()


class RewriteBuildTest(EngineTestBase):
    def test_rewrite_builder_blocks_writes_and_stays_correct(self):
        e = self.engine()
        self.load_rows(e, 200)
        OnlineBuilder(e, Predicate("v", "<", 50)).run()

        # 先暂停写入，再启动写线程，保证它一定在重写期间排队
        e.pause_writes()
        done = threading.Event()

        def delayed_commit():
            txn = e.begin()
            txn.put(0, {"id": 0, "v": 777})
            txn.commit()
            txn.close()
            done.set()

        th = threading.Thread(target=delayed_commit)
        th.start()
        time.sleep(0.05)
        self.assertFalse(done.is_set())               # 提交确实被挡住
        seq_before = e.committed_seq
        rw = RewriteBuilder(e, Predicate("v", ">=", 50),
                            os.path.join(self.dir, "rewritten"))
        rw.run()                                       # 末尾 resume_writes 放行
        th.join(timeout=5)
        self.assertTrue(done.is_set())
        self.assertGreaterEqual(e.commit_waits, 1)
        # 重写目录只含暂停前的快照：150 行（row 0 的 v=777 尚未提交）
        target = Engine(os.path.join(self.dir, "rewritten"))
        self._engines.append(target)
        snap = target.snapshot()
        audit = target.audit(snap, Predicate("v", ">=", 50))
        self.assertTrue(audit["correct"])
        self.assertEqual(audit["baseline_rows"], 150)
        self.assertEqual(rw.stats["rows_rewritten"], 200)
        target.close()
        # 排队的提交在重写后完成
        self.assertEqual(e.committed_seq, seq_before + 1)
        snap2 = e.snapshot()
        self.assertEqual(snap2.get(0)["v"], 777)
        e.close()


class RestartTest(EngineTestBase):
    def test_reopen_recovers_generations(self):
        path = os.path.join(self.dir, "db")
        e = Engine(path)
        self.load_rows(e, 100)
        g = OnlineBuilder(e, Predicate("v", "<", 25)).run()
        e.close()

        e2 = Engine(path)
        self.assertEqual(e2.committed_seq, 1)
        self.assertEqual(e2.active_gen_id, g.gen_id)
        snap = e2.snapshot()
        audit = e2.audit(snap, Predicate("v", "<", 25))
        self.assertTrue(audit["correct"])
        self.assertEqual(audit["baseline_rows"], 25)
        e2.close()


if __name__ == "__main__":
    unittest.main()
