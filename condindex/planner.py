"""查询计划切换。

planner 是 Engine.choose_generation 的文档化入口：给定快照与查询谓词，决定走哪个
索引代，还是保守回退全表扫描。规则（与 engine.choose_generation 实现一致）：

1. BUILDING 代一律不可信（可能漏条目），不能用于任何查询；
2. ACTIVE 代只服务 activation_seq 之后的快照——更老的快照在索引激活前就已定型，
   新代对它可能是「漏建」状态，必须回退；
3. FROZEN 代只服务 freeze_seq 之前的旧快照（条目是该时刻的超集，重检兜底）；
4. 谓词不被任何可用代覆盖 -> 回退；
5. 全表扫描永远正确，是所有不确定情形的保守归宿。
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class PlannerDecision:
    use_index: bool
    gen_id: int | None
    reason: str


def plan(engine, snap, predicate) -> PlannerDecision:
    gen, reason = engine.choose_generation(snap, predicate)
    if gen is None:
        return PlannerDecision(False, None, reason)
    return PlannerDecision(True, gen.gen_id, reason)
