"""条件谓词：字段 + 比较运算符 + 常量，以及谓词覆盖（covers）判定。

planner 需要判断「索引谓词 A 能否服务查询谓词 B」：当所有满足 B 的行都满足 A 时，
A 覆盖 B，索引候选集是查询结果的超集，再用 B 在引擎层重检即可。
覆盖判定拿不准时一律返回 False（保守 -> 回退全表扫描，绝不出错）。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

OPS = ("<", "<=", ">", ">=", "=", "!=")


@dataclass(frozen=True)
class Predicate:
    """形如 field op value 的简单谓词，例如 v < 50。"""

    field: str
    op: str
    value: Any

    def __post_init__(self) -> None:
        if self.op not in OPS:
            raise ValueError(f"不支持的运算符: {self.op}")

    def matches(self, row: dict | None) -> bool:
        if row is None:
            return False
        x = row.get(self.field)
        if x is None:
            return False
        v = self.value
        if self.op == "<":
            return x < v
        if self.op == "<=":
            return x <= v
        if self.op == ">":
            return x > v
        if self.op == ">=":
            return x >= v
        if self.op == "=":
            return x == v
        return x != v  # !=

    # ---- 序列化为 JSON 友好结构 ----
    def to_dict(self) -> dict:
        return {"field": self.field, "op": self.op, "value": self.value}

    @staticmethod
    def from_dict(d: dict) -> "Predicate":
        return Predicate(d["field"], d["op"], d["value"])

    def __str__(self) -> str:
        return f"{self.field} {self.op} {self.value}"


def _interval(pred: Predicate) -> tuple[float, bool, float, bool]:
    """把数值谓词转成闭开混合区间 (lo, lo_inclusive, hi, hi_inclusive)。"""
    x = float(pred.value)
    inf = math.inf
    if pred.op == "<":
        return (-inf, False, x, False)
    if pred.op == "<=":
        return (-inf, False, x, True)
    if pred.op == ">":
        return (x, False, inf, False)
    if pred.op == ">=":
        return (x, True, inf, False)
    # = 视为单点区间
    return (x, True, x, True)


def covers(a: Predicate, b: Predicate) -> bool:
    """a 是否覆盖 b（满足 b 的行必然满足 a）。拿不准 -> False。"""
    if a.field != b.field:
        return False
    if a == b:
        return True
    # != 无法用单区间精确表达，保守处理
    if a.op == "!=" or b.op == "!=":
        return False
    try:
        alo, alo_inc, ahi, ahi_inc = _interval(a)
        blo, blo_inc, bhi, bhi_inc = _interval(b)
    except (TypeError, ValueError):
        return False
    # a 的下界更松（更小；相等时 a 闭或 b 开都算 a 松）
    if alo > blo:
        return False
    if alo == blo and alo_inc is False and blo_inc is True:
        return False
    # a 的上界更松（更大）
    if ahi < bhi:
        return False
    if ahi == bhi and ahi_inc is False and bhi_inc is True:
        return False
    return True
