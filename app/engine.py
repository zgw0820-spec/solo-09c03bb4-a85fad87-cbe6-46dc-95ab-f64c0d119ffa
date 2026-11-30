"""Kubernetes 抢占与 CPU 调整演练的内存仿真引擎。

抢占规则要点：
- 节点上预置两个已有 Pod；新 Pod 有余量时直接落位。
- 余量不足时，仅当存在一组“优先级更低”的 Pod，其退出后可腾足 CPU，
  才创建抢占：预留抢占方所需容量，并生成待退出名单。
- 每个节点同一时间只处理一笔抢占。
- 名单上的 Pod 逐个确认退出：确认后进入“退出中”，完成退出前仍占用 CPU；
  名单全部完成退出后，等待中的抢占方自动落位。
- 等待期间，其他 Pod 满足 “当前放得下 且 退出完成后仍给抢占方留足容量”
  即可落位。
- 抢占方可撤回：撤回立即释放预留容量，名单上的 Pod 继续走完退出流程；
  流程结束后抢占方不落位、直接移除。

CPU 调整（加核/减核）规则要点：
- 值班员选择一个运行中的 Pod，填写目标核数并发起调整；同一 Pod 同时
  只受理一笔调整，已在待退出名单上的 Pod 不能申请。
- 加核：先按差额预留容量（adjustment reservation），预留不能挤占已
  承诺给抢占方的容量（可分配余量按 free - 抢占预留 - 调整预留 计算）；
  调整成功前 Pod 仍按原核数占用。
- 减核：成功前 Pod 仍按原核数占用，不产生预留。
- 调整结果由值班员模拟上报：
  - 成功：加核把预留转为实际占用并更新生效核数；减核直接下调生效核数；
  - 失败：沿用原核数，加核预留归还（减核本就无预留）。
- 新 Pod 落位时可分配余量须扣除全部调整预留。
- 判断抢占能否成立时，入选（进入待退出名单）Pod 将取消的调整预留一
  并算作腾出的容量；名单外 Pod 的调整预留继续有效、不能被使用。
- 抢占成立时立即取消名单上 Pod 的待决调整；这些 Pod 退出前仍按已生效
  核数计占用，其调整预留随取消而归还。
- 已结束（成功/失败）或已取消的调整再收到迟报、重报，节点占用与后续
  调整均不变，统一按冲突拒绝。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional

# Pod 阶段
RUNNING = "running"          # 运行中，占用 CPU
TERMINATING = "terminating"  # 已确认退出、退出中，仍占用 CPU
EXITED = "exited"            # 已退出，不再占用
WAITING = "waiting"          # 抢占方等待中，不占用节点 CPU（但等待状态下有预留）

# 抢占单状态
P_WAITING = "waiting"        # 等待名单退出，容量处于预留状态
P_WITHDRAWING = "withdrawing"  # 已撤回，预留已释放，名单继续退出
P_DONE = "done"

# 调整单状态
A_PENDING = "pending"        # 已受理、等待值班员上报结果；加核预留生效中
A_SUCCEEDED = "succeeded"    # 上报成功，已按目标核数生效（终态）
A_FAILED = "failed"          # 上报失败，沿用原核数，预留已归还（终态）
A_CANCELLED = "cancelled"    # 抢占成立导致取消，预留已归还（终态）
A_TERMINAL = (A_SUCCEEDED, A_FAILED, A_CANCELLED)

# 调整方向
SCALE_UP = "scale_up"
SCALE_DOWN = "scale_down"

NODE_NAME = "node-1"
NODE_CAPACITY = 10
MAX_ADJUSTMENTS_KEPT = 50

INITIAL_PODS = [
    {"id": "pod-a", "cpu_request": 6, "priority": 50, "kind": "existing"},
    {"id": "pod-b", "cpu_request": 3, "priority": 30, "kind": "existing"},
]

OCCUPYING_PHASES = (RUNNING, TERMINATING)
ACTIVE_PREEMPTION_STATUSES = (P_WAITING, P_WITHDRAWING)


class Conflict(Exception):
    """请求与当前状态冲突（HTTP 409）。"""


class NotFound(Exception):
    """资源不存在（HTTP 404）。"""


@dataclass
class Pod:
    id: str
    cpu_request: int
    priority: int
    kind: str  # existing | normal | preemptor
    phase: str = RUNNING


@dataclass
class Preemption:
    preemptor_pod_id: str
    cpu_request: int
    priority: int
    victim_ids: list[str]
    confirmed: set[str] = field(default_factory=set)
    completed: set[str] = field(default_factory=set)
    status: str = P_WAITING


@dataclass
class Adjustment:
    """一笔 CPU 调整单。

    original_cpu 为受理时的已生效核数，整个待决期间 Pod 都按它占用；
    target_cpu 为目标核数；加核的预留量 = target_cpu - original_cpu。
    """

    id: str
    pod_id: str
    original_cpu: int
    target_cpu: int
    direction: str  # scale_up | scale_down
    status: str = A_PENDING


@dataclass
class Node:
    name: str
    capacity: int
    pods: dict[str, Pod] = field(default_factory=dict)
    preemption: Optional[Preemption] = None
    adjustments: dict[str, Adjustment] = field(default_factory=dict)
    events: list[dict] = field(default_factory=list)
    pod_seq: int = 0
    adj_seq: int = 0


class SimulationState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.node = _build_initial_node()

    # ---- 快照 ----
    def snapshot(self) -> dict:
        node = self.node
        preemption = node.preemption
        pending = pending_adjustments(node)
        pending_by_pod = {adj.pod_id: adj for adj in pending}
        return {
            "node": {
                "name": node.name,
                "capacity": node.capacity,
                "used": used_cpu(node),
                "free": free_cpu(node),
                "reserved": reserved_cpu(node),
                "preemption_reserved": preemption_reserved_cpu(node),
                "adjustment_reserved": adjustment_reserved_cpu(node),
            },
            "pods": [
                {
                    "id": pod.id,
                    "cpu_request": pod.cpu_request,
                    "priority": pod.priority,
                    "kind": pod.kind,
                    "phase": pod.phase,
                    "pending_adjustment_id": (
                        adj.id if (adj := pending_by_pod.get(pod.id)) else None
                    ),
                    "pending_target_cpu": (
                        adj.target_cpu if (adj := pending_by_pod.get(pod.id)) else None
                    ),
                }
                for pod in node.pods.values()
            ],
            "preemption": _preemption_dict(preemption, node),
            "adjustments": [_adjustment_dict(adj) for adj in node.adjustments.values()],
            "events": list(node.events),
        }

    # ---- 写操作（均在锁内执行）----
    def submit_pod(self, cpu_request: int, priority: int) -> dict:
        node = self.node
        if can_place(node, cpu_request):
            pod = Pod(
                id=_next_pod_id(node),
                cpu_request=cpu_request,
                priority=priority,
                kind="normal",
                phase=RUNNING,
            )
            node.pods[pod.id] = pod
            _log(node, f"新 Pod {pod.id}（CPU {cpu_request}，优先级 {priority}）余量充足，直接落位")
            return {"action": "placed", "pod": _pod_dict(pod)}

        # 余量不足，尝试抢占
        active = active_preemption(node)
        if active is not None:
            raise Conflict(
                f"节点 {node.name} 已有进行中的抢占（抢占方 {active.preemptor_pod_id}），"
                "每节点同时只处理一笔抢占，请求被拒绝"
            )

        victims = select_victims(node, cpu_request, priority)
        if victims is None:
            raise Conflict(
                "即使所有优先级更低的 Pod 退出（含取消其调整预留），也无法腾足所需 CPU，"
                "抢占不成立，请求被拒绝"
            )

        preemptor = Pod(
            id=_next_pod_id(node),
            cpu_request=cpu_request,
            priority=priority,
            kind="preemptor",
            phase=WAITING,
        )
        node.pods[preemptor.id] = preemptor
        node.preemption = Preemption(
            preemptor_pod_id=preemptor.id,
            cpu_request=cpu_request,
            priority=priority,
            victim_ids=victims,
        )
        _log(
            node,
            f"抢占方 {preemptor.id}（CPU {cpu_request}，优先级 {priority}）发起抢占，"
            f"预留 {cpu_request} 核 CPU，待退出名单：{', '.join(victims)}",
        )
        return {
            "action": "preempting",
            "pod": _pod_dict(preemptor),
            "victim_ids": victims,
        }

    def submit_adjustment(self, pod_id: str, target_cpu: int) -> dict:
        node = self.node
        pod = node.pods.get(pod_id)
        if pod is None:
            raise NotFound(f"Pod {pod_id} 不存在")
        if pod.phase != RUNNING:
            raise Conflict(f"Pod {pod_id} 当前不是运行中（{pod.phase}），不能申请 CPU 调整")

        preemption = active_preemption(node)
        if (
            preemption is not None
            and pod_id in preemption.victim_ids
            and pod_id not in preemption.completed
        ):
            raise Conflict(f"Pod {pod_id} 已在待退出名单上，不能申请 CPU 调整")

        existing = pending_adjustment_for(node, pod_id)
        if existing is not None:
            raise Conflict(
                f"Pod {pod_id} 已有一笔待决调整 {existing.id}（{existing.original_cpu} → "
                f"{existing.target_cpu} 核），同一 Pod 一次只受理一笔调整"
            )

        if target_cpu == pod.cpu_request:
            raise Conflict(f"目标核数与已生效核数（{pod.cpu_request} 核）相同，无需调整")

        direction = SCALE_UP if target_cpu > pod.cpu_request else SCALE_DOWN
        delta = target_cpu - pod.cpu_request

        if direction == SCALE_UP and not can_place(node, delta):
            raise Conflict(
                f"加核 {delta} 核的预留无法满足：可分配余量仅 "
                f"{free_cpu(node) - reserved_cpu(node)} 核（已扣除抢占预留与其他调整预留），"
                "加核不能挤占已承诺给抢占方的容量"
            )

        adjustment = Adjustment(
            id=_next_adjustment_id(node),
            pod_id=pod_id,
            original_cpu=pod.cpu_request,
            target_cpu=target_cpu,
            direction=direction,
        )
        node.adjustments[adjustment.id] = adjustment
        _prune_adjustments(node)

        if direction == SCALE_UP:
            _log(
                node,
                f"受理调整 {adjustment.id}：{pod_id} 加核 {pod.cpu_request} → {target_cpu}，"
                f"先预留差额 {delta} 核；上报成功前仍按 {pod.cpu_request} 核占用",
            )
        else:
            _log(
                node,
                f"受理调整 {adjustment.id}：{pod_id} 减核 {pod.cpu_request} → {target_cpu}，"
                f"上报成功前仍按原 {pod.cpu_request} 核占用",
            )
        return {"action": "accepted", "adjustment": _adjustment_dict(adjustment)}

    def report_adjustment(self, adjustment_id: str, success: bool) -> dict:
        node = self.node
        adjustment = node.adjustments.get(adjustment_id)
        if adjustment is None:
            raise NotFound(f"调整单 {adjustment_id} 不存在")
        if adjustment.status != A_PENDING:
            # 终态调整收到迟报/重报：占用与后续调整均不变
            raise Conflict(
                f"调整单 {adjustment_id} 已处于“{_ADJUSTMENT_STATUS_LABEL[adjustment.status]}”"
                "终态，迟报或重报不改变节点占用与后续调整"
            )

        pod = node.pods[adjustment.pod_id]
        if success:
            if adjustment.direction == SCALE_UP:
                # 预留转占用：本单自己的预留即将转为实际占用，校验时只扣除
                # 抢占预留与其他调整单的预留，避免把本单预留重复计算。
                other_reserved = (
                    reserved_cpu(node)
                    - (adjustment.target_cpu - adjustment.original_cpu)
                )
                if free_cpu(node) - other_reserved < adjustment.target_cpu - adjustment.original_cpu:
                    raise Conflict(
                        f"调整 {adjustment_id} 无法生效：扣除抢占预留与其他调整预留后，"
                        "已无足够容量兑现本单预留，本次调整失败，请按失败上报"
                    )
                pod.cpu_request = adjustment.target_cpu
                adjustment.status = A_SUCCEEDED
                _log(
                    node,
                    f"调整 {adjustment_id} 上报成功：{pod.id} 加核生效 "
                    f"{adjustment.original_cpu} → {adjustment.target_cpu} 核，"
                    "预留转为实际占用",
                )
            else:
                pod.cpu_request = adjustment.target_cpu
                adjustment.status = A_SUCCEEDED
                _log(
                    node,
                    f"调整 {adjustment_id} 上报成功：{pod.id} 减核生效 "
                    f"{adjustment.original_cpu} → {adjustment.target_cpu} 核，释放差额",
                )
        else:
            adjustment.status = A_FAILED
            if adjustment.direction == SCALE_UP:
                _log(
                    node,
                    f"调整 {adjustment_id} 上报失败：{pod.id} 沿用原 "
                    f"{adjustment.original_cpu} 核，归还本次预留 "
                    f"{adjustment.target_cpu - adjustment.original_cpu} 核",
                )
            else:
                _log(
                    node,
                    f"调整 {adjustment_id} 上报失败：{pod.id} 沿用原 "
                    f"{adjustment.original_cpu} 核，核数不变",
                )
        return {"action": "reported", "adjustment": _adjustment_dict(adjustment)}

    def confirm_victim(self, preemptor_pod_id: str, victim_pod_id: str) -> dict:
        node = self.node
        preemption = _require_active_preemption(node, preemptor_pod_id)
        if victim_pod_id not in preemption.victim_ids:
            raise NotFound(f"Pod {victim_pod_id} 不在抢占名单中")
        victim = node.pods[victim_pod_id]
        if victim_pod_id in preemption.completed:
            raise Conflict(f"Pod {victim_pod_id} 已完成退出")
        if victim_pod_id in preemption.confirmed:
            raise Conflict(f"Pod {victim_pod_id} 已确认退出，正在退出中（仍占用 CPU）")
        preemption.confirmed.add(victim_pod_id)
        victim.phase = TERMINATING
        _log(node, f"确认退出 {victim_pod_id}：进入退出中，完成退出前仍占用其 {victim.cpu_request} 核 CPU")
        return {"action": "confirmed", "pod": _pod_dict(victim)}

    def complete_victim(self, preemptor_pod_id: str, victim_pod_id: str) -> dict:
        node = self.node
        preemption = _require_active_preemption(node, preemptor_pod_id)
        if victim_pod_id not in preemption.victim_ids:
            raise NotFound(f"Pod {victim_pod_id} 不在抢占名单中")
        if victim_pod_id not in preemption.confirmed:
            raise Conflict(f"Pod {victim_pod_id} 尚未确认退出")
        victim = node.pods[victim_pod_id]
        if victim_pod_id in preemption.completed:
            raise Conflict(f"Pod {victim_pod_id} 已完成退出")

        preemption.completed.add(victim_pod_id)
        victim.phase = EXITED
        _log(node, f"{victim_pod_id} 完成退出，释放 {victim.cpu_request} 核 CPU")

        all_done = len(preemption.completed) == len(preemption.victim_ids)
        if not all_done:
            return {"action": "completed", "pod": _pod_dict(victim), "flow_finished": False}

        _finish_preemption_flow(node, preemption)
        return {"action": "completed", "pod": _pod_dict(victim), "flow_finished": True}

    def withdraw(self, preemptor_pod_id: str) -> dict:
        node = self.node
        preemption = _require_active_preemption(node, preemptor_pod_id)
        if preemption.status != P_WAITING:
            raise Conflict(f"抢占方 {preemptor_pod_id} 已撤回，撤回流程进行中")
        preemption.status = P_WITHDRAWING
        _log(
            node,
            f"抢占方 {preemptor_pod_id} 撤回：预留的 {preemption.cpu_request} 核 CPU 立即释放，"
            "名单上的 Pod 继续退出流程，流程结束后抢占方不落位；名单外 Pod 的调整预留继续有效",
        )
        return {"action": "withdrawn", "preemption": _preemption_dict(preemption, node)}

    def reset(self) -> dict:
        self.node = _build_initial_node()
        return self.snapshot()


# ---------------- 纯函数 / 规则计算 ----------------

_ADJUSTMENT_STATUS_LABEL = {
    A_PENDING: "待决",
    A_SUCCEEDED: "已成功",
    A_FAILED: "已失败",
    A_CANCELLED: "已取消",
}


def _build_initial_node() -> Node:
    node = Node(name=NODE_NAME, capacity=NODE_CAPACITY)
    for spec in INITIAL_PODS:
        node.pods[spec["id"]] = Pod(**spec)
    node.pod_seq = len(INITIAL_PODS)
    _log(node, f"初始化节点 {node.name}：容量 {node.capacity} 核，预置 Pod pod-a、pod-b")
    return node


def occupying_pods(node: Node) -> list[Pod]:
    return [p for p in node.pods.values() if p.phase in OCCUPYING_PHASES]


def used_cpu(node: Node) -> int:
    """已生效占用：待决调整期间 Pod 仍按原（当前）核数计。"""
    return sum(p.cpu_request for p in occupying_pods(node))


def pending_adjustments(node: Node) -> list[Adjustment]:
    return [adj for adj in node.adjustments.values() if adj.status == A_PENDING]


def pending_adjustment_for(node: Node, pod_id: str) -> Optional[Adjustment]:
    for adj in node.adjustments.values():
        if adj.pod_id == pod_id and adj.status == A_PENDING:
            return adj
    return None


def adjustment_reserved_cpu(node: Node) -> int:
    """待决加核调整的预留总量；减核不预留，失败/取消/成功后预留归零。"""
    return sum(
        adj.target_cpu - adj.original_cpu
        for adj in pending_adjustments(node)
        if adj.direction == SCALE_UP
    )


def preemption_reserved_cpu(node: Node) -> int:
    """等待中的抢占预留容量；撤回后预留立即变为 0。"""
    preemption = node.preemption
    if preemption is not None and preemption.status == P_WAITING:
        return preemption.cpu_request
    return 0


def reserved_cpu(node: Node) -> int:
    """总预留 = 抢占预留 + 调整预留。"""
    return preemption_reserved_cpu(node) + adjustment_reserved_cpu(node)


def free_cpu(node: Node) -> int:
    return node.capacity - used_cpu(node)


def available_cpu(node: Node) -> int:
    """可分配余量：物理余量扣除抢占预留与全部待决调整预留。"""
    return free_cpu(node) - reserved_cpu(node)


def active_preemption(node: Node) -> Optional[Preemption]:
    if node.preemption is not None and node.preemption.status in ACTIVE_PREEMPTION_STATUSES:
        return node.preemption
    return None


def can_place(node: Node, cpu_request: int) -> bool:
    """当前放得下，且（有等待中的抢占时）退出完成后仍给抢占方留足容量。

    调整预留同样扣减可分配余量：新 Pod 落位与加核预留都不能挤占已承诺的容量。
    """
    return available_cpu(node) >= cpu_request


def _victim_freed_capacity(node: Node, pod: Pod) -> int:
    """Pod 入选受害者名单能腾出的容量。

    = 退出释放的已生效占用 + 该 Pod 待决加核调整将被取消而归还的预留。
    名单外 Pod 的调整预留不在此列，继续有效。
    """
    freed = pod.cpu_request
    adj = pending_adjustment_for(node, pod.id)
    if adj is not None and adj.direction == SCALE_UP:
        freed += adj.target_cpu - adj.original_cpu
    return freed


def select_victims(node: Node, cpu_request: int, priority: int) -> Optional[list[str]]:
    """挑选待退出名单。

    仅考虑优先级严格更低、且仍在占用 CPU 的 Pod。每个候选 Pod 可腾出的
    容量按“已生效占用 + 自身待决加核调整的预留（入选即取消）”计算；
    贪心策略：按可腾容量从大到小选取（相同则优先级更低者优先，再按 id
    排序保证确定性），以尽量少的 Pod 数腾足缺口。
    抢占成立时，入选 Pod 的待决调整立即取消、预留归还。
    返回 None 表示即使全部低优先级 Pod 退出也腾不足。
    """
    deficit = cpu_request - available_cpu(node)
    if deficit <= 0:
        return []
    candidates = [p for p in occupying_pods(node) if p.priority < priority]
    candidates.sort(
        key=lambda p: (-_victim_freed_capacity(node, p), p.priority, p.id)
    )
    chosen: list[str] = []
    freed = 0
    for pod in candidates:
        chosen.append(pod.id)
        freed += _victim_freed_capacity(node, pod)
        if freed >= deficit:
            _cancel_victim_adjustments(node, chosen)
            return chosen
    return None


def _cancel_victim_adjustments(node: Node, victim_ids: list[str]) -> None:
    """抢占成立：取消名单上 Pod 的待决调整，归还其加核预留。"""
    for pod_id in victim_ids:
        adj = pending_adjustment_for(node, pod_id)
        if adj is None:
            continue
        adj.status = A_CANCELLED
        if adj.direction == SCALE_UP:
            _log(
                node,
                f"抢占成立，取消 {pod_id} 的待决加核调整 {adj.id}（{adj.original_cpu} → "
                f"{adj.target_cpu} 核），归还预留 {adj.target_cpu - adj.original_cpu} 核；"
                f"{pod_id} 退出前仍按已生效的 {adj.original_cpu} 核计占用",
            )
        else:
            _log(
                node,
                f"抢占成立，取消 {pod_id} 的待决减核调整 {adj.id}（{adj.original_cpu} → "
                f"{adj.target_cpu} 核）；{pod_id} 退出前仍按已生效的 {adj.original_cpu} 核计占用",
            )


def _finish_preemption_flow(node: Node, preemption: Preemption) -> None:
    preemptor = node.pods[preemption.preemptor_pod_id]
    if preemption.status == P_WAITING:
        # 不变量校验：名单全部退出后必须放得下抢占方。
        # 抢占单自身的预留即将被抢占方的实际占用取代，因此这里只扣除
        # 名单外 Pod 仍然有效的调整预留。
        if free_cpu(node) - adjustment_reserved_cpu(node) < preemption.cpu_request:
            raise Conflict("内部错误：名单退出后仍无法容纳抢占方")
        preemptor.phase = RUNNING
        preemption.status = P_DONE
        _log(
            node,
            f"名单全部退出，抢占方 {preemptor.id} 自动落位"
            f"（占用 {preemptor.cpu_request} 核 CPU）",
        )
    else:
        preemptor.phase = EXITED
        preemption.status = P_DONE
        _log(
            node,
            f"名单全部退出，撤回流程结束；抢占方 {preemption.preemptor_pod_id} 不落位、已移除",
        )
    node.preemption = None


def _require_active_preemption(node: Node, preemptor_pod_id: str) -> Preemption:
    preemption = active_preemption(node)
    if preemption is None or preemption.preemptor_pod_id != preemptor_pod_id:
        raise NotFound(f"不存在以 {preemptor_pod_id} 为抢占方的进行中抢占单")
    return preemption


def _next_pod_id(node: Node) -> str:
    node.pod_seq += 1
    return f"pod-{node.pod_seq}"


def _next_adjustment_id(node: Node) -> str:
    node.adj_seq += 1
    return f"adj-{node.adj_seq}"


def _prune_adjustments(node: Node) -> None:
    """仅保留最近 MAX_ADJUSTMENTS_KEPT 笔调整单，避免无限增长。"""
    if len(node.adjustments) <= MAX_ADJUSTMENTS_KEPT:
        return
    keep_ids = list(node.adjustments.keys())[-MAX_ADJUSTMENTS_KEPT:]
    for stale_id in list(node.adjustments.keys()):
        if stale_id not in keep_ids:
            del node.adjustments[stale_id]


def _log(node: Node, message: str) -> None:
    node.events.append(
        {
            "seq": len(node.events) + 1,
            "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "message": message,
        }
    )
    del node.events[:-50]


def _pod_dict(pod: Pod) -> dict:
    return {
        "id": pod.id,
        "cpu_request": pod.cpu_request,
        "priority": pod.priority,
        "kind": pod.kind,
        "phase": pod.phase,
    }


def _adjustment_dict(adjustment: Adjustment) -> dict:
    return {
        "id": adjustment.id,
        "pod_id": adjustment.pod_id,
        "original_cpu": adjustment.original_cpu,
        "target_cpu": adjustment.target_cpu,
        "direction": adjustment.direction,
        "status": adjustment.status,
        "reserved_cpu": (
            adjustment.target_cpu - adjustment.original_cpu
            if adjustment.status == A_PENDING and adjustment.direction == SCALE_UP
            else 0
        ),
    }


def _preemption_dict(preemption: Optional[Preemption], node: Node) -> Optional[dict]:
    if preemption is None:
        return None
    return {
        "preemptor_pod_id": preemption.preemptor_pod_id,
        "cpu_request": preemption.cpu_request,
        "priority": preemption.priority,
        "status": preemption.status,
        "victims": [
            {
                "pod_id": pod_id,
                "confirmed": pod_id in preemption.confirmed,
                "completed": pod_id in preemption.completed,
            }
            for pod_id in preemption.victim_ids
        ],
    }
