"""Kubernetes 抢占演练的内存仿真引擎。

规则要点：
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

NODE_NAME = "node-1"
NODE_CAPACITY = 10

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
class Node:
    name: str
    capacity: int
    pods: dict[str, Pod] = field(default_factory=dict)
    preemption: Optional[Preemption] = None
    events: list[dict] = field(default_factory=list)
    pod_seq: int = 0


class SimulationState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.node = _build_initial_node()

    # ---- 快照 ----
    def snapshot(self) -> dict:
        node = self.node
        preemption = node.preemption
        return {
            "node": {
                "name": node.name,
                "capacity": node.capacity,
                "used": used_cpu(node),
                "free": free_cpu(node),
                "reserved": reserved_cpu(node),
            },
            "pods": [
                {
                    "id": pod.id,
                    "cpu_request": pod.cpu_request,
                    "priority": pod.priority,
                    "kind": pod.kind,
                    "phase": pod.phase,
                }
                for pod in node.pods.values()
            ],
            "preemption": _preemption_dict(preemption, node),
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
                "即使所有优先级更低的 Pod 退出，也无法腾足所需 CPU，抢占不成立，请求被拒绝"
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
            "名单上的 Pod 继续退出流程，流程结束后抢占方不落位",
        )
        return {"action": "withdrawn", "preemption": _preemption_dict(preemption, node)}

    def reset(self) -> dict:
        self.node = _build_initial_node()
        return self.snapshot()


# ---------------- 纯函数 / 规则计算 ----------------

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
    return sum(p.cpu_request for p in occupying_pods(node))


def reserved_cpu(node: Node) -> int:
    """等待中的抢占预留容量；撤回后预留立即变为 0。"""
    preemption = node.preemption
    if preemption is not None and preemption.status == P_WAITING:
        return preemption.cpu_request
    return 0


def free_cpu(node: Node) -> int:
    return node.capacity - used_cpu(node)


def active_preemption(node: Node) -> Optional[Preemption]:
    if node.preemption is not None and node.preemption.status in ACTIVE_PREEMPTION_STATUSES:
        return node.preemption
    return None


def can_place(node: Node, cpu_request: int) -> bool:
    """当前放得下，且（有等待中的抢占时）退出完成后仍给抢占方留足容量。"""
    return free_cpu(node) - reserved_cpu(node) >= cpu_request


def select_victims(node: Node, cpu_request: int, priority: int) -> Optional[list[str]]:
    """挑选待退出名单。

    仅考虑优先级严格更低、且仍在占用 CPU 的 Pod。
    贪心策略：按 CPU 请求量从大到小选取（用量相同则优先级更低者优先，
    再按 id 排序保证确定性），以尽量少的 Pod 数腾足缺口。
    返回 None 表示即使全部低优先级 Pod 退出也腾不足。
    """
    deficit = cpu_request - free_cpu(node)
    if deficit <= 0:
        return []
    candidates = [p for p in occupying_pods(node) if p.priority < priority]
    candidates.sort(key=lambda p: (-p.cpu_request, p.priority, p.id))
    chosen: list[str] = []
    freed = 0
    for pod in candidates:
        chosen.append(pod.id)
        freed += pod.cpu_request
        if freed >= deficit:
            return chosen
    return None


def _finish_preemption_flow(node: Node, preemption: Preemption) -> None:
    preemptor = node.pods[preemption.preemptor_pod_id]
    if preemption.status == P_WAITING:
        # 不变量校验：名单全部退出后必须放得下抢占方
        if free_cpu(node) < preemption.cpu_request:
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
