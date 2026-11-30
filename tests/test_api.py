"""抢占演练关键操作自测。

初始节点 node-1：容量 10 核；pod-a 占 6 核（优先级 50）、pod-b 占 3 核（优先级 30），
初始余量 1 核。

关键不变量（由缺口定义决定）：
    deficit = 抢占请求 - 初始 free；受害者集合满足 受害者 CPU 之和 >= deficit。
    只要还有任一受害者处于占用状态（运行中/退出中），
    free - reserved <= 0，即等待期间其他 Pod 没有可分配余量；
    正向余量只在最后一个受害者完成退出的同一刻出现，随后抢占方立即自动落位。
撤回会立即把 reserved 置 0，此后普通 Pod 按常规余量规则落位。
"""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def setup_function():
    client.post("/api/reset")


def get_state():
    return client.get("/api/state").json()


def create_preemption(cpu, priority):
    r = client.post("/api/pods", json={"cpu_request": cpu, "priority": priority})
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["action"] == "preempting"
    return body


def confirm(preemptor_id, victim):
    r = client.post(
        f"/api/preemptions/{preemptor_id}/confirm",
        json={"victim_pod_id": victim},
    )
    assert r.status_code == 200, r.text


def complete(preemptor_id, victim):
    r = client.post(
        f"/api/preemptions/{preemptor_id}/complete",
        json={"victim_pod_id": victim},
    )
    assert r.status_code == 200, r.text
    return r.json()


def assert_no_waiting_slack(state, request_size=1):
    """等待期间任何正整数 CPU 的新 Pod 都应被拒绝（可分配余量 <= 0）。"""
    r = client.post("/api/pods", json={"cpu_request": request_size, "priority": 1})
    assert r.status_code == 409, r.text


# ---------- 初始状态与直接落位 ----------

def test_initial_state():
    data = get_state()
    assert data["node"]["capacity"] == 10
    assert data["node"]["used"] == 9
    assert data["node"]["free"] == 1
    assert data["node"]["reserved"] == 0
    assert {p["id"] for p in data["pods"]} == {"pod-a", "pod-b"}
    assert data["preemption"] is None


def test_direct_placement_when_capacity_available():
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    assert r.status_code == 201
    assert r.json()["action"] == "placed"
    state = get_state()
    assert state["node"]["used"] == 10
    assert state["preemption"] is None


# ---------- 抢占创建与预留 ----------

def test_preemption_created_and_capacity_reserved():
    # 请求 4 核（缺 3 核），优先级 40：仅 pod-b(3 核, 优先级 30) 需退出
    body = create_preemption(4, 40)
    assert body["victim_ids"] == ["pod-b"]
    preemptor_id = body["pod"]["id"]

    state = get_state()
    assert state["node"]["used"] == 9       # 受害者退出前排挤量不变
    assert state["node"]["reserved"] == 4   # 预留生效
    assert state["node"]["free"] == 1
    p = state["preemption"]
    assert p["status"] == "waiting"
    assert p["preemptor_pod_id"] == preemptor_id
    assert p["victims"][0]["pod_id"] == "pod-b"
    assert p["victims"][0]["confirmed"] is False

    preemptor = next(x for x in state["pods"] if x["id"] == preemptor_id)
    assert preemptor["phase"] == "waiting"


def test_victim_greedy_selection_prefers_larger_pods():
    # 先落位 1 核普通 Pod 占满节点：used=10
    client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    # 请求 8 核（缺 8 核），贪心先挑大的：pod-a 6 + pod-b 3 = 9 >= 8
    body = create_preemption(8, 60)
    assert body["victim_ids"] == ["pod-a", "pod-b"]


# ---------- 逐个确认退出：退出前仍占用，全部退出后自动落位 ----------

def test_victim_still_occupies_after_confirm_until_complete():
    body = create_preemption(4, 40)
    preemptor_id = body["pod"]["id"]

    r = client.post(
        f"/api/preemptions/{preemptor_id}/confirm",
        json={"victim_pod_id": "pod-b"},
    )
    assert r.status_code == 200
    state = get_state()
    victim = next(p for p in state["pods"] if p["id"] == "pod-b")
    assert victim["phase"] == "terminating"
    assert state["node"]["used"] == 9       # 确认退出但未完成退出：仍占用

    # 重复确认应被拒绝
    r = client.post(
        f"/api/preemptions/{preemptor_id}/confirm",
        json={"victim_pod_id": "pod-b"},
    )
    assert r.status_code == 409

    # 未确认不能直接完成退出
    client.post("/api/reset")
    body = create_preemption(4, 40)
    r = client.post(
        f"/api/preemptions/{body['pod']['id']}/complete",
        json={"victim_pod_id": "pod-b"},
    )
    assert r.status_code == 409


def test_auto_placement_after_all_victims_exit():
    body = create_preemption(4, 40)
    preemptor_id = body["pod"]["id"]

    confirm(preemptor_id, "pod-b")
    result = complete(preemptor_id, "pod-b")
    assert result["flow_finished"] is True

    state = get_state()
    assert state["node"]["used"] == 10      # pod-a 6 仍在运行 + 抢占方 4 自动落位
    assert state["node"]["reserved"] == 0
    assert state["preemption"] is None
    preemptor = next(p for p in state["pods"] if p["id"] == preemptor_id)
    assert preemptor["phase"] == "running"
    victim = next(p for p in state["pods"] if p["id"] == "pod-b")
    assert victim["phase"] == "exited"


def test_multi_victim_flow_each_step_still_occupies_until_completed():
    client.post("/api/pods", json={"cpu_request": 1, "priority": 10})  # used=10
    body = create_preemption(8, 60)  # 双受害者 pod-a、pod-b
    preemptor_id = body["pod"]["id"]

    # 两个受害者确认退出（退出中仍占用）
    confirm(preemptor_id, "pod-a")
    confirm(preemptor_id, "pod-b")
    state = get_state()
    assert state["node"]["used"] == 10
    assert state["node"]["reserved"] == 8

    # 完成 pod-a：used 降到 4（pod-b 退出中 3 + pod-3 1），仍有受害者占用
    complete(preemptor_id, "pod-a")
    state = get_state()
    assert state["node"]["used"] == 4
    assert state["preemption"]["status"] == "waiting"

    # 完成最后一个受害者 pod-b：抢占方自动落位
    result = complete(preemptor_id, "pod-b")
    assert result["flow_finished"] is True
    state = get_state()
    assert state["node"]["used"] == 9       # 抢占方 8 + pod-3 1
    assert state["preemption"] is None


# ---------- 等待期间其他 Pod 的落位规则 ----------
def test_other_pod_rejected_during_waiting_while_victims_occupy():
    body = create_preemption(4, 40)
    preemptor_id = body["pod"]["id"]

    # 抢占刚创建：free=1, reserved=4，可分配余量 -3 → 拒绝
    assert_no_waiting_slack(get_state())

    # 受害者退出中（仍占用），依然拒绝
    confirm(preemptor_id, "pod-b")
    assert_no_waiting_slack(get_state())


def test_other_pod_rejected_in_oversubscription_multi_victim_flow():
    """超腾场景（受害者释放总量 > 缺口）下，最后一个受害者占用期间仍无正向余量。"""
    client.post("/api/pods", json={"cpu_request": 1, "priority": 10})  # used=10
    # 请求 7 核（缺 7）：pod-a 6 + pod-b 3 = 9，超腾 2 核
    body = create_preemption(7, 60)
    preemptor_id = body["pod"]["id"]
    confirm(preemptor_id, "pod-a")
    confirm(preemptor_id, "pod-b")

    # 完成大受害者 pod-a：used = 3(pod-b 退出中) + 1 = 4，free=6，reserved=7 → -1
    complete(preemptor_id, "pod-a")
    state = get_state()
    assert state["node"]["free"] - state["node"]["reserved"] == -1
    assert_no_waiting_slack(state)

    # 完成最后受害者：抢占方自动落位，窗口随即关闭
    result = complete(preemptor_id, "pod-b")
    assert result["flow_finished"] is True
    state = get_state()
    assert state["node"]["used"] == 8       # 抢占方 7 + pod-3 1
    assert state["preemption"] is None

    # 抢占结束后，恢复常规余量规则：used=8, free=2，1 核 Pod 可直接落位
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 5})
    assert r.status_code == 201
    assert r.json()["action"] == "placed"


def test_reservation_invariant_at_every_waiting_step():
    """直接断言等待期每一步 free - reserved <= 0（只要还有受害者占用）。"""
    client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    body = create_preemption(8, 60)
    preemptor_id = body["pod"]["id"]

    state = get_state()
    assert state["node"]["free"] - state["node"]["reserved"] < 0

    confirm(preemptor_id, "pod-a")
    confirm(preemptor_id, "pod-b")
    state = get_state()
    assert state["node"]["free"] - state["node"]["reserved"] < 0

    complete(preemptor_id, "pod-a")
    state = get_state()
    # pod-b 仍退出中占用
    assert state["node"]["free"] - state["node"]["reserved"] < 0


# ---------- 每节点同时只处理一笔抢占 ----------

def test_second_preemption_rejected_while_one_in_progress():
    create_preemption(4, 40)
    r = client.post("/api/pods", json={"cpu_request": 2, "priority": 90})
    assert r.status_code == 409
    assert "同时只处理一笔抢占" in r.json()["detail"]


# ---------- 抢占不成立 ----------

def test_preemption_rejected_when_lower_priority_cannot_cover():
    # 优先级 20：两个已有 Pod 优先级都不低于它，无可牺牲对象
    r = client.post("/api/pods", json={"cpu_request": 4, "priority": 20})
    assert r.status_code == 409
    assert "抢占不成立" in r.json()["detail"]

    # 同优先级不能驱逐：优先级 30 与 pod-b 持平，无更低 Pod
    r = client.post("/api/pods", json={"cpu_request": 9, "priority": 30})
    assert r.status_code == 409

    # 即使全部更低优先级 Pod 退出也不够：优先级 40 只能动 pod-b(3 核)，请求 8 核缺 7 核
    r = client.post("/api/pods", json={"cpu_request": 8, "priority": 40})
    assert r.status_code == 409


# ---------- 撤回 ----------

def test_withdraw_releases_reservation_and_victims_continue():
    body = create_preemption(4, 40)
    preemptor_id = body["pod"]["id"]
    assert get_state()["node"]["reserved"] == 4

    r = client.post(f"/api/preemptions/{preemptor_id}/withdraw")
    assert r.status_code == 200
    state = get_state()
    assert state["node"]["reserved"] == 0       # 预留立即释放
    assert state["node"]["used"] == 9           # 受害者仍占用
    assert state["preemption"]["status"] == "withdrawing"

    # 撤回后不能重复撤回
    assert client.post(f"/api/preemptions/{preemptor_id}/withdraw").status_code == 409

    # 预留释放后，放得下当前余量（free=1）的普通 Pod 可以落位
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 5})
    assert r.status_code == 201
    assert r.json()["action"] == "placed"

    # 撤回期间仍不接受新的抢占（节点还有一笔进行中的退出流程）
    r = client.post("/api/pods", json={"cpu_request": 9, "priority": 90})
    assert r.status_code == 409

    # 名单继续退出，全部完成后抢占方不落位、直接移除
    confirm(preemptor_id, "pod-b")
    result = complete(preemptor_id, "pod-b")
    assert result["flow_finished"] is True
    state = get_state()
    assert state["preemption"] is None
    preemptor = next(p for p in state["pods"] if p["id"] == preemptor_id)
    assert preemptor["phase"] == "exited"
    # pod-a 6 仍在运行（不在名单），加上撤回后落位的普通 Pod 1
    assert state["node"]["used"] == 7


# ---------- 输入校验与 404 ----------

def test_invalid_inputs_rejected():
    assert client.post("/api/pods", json={"cpu_request": 0, "priority": 40}).status_code == 422
    assert client.post("/api/pods", json={"cpu_request": 4, "priority": 101}).status_code == 422
    assert client.post("/api/pods", json={"cpu_request": -1, "priority": 40}).status_code == 422


def test_unknown_preemption_returns_404():
    r = client.post("/api/preemptions/pod-x/confirm", json={"victim_pod_id": "pod-a"})
    assert r.status_code == 404
    assert client.post("/api/preemptions/pod-x/withdraw").status_code == 404


def test_victim_not_in_list_returns_404():
    body = create_preemption(4, 40)
    preemptor_id = body["pod"]["id"]
    r = client.post(
        f"/api/preemptions/{preemptor_id}/confirm",
        json={"victim_pod_id": "pod-a"},  # 名单只有 pod-b
    )
    assert r.status_code == 404


# ---------- 重置 ----------

def test_reset_restores_initial_state():
    client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    r = client.post("/api/reset")
    assert r.status_code == 200
    data = r.json()
    assert data["node"]["used"] == 9
    assert {p["id"] for p in data["pods"]} == {"pod-a", "pod-b"}
    assert data["preemption"] is None


# ---------- CPU 调整：受理与并发约束 ----------

def submit_adjustment(pod_id, target_cpu, expected=201):
    r = client.post(f"/api/pods/{pod_id}/adjustments", json={"target_cpu": target_cpu})
    assert r.status_code == expected, r.text
    return r.json()


def report(adjustment_id, success):
    r = client.post(f"/api/adjustments/{adjustment_id}/report", json={"success": success})
    assert r.status_code == 200, r.text
    return r.json()


def test_scale_up_accepts_and_reserves_delta_without_changing_used():
    # pod-b 3 核 → 4 核，差额 1 核；初始 free=1，可分配余量 1
    body = submit_adjustment("pod-b", 4)
    adj = body["adjustment"]
    assert adj["id"] == "adj-1"
    assert adj["direction"] == "scale_up"
    assert adj["status"] == "pending"
    assert adj["reserved_cpu"] == 1

    state = get_state()
    assert state["node"]["used"] == 9                  # 成功前仍按原核数占用
    assert state["node"]["adjustment_reserved"] == 1
    assert state["node"]["preemption_reserved"] == 0
    assert state["node"]["reserved"] == 1
    assert state["node"]["free"] - state["node"]["reserved"] == 0
    pod_b = next(p for p in state["pods"] if p["id"] == "pod-b")
    assert pod_b["cpu_request"] == 3                   # 已生效核数不变
    assert pod_b["pending_target_cpu"] == 4            # 待调整核数可见
    assert pod_b["pending_adjustment_id"] == "adj-1"


def test_scale_down_keeps_original_occupancy_until_success():
    body = submit_adjustment("pod-a", 4)              # 6 → 4
    adj = body["adjustment"]
    assert adj["direction"] == "scale_down"
    assert adj["reserved_cpu"] == 0
    state = get_state()
    assert state["node"]["used"] == 9                 # 减核成功前仍占原 6 核
    assert state["node"]["adjustment_reserved"] == 0  # 减核不预留


def test_only_one_adjustment_per_pod_at_a_time():
    submit_adjustment("pod-b", 4)
    r = client.post("/api/pods/pod-b/adjustments", json={"target_cpu": 5})
    assert r.status_code == 409
    assert "一次只受理一笔调整" in r.json()["detail"]


def test_adjustment_rejected_for_non_running_or_unknown_pod():
    # 不存在的 Pod → 404
    r = client.post("/api/pods/pod-x/adjustments", json={"target_cpu": 2})
    assert r.status_code == 404

    # 抢占受害者进入退出中后不能申请
    create_preemption(4, 40)  # 受害者 pod-b
    r = client.post("/api/pods/pod-b/adjustments", json={"target_cpu": 2})
    assert r.status_code == 409
    assert "待退出名单" in r.json()["detail"]


def test_scale_up_cannot_squeeze_preemption_or_other_adjustment_reservation():
    # pod-b 加核 3→4 预留 1 核后，可分配余量归零
    submit_adjustment("pod-b", 4)
    # pod-a 想加核 6→7（差 1 核）：无余量，拒绝
    r = client.post("/api/pods/pod-a/adjustments", json={"target_cpu": 7})
    assert r.status_code == 409
    assert "加核" in r.json()["detail"]

    # 新 Pod 落位同样要扣调整预留：1 核也放不下
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    assert r.status_code == 409


def test_same_target_cpu_rejected_and_invalid_inputs_422():
    r = client.post("/api/pods/pod-a/adjustments", json={"target_cpu": 6})
    assert r.status_code == 409
    assert client.post("/api/pods/pod-a/adjustments", json={"target_cpu": 0}).status_code == 422
    assert client.post("/api/pods/pod-a/adjustments", json={"target_cpu": 65}).status_code == 422


# ---------- 上报结果：成功 / 失败 ----------

def test_scale_up_success_converts_reservation_into_usage():
    adj = submit_adjustment("pod-b", 4)["adjustment"]
    report(adj["id"], True)
    state = get_state()
    pod_b = next(p for p in state["pods"] if p["id"] == "pod-b")
    assert pod_b["cpu_request"] == 4                   # 已生效核数更新
    assert pod_b["pending_adjustment_id"] is None
    assert state["node"]["used"] == 10                 # 6 + 4
    assert state["node"]["adjustment_reserved"] == 0  # 预留转为占用
    stored = next(a for a in state["adjustments"] if a["id"] == adj["id"])
    assert stored["status"] == "succeeded"


def test_scale_down_success_lowers_effective_cpu():
    adj = submit_adjustment("pod-a", 4)["adjustment"]
    report(adj["id"], True)
    state = get_state()
    pod_a = next(p for p in state["pods"] if p["id"] == "pod-a")
    assert pod_a["cpu_request"] == 4
    assert state["node"]["used"] == 7                  # 4 + 3
    assert state["node"]["free"] == 3


def test_scale_up_failure_keeps_original_and_returns_reservation():
    adj = submit_adjustment("pod-b", 4)["adjustment"]
    assert get_state()["node"]["adjustment_reserved"] == 1
    report(adj["id"], False)
    state = get_state()
    pod_b = next(p for p in state["pods"] if p["id"] == "pod-b")
    assert pod_b["cpu_request"] == 3                   # 沿用原核数
    assert state["node"]["used"] == 9
    assert state["node"]["adjustment_reserved"] == 0  # 预留归还
    # 归还后 1 核新 Pod 可以落位
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    assert r.status_code == 201
    assert r.json()["action"] == "placed"
    stored = next(a for a in state["adjustments"] if a["id"] == adj["id"])
    assert stored["status"] == "failed"


def test_scale_down_failure_keeps_original_cpu():
    adj = submit_adjustment("pod-a", 4)["adjustment"]
    report(adj["id"], False)
    state = get_state()
    assert next(p for p in state["pods"] if p["id"] == "pod-a")["cpu_request"] == 6
    assert state["node"]["used"] == 9


def test_late_or_duplicate_reports_on_terminal_adjustment_have_no_effect():
    adj = submit_adjustment("pod-b", 4)["adjustment"]
    report(adj["id"], True)
    used_after_success = get_state()["node"]["used"]

    # 终态调整重报成功 / 迟报失败：一律 409，占用不变
    r = client.post(f"/api/adjustments/{adj['id']}/report", json={"success": True})
    assert r.status_code == 409
    assert "终态" in r.json()["detail"]
    r = client.post(f"/api/adjustments/{adj['id']}/report", json={"success": False})
    assert r.status_code == 409
    state = get_state()
    assert state["node"]["used"] == used_after_success

    # 终态不影响该 Pod 发起新的调整（此时 used=10，先减核腾出空间再加核）
    down_adj = submit_adjustment("pod-b", 3)["adjustment"]
    report(down_adj["id"], True)
    assert next(p for p in get_state()["pods"] if p["id"] == "pod-b")["cpu_request"] == 3
    new_adj = submit_adjustment("pod-b", 4)["adjustment"]  # 3 → 4，预留 1
    assert new_adj["original_cpu"] == 3                    # 以上次生效值为基准
    report(new_adj["id"], True)
    assert next(p for p in get_state()["pods"] if p["id"] == "pod-b")["cpu_request"] == 4


def test_unknown_adjustment_report_returns_404():
    r = client.post("/api/adjustments/adj-999/report", json={"success": True})
    assert r.status_code == 404


# ---------- 调整与抢占的联动 ----------

def test_new_pod_placement_deducts_adjustment_reservation():
    # pod-a 减核 6→2（不预留），pod-b 加核 3→4（预留 1）
    submit_adjustment("pod-a", 2)
    submit_adjustment("pod-b", 4)
    state = get_state()
    # 物理 free=1，调整预留 1 → 可分配余量 0
    assert state["node"]["free"] - state["node"]["reserved"] == 0
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 10})
    assert r.status_code == 409

    # 减核成功后 free 增至 5，仍扣 1 预留 → 可分配 4
    adj_a = next(a for a in get_state()["adjustments"] if a["pod_id"] == "pod-a")
    report(adj_a["id"], True)
    state = get_state()
    assert state["node"]["free"] - state["node"]["reserved"] == 4
    r = client.post("/api/pods", json={"cpu_request": 4, "priority": 10})
    assert r.status_code == 201
    assert r.json()["action"] == "placed"


def test_preemption_counts_victim_adjustment_reservation_as_freed_capacity():
    # 场景：pod-b 待决加核 3→4，预留 1 核。used=9, 抢占预留=0, 调整预留=1,
    # 可分配余量 = free(1) - reserved(1) = 0。
    submit_adjustment("pod-b", 4)
    # 抢占方请求 5 核、优先级 40：缺口 5；仅低优先级候选 pod-b，
    # 其“占用 3 + 将取消的加核预留 1”= 4 < 5 → 抢占不成立
    r = client.post("/api/pods", json={"cpu_request": 5, "priority": 40})
    assert r.status_code == 409
    assert "抢占不成立" in r.json()["detail"]

    # 请求 4 核：pod-b 可腾 4 >= 缺口 4 → 抢占成立
    body = create_preemption(4, 40)
    assert body["victim_ids"] == ["pod-b"]
    state = get_state()
    # 名单上的调整被取消，加核预留归还；抢占预留 4 生效
    assert state["node"]["preemption_reserved"] == 4
    assert state["node"]["adjustment_reserved"] == 0
    cancelled = next(a for a in state["adjustments"] if a["pod_id"] == "pod-b")
    assert cancelled["status"] == "cancelled"
    # pod-b 退出前仍按已生效的 3 核占用
    assert next(p for p in state["pods"] if p["id"] == "pod-b")["cpu_request"] == 3

    # 已取消的调整收到迟报：不改变占用
    r = client.post(f"/api/adjustments/{cancelled['id']}/report", json={"success": True})
    assert r.status_code == 409
    assert get_state()["node"]["used"] == 9


def test_non_victim_adjustment_reservation_remains_effective_after_preemption():
    # pod-a(6, 优先级50) 待决加核 6→7，预留 1 核；used=9, adj_reserved=1, 可分配=0
    submit_adjustment("pod-a", 7)
    # 优先级 40 的抢占方只能驱逐 pod-b(3, 优先级30)。
    # 缺口 = 4 - 0 = 4；pod-b 可腾 3（无待决调整）< 4 → 不成立
    r = client.post("/api/pods", json={"cpu_request": 4, "priority": 40})
    assert r.status_code == 409

    # 请求 3 核：缺口 3，pod-b 可腾 3 → 成立；pod-a 的调整不在名单，预留继续有效
    body = create_preemption(3, 40)
    assert body["victim_ids"] == ["pod-b"]
    state = get_state()
    assert state["node"]["adjustment_reserved"] == 1   # 名单外预留继续有效
    assert state["node"]["preemption_reserved"] == 3
    adj_a = next(a for a in state["adjustments"] if a["pod_id"] == "pod-a")
    assert adj_a["status"] == "pending"

    # pod-b 完成退出：used=6（pod-a），free=4；抢占方落位需 3，
    # 落位后 used=9，加上 pod-a 待决预留 1，恰好到容量上限
    preemptor_id = body["pod"]["id"]
    confirm(preemptor_id, "pod-b")
    complete(preemptor_id, "pod-b")
    state = get_state()
    assert state["preemption"] is None
    assert state["node"]["adjustment_reserved"] == 1
    # 预留仍占着容量：1 核的新 Pod 放不下
    r = client.post("/api/pods", json={"cpu_request": 1, "priority": 5})
    assert r.status_code == 409
    # pod-a 加核上报成功：预留转占用，used=10
    report(adj_a["id"], True)
    state = get_state()
    assert state["node"]["used"] == 10
    assert state["node"]["adjustment_reserved"] == 0


def test_pending_scale_down_on_victim_is_cancelled_but_occupies_until_exit():
    # pod-b 待决减核 3→1：成功前仍占 3 核，无预留
    adj = submit_adjustment("pod-b", 1)["adjustment"]
    body = create_preemption(4, 40)  # 缺口 4，pod-b 可腾 3…… 不够
    # 可分配余量 = 1（free）- 0 = 1，缺口 = 4-1 = 3；pod-b 占用 3 刚好
    assert body["victim_ids"] == ["pod-b"]
    state = get_state()
    cancelled = next(a for a in state["adjustments"] if a["id"] == adj["id"])
    assert cancelled["status"] == "cancelled"
    assert next(p for p in state["pods"] if p["id"] == "pod-b")["cpu_request"] == 3
    # 取消后迟报失败/成功均无效
    assert client.post(f"/api/adjustments/{adj['id']}/report", json={"success": False}).status_code == 409


def test_adjustment_during_preemption_allowed_for_non_victim_but_blocked_by_capacity():
    body = create_preemption(4, 40)  # 受害者 pod-b；抢占预留 4，可分配余量 -3
    # pod-a 不在名单，可以申请减核
    adj = submit_adjustment("pod-a", 3)
    assert adj["adjustment"]["direction"] == "scale_down"
    # 但加核会被容量规则拒绝（不能挤占抢占预留）
    r = client.post("/api/pods/pod-a/adjustments", json={"target_cpu": 7})
    assert r.status_code == 409
    # 受害者仍不能申请
    r = client.post("/api/pods/pod-b/adjustments", json={"target_cpu": 2})
    assert r.status_code == 409


def test_successful_scale_down_frees_capacity_for_new_pod():
    adj = submit_adjustment("pod-a", 4)["adjustment"]  # 6 → 4
    report(adj["id"], True)
    state = get_state()
    assert state["node"]["free"] == 3                  # 10 - (4+3)
    r = client.post("/api/pods", json={"cpu_request": 3, "priority": 10})
    assert r.status_code == 201
    assert r.json()["action"] == "placed"


def test_reset_clears_adjustments():
    submit_adjustment("pod-a", 4)
    data = client.post("/api/reset").json()
    assert data["adjustments"] == []
    assert data["node"]["adjustment_reserved"] == 0
    assert all(p["pending_adjustment_id"] is None for p in data["pods"])
