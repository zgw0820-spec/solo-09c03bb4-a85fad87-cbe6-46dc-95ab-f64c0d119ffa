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
