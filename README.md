# Kubernetes 抢占演练（FastAPI）

给批处理值班员用的单节点抢占模拟页：预置两个已有 Pod，提交新 Pod 的 CPU 请求量与优先级，
观察直接落位、抢占预留、逐个确认退出、自动落位与撤回的完整流程。

## 初始场景

| 节点 | CPU 容量 | 预置 Pod |
|---|---|---|
| node-1 | 10 核 | `pod-a`：请求 6 核，优先级 50；`pod-b`：请求 3 核，优先级 30 |

初始占用 9 核、余量 1 核。优先级数值越大优先级越高。

## 业务规则实现

1. **直接落位**：新 Pod 请求量 ≤ 当前可分配余量（`free - reserved`）时直接运行。
2. **抢占创建**：余量不足时，仅当存在一组**优先级严格更低**、且仍在占用 CPU 的 Pod，
   其 CPU 之和能补足缺口时才创建抢占：
   - 抢占方进入 `waiting`，节点按其请求量**预留容量**（`reserved`）；
   - 贪心挑选受害者：按 CPU 请求量从大到小（用量相同则优先级低者优先、再按 id），
   以尽量少的 Pod 数补足缺口，生成待退出名单；
   - 不满足条件（无更低优先级 Pod，或全部退出也腾不足）返回 409，不创建抢占。
3. **每节点同时只处理一笔抢占**：存在进行中的抢占（含撤回后的退出流程）时，
   新的抢占请求一律 409 拒绝。
4. **逐个确认退出（两步）**：
   - `确认退出`：受害者进入 `terminating`（退出中），**完成退出前仍占用 CPU**；
   - `完成退出`：受害者变为 `exited` 并释放 CPU；
   - 名单全部完成退出的同一请求内，等待中的抢占方**自动落位**。
5. **等待期间其他 Pod 的落位判定**：`free - reserved >= 请求量` 才放行，
   即“现在放得下，且受害者全部退出后仍给抢占方留足容量”。
   由缺口定义可推出：只要还有任一受害者处于占用状态，该值必然 ≤ 0
   （测试 `test_reservation_invariant_at_every_waiting_step` 固化了此不变量）；
   正向余量只在最后一个受害者完成退出的同一刻出现，随即被抢占方自动落位消耗。
6. **撤回**：等待中的抢占方可撤回，`reserved` 立即归零（预留立即释放），
   抢占单转为 `withdrawing`；名单上的 Pod 继续走确认/完成退出流程，
   流程结束后抢占方不落位、标记为 `exited`。撤回后普通 Pod 按常规余量规则落位。
7. 所有写操作由同一把锁串行化，前端 2 秒轮询刷新；提供 `重置演练` 恢复初始状态。

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/state` | 节点容量、Pod 列表、抢占单、事件日志 |
| POST | `/api/pods` | 提交新 Pod `{cpu_request, priority}`，返回 `placed` 或 `preempting` |
| POST | `/api/preemptions/{id}/confirm` | 确认某受害者退出（进入退出中，仍占用） |
| POST | `/api/preemptions/{id}/complete` | 完成某受害者退出（释放 CPU） |
| POST | `/api/preemptions/{id}/withdraw` | 撤回抢占方，立即释放预留 |
| POST | `/api/reset` | 重置为初始两 Pod 场景 |

冲突返回 409（中文 `detail`），资源不存在 404，参数非法 422。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

## 本地开发与自测

```bash
pip install -r requirements.txt -r requirements-dev.txt
uvicorn app.main:app --reload --port 8000
pytest -q
```

## 目录结构

```
app/
  engine.py          # 内存仿真引擎与全部业务规则（纯 Python 状态机）
  schemas.py         # Pydantic 请求模型
  main.py            # FastAPI 路由与静态页托管
  static/            # 原生 HTML/CSS/JS 前端，无构建步骤
tests/test_api.py    # 17 个关键操作测试
Dockerfile
docker-compose.yml
```

## 说明与限制

- 单进程内存状态，重启容器即恢复初始场景；仅一个模拟节点。
- CPU 请求量按整数核建模（1–64），优先级 0–100。
- 受害者选择采用确定性贪心策略（大请求优先），并非 K8s 真实调度器的完整算法，
  仅用于演练抢占语义。
