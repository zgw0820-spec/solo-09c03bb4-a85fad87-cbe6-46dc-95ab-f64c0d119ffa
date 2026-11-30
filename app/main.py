from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .engine import Conflict, NotFound, SimulationState
from .schemas import AdjustmentReport, AdjustmentSubmit, PodSubmit, VictimAction

app = FastAPI(title="Kubernetes 抢占演练", version="1.0.0")

state = SimulationState()

STATIC_DIR = Path(__file__).resolve().parent / "static"


@app.get("/api/state")
def get_state() -> dict:
    with state.lock:
        return state.snapshot()


@app.post("/api/pods", status_code=201)
def submit_pod(payload: PodSubmit) -> dict:
    with state.lock:
        try:
            return state.submit_pod(payload.cpu_request, payload.priority)
        except (Conflict, NotFound) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/pods/{pod_id}/adjustments", status_code=201)
def submit_adjustment(pod_id: str, payload: AdjustmentSubmit) -> dict:
    with state.lock:
        try:
            return state.submit_adjustment(pod_id, payload.target_cpu)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/adjustments/{adjustment_id}/report")
def report_adjustment(adjustment_id: str, payload: AdjustmentReport) -> dict:
    with state.lock:
        try:
            return state.report_adjustment(adjustment_id, payload.success)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/preemptions/{preemptor_pod_id}/confirm")
def confirm_victim(preemptor_pod_id: str, payload: VictimAction) -> dict:
    with state.lock:
        try:
            return state.confirm_victim(preemptor_pod_id, payload.victim_pod_id)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/preemptions/{preemptor_pod_id}/complete")
def complete_victim(preemptor_pod_id: str, payload: VictimAction) -> dict:
    with state.lock:
        try:
            return state.complete_victim(preemptor_pod_id, payload.victim_pod_id)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/preemptions/{preemptor_pod_id}/withdraw")
def withdraw(preemptor_pod_id: str) -> dict:
    with state.lock:
        try:
            return state.withdraw(preemptor_pod_id)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/reset")
def reset() -> dict:
    with state.lock:
        return state.reset()


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
