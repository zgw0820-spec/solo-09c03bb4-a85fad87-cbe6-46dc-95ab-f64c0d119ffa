from pydantic import BaseModel, Field


class PodSubmit(BaseModel):
    cpu_request: int = Field(..., gt=0, le=64, description="新 Pod 的 CPU 请求量（核，正整数）")
    priority: int = Field(..., ge=0, le=100, description="新 Pod 的优先级，数值越大优先级越高")


class VictimAction(BaseModel):
    victim_pod_id: str = Field(..., min_length=1)
