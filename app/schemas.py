from pydantic import BaseModel, Field


class PodSubmit(BaseModel):
    cpu_request: int = Field(..., gt=0, le=64, description="新 Pod 的 CPU 请求量（核，正整数）")
    priority: int = Field(..., ge=0, le=100, description="新 Pod 的优先级，数值越大优先级越高")


class VictimAction(BaseModel):
    victim_pod_id: str = Field(..., min_length=1)


class AdjustmentSubmit(BaseModel):
    target_cpu: int = Field(..., gt=0, le=64, description="目标 CPU 核数（正整数）")


class AdjustmentReport(BaseModel):
    success: bool = Field(..., description="模拟上报调整结果：true 成功，false 失败")
