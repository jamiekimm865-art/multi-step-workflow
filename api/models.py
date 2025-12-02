from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any
from datetime import datetime
from enum import Enum

class WorkflowStatus(str, Enum):
    """工作流状态枚举"""
    PENDING = "pending"
    RUNNING = "running" 
    COMPLETED = "completed"
    FAILED = "failed"

class AlgorithmStatus(str, Enum):
    """算法服务状态枚举"""
    HEALTHY = "healthy"
    UNHEALTHY = "unhealthy"
    UNREACHABLE = "unreachable"

# ========== 请求模型 ==========
class WorkflowRequest(BaseModel):
    """工作流执行请求"""
    x: float = Field(..., ge=0, le=1000, description="第一个输入参数", example=2.5)
    y: float = Field(..., ge=0, le=1000, description="第二个输入参数", example=3.7)
    
    class Config:
        schema_extra = {
            "example": {
                "x": 2.5,
                "y": 3.7
            }
        }

class BatchWorkflowRequest(BaseModel):
    """批量工作流执行请求"""
    requests: List[WorkflowRequest] = Field(..., max_items=10, description="批量请求列表")
    
    class Config:
        schema_extra = {
            "example": {
                "requests": [
                    {"x": 1.0, "y": 2.0},
                    {"x": 3.0, "y": 4.0}
                ]
            }
        }

# ========== 响应模型 ==========
class AlgorithmResult(BaseModel):
    """单个算法执行结果"""
    algorithm_name: str
    input: Dict[str, Any]
    output: float
    execution_time_ms: float
    status: str = "completed"

class WorkflowResponse(BaseModel):
    """工作流执行响应"""
    workflow_id: str
    status: WorkflowStatus
    input_data: WorkflowRequest
    results: List[AlgorithmResult]
    total_duration_ms: float
    timestamp: datetime
    error_message: Optional[str] = None
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat()
        }

class BatchWorkflowResponse(BaseModel):
    """批量工作流执行响应"""
    batch_id: str
    total_requests: int
    successful: int
    failed: int
    results: List[WorkflowResponse]
    timestamp: datetime

class HealthResponse(BaseModel):
    """健康检查响应"""
    service: str
    status: AlgorithmStatus
    timestamp: datetime
    version: str = "1.0.0"

class SystemStatusResponse(BaseModel):
    """系统状态响应"""
    backend: HealthResponse
    algorithm1: HealthResponse  
    algorithm2: HealthResponse
    prefect: HealthResponse
    overall_status: AlgorithmStatus

class ExecutionHistoryResponse(BaseModel):
    """执行历史记录响应"""
    id: str
    workflow_id: str
    input_data: WorkflowRequest
    output_data: WorkflowResponse
    timestamp: datetime
    duration_ms: float

# ========== 内部使用模型 ==========
class AlgorithmServiceRequest(BaseModel):
    """算法服务内部请求"""
    service_name: str
    endpoint: str
    payload: Dict[str, Any]
    timeout: int = 30

class AlgorithmServiceResponse(BaseModel):
    """算法服务内部响应"""
    success: bool
    data: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    status_code: int
    response_time_ms: float