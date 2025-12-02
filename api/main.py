from fastapi import FastAPI, Depends, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
import logging
from typing import List
import uuid
from datetime import datetime
import os
import sys

# --------------------------
# 开发环境热重载配置
# --------------------------
if os.getenv("ENVIRONMENT") == "development":
    # 添加热重载路径
    sys.path.append('/app')
    print("✅ 开发模式：热重载已启用")

# --------------------------
# 配置日志
# --------------------------
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --------------------------
# 数据模型和依赖项导入
# --------------------------
from models import (
    WorkflowRequest,
    WorkflowResponse,
    BatchWorkflowRequest,
    BatchWorkflowResponse,
    HealthResponse,
    SystemStatusResponse,
    ExecutionHistoryResponse
)
from dependencies import (
    get_settings,
    verify_api_key,
    get_workflow_executor,
    get_http_client,
    get_algorithm_client
)

# --------------------------
# Prefect 配置
# --------------------------
os.environ["PREFECT_API_URL"] = "http://prefect:4200/api"

# --------------------------
# 应用生命周期管理
# --------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    """增强版生命周期管理"""
    logger.info("Starting Multi-Step Workflow Backend with Prefect 3.x...")
    
    # 开发环境特殊处理
    if os.getenv("ENVIRONMENT") == "development":
        logger.info("🚀 开发模式：热重载和调试功能已启用")
    
    # Prefect 连接检查
    try:
        from prefect.client.orchestration import get_client
        async with get_client() as client:
            health_check = await client.api_healthcheck()
            logger.info(f"✅ Prefect 3.x 服务器连接成功: {health_check}")
    except Exception as e:
        logger.warning(f"⚠️ Prefect 3.x 服务器连接失败: {e}")
    
    yield
    
    logger.info("Shutting down Multi-Step Workflow Backend...")

# --------------------------
# FastAPI 应用创建
# --------------------------
app = FastAPI(
    title="Multi-Step Workflow Backend with Prefect",
    description="集成算法服务和Prefect工作流的后端API",
    version="1.0.0",
    lifespan=lifespan
)

# --------------------------
# CORS 配置
# --------------------------
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --------------------------
# 核心工作流端点（保留所有功能）
# --------------------------
@app.post("/api/execute", response_model=WorkflowResponse)
async def execute_workflow(
    request: WorkflowRequest,
    api_key: str = Depends(verify_api_key),
    http_client=Depends(get_http_client)
):
    """
    执行多步骤工作流（使用 Prefect）
    - 第一步：调用算法1计算 (x+y)²
    - 第二步：将结果传给算法2进行加1操作
    """
    logger.info(f"Received workflow execution request: {request}")
    
    try:
        # 动态导入工作流（支持热重载）
        from workflow.flows import multi_step_workflow
        
        start_time = datetime.now()
        prefect_result = await multi_step_workflow(request.x, request.y)
        total_duration = (datetime.now() - start_time).total_seconds() * 1000
        
        workflow_id = str(uuid.uuid4())
        
        if prefect_result["status"] == "completed":
            results = [
                {
                    "algorithm_name": "algorithm1",
                    "input": {"x": request.x, "y": request.y},
                    "output": prefect_result["step1_result"],
                    "execution_time_ms": total_duration / 2
                },
                {
                    "algorithm_name": "algorithm2", 
                    "input": {"input_value": prefect_result["step1_result"]},
                    "output": prefect_result["final_result"],
                    "execution_time_ms": total_duration / 2
                }
            ]
            
            return WorkflowResponse(
                workflow_id=workflow_id,
                status="completed",
                input_data=request,
                results=results,
                total_duration_ms=total_duration,
                timestamp=datetime.now(),
                error_message=None
            )
        else:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=prefect_result.get("error", "Workflow execution failed")
            )
        
    except Exception as e:
        logger.error(f"Workflow execution failed: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Workflow execution failed: {str(e)}"
        )

# --------------------------
# 批量执行端点（完整保留）
# --------------------------
@app.post("/api/execute-batch", response_model=BatchWorkflowResponse)
async def execute_batch_workflow(
    request: BatchWorkflowRequest,
    api_key: str = Depends(verify_api_key),
    http_client=Depends(get_http_client)
):
    """
    批量执行工作流（使用 Prefect）
    """
    logger.info(f"Received batch execution request with {len(request.requests)} tasks")
    
    from workflow.flows import multi_step_workflow  # 动态导入支持热重载
    
    batch_id = str(uuid.uuid4())
    start_time = datetime.now()
    results = []
    successful = 0
    failed = 0
    
    import asyncio
    tasks = [
        multi_step_workflow(req.x, req.y)
        for req in request.requests
    ]
    
    batch_results = await asyncio.gather(*tasks, return_exceptions=True)
    
    for i, result in enumerate(batch_results):
        if isinstance(result, Exception):
            logger.error(f"Task {i} failed: {str(result)}")
            failed += 1
            results.append(WorkflowResponse(
                workflow_id=str(uuid.uuid4()),
                status="failed",
                input_data=request.requests[i],
                results=[],
                total_duration_ms=0,
                timestamp=datetime.now(),
                error_message=str(result)
            ))
        else:
            if result["status"] == "completed":
                successful += 1
                results.append(WorkflowResponse(
                    workflow_id=str(uuid.uuid4()),
                    status="completed",
                    input_data=request.requests[i],
                    results=[],  # 简化处理
                    total_duration_ms=0,
                    timestamp=datetime.now(),
                    error_message=None
                ))
            else:
                failed += 1
                results.append(WorkflowResponse(
                    workflow_id=str(uuid.uuid4()),
                    status="failed",
                    input_data=request.requests[i],
                    results=[],
                    total_duration_ms=0,
                    timestamp=datetime.now(),
                    error_message=result.get("error")
                ))
    
    total_duration = (datetime.now() - start_time).total_seconds() * 1000
    
    return BatchWorkflowResponse(
        batch_id=batch_id,
        total_requests=len(request.requests),
        successful=successful,
        failed=failed,
        results=results,
        timestamp=datetime.now()
    )

# --------------------------
# 保留所有原有端点
# --------------------------
@app.post("/api/execute-legacy", response_model=WorkflowResponse)
async def execute_workflow_legacy(
    request: WorkflowRequest,
    api_key: str = Depends(verify_api_key),
    workflow_executor=Depends(get_workflow_executor),
    http_client=Depends(get_http_client)
):
    """保留原有的依赖注入执行器（作为备选方案）"""
    logger.info(f"Received legacy workflow execution request: {request}")
    
    try:
        result = await workflow_executor.execute_single_workflow(
            request.dict(),
            http_client
        )
        
        if result["status"] == "failed":
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=result["error_message"]
            )
            
        return WorkflowResponse(
            workflow_id=result["workflow_id"],
            status=result["status"],
            input_data=request,
            results=result["results"],
            total_duration_ms=result["total_duration_ms"],
            timestamp=result["timestamp"],
            error_message=result["error_message"]
        )
        
    except Exception as e:
        logger.error(f"Legacy workflow execution failed: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Legacy workflow execution failed: {str(e)}"
        )

@app.get("/api/prefect/flows")
async def get_prefect_flows():
    """获取 Prefect 中注册的工作流"""
    try:
        from prefect.client.orchestration import get_client
        async with get_client() as client:
            flows = await client.read_flows()
            return {
                "flows": [
                    {
                        "name": flow.name,
                        "id": str(flow.id),
                        "description": flow.description,
                        "deployments": len(flow.deployments) if hasattr(flow, 'deployments') else 0
                    }
                    for flow in flows
                ]
            }
    except Exception as e:
        logger.error(f"Failed to get Prefect flows: {e}")
        return {"error": f"无法连接到 Prefect 服务器: {str(e)}"}

@app.get("/api/health", response_model=HealthResponse)
async def health_check():
    """健康检查端点"""
    prefect_status = "healthy"
    try:
        from prefect.client.orchestration import get_client
        async with get_client() as client:
            await client.read_flows()
    except Exception as e:
        prefect_status = "unhealthy"
        logger.warning(f"Prefect health check failed: {e}")
    
    return HealthResponse(
        service="workflow-backend",
        status=prefect_status,
        timestamp=datetime.now()
    )

@app.get("/api/status", response_model=SystemStatusResponse)
async def system_status(
    algorithm_client=Depends(get_algorithm_client),
    http_client=Depends(get_http_client)
):
    """系统状态检查（包含所有依赖服务）"""
    health_status = await algorithm_client.health_check(http_client)
    
    prefect_status = "healthy"
    try:
        from prefect.client.orchestration import get_client
        async with get_client() as client:
            await client.read_flows()
    except Exception as e:
        prefect_status = "unhealthy"
    
    return SystemStatusResponse(
        backend=HealthResponse(
            service="workflow-backend",
            status="healthy",
            timestamp=datetime.now()
        ),
        algorithm1=HealthResponse(
            service="algorithm1",
            status=health_status.get("algorithm1", {}).get("status", "unreachable"),
            timestamp=datetime.now()
        ),
        algorithm2=HealthResponse(
            service="algorithm2", 
            status=health_status.get("algorithm2", {}).get("status", "unreachable"),
            timestamp=datetime.now()
        ),
        prefect=HealthResponse(
            service="prefect-server",
            status=prefect_status,
            timestamp=datetime.now()
        ),
        overall_status="healthy" if all(
            s == "healthy" for s in [
                health_status.get("algorithm1", {}).get("status"),
                health_status.get("algorithm2", {}).get("status"),
                prefect_status
            ]
        ) else "degraded"
    )

@app.get("/api/history", response_model=List[ExecutionHistoryResponse])
async def get_execution_history(
    limit: int = 10,
    workflow_executor=Depends(get_workflow_executor)
):
    """获取执行历史"""
    history = await workflow_executor.get_execution_history(limit)
    return [
        ExecutionHistoryResponse(
            id=str(idx),
            workflow_id=item["workflow_id"],
            input_data=item["input_data"],
            output_data=item["results"],
            timestamp=item["timestamp"],
            duration_ms=item["total_duration_ms"]
        )
        for idx, item in enumerate(history)
    ]

@app.get("/")
async def root():
    """根端点，返回API基本信息"""
    return {
        "message": "Multi-Step Workflow Backend API with Prefect Integration",
        "endpoints": {
            "execute_workflow": {
                "method": "POST", 
                "path": "/api/execute",
                "description": "执行工作流（使用 Prefect）"
            },
            "execute_legacy": {
                "method": "POST",
                "path": "/api/execute-legacy", 
                "description": "执行工作流（使用依赖注入）"
            },
            "execute_batch": {
                "method": "POST",
                "path": "/api/execute-batch",
                "description": "批量执行工作流"
            },
            "prefect_flows": {
                "method": "GET",
                "path": "/api/prefect/flows",
                "description": "获取 Prefect 工作流列表"
            },
            "history": {
                "method": "GET",
                "path": "/api/history",
                "description": "获取执行历史"
            },
            "health": {
                "method": "GET", 
                "path": "/api/health",
                "description": "健康检查"
            },
            "status": {
                "method": "GET",
                "path": "/api/status",
                "description": "系统状态检查"
            }
        },
        "prefect_ui": "http://localhost:4200"
    }

# --------------------------
# 启动配置（支持热重载）
# --------------------------
if __name__ == "__main__":
    import uvicorn
    
    reload_config = {
        "reload": os.getenv("RELOAD", "false").lower() == "true",
        "reload_dirs": ["/app", "/app/workflow"] if os.getenv("RELOAD") else []
    }
    
    uvicorn.run(
        app, 
        host="0.0.0.0", 
        port=8000,
        **reload_config
    )