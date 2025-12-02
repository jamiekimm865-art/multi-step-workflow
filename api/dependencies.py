from fastapi import Depends, HTTPException, Header, status
from typing import Optional, Dict, Any, List
import httpx
import asyncio
from datetime import datetime
import uuid
import logging

# 配置日志
logger = logging.getLogger(__name__)

# ========== 配置类 ==========
class AppSettings:
    """应用配置"""
    def __init__(self):
        self.app_name = "Multi-Step Workflow Backend"
        self.version = "1.0.0"
        self.description = "多步骤算法工作流后端服务"
        
        # 服务器配置
        self.host = "0.0.0.0"
        self.port = 8000
        self.debug = True
        
        # 算法服务配置
        self.algorithm_services = {
            "algorithm1": {
                "base_url": "http://algorithm1:8001",
                "health_endpoint": "/health",
                "calculate_endpoint": "/calculate",
                "timeout": 30
            },
            "algorithm2": {
                "base_url": "http://algorithm2:8002",
                "health_endpoint": "/health", 
                "increment_endpoint": "/increment",
                "timeout": 30
            }
        }
        
        # Prefect 配置
        self.prefect_api_url = "http://prefect:4200/api"
        
        # 限流配置
        self.rate_limit_per_minute = 60

def get_settings() -> AppSettings:
    """获取应用配置依赖"""
    return AppSettings()

# ========== 认证依赖 ==========
async def verify_api_key(
    x_api_key: Optional[str] = Header(None, description="API密钥"),
    settings: AppSettings = Depends(get_settings)
) -> str:
    """
    API密钥验证
    实际项目中应该验证密钥有效性，这里简化处理
    """
    if not x_api_key:
        # 开发环境允许空密钥
        logger.warning("No API key provided, using anonymous access")
        return "anonymous"
    
    # 这里可以添加实际的API密钥验证逻辑
    # 示例：检查密钥格式或查询数据库
    if len(x_api_key) < 10:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid API Key format"
        )
    
    return f"user_{x_api_key[:8]}"

# ========== 服务客户端依赖 ==========
class AlgorithmServiceClient:
    """算法服务客户端"""
    
    def __init__(self, settings: AppSettings = Depends(get_settings)):
        self.settings = settings
        self.services = settings.algorithm_services
    
    async def call_algorithm(
        self, 
        service_name: str,
        endpoint: str, 
        payload: Dict[str, Any],
        http_client: httpx.AsyncClient
    ) -> Dict[str, Any]:
        """调用算法服务"""
        logger.info(f"Calling algorithm service: {service_name}, endpoint: {endpoint}")
        
        if service_name not in self.services:
            error_msg = f"Unknown algorithm service: {service_name}"
            logger.error(error_msg)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=error_msg
            )
        
        service_config = self.services[service_name]
        url = f"{service_config['base_url']}{endpoint}"
        timeout = service_config.get("timeout", 30)
        
        start_time = datetime.now()
        try:
            logger.debug(f"Making request to {url} with payload: {payload}")
            response = await http_client.post(
                url, 
                json=payload, 
                timeout=timeout
            )
            response.raise_for_status()
            
            response_time = (datetime.now() - start_time).total_seconds() * 1000
            response_data = response.json()
            
            logger.info(f"Algorithm {service_name} completed in {response_time:.2f}ms")
            
            return {
                "success": True,
                "data": response_data,
                "status_code": response.status_code,
                "response_time_ms": response_time
            }
            
        except httpx.TimeoutException:
            error_msg = f"Algorithm service {service_name} timeout after {timeout}s"
            logger.error(error_msg)
            return {
                "success": False,
                "error": error_msg,
                "status_code": 408,
                "response_time_ms": (datetime.now() - start_time).total_seconds() * 1000
            }
        except httpx.RequestError as e:
            error_msg = f"Request error to {service_name}: {str(e)}"
            logger.error(error_msg)
            return {
                "success": False,
                "error": error_msg,
                "status_code": 503,
                "response_time_ms": (datetime.now() - start_time).total_seconds() * 1000
            }
        except Exception as e:
            error_msg = f"Unexpected error calling {service_name}: {str(e)}"
            logger.error(error_msg)
            return {
                "success": False,
                "error": error_msg,
                "status_code": 500,
                "response_time_ms": (datetime.now() - start_time).total_seconds() * 1000
            }
    
    async def health_check(self, http_client: httpx.AsyncClient) -> Dict[str, Any]:
        """检查所有算法服务健康状态"""
        health_status = {}
        
        for service_name, config in self.services.items():
            url = f"{config['base_url']}{config['health_endpoint']}"
            
            try:
                response = await http_client.get(url, timeout=5.0)
                health_status[service_name] = {
                    "status": "healthy" if response.status_code == 200 else "unhealthy",
                    "response_time_ms": 0  # 简化处理
                }
                logger.debug(f"Health check for {service_name}: {health_status[service_name]['status']}")
            except Exception as e:
                health_status[service_name] = {
                    "status": "unreachable",
                    "error": str(e)
                }
                logger.warning(f"Health check failed for {service_name}: {e}")
        
        return health_status

def get_algorithm_client() -> AlgorithmServiceClient:
    """获取算法服务客户端依赖"""
    return AlgorithmServiceClient()

# ========== HTTP客户端依赖 ==========
class HTTPClientDependency:
    """可重用的HTTP客户端依赖"""
    
    def __init__(self):
        self.client = None
    
    async def __aenter__(self):
        self.client = httpx.AsyncClient(timeout=30.0)
        return self.client
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.aclose()

async def get_http_client():
    """获取HTTP客户端依赖"""
    async with HTTPClientDependency() as client:
        yield client

# ========== 工作流执行器依赖 ==========
class WorkflowExecutor:
    """工作流执行器"""
    
    def __init__(
        self,
        algorithm_client: AlgorithmServiceClient = Depends(get_algorithm_client),
        settings: AppSettings = Depends(get_settings)
    ):
        self.algorithm_client = algorithm_client
        self.settings = settings
        self.execution_history = []  # 内存存储，生产环境用数据库
    
    async def execute_single_workflow(
        self,
        request_data: Dict[str, Any],
        http_client: httpx.AsyncClient
    ) -> Dict[str, Any]:
        """执行单个工作流"""
        workflow_id = str(uuid.uuid4())
        start_time = datetime.now()
        results = []
        
        logger.info(f"Starting workflow {workflow_id} with data: {request_data}")
        
        try:
            # 第一步：调用算法1 - (x+y)²
            algo1_result = await self.algorithm_client.call_algorithm(
                "algorithm1",
                "/calculate",
                {"x": request_data["x"], "y": request_data["y"]},
                http_client
            )
            
            if not algo1_result["success"]:
                error_msg = f"Algorithm1 failed: {algo1_result.get('error')}"
                logger.error(f"Workflow {workflow_id} failed at algorithm1: {error_msg}")
                raise Exception(error_msg)
            
            step1_output = algo1_result["data"]["result"]
            results.append({
                "algorithm_name": "algorithm1",
                "input": request_data,
                "output": step1_output,
                "execution_time_ms": algo1_result["response_time_ms"],
                "status": "completed"
            })
            
            logger.debug(f"Algorithm1 completed, output: {step1_output}")
            
            # 第二步：调用算法2 - 结果加1
            algo2_result = await self.algorithm_client.call_algorithm(
                "algorithm2", 
                "/increment",
                {"input_value": step1_output},
                http_client
            )
            
            if not algo2_result["success"]:
                error_msg = f"Algorithm2 failed: {algo2_result.get('error')}"
                logger.error(f"Workflow {workflow_id} failed at algorithm2: {error_msg}")
                raise Exception(error_msg)
            
            final_output = algo2_result["data"]["result"]
            results.append({
                "algorithm_name": "algorithm2", 
                "input": {"input_value": step1_output},
                "output": final_output,
                "execution_time_ms": algo2_result["response_time_ms"],
                "status": "completed"
            })
            
            total_duration = (datetime.now() - start_time).total_seconds() * 1000
            
            logger.info(f"Workflow {workflow_id} completed successfully in {total_duration:.2f}ms")
            
            # 保存执行记录
            execution_record = {
                "workflow_id": workflow_id,
                "input_data": request_data,
                "results": results,
                "timestamp": datetime.now(),
                "total_duration_ms": total_duration
            }
            self._save_execution_history(execution_record)
            
            return {
                "workflow_id": workflow_id,
                "status": "completed",
                "input_data": request_data,
                "results": results,
                "total_duration_ms": total_duration,
                "timestamp": datetime.now(),
                "error_message": None
            }
            
        except Exception as e:
            total_duration = (datetime.now() - start_time).total_seconds() * 1000
            error_result = {
                "workflow_id": workflow_id,
                "status": "failed",
                "input_data": request_data,
                "results": results,
                "total_duration_ms": total_duration,
                "timestamp": datetime.now(),
                "error_message": str(e)
            }
            
            logger.error(f"Workflow {workflow_id} failed: {str(e)}")
            self._save_execution_history(error_result)
            
            return error_result
    
    def _save_execution_history(self, record: Dict[str, Any]):
        """保存执行历史到内存（生产环境用数据库）"""
        self.execution_history.append(record)
        # 只保留最近100条记录
        if len(self.execution_history) > 100:
            self.execution_history.pop(0)
    
    async def get_execution_history(self, limit: int = 10) -> List[Dict[str, Any]]:
        """获取执行历史"""
        return self.execution_history[-limit:] if self.execution_history else []

def get_workflow_executor() -> WorkflowExecutor:
    """获取工作流执行器依赖"""
    return WorkflowExecutor()