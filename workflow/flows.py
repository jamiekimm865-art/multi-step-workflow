from prefect import flow, task   #从 Prefect 导入装饰器：@task 用来定义任务，@flow 用来定义工作流
from prefect.logging import get_run_logger  #用于获取 Prefect 的日志记录器
import httpx    #用于异步 HTTP 请求，调用远程算法服务
import asyncio  #用于在脚本直接运行时启动异步代码
import os



# ========== 工作流定义 ==========
# 定义任务：调用第一个算法服务
@task(name="call-algorithm-1", retries=2, retry_delay_seconds=5) #把下面的 async 函数注册为 Prefect任务，名称为 "call-algorithm-1"，失败时重试2次，每次重试间隔5秒
async def call_algorithm_1(x: float, y: float) -> float:    #异步任务，输入 x、y，返回浮点数结果
    """调用第一个算法服务"""
    logger = get_run_logger()   #获取 Prefect 的日志记录器
    
    # 开发环境详细日志
    if os.getenv("ENVIRONMENT") == "development":
        logger.info(f"🔧 开发模式: 调用算法1, x={x}, y={y}")

    try:
        async with httpx.AsyncClient() as client:
            response = await client.post(
                "http://algorithm1:8001/calculate",
                json={"x": x, "y": y},
                timeout=30.0
            )   #发送异步 POST 请求到"http://algorithm1:8001/calculate"服务，传入 x 和 y，设置超时时间为30秒
            response.raise_for_status()
            result = response.json()["result"]  #解析响应 JSON，取 result 字段提取结果
            logger.info(f"✅ Algorithm 1 成功: {result}")
            return result
    except Exception as e:
        logger.error(f"❌ Algorithm 1 失败: {str(e)}")
        raise

# 定义任务：调用第二个算法服务
@task(name="call-algorithm-2", retries=2, retry_delay_seconds=5)
async def call_algorithm_2(input_value: float) -> float:
    """调用第二个算法服务"""
    logger = get_run_logger()
    
    if os.getenv("ENVIRONMENT") == "development":
        logger.info(f"🔧 开发模式: 调用算法2, input={input_value}")

    try:
        async with httpx.AsyncClient() as client:
            response = await client.post(
                "http://algorithm2:8002/increment",
                json={"input_value": input_value},
                timeout=30.0
            )
            response.raise_for_status()
            result = response.json()["result"]
            logger.info(f"✅ Algorithm 2 成功: {result}")
            return result
    except Exception as e:
        logger.error(f"❌ Algorithm 2 失败: {str(e)}")
        raise

# 定义工作流：多步骤工作流，依次调用算法1和算法2
@flow(
    name="multi-step-workflow",
    description="多步骤工作流：算法1 -> 算法2",
    log_prints=True
)
async def multi_step_workflow(x: float, y: float) -> dict:  #异步 flow，接收输入 x,y，返回包含中间结果与最终结果的字典
    """
    多步骤工作流 (Prefect 3.x 版本)
    1. 调用算法1计算 (x+y)²
    2. 将结果传给算法2进行加1操作
    """
    logger = get_run_logger()
    
    # 开发环境标识
    if os.getenv("ENVIRONMENT") == "development":
        logger.info("🎯 开发模式工作流执行中...")

    logger.info(f"🚀 开始工作流执行: x={x}, y={y}")
    
    try:
        # 第一步：调用算法1
        step1_result = await call_algorithm_1(x, y) #等待第一个任务完成并获取结果
        
        # 第二步：调用算法2
        final_result = await call_algorithm_2(step1_result) #把第一个任务的结果传给第二个任务，并等待结果
        
        logger.info(f"✅ 工作流完成! 最终结果: {final_result}")
        
        return {
            "input": {"x": x, "y": y},
            "step1_result": step1_result,
            "final_result": final_result,
            "status": "completed",
            "environment": os.getenv("ENVIRONMENT", "production")
        }  #返回值为字典，包含输入、step1_result、final_result 与 status；异常时返回 status="failed" 并包含 error 字段
        
    except Exception as e:
        logger.error(f"❌ 工作流失败: {str(e)}")
        return {
            "input": {"x": x, "y": y},
            "status": "failed",
            "error": str(e),
            "environment": os.getenv("ENVIRONMENT", "production")
        }

# 开发环境测试代码
if __name__ == "__main__" and os.getenv("ENVIRONMENT") == "development":
    import asyncio
    print("🧪 开发环境测试工作流...")
    result = asyncio.run(multi_step_workflow(2, 3))
    print("测试结果:", result)