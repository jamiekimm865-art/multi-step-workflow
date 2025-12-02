# Multi-Step Workflow with Prefect

简要说明：这是一个使用 Prefect 编排的多步骤工作流示例，工作流依次调用两个算法服务（algorithm1、algorithm2）。项目以 Docker Compose 为主，推荐通过容器运行。

## 功能
- Algorithm1：接收 (x, y)，返回中间计算结果
- Algorithm2：接收中间结果，返回最终结果（例如增量 +1）
- 使用 Prefect 进行任务/flow 编排与重试

## 先决条件
- Docker Desktop（Windows）已安装并运行
- docker 或 docker compose 可用（命令参考 `docker compose`）

## 快速启动（开发）
在项目根目录运行：
```bat
docker compose down
docker compose build
docker compose up
```
或运行封装脚本（同项目根目录）：
```bat
dev.bat
```
若希望后台运行并查看日志：
```bat
docker compose up -d
docker compose logs -f
```

## 常用环境变量
- ENVIRONMENT=development  — 启用更详细日志和本地测试分支（仅建议开发时）
- LOCAL_TEST=1             — 如果在文件中保留此开关，可用于触发本地测试执行

## 服务与端点
- Algorithm1 (FastAPI) — http://localhost:8001
  - POST /calculate  接受 JSON { "x": float, "y": float }
  - GET  /health
  - 文档（若暴露）: http://localhost:8001/docs
- Prefect UI — http://localhost:4200 （如果在 Compose 中启用）

## 调试提示
- 确保 docker compose 配置将源码挂载到容器以启用热重载（如果需要）。  
- 若 my_core_algorithm 为 CPU 密集型，请在容器中使用 worker 或线程池以避免阻塞事件循环。  
- 依赖安装应写入 Dockerfile（不要在宿主机上手动 pip install 用于容器运行的依赖）。

## 项目结构（简要）
- algorithm1/       — Algorithm1 服务
  - main.py
  - algorithm.py
- workflow/         — Prefect flow 定义
  - flows.py
- docker-compose.yml
- dev.bat

## 贡献与许可
欢迎提交 issue/PR。请在仓库中添加 LICENSE 文件以明确许可。