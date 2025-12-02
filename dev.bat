@echo off
echo ========================================
echo   启动开发环境（热重载模式）
echo ========================================
echo.

echo 1. 停止现有服务...
docker-compose down

echo 2. 构建镜像（首次运行或依赖变更时）...
docker-compose build

echo 3. 启动开发环境（热重载）...
echo   监控日志输出，修改代码后会自动重载！
echo.
docker-compose up

echo.
echo 开发环境已启动！
echo API文档: http://localhost:8000/docs
echo Prefect UI: http://localhost:4200
echo.
pause