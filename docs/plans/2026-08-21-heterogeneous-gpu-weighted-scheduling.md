# 异构 GPU 加权最少连接调度实施计划

## 目标

在不引入集中式状态服务的前提下，让两个 Dispatcher 根据每个 Worker 的实际容量权重进行本地近似调度，同时兼容未上报容量信息的旧 Worker。

## 实施步骤

1. NexusAi Worker
   - 增加 `WORKER_CAPACITY_WEIGHT`，启动时校验权重和最大并发。
   - 所有 HTTP 响应返回 Worker ID、权重和最大并发。
   - 验证：正常、429、draining 503 响应头完整；非法配置启动失败。

2. NexusAi Dispatcher
   - Worker 状态保存权重和最大并发。
   - 从所有 Worker 响应学习容量；非法响应头忽略并保留旧值。
   - 按 `in_flight / weight` 选择，分数相同时轮询；已达到最大并发的 Worker 不参与选择。
   - 验证：权重分流、并发上限、并列轮询、旧 Worker 默认值均通过测试。

3. 配置和文档
   - Compose 和示例环境变量增加 `WORKER_CAPACITY_WEIGHT=1.0`。
   - 中文文档说明按实测持续吞吐设置权重，T4 为基准 `1.0`。

4. 回归验证
   - 分别运行两个项目相关单元测试和编译检查。
   - 检查 Git 差异，确保未混入原工作区的既有改动。
