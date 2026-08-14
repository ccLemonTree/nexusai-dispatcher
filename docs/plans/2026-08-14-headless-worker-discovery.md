# Headless Worker 发现方案实施计划

> **给 Claude：** 实施时必须使用子技能 `superpowers:executing-plans`，逐项执行本计划。

**目标：** 使用 Kubernetes Headless Service 发现替代 Worker 自注册和 Redis，实现按 Pod 的最少请求调度，以及支持连续提交 offset 的 Kafka 并发处理。

**架构：** 每个 Dispatcher 解析 Worker Headless Service，并在本地维护各 Pod 的负载和熔断状态。同一 Kafka 分区内的消息可以并发执行；结果发布成功后，offset 跟踪器只提交已经连续完成的最长前缀。

**技术栈：** Python 3.12、asyncio、aiohttp、aiokafka、Kubernetes Headless Service DNS。

---

### 任务 1：Worker 发现与调度

**涉及文件：**
- 替换：`dispatcher/registry.py`
- 修改：`dispatcher/worker_client.py`
- 替换：`tests/test_registry.py`
- 修改：`tests/test_worker_client.py`

1. 为 DNS 端点刷新、端点摘流、最少负载原子预占、单任务排除、429 重试和按 Pod 跳过熔断节点编写预期失败的测试。
2. 运行相关测试，确认它们因缺少对应接口而失败。
3. 实现最小化的 `WorkerPool`，并更新 `WorkerClient`，使其能够预占和释放选中的端点。
4. 再次运行相关测试并确认通过。

### 任务 2：分区并发跟踪与背压

**涉及文件：**
- 修改：`dispatcher/consumer.py`
- 修改：`tests/test_consumer.py`

1. 为乱序完成、Kafka offset 缺口、发布成功后才标记完成、过期 rebalance epoch，以及高低水位编写预期失败的测试。
2. 运行相关测试并确认失败。
3. 为每个分区实现有序 offset 队列和完成集合；提交期间始终持有分区锁，并且只在提交成功后移除已提交的连续前缀。
4. 允许同一分区存在多个并发任务，总在途任务上限为 `DISPATCHER_MAX_IN_FLIGHT=448`；达到 448 时暂停消费，下降到 360 时恢复。
5. 再次运行相关测试并确认通过。

### 任务 3：移除注册基础设施

**涉及文件：**
- 删除：`dispatcher/api.py`
- 删除：`dispatcher/shared_registry.py`
- 删除：`dispatcher/worker_client_fixed.py`
- 删除：`tests/test_worker_client_fixed.py`
- 删除：`k8s/deployment-fixed.yaml`
- 修改：`docker-compose.yml`
- 修改：`k8s/deployment.yaml`
- 修改：`README.md`

1. 移除 Redis、注册 API、心跳变量和带 `fixed` 后缀的重复实现。
2. 配置 Worker Headless Service 主机名和 448/360 高低水位。
3. 保持 2 个 Dispatcher 副本和 28 个 Worker 副本，不增加 HPA 改动。

### 任务 4：让 Worker 只负责推理

**涉及文件：**
- 修改：`../NexusAi/worker_main.py`
- 修改：`../NexusAi/docker-compose.yml`
- 删除：`../NexusAi/inference/registration.py`

1. 移除 Dispatcher 注册生命周期及相关环境变量。
2. 保留 `/health`、`/ready`、Bearer 认证、429 容量保护和优雅摘流。

### 任务 5：验证与交付

1. 只运行 WorkerPool、WorkerClient、消费进度跟踪和推理摘流相关的单元测试。
2. 构建两个项目的 Docker 镜像。
3. 使用本地图片消息执行 Docker 端到端测试，确认先发布结果，再提交 offset。
4. 提交并推送两个仓库，不包含无关的 IDE 或 Safehead 文件。
