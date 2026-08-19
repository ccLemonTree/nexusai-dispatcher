# Docker Compose 跨主机部署文档实施计划

> **执行说明：** 按任务顺序编写和验证部署文档。

**目标：** 为 NexusAi Worker 与独立 Dispatcher 提供可执行的 Docker Compose 部署说明，并同时说明 K8s 正式环境和独立内网 IP 多服务器 Compose 正式环境的服务发现边界。

**架构：** K8s 使用 Headless Service DNS 返回 Ready Pod；单机 Compose 使用 Docker 本地 DNS 的 `nexusai-worker` 别名；独立内网 IP 的多服务器 Compose 使用 `WORKER_ENDPOINTS` 提供每个 Worker 的带端口 URL。普通独立 Compose 不具备跨主机发现能力，但不需要新增注册服务。

**技术栈：** Docker Compose、Docker DNS、Kafka、aiohttp。

---

### 任务 1：核对运行时契约

**文件：**

- 阅读：`../docker-compose.yml`
- 阅读：`../../NexusAi/docker-compose.yml`
- 阅读：`../dispatcher/worker_pool.py`

**步骤：**

1. 确认 Dispatcher 默认通过 `WORKER_SERVICE_HOST` 和固定 `WORKER_SERVICE_PORT` 解析 Worker IP；独立多主机 Compose 可通过 `WORKER_ENDPOINTS` 提供带端口的静态地址。
2. 确认 Worker 的 `/ready` 在优雅摘流时返回非 Ready 状态。
3. 记录 Dispatcher 与 Worker 必填的 Secret 环境变量，不在文档中写入真实值。

### 任务 2：编写部署文档

**文件：**

- 创建：`../DOCKER_COMPOSE_DEPLOYMENT.md`

**步骤：**

1. 写入单机 Docker Compose 的网络、启动顺序、`.env` 模板和验证命令。
2. 按变量职责列出 Dispatcher、Worker、Triton 与推理依赖的配置，标明必填项和当前负载下的建议值。
3. 并列写入 K8s 和独立内网 IP 多服务器 Compose 的发现方式：K8s 使用 Headless Service；Compose 使用 `WORKER_ENDPOINTS`；明确普通 Compose 的跨主机和端口限制，Worker 不需要注册。
4. 增加 `WORKER_ENDPOINTS` 的格式、优先级和变更后重启 Dispatcher 说明，并写入 Worker 扩缩容和滚动重启操作规则。

### 任务 3：验证文档中的命令

**文件：**

- 验证：`../../NexusAi/docker-compose.yml`
- 验证：`../docker-compose.yml`

**步骤：**

1. 运行 `docker compose -f ../../NexusAi/docker-compose.yml config`。
2. 在提供必需的占位环境变量后运行 `docker compose -f ../docker-compose.yml config`。
3. 检查文档不包含密码、Token、Access Key 或内部测试地址。

### 任务 4：提交

**文件：**

- 新增：`../DOCKER_COMPOSE_DEPLOYMENT.md`
- 新增：本计划文件

**步骤：**

1. 仅暂存上述文档文件。
2. 使用 `Add Docker Compose deployment guide` 作为提交说明。
