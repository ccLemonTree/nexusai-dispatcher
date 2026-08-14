# NexusAi Dispatcher

独立的 Kafka 调度服务。它不包含模型、Triton、Milvus 或图片处理代码。

## 架构

```text
Kafka input (200 partitions)
      ↓
Dispatcher (2 replicas, Active-Active)
  ├─ Kafka Consumer (消费 model_analyse)
  ├─ Worker Registry (动态注册表)
  └─ HTTP API (:8080 注册/心跳)
      ↓
Workers (N replicas, 动态扩缩容)
  ├─ 启动时注册到 Dispatcher
  ├─ 每 5s 发送心跳
  └─ 优雅下线时注销
      ↓
Triton + Milvus (推理和向量入库)
      ↓
Kafka result (输出结果)
```

### 动态注册机制

- **Worker 启动**：调用 `POST /register` 注册自己的地址
- **心跳保活**：每 5s 调用 `POST /heartbeat`，超过 30s 无心跳自动剔除
- **优雅下线**：SIGTERM 时调用 `POST /deregister`
- **负载均衡**：Dispatcher 选择 `in_flight` 最少的 Worker（最少连接算法）

## 数据流

```text
Kafka input -> Dispatcher -> Worker (最少连接调度)
                              |
Kafka commit <- Kafka result <-+
```

- 多个 Dispatcher 使用同一个 consumer group，Active-Active 分担固定分区。
- 每个分区串行处理，顺序为 Worker 成功、结果 Topic 成功、提交输入 offset。
- Worker 或 Kafka 结果发送失败时不提交，之后从失败 offset 重试。
- 输出携带 `taskId=topic:partition:offset`，下游按它去重。
- Worker 容量满返回 `429/503`，Dispatcher 立即断开并重试其他 Worker。
- 连接失败、超时和其他 `5xx` 才执行指数退避并计入自动熔断。

## 本地启动

先启动独立的 `NexusAi` 推理项目，它会创建共享网络 `nexusai-runtime`。然后配置 `.env`：

```env
KAFKA_BOOTSTRAP=broker:9092
KAFKA_USERNAME=
KAFKA_PASSWORD=
WORKER_AUTH_TOKEN=replace-with-secret
DISPATCHER_HEARTBEAT_TIMEOUT=30
DISPATCHER_HEALTH_CHECK_INTERVAL=10
```

运行：

```bash
docker compose up -d --build
```

Worker 在 `NexusAi` 项目中启动，会自动注册到 Dispatcher。

## K8s 部署

### Dispatcher Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: nexusai-dispatcher
spec:
  replicas: 2  # Active-Active，共享 Kafka Consumer Group
  selector:
    matchLabels:
      app: nexusai-dispatcher
  template:
    metadata:
      labels:
        app: nexusai-dispatcher
    spec:
      containers:
      - name: dispatcher
        image: nexusai-dispatcher:latest
        ports:
        - containerPort: 8080  # 注册/心跳 API
        env:
        - name: KAFKA_BOOTSTRAP
          value: “kafka:9092”
        - name: WORKER_AUTH_TOKEN
          valueFrom:
            secretKeyRef:
              name: nexusai-secret
              key: worker-auth-token
        - name: DISPATCHER_API_PORT
          value: “8080”
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
---
apiVersion: v1
kind: Service
metadata:
  name: nexusai-dispatcher
spec:
  selector:
    app: nexusai-dispatcher
  ports:
  - port: 8080
    targetPort: 8080
  type: ClusterIP
```

### Worker Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: nexusai-worker
spec:
  replicas: 28  # 可通过 HPA 动态扩缩容 20-50
  selector:
    matchLabels:
      app: nexusai-worker
  template:
    metadata:
      labels:
        app: nexusai-worker
    spec:
      containers:
      - name: worker
        image: nexusai-inference:latest
        ports:
        - containerPort: 8080
        env:
        - name: HOSTNAME  # K8s 自动注入 Pod 名
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: DISPATCHER_URL
          value: “http://nexusai-dispatcher:8080”
        - name: WORKER_AUTH_TOKEN
          valueFrom:
            secretKeyRef:
              name: nexusai-secret
              key: worker-auth-token
        - name: WORKER_SERVICE_NAME
          value: “nexusai-worker”
        - name: WORKER_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 60
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /ready
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 5
        resources:
          requests:
            nvidia.com/gpu: 1
          limits:
            nvidia.com/gpu: 1
---
apiVersion: v1
kind: Service
metadata:
  name: nexusai-worker
spec:
  clusterIP: None  # Headless service for Pod DNS
  selector:
    app: nexusai-worker
  ports:
  - port: 8080
    targetPort: 8080
```

### HPA 自动扩缩容

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: nexusai-worker-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: nexusai-worker
  minReplicas: 20
  maxReplicas: 50
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 60
      policies:
      - type: Percent
        value: 50
        periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
      - type: Pods
        value: 2
        periodSeconds: 60
```

**扩缩容流程**：
- **扩容**：新 Pod 启动 → 自动注册到 Dispatcher → 立即开始接收任务（无 Kafka rebalance）
- **缩容**：Pod 收到 SIGTERM → `/ready` 返回 503 → 排空任务（最多 90s）→ 注销 → 终止

## API 端点

### Dispatcher Management API (Port 8080)

#### POST /register
Worker 启动时注册。

**请求**：
```json
{
  “worker_id”: “nexusai-worker-0”,
  “addr”: “http://nexusai-worker-0.nexusai-worker.default.svc.cluster.local:8080”
}
```

**响应**：
```json
{“status”: “registered”, “worker_id”: “nexusai-worker-0”}
```

#### POST /heartbeat
Worker 每 5s 发送心跳。

**请求**：
```json
{
  “worker_id”: “nexusai-worker-0”,
  “stats”: {
    “processed”: 12450,
    “errors”: 23
  }
}
```

**响应**：
```json
{“status”: “ok”}
```

**错误响应**（Worker 未注册）：
```
HTTP 404: worker not registered, please call /register first
```

#### POST /deregister
Worker 优雅下线时注销。

**请求**：
```json
{“worker_id”: “nexusai-worker-0”}
```

**响应**：
```json
{“status”: “deregistered”}
```

#### GET /stats
查看当前注册的 Worker 状态。

**响应**：
```json
{
  “total_workers”: 28,
  “workers”: [
    {
      “worker_id”: “nexusai-worker-0”,
      “addr”: “http://nexusai-worker-0:8080”,
      “in_flight”: 3,
      “uptime_seconds”: 3600,
      “processed”: 12450,
      “errors”: 23,
      “last_heartbeat_age”: 2
    }
  ]
}
```

#### GET /health
健康检查（K8s liveness probe）。

**响应**：
```json
{“status”: “ok”}
```

## 环境变量

### Dispatcher

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `KAFKA_BOOTSTRAP` | - | **必需** Kafka broker 地址 |
| `KAFKA_CONSUMER_GROUP` | `nexusai-dispatcher` | Consumer group ID |
| `KAFKA_INPUT_TOPIC` | `model_analyse` | 输入 topic |
| `KAFKA_RESULT_TOPIC` | `model_analyse_result` | 输出 topic |
| `KAFKA_MAX_CONCURRENT` | `16` | 最大并发处理的分区数 |
| `DISPATCHER_API_HOST` | `0.0.0.0` | 管理 API 监听地址 |
| `DISPATCHER_API_PORT` | `8080` | 管理 API 端口 |
| `DISPATCHER_HEARTBEAT_TIMEOUT` | `30` | Worker 心跳超时（秒） |
| `DISPATCHER_HEALTH_CHECK_INTERVAL` | `10` | 健康检查间隔（秒） |
| `DISPATCHER_WORKER_TIMEOUT` | `60` | Worker 请求超时（秒） |
| `DISPATCHER_WORKER_RETRIES` | `3` | Worker 请求重试次数 |
| `DISPATCHER_CIRCUIT_FAILURES` | `3` | 熔断器失败阈值 |
| `DISPATCHER_CIRCUIT_COOLDOWN` | `30` | 熔断器冷却时间（秒） |
| `WORKER_AUTH_TOKEN` | - | **必需** Worker 认证 token |

### Worker

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `HOSTNAME` | - | **K8s 自动注入** Pod 名称 |
| `DISPATCHER_URL` | `http://nexusai-dispatcher:8080` | Dispatcher 地址 |
| `WORKER_AUTH_TOKEN` | - | **必需** 认证 token（与 Dispatcher 一致） |
| `WORKER_HEARTBEAT_INTERVAL` | `5` | 心跳间隔（秒） |
| `WORKER_SERVICE_NAME` | `nexusai-worker` | K8s Service 名称 |
| `WORKER_NAMESPACE` | `default` | K8s Namespace |
| `WORKER_MAX_CONCURRENT` | `16` | 最大并发任务数 |
| `WORKER_DRAIN_DELAY` | `5` | 下线传播延迟（秒） |
| `WORKER_SHUTDOWN_TIMEOUT` | `90` | 优雅下线超时（秒） |

## 可靠性边界

服务提供 at-least-once 投递。若结果已写入但 offset 尚未提交，重试会产生相同 `taskId` 的重复结果。`vector=true` 的推理副作用也可能重复，需由 NexusAi/Milvus 后续使用业务主键实现幂等。

当前约 4,000 条/分钟输入，28 个 Worker 的低端能力约 4,200 条/分钟，仅有 5% 余量。部署应至少保留 20%-30% 推理容量余量；熔断和重试不能替代容量扩容。

## 监控指标

建议通过 Prometheus 监控以下指标：
- Dispatcher 注册的 Worker 数量（`GET /stats`）
- 每个 Worker 的 `in_flight` 任务数
- 每个 Worker 的处理成功/失败率
- Kafka consumer lag
- Dispatcher 到 Worker 的请求延迟和错误率

## 故障排查

### Worker 注册失败
```
Registration failed status=500 response=...
```
**原因**：Dispatcher 不可达或网络问题。  
**解决**：检查 `DISPATCHER_URL` 配置，确认 Dispatcher Pod 正常运行。

### 心跳超时被剔除
```
Worker removed due to heartbeat timeout worker_id=... last_heartbeat_age=35s
```
**原因**：Worker 卡死或网络抖动。  
**解决**：检查 Worker 日志和资源占用，调大 `DISPATCHER_HEARTBEAT_TIMEOUT`。

### 所有 Worker 熔断
```
no workers available or all circuits open
```
**原因**：所有 Worker 连续失败触发熔断。  
**解决**：检查 Worker 健康状态，确认推理服务正常，等待熔断冷却（默认 30s）。

### K8s 扩缩容不生效
**症状**：HPA 扩容后，Dispatcher 看不到新 Worker。  
**原因**：新 Pod 注册失败。  
**解决**：`kubectl logs <new-pod>` 查看注册日志，确认 `DISPATCHER_URL` 和网络连通性。
