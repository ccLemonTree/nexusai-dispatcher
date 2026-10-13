# NexusAi 调度服务

Dispatcher 消费 Kafka 输入消息，将推理任务调度到已就绪的 NexusAi Worker Pod，发布推理结果，最后只提交已经连续完成的输入 offset 前缀。

## 运行流程

```text
Kafka 输入
  -> Dispatcher（2 个副本，同一个消费组）
  -> 通过 Headless Service DNS 发现 Worker
  -> 按最少请求策略选择 Worker
  -> Worker 返回推理结果
  -> Dispatcher 将结果发布到 Kafka
  -> Dispatcher 连续提交输入 offset
```

Worker 不消费或发布 Kafka 消息，也不注册或发送心跳。Kubernetes readiness 决定哪些 Pod IP 会出现在 Headless Service 中。

## 可靠性规则

- `taskId = topic:partition:offset`；下游消费者据此进行幂等处理或去重。
- HTTP 429 和优雅摘流期间的 503 只会让当前任务排除该 Worker。
- 超时、断连和普通 5xx 会计入对应 Pod 的熔断器。
- Kafka 结果发布失败时只重试发布，不会重新执行已经完成的推理。
- 同一分区内的消息可以并发推理；offset 只会推进到按拉取顺序连续完成的最长前缀。
- Kafka 拉取按当前分配的分区轮转，每轮每个分区最多取 `max(1, 高水位 ÷ 分区数)` 条（向下取整），避免积压分区独占任务名额；空分区跳过，rebalance 后自动更新轮转列表。
- 在途任务达到 224 时暂停 Kafka 分区，下降到 180 时恢复消费。
- DNS 端点在仍有请求执行时被移除，会先标记为摘流状态；本地在途请求归零后才删除。

## 配置

| 变量 | 默认值 | 用途 |
|---|---:|---|
| `KAFKA_BOOTSTRAP` | 必填 | Kafka broker 地址 |
| `KAFKA_INPUT_TOPIC` | `model_analyse` | 输入主题 |
| `KAFKA_RESULT_TOPIC` | `model_analyse_result` | 结果主题 |
| `KAFKA_CONSUMER_GROUP` | `nexusai-dispatcher` | Active-Active 消费组 |
| `DISPATCHER_MAX_IN_FLIGHT` | `224` | 单个 Dispatcher 的高水位 |
| `DISPATCHER_LOW_WATERMARK` | `180` | Kafka 恢复消费的低水位 |
| `WORKER_SERVICE_HOST` | K8s Worker Service FQDN | Headless Service DNS 名称 |
| `WORKER_SERVICE_PORT` | `8080` | Worker HTTP 端口 |
| `WORKER_ENDPOINTS` | 空 | 独立多主机 Compose 使用逗号分隔的 `http://IP:端口` 列表；非空时优先于 DNS |
| `WORKER_DISCOVERY_INTERVAL` | `3` | DNS 刷新间隔，单位为秒 |
| `DISPATCHER_WORKER_TIMEOUT` | `120` | 完整推理请求的 HTTP 超时时间 |
| `DISPATCHER_WORKER_RETRIES` | `5` | 每轮调度最多尝试的不同 Worker 数量 |
| `DISPATCHER_CIRCUIT_FAILURES` | `3` | 熔断前允许的基础设施失败次数 |
| `DISPATCHER_CIRCUIT_COOLDOWN` | `30` | 熔断冷却时间，单位为秒 |
| `WORKER_METRICS_DIR` | `/app/data/worker-metrics` | Worker 调用统计表的持久化目录 |
| `WORKER_METRICS_ENABLED` | `true` | 是否写入 Worker 调用 CSV；设为 `false` 关闭 |
| `WORKER_METRICS_RETENTION_DAYS` | `3` | 保留最近的日表数量 |
| `WORKER_AUTH_TOKEN` | 必填 | Dispatcher 与 Worker 共享的 Bearer Token |

## Worker 每分钟调用统计

Dispatcher 仅在 Worker 返回 HTTP 200 后记录一次成功推理；429、超时和重试不会写入 `calls`。Worker 会在响应中返回容器/Pod 主机名，Dispatcher 同时记录它和请求 IP；未收到身份响应头时，`worker_id` 会降级为该 IP。计数仅在内存中递增，每分钟异步写入一次 CSV，正常停止时会额外刷盘，不会在请求路径写磁盘。日表和分钟均固定使用 `Asia/Shanghai` 时区，不受容器默认时区影响。

文件格式为 `data/worker-metrics/<dispatcher>/worker_calls_YYYY-MM-DD.csv`：

```text
minute,worker_id,worker_ip,dispatcher,calls
2026-08-18 14:59,nexusai-worker4,http://10.0.0.6:8080,nexusai-dispatcher1,37
```

两个 Dispatcher 副本使用各自目录，避免并发写同一 CSV；查看全局调用量时按 `minute,worker_id,worker_ip` 汇总所有 Dispatcher 目录。旧版四列日表会在首次写入时自动转换，新记录不会混入旧列格式。每次刷盘都会删除全部 Dispatcher 目录下超过三天的日表。异常崩溃最多丢失当前未刷盘的一分钟计数。

## 本地 Docker 部署

两个项目共用外部网络 `nexusai-runtime`。Worker 容器共享 `nexusai-worker` 网络别名，Docker DNS 会将该别名解析为各 Worker 容器的 IP。

```bash
docker network create nexusai-runtime
docker compose -f ../NexusAi/docker-compose.yml up -d
docker compose up -d --build
```

## Kubernetes 部署

在 `k8s/headless-dispatcher.yaml` 中设置生产镜像和外部服务地址，创建 `nexusai-secret` 与 `eos-secret`，然后执行：

```bash
kubectl apply -f k8s/headless-dispatcher.yaml
```

该清单会部署 2 个 Dispatcher、28 个 Worker、1 个只包含 Ready Pod 的 Worker Headless Service，以及 1 个 Worker PDB。当前方案不包含 HPA。

## 重点检查

```bash
python -m unittest tests.test_worker_pool tests.test_worker_routing tests.test_consumer
```

系统采用至少一次语义。若 Dispatcher 在结果发布成功后、offset 提交前崩溃，同一个 `taskId` 可能会再次发布，因此下游必须进行幂等处理或去重。
