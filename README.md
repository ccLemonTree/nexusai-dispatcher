# NexusAi Dispatcher

独立的 Kafka 调度服务。它不包含模型、Triton、Milvus 或图片处理代码。

## 数据流

```text
Kafka input -> Dispatcher -> NexusAi POST /process
                              |
Kafka commit <- Kafka result <-+
```

- 多个 Dispatcher 使用同一个 consumer group，Active-Active 分担固定分区。
- 每个分区串行处理，顺序为 Worker 成功、结果 Topic 成功、提交输入 offset。
- Worker 或 Kafka 结果发送失败时不提交，之后从失败 offset 重试。
- 输出携带 `taskId=topic:partition:offset`，下游按它去重。

## 本地启动

先启动独立的 `NexusAi` 推理项目，它会创建共享网络 `nexusai-runtime`。然后配置 `.env`：

```env
KAFKA_BOOTSTRAP=broker:9092
KAFKA_USERNAME=
KAFKA_PASSWORD=
WORKER_AUTH_TOKEN=replace-with-secret
```

运行：

```bash
docker compose up -d --build
```

生产环境将 `DISPATCHER_WORKER_URLS` 指向 NexusAi 的 Kubernetes Service；Worker 扩缩容不会改变 Kafka consumer group。

## 可靠性边界

服务提供 at-least-once 投递。若结果已写入但 offset 尚未提交，重试会产生相同 `taskId` 的重复结果。`vector=true` 的推理副作用也可能重复，需由 NexusAi/Milvus 后续使用业务主键实现幂等。
