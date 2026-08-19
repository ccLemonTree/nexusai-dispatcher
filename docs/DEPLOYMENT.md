# 部署说明

本项目对应两个正式生产环境：

- K8s 集群：使用 Headless Service 发现 Ready Worker Pod。
- 独立内网 IP 的多台 Docker Compose 服务器：使用 `WORKER_ENDPOINTS` 提供每个 Worker 的 `http://IP:端口` 地址；普通 Compose 本地 DNS 不能跨主机。

Docker Compose 环境的完整说明见 `docs/DOCKER_COMPOSE_DEPLOYMENT.md`。

## 前置条件

- Kafka 输入主题保持 40 个分区。
- 2 个 Dispatcher 副本使用同一个消费组。
- 28 个 Worker 副本提供 `/health`、`/ready` 和需要认证的 `/process` 接口。
- 已创建 `nexusai-secret/worker-auth-token` 和 EOS Secret。
- CoreDNS 只返回 `nexusai-worker` Headless Service 中处于 Ready 状态的端点。

## 部署

先更新 `k8s/headless-dispatcher.yaml` 中的镜像名称和外部服务地址。

```bash
kubectl apply -f k8s/headless-dispatcher.yaml
kubectl get pods -l app=nexusai-dispatcher
kubectl get pods -l app=nexusai-worker
kubectl get endpointslice -l kubernetes.io/service-name=nexusai-worker
```

不需要 Dispatcher Service、Redis、Worker 注册接口或心跳机制。

## 上线顺序

1. 使用独立的临时消费组和结果主题部署 2 个新 Dispatcher。
2. 部署 4 个 Worker，确认其 Ready Pod IP 已出现在 Worker EndpointSlice 中。
3. 发送本地图片测试消息，确认先发布结果，再提交输入 offset。
4. 将 Worker 扩容到 28 个，验证在每分钟 4000 条消息的持续流量下不会增加积压。
5. 隔离链路验证通过后，再切换生产消费组。

## 必做故障验证

- 将 Worker 从 28 个扩容到 40 个；2 个 Dispatcher 都应在无需重启的情况下发现新的 Ready IP。
- 将 Worker 从 40 个缩容到 28 个；正在终止的 IP 不应接收新任务，并应等待在途请求完成。
- 强制终止 1 个 Worker；其任务应携带相同的 `taskId` 在其他 Worker 上重试。
- 重启 1 个 Dispatcher；另一个 Dispatcher 应继续工作，Kafka 应重新投递未提交的消息。
- 阻断结果 Kafka；输入 offset 不得推进，同一进程内已经完成的推理不得重复执行。
- 让较大的 offset 先于较小的 offset 完成；提交位置必须停留在第一个缺口处。

## 容量基线

```text
输入流量：                   4000 条/分钟
Worker 数量：                28
单个 Worker 并发数：         16
单个 Dispatcher 高水位：    448
单个 Dispatcher 低水位：    360
```

当前部署方案不包含 HPA。

## 回滚

保留旧版本镜像。由于已经移除 Worker 注册机制，并且新 Dispatcher 依赖 Headless Service DNS 发现，回滚时必须同时回滚两个项目。
