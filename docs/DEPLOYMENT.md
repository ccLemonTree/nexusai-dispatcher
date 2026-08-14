# 部署指南

本文档介绍如何将 NexusAi Dispatcher 架构从 Docker Compose 迁移到 Kubernetes 生产环境。

## 架构变化总结

### 旧架构（直接消费模式）
```
Kafka (40 partitions)
  ↓
28 Workers（每个都是 Kafka Consumer）
  ↓
推理 + 结果发送
```

**问题**：
- 重启1个Worker触发全组rebalance（28个Worker全部停止消费60-90s）
- 负载不均（40÷28 = 12个Worker分到2个分区，16个Worker分到1个分区）
- K8s HPA扩缩容触发rebalance

### 新架构（Dispatcher调度模式）
```
Kafka (200 partitions)
  ↓
Dispatcher (2 replicas, Active-Active)
  ├─ Kafka Consumer
  ├─ Worker Registry (动态注册表)
  └─ 最少连接调度
      ↓
Workers (20-50 replicas, HPA自动扩缩容)
  ├─ 启动时注册
  ├─ 每5s心跳
  └─ 优雅下线注销
      ↓
推理 + 结果发送
```

**优势**：
- ✅ Kafka Consumer只有2个（rebalance时间<5s）
- ✅ Worker扩缩容无rebalance（动态注册/注销）
- ✅ 真正的最少连接负载均衡
- ✅ 慢Worker自动分到更少任务

---

## 前置准备

### 1. 增加Kafka分区数

**当前**：`model_analyse` topic 有 40 个分区  
**目标**：增加到 200 个分区（支持未来扩容到100+ Workers）

```bash
# 在Kafka broker上执行
kafka-topics.sh --bootstrap-server localhost:9092 \
  --alter --topic model_analyse \
  --partitions 200
```

**验证**：
```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic model_analyse
```

应该看到：`PartitionCount: 200`

### 2. 创建K8s Secret

```bash
# Worker认证token（随机生成32字符）
WORKER_TOKEN=$(openssl rand -base64 32)

kubectl create secret generic nexusai-secret \
  --from-literal=worker-auth-token="$WORKER_TOKEN" \
  --namespace=default

# EOS对象存储凭证
kubectl create secret generic eos-secret \
  --from-literal=access-key='your-eos-access-key' \
  --from-literal=secret-key='your-eos-secret-key' \
  --namespace=default
```

### 3. 构建镜像

#### Dispatcher镜像
```bash
cd /f/172.24.83.167/202607070928/NexusAi-Dispatcher
docker build -t nexusai-dispatcher:latest .
docker tag nexusai-dispatcher:latest your-registry/nexusai-dispatcher:v1.0.0
docker push your-registry/nexusai-dispatcher:v1.0.0
```

#### Worker镜像（基于codex/dispatcher-worker-decoupling分支）
```bash
cd /f/172.24.83.167/202607070928/NexusAi
git checkout codex/dispatcher-worker-decoupling
docker build -t nexusai-inference:latest .
docker tag nexusai-inference:latest your-registry/nexusai-inference:v1.0.0
docker push your-registry/nexusai-inference:v1.0.0
```

---

## 部署步骤

### 阶段1：部署Dispatcher（灰度验证）

#### 1.1 修改k8s配置

编辑 `k8s/deployment.yaml`，更新镜像地址：
```yaml
image: your-registry/nexusai-dispatcher:v1.0.0
```

更新环境变量中的Kafka地址：
```yaml
- name: KAFKA_BOOTSTRAP
  value: "your-kafka-broker:9092"
```

#### 1.2 部署Dispatcher

```bash
kubectl apply -f k8s/deployment.yaml

# 只部署Dispatcher部分
kubectl apply -f k8s/deployment.yaml --selector=app=nexusai-dispatcher
```

#### 1.3 验证Dispatcher启动

```bash
# 查看Pod状态
kubectl get pods -l app=nexusai-dispatcher

# 查看日志
kubectl logs -l app=nexusai-dispatcher --tail=100 -f

# 检查管理API
kubectl port-forward svc/nexusai-dispatcher 8080:8080
curl http://localhost:8080/health
curl http://localhost:8080/stats
```

**期望输出**：
- `/health` 返回 `{"status": "ok"}`
- `/stats` 返回 `{"total_workers": 0, "workers": []}`（因为还没有Worker注册）

#### 1.4 创建测试Worker验证注册

```bash
# 临时启动一个测试Worker（使用现有NexusAi镜像）
kubectl run test-worker --image=your-registry/nexusai-inference:v1.0.0 \
  --env="DISPATCHER_URL=http://nexusai-dispatcher:8080" \
  --env="WORKER_AUTH_TOKEN=$WORKER_TOKEN" \
  --env="HOSTNAME=test-worker-0" \
  --restart=Never

# 查看Worker日志（应该看到注册成功）
kubectl logs test-worker | grep -i register

# 再次检查Dispatcher stats
curl http://localhost:8080/stats
```

**期望输出**：
```json
{
  "total_workers": 1,
  "workers": [
    {
      "worker_id": "test-worker-0",
      "addr": "http://test-worker-0.nexusai-worker.default.svc.cluster.local:8080",
      "in_flight": 0,
      "uptime_seconds": 30,
      "processed": 0,
      "errors": 0,
      "last_heartbeat_age": 2
    }
  ]
}
```

**清理测试Worker**：
```bash
kubectl delete pod test-worker
```

---

### 阶段2：灰度迁移部分Worker

#### 2.1 部署4个新架构Worker（灰度）

编辑 `k8s/deployment.yaml` Worker部分，临时设置 `replicas: 4`：

```yaml
spec:
  replicas: 4  # 先灰度4个
```

部署：
```bash
kubectl apply -f k8s/deployment.yaml --selector=app=nexusai-worker
```

#### 2.2 验证Worker注册和心跳

```bash
# 查看Worker Pod状态
kubectl get pods -l app=nexusai-worker

# 查看Worker日志（应该看到注册成功）
kubectl logs -l app=nexusai-worker --tail=50 | grep -i "registered\|heartbeat"

# 检查Dispatcher registry
curl http://localhost:8080/stats | jq .
```

**期望输出**：
- 4个Worker都显示在 `workers` 列表中
- 每个Worker的 `last_heartbeat_age` < 10s

#### 2.3 观察Kafka消费情况

```bash
# 查看Dispatcher日志（应该看到任务分发）
kubectl logs -l app=nexusai-dispatcher --tail=100 -f

# 观察Worker处理日志
kubectl logs -l app=nexusai-worker --tail=100 -f
```

**监控指标**：
- Dispatcher 正常消费 Kafka
- Worker 正常接收任务并处理
- 结果正常写入 Kafka output topic

#### 2.4 灰度验证通过后，逐步扩容

```bash
# 扩容到10个Worker
kubectl scale deployment nexusai-worker --replicas=10

# 观察注册情况
watch -n 2 'curl -s http://localhost:8080/stats | jq .total_workers'

# 继续扩容到20个
kubectl scale deployment nexusai-worker --replicas=20
```

---

### 阶段3：全面切换并下线旧Worker

#### 3.1 扩容新Worker到28个

```bash
kubectl scale deployment nexusai-worker --replicas=28
```

验证所有Worker都注册成功：
```bash
curl http://localhost:8080/stats | jq '.total_workers'
# 应该输出: 28
```

#### 3.2 逐步停止旧Worker（Docker Compose）

在旧服务器上：
```bash
# 停止第1台服务器的4个Worker（观察5分钟）
docker stop nexusai-kafka-worker1 nexusai-kafka-worker2 \
            nexusai-kafka-worker3 nexusai-kafka-worker4

# 观察Kafka lag和错误率，如果正常，继续下一台
docker stop nexusai-kafka-worker5 nexusai-kafka-worker6 \
            nexusai-kafka-worker7 nexusai-kafka-worker8

# 依次停止剩余所有旧Worker
```

#### 3.3 验证完全切换

```bash
# 检查Kafka consumer group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group nexusai-dispatcher

# 应该只看到2个Consumer（Dispatcher的2个副本）
```

---

### 阶段4：启用HPA自动扩缩容

#### 4.1 部署HPA

```bash
kubectl apply -f k8s/deployment.yaml --selector=autoscaling/v2
```

#### 4.2 验证HPA工作

```bash
# 查看HPA状态
kubectl get hpa nexusai-worker-hpa

# 观察扩缩容行为
kubectl describe hpa nexusai-worker-hpa
```

#### 4.3 模拟高负载测试扩容

在Kafka中写入大量测试消息，观察HPA是否自动扩容：

```bash
# 监控HPA和Pod数量
watch -n 5 'kubectl get hpa && echo && kubectl get pods -l app=nexusai-worker | grep Running | wc -l'
```

**期望行为**：
- CPU/内存使用率超过70%时，HPA自动扩容
- 新Pod启动后自动注册到Dispatcher
- Dispatcher立即开始向新Pod分配任务

---

## 验证清单

### Dispatcher健康检查
- [ ] 2个Dispatcher Pod都在Running状态
- [ ] `/health` 返回200
- [ ] `/stats` 显示正确的Worker数量
- [ ] Kafka消费没有lag（或lag在可控范围）
- [ ] 日志中没有连续的Worker请求失败

### Worker健康检查
- [ ] 所有Worker Pod都在Running状态
- [ ] 所有Worker都在Dispatcher registry中
- [ ] 每个Worker的 `last_heartbeat_age` < 30s
- [ ] Worker日志中有"Worker registered"
- [ ] Worker日志中有"Processing id=xxx"

### 功能验证
- [ ] Kafka消息正常消费（无堆积）
- [ ] 推理结果正常写入output topic
- [ ] VLM推理正常（检查questionsRes字段）
- [ ] YOLO推理正常（检查labelsRes字段）
- [ ] Milvus向量入库正常（如果开启）

### 高可用验证
- [ ] 停止1个Dispatcher Pod，另一个Pod接管所有分区（<90s）
- [ ] 停止1个Worker Pod，Dispatcher自动剔除（<30s）
- [ ] 新Worker Pod启动后自动注册（<10s）
- [ ] HPA扩容时无Kafka rebalance

---

## 回滚方案

如果新架构出现问题，可以快速回滚到旧架构：

### 1. 停止Dispatcher
```bash
kubectl scale deployment nexusai-dispatcher --replicas=0
kubectl scale deployment nexusai-worker --replicas=0
```

### 2. 启动旧Worker（Docker Compose）
```bash
# 在各台服务器上
docker-compose up -d
```

### 3. 验证旧架构恢复
```bash
# 检查旧Consumer Group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group nexusai-inference-workers

# 应该看到28个Consumer
```

---

## 故障排查

### Worker无法注册

**症状**：`curl http://localhost:8080/stats` 显示 `total_workers: 0`

**排查步骤**：
1. 检查Worker日志：`kubectl logs -l app=nexusai-worker --tail=50`
2. 确认`DISPATCHER_URL`配置正确
3. 确认`WORKER_AUTH_TOKEN`与Dispatcher一致
4. 测试网络连通性：
   ```bash
   kubectl exec -it <worker-pod> -- curl http://nexusai-dispatcher:8080/health
   ```

### Worker频繁被剔除

**症状**：Dispatcher日志中频繁出现"Worker removed due to heartbeat timeout"

**原因**：Worker负载过高，心跳线程被阻塞

**解决**：
1. 检查Worker CPU/内存使用率
2. 降低`WORKER_MAX_CONCURRENT`（从16降到12）
3. 增加`DISPATCHER_HEARTBEAT_TIMEOUT`（从30s增加到60s）

### 负载仍然不均

**症状**：部分Worker `in_flight` 持续高于其他Worker

**原因**：慢Worker处理任务慢，但最少连接算法已经在工作

**解决**：
- 这是正常现象！慢Worker应该有更高的`in_flight`
- 检查慢Worker的GPU/推理性能
- 如果某个Worker持续慢，考虑重启或替换

### Kafka lag持续增加

**症状**：Dispatcher消费速度<生产速度

**原因**：Worker总容量不足

**解决**：
1. 临时手动扩容：`kubectl scale deployment nexusai-worker --replicas=40`
2. 调整HPA的`maxReplicas`上限
3. 优化推理性能（降低VLM/YOLO超时时间）

---

## 监控和告警

### Prometheus指标（建议）

```yaml
# Dispatcher指标
- dispatcher_registered_workers (Gauge)
- dispatcher_task_dispatch_duration_seconds (Histogram)
- dispatcher_worker_request_errors_total (Counter)

# Worker指标
- worker_in_flight_tasks (Gauge)
- worker_processed_total (Counter)
- worker_errors_total (Counter)
- worker_heartbeat_failures_total (Counter)
```

### Grafana Dashboard示例查询

```promql
# Worker注册数量
dispatcher_registered_workers

# 平均负载（每个Worker的in_flight）
avg(worker_in_flight_tasks)

# 负载不均系数（标准差/平均值）
stddev(worker_in_flight_tasks) / avg(worker_in_flight_tasks)

# Dispatcher到Worker请求错误率
rate(dispatcher_worker_request_errors_total[5m])
```

### 告警规则

```yaml
- alert: DispatcherNoWorkers
  expr: dispatcher_registered_workers == 0
  for: 1m
  annotations:
    summary: "Dispatcher没有注册的Worker"

- alert: WorkerHighErrorRate
  expr: rate(worker_errors_total[5m]) > 0.1
  for: 5m
  annotations:
    summary: "Worker错误率>10%"

- alert: KafkaLagHigh
  expr: kafka_consumergroup_lag{group="nexusai-dispatcher"} > 10000
  for: 5m
  annotations:
    summary: "Dispatcher消费lag>10000"
```

---

## 常见问题

**Q: 新架构会增加延迟吗？**  
A: 会增加约5-10ms（Dispatcher转发网络开销），但相比rebalance导致的60-90s停顿，可以忽略。

**Q: Dispatcher会成为单点故障吗？**  
A: 不会。2个Dispatcher副本Active-Active工作，任一个故障，另一个在90s内接管所有分区。

**Q: Worker数量有上限吗？**  
A: 理论上无上限，实测100个Worker时Dispatcher CPU占用<1核。建议配合200个分区，每个分区可以完全并行。

**Q: 如何从28个Worker平滑扩容到50个？**  
A: 直接修改`replicas: 50`或HPA上限，新Pod启动后自动注册，10秒内开始接收任务，无需重启任何现有Worker。

**Q: 如果Kafka故障，数据会丢失吗？**  
A: 不会。Dispatcher采用"Worker成功→写结果→提交offset"顺序，Kafka故障时会重试，不会丢数据（at-least-once）。

---

## 性能调优

### Dispatcher优化
```env
# 增加并发处理分区数（默认16）
KAFKA_MAX_CONCURRENT=32

# 降低Worker请求超时（默认60s）
DISPATCHER_WORKER_TIMEOUT=30

# 增加熔断器宽容度（默认3次失败）
DISPATCHER_CIRCUIT_FAILURES=5
```

### Worker优化
```env
# 降低单Worker并发（减少OOM风险）
WORKER_MAX_CONCURRENT=12

# 缩短推理超时（快速失败）
VLM_TIMEOUT=3
MODEL_TIMEOUT=3
```

### K8s资源优化
```yaml
# Dispatcher资源（轻量级）
requests:
  cpu: 500m
  memory: 512Mi

# Worker资源（按GPU调整）
requests:
  cpu: 2000m
  memory: 4Gi
  nvidia.com/gpu: 1
```
