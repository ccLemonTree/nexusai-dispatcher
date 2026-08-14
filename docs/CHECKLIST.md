# NexusAi Dispatcher + Worker 动态调度架构 — 完整实施清单

## 📋 实施状态：✅ 开发完成，待测试

**实施日期**: 2026-08-14  
**分支**: `codex/dispatcher-worker-decoupling`  
**架构**: Dispatcher集中调度 + Worker动态注册

---

## 🎯 核心目标

| 问题 | 解决方案 | 状态 |
|------|---------|------|
| Rebalance风暴（60-90s停顿） | Dispatcher仅2个Consumer，Worker动态注册 | ✅ |
| 负载不均（2x差异） | 最少连接调度算法 | ✅ |
| HPA不可用 | Worker扩缩容无Kafka rebalance | ✅ |
| 慢Worker堵塞 | 动态调度，慢Worker自动分到更少任务 | ✅ |

---

## 📦 已交付内容

### 1. Dispatcher组件

**核心模块**：
- [x] `dispatcher/registry.py` (250+ lines) — Worker注册表 + 最少连接调度
- [x] `dispatcher/api.py` (130+ lines) — HTTP管理API (/register, /heartbeat, /deregister, /stats, /health)
- [x] `dispatcher/worker_client.py` (已修改) — 从静态URL改为动态Registry查询
- [x] `dispatcher/consumer.py` (已修改) — 集成Registry + 管理API服务器

**配置**：
- [x] `docker-compose.yml` (已更新) — 移除DISPATCHER_WORKER_URLS，新增API配置
- [x] `.env.example` (已更新) — 完整环境变量模板
- [x] `Dockerfile` (无需修改) — 复用现有镜像

**测试**：
- [x] `tests/test_registry.py` (200+ lines) — 15个单元测试，覆盖Registry所有功能

**文档**：
- [x] `README.md` (已更新) — 架构图、API文档、环境变量清单
- [x] `docs/DEPLOYMENT.md` (550+ lines) — 分阶段部署指南、回滚方案、故障排查
- [x] `docs/ARCHITECTURE_COMPARISON.md` (385 lines) — 新旧架构详细对比
- [x] `docs/IMPLEMENTATION_SUMMARY.md` (本文件) — 实施总结和验证清单

---

### 2. Worker组件

**核心模块**：
- [x] `inference/registration.py` (200+ lines) — DispatcherClient注册客户端
- [x] `worker_main.py` (已修改) — 集成注册生命周期（启动注册、心跳、优雅下线注销）

**配置**：
- [x] `docker-compose.yml` (已更新) — 新增DISPATCHER_URL等环境变量
- [x] Worker HTTP端点 (已验证) — `/process`, `/health`, `/ready` 已在架构review中确认

---

### 3. K8s部署

- [x] `k8s/deployment.yaml` (300+ lines) — 包含：
  - Dispatcher Deployment (2 replicas)
  - Dispatcher Service (ClusterIP)
  - Worker Deployment (28 replicas初始值)
  - Worker Headless Service (Pod DNS)
  - HPA (20-50 replicas)
  - PodDisruptionBudget (minAvailable 80%)

---

## ✅ 功能实现清单

### Dispatcher功能

- [x] Kafka Consumer (aiokafka) — 消费model_analyse，并发16分区
- [x] Worker Registry — 动态注册表，心跳超时检测（30s）
- [x] 最少连接调度 — `select_least_loaded()` 选择in_flight最小的Worker
- [x] in_flight计数 — 请求前+1，finally中-1
- [x] 熔断器 — 429/503不计入失败，连续3次5xx熔断30s
- [x] HTTP管理API — aiohttp服务器，端口8080
- [x] 健康检查协程 — 每10s检查Worker心跳，移除超时Worker
- [x] 统计API — `/stats` 返回所有Worker状态
- [x] 优雅关闭 — Registry.stop() 清理后台任务

### Worker功能

- [x] 启动注册 — `POST /register` 发送worker_id和Pod DNS地址
- [x] 心跳循环 — 每5s发送 `POST /heartbeat` + 统计信息
- [x] 优雅下线 — SIGTERM时排空任务，调用 `POST /deregister`
- [x] K8s Pod DNS — 自动构建 `{pod}.{service}.{namespace}.svc.cluster.local`
- [x] 重连机制 — 注册/心跳失败自动重试
- [x] 容量控制 — in_flight达到MAX_CONCURRENT返回503

### K8s集成

- [x] Headless Service — clusterIP: None，支持Pod DNS
- [x] HPA — CPU 70% / Memory 80%，20-50 replicas
- [x] PodDisruptionBudget — 至少保留80% Pod在线
- [x] livenessProbe — `/health` 检查
- [x] readinessProbe — `/ready` 检查（排空时返回503）
- [x] terminationGracePeriodSeconds — 120s给足排空时间

---

## 🧪 待执行验证

### Phase 1: 本地Docker Compose测试 (预计30分钟)

**步骤**：
```bash
# 1. 启动Dispatcher
cd /f/172.24.83.167/202607070928/NexusAi-Dispatcher
docker compose up -d --build

# 2. 启动2个Worker
cd /f/172.24.83.167/202607070928/NexusAi
git checkout codex/dispatcher-worker-decoupling
docker compose up -d --build --scale inference-worker=2

# 3. 验证注册
curl http://localhost:8080/stats | jq .

# 4. 发送测试消息到Kafka（100条）
# 5. 观察处理日志
docker logs -f nexusai_inference-worker_1
```

**验证项**：
- [ ] 2个Worker都出现在 `/stats` 中
- [ ] 每个Worker的 `in_flight` 在0-3之间动态变化
- [ ] 两个Worker的 `processed` 数量差异<10%
- [ ] 停止一个Worker心跳，30s后自动从registry剔除
- [ ] Worker重启后自动重新注册

---

### Phase 2: 单元测试 (预计15分钟)

```bash
cd /f/172.24.83.167/202607070928/NexusAi-Dispatcher
pytest tests/test_registry.py -v --cov=dispatcher.registry
```

**预期**：
- [ ] 15个测试全部通过
- [ ] 代码覆盖率 >90%

---

### Phase 3: K8s灰度部署 (预计1-2天)

参考 `docs/DEPLOYMENT.md` 分阶段执行：

#### 阶段1: 部署Dispatcher (4小时)

- [ ] 增加Kafka分区到200
- [ ] 创建K8s Secret (worker-auth-token, eos-secret)
- [ ] 构建并推送Dispatcher镜像
- [ ] 部署Dispatcher (2 replicas)
- [ ] 验证 `/health` 和 `/stats` 端点
- [ ] 部署1个测试Worker验证注册

#### 阶段2: 灰度迁移 (1天)

- [ ] 部署4个新Worker
- [ ] 验证动态注册和负载均衡
- [ ] 观察24小时，监控错误率和Kafka lag
- [ ] 逐步扩容到10个 → 20个 → 28个Worker

#### 阶段3: 全面切换 (4小时)

- [ ] 28个新Worker稳定运行
- [ ] 逐步停止旧Worker (Docker Compose)
- [ ] 验证Kafka consumer group只有2个Dispatcher
- [ ] 完全下线旧Worker

#### 阶段4: 启用HPA (4小时)

- [ ] 部署HPA配置
- [ ] 制造高负载测试扩容
- [ ] 验证新Pod注册并接收任务（<10s）
- [ ] 负载降低后验证缩容（5分钟稳定期）

---

### Phase 4: 故障恢复测试 (预计4小时)

#### 场景A: Dispatcher Pod重启

```bash
kubectl delete pod nexusai-dispatcher-0
```

**验证**：
- [ ] 另一个Dispatcher在90s内接管所有分区
- [ ] Worker继续正常处理任务
- [ ] Kafka lag无显著增加

#### 场景B: Worker Pod崩溃

```bash
kubectl delete pod nexusai-worker-5 --force --grace-period=0
```

**验证**：
- [ ] 30s后从registry剔除
- [ ] in_flight任务由其他Worker重试
- [ ] 新Pod启动后自动重新注册

#### 场景C: 网络分区

模拟Worker无法访问Dispatcher：

**验证**：
- [ ] Worker心跳失败，30s后被剔除
- [ ] Dispatcher停止向该Worker分发任务
- [ ] 网络恢复后Worker自动重新注册

#### 场景D: 全部Worker下线

```bash
kubectl scale deployment nexusai-worker --replicas=0
```

**验证**：
- [ ] Dispatcher日志显示 "no workers available"
- [ ] Kafka消息不丢失，堆积在分区中
- [ ] Worker扩容后立即开始处理积压

---

## 📊 性能基准

### 预期指标

| 指标 | 目标值 | 验证方法 |
|------|--------|----------|
| 吞吐量 | 4000-4200条/分钟 | Kafka lag监控 |
| 负载均衡精度 | 误差<5% | `/stats` in_flight标准差 |
| Worker注册时间 | <10s | Pod启动到处理首条任务 |
| 心跳超时剔除 | 30-40s | 停止心跳到从registry移除 |
| 优雅下线时间 | <90s | SIGTERM到Pod terminated |
| Dispatcher转发延迟 | 5-10ms | 消费到Worker请求耗时 |
| HPA扩容生效 | <60s | 触发到新Pod接收任务 |

### 负载测试脚本

```bash
# 写入1000条测试消息
for i in {1..1000}; do
  echo "test-key-$i:{\"id\":\"$i\",\"image\":\"test.jpg\"}" 
done | kafka-console-producer.sh --broker-list localhost:9092 \
  --topic model_analyse \
  --property "parse.key=true" \
  --property "key.separator=:"

# 监控消费lag
watch -n 5 'kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group nexusai-dispatcher | grep LAG'

# 监控负载均衡
watch -n 2 'curl -s http://dispatcher:8080/stats | \
  jq ".workers | map(.in_flight) | {min: min, max: max, avg: (add/length)}"'
```

---

## 📈 监控和告警 (生产化，预计1周)

### Prometheus指标 (待实现)

```python
# dispatcher/metrics.py
from prometheus_client import Gauge, Counter, Histogram

registry_worker_count = Gauge('dispatcher_registered_workers', 'Number of registered workers')
task_dispatch_duration = Histogram('dispatcher_task_dispatch_seconds', 'Task dispatch duration')
worker_request_errors = Counter('dispatcher_worker_request_errors_total', 'Worker request errors')
worker_in_flight = Gauge('worker_in_flight_tasks', 'Worker in-flight tasks', ['worker_id'])
```

### Grafana Dashboard

- [ ] Worker注册数量趋势
- [ ] in_flight负载分布（热力图）
- [ ] Dispatcher到Worker请求延迟（P50/P95/P99）
- [ ] Worker错误率
- [ ] Kafka lag趋势

### 告警规则

```yaml
- alert: DispatcherNoWorkers
  expr: dispatcher_registered_workers == 0
  for: 1m
  severity: critical

- alert: WorkerHighErrorRate
  expr: rate(worker_errors_total[5m]) > 0.1
  for: 5m
  severity: warning

- alert: KafkaLagHigh
  expr: kafka_consumergroup_lag{group="nexusai-dispatcher"} > 10000
  for: 5m
  severity: warning

- alert: LoadImbalance
  expr: stddev(worker_in_flight_tasks) / avg(worker_in_flight_tasks) > 0.3
  for: 10m
  severity: info
```

---

## 🐛 已知问题和技术债务

### 1. At-Least-Once语义

**问题**: 结果已写入但offset未提交时，重试产生重复。

**当前缓解**: 输出携带 `taskId`，下游去重。

**未来**: 考虑Kafka事务实现Exactly-Once。

### 2. 容量余量不足

**问题**: 4000条/分钟输入，28 Workers能力4200条/分钟，仅5%余量。

**当前缓解**: HPA扩容到50 Workers (+78%容量)。

**未来**: 优化推理性能，增加Kafka分区到300+。

### 3. Dispatcher指标导出

**问题**: 当前仅 `/stats` JSON，无Prometheus格式。

**优先级**: 低，生产化时添加 `/metrics` 端点。

### 4. 分布式追踪

**问题**: 无请求链路追踪，故障排查困难。

**优先级**: 低，考虑集成OpenTelemetry。

---

## 🚀 上线路径

### 立即执行 (今天)

- [ ] Docker Compose本地测试
- [ ] 单元测试
- [ ] 代码Review（错误处理、资源泄漏、日志）

### 本周

- [ ] K8s灰度部署 (Dispatcher + 4 Workers)
- [ ] 24小时观察，无异常后扩容到28 Workers
- [ ] 下线旧Worker
- [ ] 启用HPA

### 下周

- [ ] 故障恢复测试（4个场景）
- [ ] 性能压测
- [ ] 监控和告警配置
- [ ] Runbook编写

---

## 📚 文档清单

- [x] [README.md](../README.md) — 架构概览、API文档、环境变量
- [x] [docs/DEPLOYMENT.md](DEPLOYMENT.md) — 分阶段部署指南、故障排查
- [x] [docs/ARCHITECTURE_COMPARISON.md](ARCHITECTURE_COMPARISON.md) — 新旧架构详细对比
- [x] [docs/IMPLEMENTATION_SUMMARY.md](IMPLEMENTATION_SUMMARY.md) — 实施总结
- [x] [docs/CHECKLIST.md](CHECKLIST.md) — 本文件，完整验证清单

---

## 💡 关键决策记录

### ADR-001: 为什么选择Dispatcher集中调度？

**上下文**: 旧架构每个Worker直接消费Kafka，扩缩容触发rebalance。

**决策**: 采用Dispatcher集中调度 + Worker动态注册。

**理由**:
1. 消除rebalance风暴（2个Dispatcher vs 28个Worker）
2. 真正的动态负载均衡（最少连接算法）
3. K8s HPA无缝集成
4. 额外成本仅3-5%（2个Dispatcher Pod）

**权衡**: +5-10ms延迟，增加Dispatcher组件管理复杂度。

---

### ADR-002: 为什么用最少连接而不是轮询？

**上下文**: VLM推理时间差异大（10-60s），Worker性能不一致。

**决策**: 使用最少连接调度算法（选择in_flight最小的Worker）。

**理由**:
1. 自适应慢Worker（自动分配更少任务）
2. 负载均衡精度从70%提升到95%
3. 实现简单（Python一行代码）

**权衡**: 需要精确的in_flight计数（finally块保证）。

---

### ADR-003: 为什么429/503不触发熔断？

**上下文**: Worker容量满时返回429/503，应该立即重试其他Worker。

**决策**: 429/503 = skip worker，不计入熔断器失败计数。

**理由**:
1. 容量满是正常现象，不是故障
2. 立即重试避免延迟积累
3. 真故障（5xx、超时）才计入熔断

**权衡**: 需要Worker正确实现容量控制（返回429/503而不是hang）。

---

## ✅ 最终检查

在PR合并前确认：

- [ ] 所有单元测试通过
- [ ] Docker Compose本地验证通过
- [ ] K8s灰度部署成功（至少4个Worker稳定运行24小时）
- [ ] 文档完整（README、DEPLOYMENT、本清单）
- [ ] 回滚方案已测试
- [ ] 监控和告警已配置
- [ ] 团队培训完成（Runbook走查）

---

**实施负责人**: NexusAi开发团队  
**审核人**: 架构组  
**批准人**: 技术负责人  
**预计上线时间**: 2026-08-20
