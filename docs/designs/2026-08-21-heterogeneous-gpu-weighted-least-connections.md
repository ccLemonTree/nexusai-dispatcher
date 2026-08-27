# 异构 GPU 加权最少连接调度设计

## 1. 背景与目标

当前所有 NexusAi Worker 使用 T4 GPU，Dispatcher 只按本地 `in_flight` 数量选择 Worker。后续混合其他 GPU 后，相同的在途请求数不再代表相同负载，需要在保留现有最少连接、轮询、429 重试和熔断机制的基础上，引入实测容量权重。

目标：

- 一张 GPU 对应一个 Triton 和一个 NexusAi Worker。
- 不按 GPU 型号写死性能，使用相同业务负载下的实测吞吐配置权重。
- 两个 Dispatcher 继续独立调度，不增加 Redis、集中式调度器或代理。
- 端到端 P95 不超过约 2 秒，持续运行无积压，429 接近 0。
- 同时支持 Docker Compose 静态端点和 K8s 动态端点。

非目标：

- 不实现两个 Dispatcher 之间的全局精确负载共享。
- 不实现根据短期延迟自动学习权重。
- 不让 Dispatcher 识别或维护 GPU 型号与性能映射。

## 2. 假设与约束

- T4 作为基准，权重为 `1.0`。
- `WORKER_MAX_CONCURRENT` 仍需按每种 GPU 单独压测，权重不能替代并发上限。
- Worker 权重只反映满足延迟目标时的持续吞吐能力。
- 两个 Dispatcher 各自维护本地 `in_flight`，Worker 信号量和 HTTP 429 是最终容量边界。
- 权重由部署配置提供，修改后通过滚动重启 Worker 生效。

## 3. 方案比较

### 3.1 Worker 响应头上报权重（采用）

Worker 从环境变量读取权重和并发上限，并在所有 HTTP 响应中返回。Dispatcher 收到响应后缓存端点元数据。

优点：无需新服务、无需轮询、Compose 和 K8s 使用同一套协议；端点扩缩容不需要在 Dispatcher 维护 GPU 映射。缺点：新 Worker 第一次返回响应前暂按默认权重 `1.0` 调度。

### 3.2 Dispatcher 静态维护 URL 与权重

实现简单，但 7 台 Compose 和 K8s 扩缩容时都要同步修改 Dispatcher 配置，容易漏配或写错，未采用。

### 3.3 Dispatcher 根据延迟自动学习

图片大小、EOS、VLM 和模型组合都会影响端到端耗时，自动权重容易随短期网络波动震荡，当前没有必要，未采用。

## 4. Worker 协议

Worker 新增配置：

```dotenv
WORKER_CAPACITY_WEIGHT=1.0
WORKER_MAX_CONCURRENT=8
```

启动时必须校验：

- `WORKER_CAPACITY_WEIGHT` 是有限且大于 `0` 的数值。
- `WORKER_MAX_CONCURRENT` 是大于 `0` 的整数。
- 配置非法时启动失败，不静默回退。

Worker 在成功响应和 HTTP 异常响应中统一返回：

```text
X-Worker-ID: nexusai-worker1
X-Worker-Weight: 1.0
X-Worker-Max-Concurrent: 8
```

这样 Dispatcher 从 200、429 和 draining 503 都能学习端点容量，不需要额外请求 `/ready`。

## 5. Dispatcher 状态与算法

每个 Worker 端点保存：

```text
url
in_flight
weight
max_concurrent
retiring
```

默认值：

- 未收到权重头时：`weight=1.0`。
- 未收到并发上限时：保持未知，继续依赖 Worker 429。

每次调度：

1. 排除正在摘流、本次已尝试和熔断中的 Worker。
2. 已知并发上限时，排除本地 `in_flight >= max_concurrent` 的 Worker。
3. 计算 `score = in_flight / weight`。
4. 选择 score 最低的 Worker。
5. score 相同时使用现有轮询游标。
6. 预留成功后 `in_flight + 1`，请求结束后在 `finally` 中 `in_flight - 1`。

示例：

```text
T4：weight=1.0，in_flight=2，score=2.0
新 GPU：weight=2.5，in_flight=4，score=1.6
```

下一条任务选择新 GPU。当二者 score 相同时继续轮询，不按 URL 或 IP 排序。

## 6. 元数据更新与异常处理

- Dispatcher 对权重和并发头进行边界校验；非法值不覆盖上一次有效值，并记录警告。
- 端点未上报新字段时保持兼容：权重按 `1.0`，容量继续由 429 控制。
- 网络失败和普通 5xx 继续进入现有熔断器。
- 429 和带 `X-Worker-State: draining` 的 503 只表示当前不可接单：排除本次 Worker 并重试，不累计故障熔断。
- Worker 被发现机制移除后，其权重和并发元数据随端点状态一并删除。
- 两个 Dispatcher 会分别学习权重；短暂状态差异允许存在。

两个 Dispatcher 可能同时认为某个 Worker 尚有容量，因此仍可能发生少量 429。系统不在失败时发送结果或提交输入 offset，消息会重试，不会因此丢失。

## 7. 权重标定

使用相同图片、问题、标签比例和外部服务环境测试每种 GPU：

1. 调整 `WORKER_MAX_CONCURRENT`。
2. 找到端到端 P95 不超过约 2 秒、无持续 Kafka 积压、429 接近 0 时的持续吞吐。
3. 计算 `新 GPU 权重 = 新 GPU 持续吞吐 / T4 持续吞吐`。
4. 权重保留一位小数，避免对短期波动过拟合。

例如 T4 为 4 条/秒，新 GPU 为 10 条/秒，则权重为 `2.5`。

## 8. 测试与验收

单元测试：

- Worker 拒绝非数值、非有限值和小于等于零的权重。
- Worker 的 200、429、503 响应都包含容量头。
- 相同权重的 Worker 仍轮询公平。
- 权重 `1:2` 的 Worker 在持续预留下分配数量接近 `1:2`。
- Dispatcher 忽略非法容量头并保留上一次有效值。
- 达到已知本地并发上限的 Worker 不再被选择。

生产验收：

- Kafka lag 不持续增长。
- 端到端 P95 不超过约 2 秒。
- 429 接近 0；若持续出现，优先检查并发上限和权重标定。
- 每分钟 CSV 调用量与配置权重大致匹配；长期偏差超过约 15% 时重新压测标定。

## 9. 上线顺序

1. 先滚动更新两个 Dispatcher；旧 Worker 按默认权重 `1.0` 运行。
2. 再滚动更新全部 T4 Worker，配置 `WORKER_CAPACITY_WEIGHT=1.0`。
3. 观察 CSV、P95、429 和 Kafka lag。
4. 新 GPU 完成压测后，配置其权重和并发上限并加入服务发现。

此顺序支持新旧版本混跑，不要求同时停机升级。

## 10. 决策记录

| 决策 | 采用方案 | 未采用方案 | 原因 |
|---|---|---|---|
| 容量来源 | Worker 配置实测权重 | GPU 型号映射 | 同型号机器也可能因模型、功耗和环境产生差异 |
| 元数据传递 | HTTP 响应头 | Dispatcher 静态映射、定时轮询 `/ready` | 不增加配置重复和轮询生命周期 |
| 调度算法 | 本地加权最少连接 | 全局集中式调度 | 当前规模无需 Redis 或新代理 |
| 动态调权 | 人工压测标定 | 延迟自动学习 | 避免 EOS、VLM 和图片差异造成震荡 |
| 容量保护 | Worker 信号量与 429 | 仅依赖 Dispatcher 计数 | 两个 Dispatcher 的本地状态无法提供全局硬上限 |
