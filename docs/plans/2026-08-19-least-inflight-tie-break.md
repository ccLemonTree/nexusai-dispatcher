# 最少 In-Flight 并列轮询实施计划

> **执行要求：** 按任务逐项执行，先写失败测试，再实现最小改动。

**目标：** 当多个 Worker 的 in-flight 都是最低值时，公平分配请求。

**架构：** 保留原有的最少 in-flight 选择；只在并列最低的 Worker 中由 `WorkerPool` 轮询。服务发现、重试和 Worker 摘流逻辑不变。

**技术栈：** Python 标准库与现有 `unittest` 测试。

---

### 任务 1：复现现有的 URL 顺序偏置

**文件：**

- 修改：`tests/test_worker_pool.py`

**步骤 1：编写失败测试**

创建三个同样空闲的端点，选中并释放后再次选择；断言每个端点都能被依次选中。

**步骤 2：运行测试，确认现有行为失败**

执行：`python -m unittest tests.test_worker_pool.WorkerPoolTest.test_equal_load_workers_round_robin`

预期：失败。现有 `min((in_flight, url))` 会持续选择同一个 URL。

### 任务 2：加入最小的正确并列选择逻辑

**文件：**

- 修改：`dispatcher/worker_pool.py`

**步骤 1：实现最小改动**

维护一个游标，仅在 in-flight 最少的候选端点中选择下一个端点；不增加依赖、不改变公开接口。

**步骤 2：运行聚焦测试**

执行：`python -m unittest tests.test_worker_pool.WorkerPoolTest.test_equal_load_workers_round_robin`

预期：通过。

### 任务 3：验证回归安全性

**文件：**

- 修改：`dispatcher/worker_pool.py`
- 修改：`tests/test_worker_pool.py`

**步骤 1：运行相关测试**

执行：`python -m unittest tests.test_worker_pool tests.test_worker_routing tests.test_consumer`

预期：通过。

**步骤 2：检查改动范围**

执行：`git diff --check` 和 `git status --short`。
