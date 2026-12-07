# Temporal 订单工作流 Demo (.NET 10)

![架构图](TemporalWorkflow-architecture.svg)

> GitHub 上 SVG 静态渲染；在浏览器中打开 `.svg` 文件可查看流动动画。

基于 [.NET 10](https://dotnet.microsoft.com/) + [Temporal .NET SDK](https://docs.temporal.io/develop/dotnet) 的在线订单工作流 demo，模拟一条完整的电商订单链路：

**预留库存 → 幂等扣款 → 安排发货 → 等待送达 Signal → 持久化 Timer（3 天）→ 发送评价邮件**

演示的核心机制：

- **多步骤编排** —— 业务流程是一个 Workflow 函数，每个外部调用是一个 Activity
- **Activity 幂等** —— 支付使用 idempotency key，Activity 被重复执行也不会重复扣款
- **永久失败处理** —— `PaymentDeclined` 标记为不可重试，Workflow 显式补偿释放库存
- **Signal 外部事件** —— 物流送达确认通过 Signal 注入运行中的 Workflow
- **持久化 Timer** —— `Workflow.DelayAsync` 等待数天不占用 Worker，状态不因崩溃丢失
- **崩溃恢复（replay）** —— Worker 崩溃后新 Worker 从 Event History 重放，不重复调用外部服务

## 为什么需要 Temporal

多步骤流程需要按顺序执行，且中途随时可能失败：客户已支付但发货服务宕机，需要之后重试但不能重复扣款；协调服务自身崩溃后，也要能知道流程执行到哪一步。

自建方案通常是 **队列 + 后台 Worker + 数据库记录进度**。但每增加一步都要考虑：保存每步进度、处理崩溃窗口、任务卡住后如何继续、外部回调如何关联订单、失败后如何补偿……协调逻辑随步骤数线性膨胀。

Temporal 把这些问题下沉到平台：

| 角色 | 职责 |
|---|---|
| **Workflow** | 描述整体业务流程的函数：编排步骤、传递结果、等待 |
| **Activity** | 单个具体步骤的实现：预留库存、扣款、请求发货（真正的外部调用） |
| **Worker** | 执行 Workflow / Activity 代码的进程 |
| **Temporal Service** | 持久化保存执行历史（Event History），通过 Task Queue 分发任务；不依赖 Worker 一直存活 |

重试、进度持久化、崩溃恢复由平台负责；**业务决策**（比如支付失败后释放库存）仍然是 Workflow 里的显式代码。

## 核心机制

### 失败恢复与 replay

Worker 崩溃后，另一个 Worker 根据 Temporal 保存的 Event History **从开头重放** Workflow 函数（replay），追上崩溃点继续执行：

- 已完成的 Activity **不会再次调用外部服务**，而是从历史中取回已记录的结果
- 因此 Workflow 代码必须**确定性**：时间、随机数、数据库查询、外部 API 一律使用 workflow-safe API（如 `Workflow.DelayAsync` 而非 `Task.Delay`）或放进 Activity
- 本地变量（如 `_delivered` 标志）由 replay 自动恢复

### Activity 幂等性

存在一个很窄的窗口：支付已成功，但结果还没记录到 Temporal，Worker 就崩溃了。重试会导致 Activity 被执行两次——所以 Activity 必须幂等。

- 支付使用基于 `orderId` 的 **idempotency key**，同一订单的多次尝试用同一个 key（真实支付商如 Stripe、Adyen 都支持）
- 重试策略区分错误类型：瞬时错误（网络超时）保留重试；业务拒绝（`PaymentDeclined`）标记 `nonRetryable: true` 立即失败，抛回 Workflow 处理

见 [OrderWorkflow/OrderActivities.cs](OrderWorkflow/OrderActivities.cs) 与 Workflow 中的 `RetryPolicy` 配置。

### Signal 与持久化 Timer

- **Signal**：外部事件（如物流送达 webhook）通过 Signal 发给运行中的 Workflow。Workflow 用 `Workflow.WaitConditionAsync(() => _delivered, timeout)` 等待，Signal handler 设置状态后继续。见 [OrderWorkflow/OrderWorkflow.cs](OrderWorkflow/OrderWorkflow.cs) 的 `DeliveryConfirmedAsync`。
- **持久化 Timer**：`Workflow.DelayAsync` 可以等待数天而不占用任何 Worker——Timer 状态保存在 Temporal Service，Worker 崩溃、重启都不影响；replay 时也不会重新等待。

### Sticky execution（底层简述）

Workflow 的推进靠 workflow task（运行 Workflow 到下一步决策）和 activity task（执行具体操作）驱动，二者可路由到不同 Task Queue / Worker 池独立扩缩容。Temporal 会尽量把后续 workflow task 发给已缓存 Workflow 状态的同一 Worker（sticky execution），缓存不可用时才 replay。

## OrderWorkflow 实现

每个订单是一次 Workflow 执行（Workflow Id 形如 `order-workflow-ORDER-{时间戳}`），完整实现在 [OrderWorkflow/OrderWorkflow.cs](OrderWorkflow/OrderWorkflow.cs)。

### 执行流程

```csharp
[WorkflowRun]
public async Task<OrderResult> RunAsync(OrderInput input)
```

`RunAsync` 按顺序编排五步，每步通过 `Workflow.ExecuteActivityAsync` 调度 Activity，并附带超时与重试策略：

| 步骤 | Activity | 说明 |
|---|---|---|
| 1 | `ReserveInventory` | 预留库存，最多重试 3 次 |
| 2 | `ChargePayment` | 幂等扣款；`PaymentDeclined` 在 `NonRetryableErrorTypes` 中，不重试 |
| 3 | `ArrangeShipment` | 安排发货（依赖步骤 2 的 PaymentId） |
| 4 | —（等待） | `WaitConditionAsync(() => _delivered, 7 天)` 等送达 Signal |
| 5 | `SendReviewEmail` | `DelayAsync` 3 天后发送评价邮件 |

### 分支与补偿

- **支付永久失败**：`catch` 到 `PaymentDeclined` 后调用 `ReleaseInventoryAsync` 释放库存，返回 `PaymentDeclined` 状态结束——补偿是显式的 Workflow 代码
- **送达超时**：7 天内未收到 Signal，返回 `DeliveryTimeout` 状态（订单已完成扣款发货，不做补偿）
- **正常完成**：返回 `Completed` 与三个外部系统的单据 ID

### Signal handler

```csharp
[WorkflowSignal]
public Task DeliveryConfirmedAsync(string message)
{
    _delivered = true;
    return Task.CompletedTask;
}
```

Signal 随时可能到达（甚至早于 Workflow 执行到等待点），handler 只修改 Workflow 实例的本地字段，`WaitConditionAsync` 检测到条件满足后恢复执行。本地字段由 replay 自动恢复，因此 handler 必须保持确定性——不做 I/O、不依赖系统时间。

### 确定性约束在本 demo 中的体现

- 等待只用 `Workflow.DelayAsync` / `Workflow.WaitConditionAsync`，不用 `Task.Delay`
- 随机 ID（如 `RES-{orderId}-{Guid}`）只在 Activity 内生成，Workflow 不调用 `Guid.NewGuid()` / `DateTime.Now`
- Workflow 代码里没有任何 I/O，所有外部交互都封装在 Activity 中

## 项目结构

```
OrderWorkflowDemo.slnx
├── OrderWorkflow/                  共享类库：Workflow + Activity 定义
│   ├── Contracts.cs                输入/输出 record
│   ├── OrderWorkflow.cs            Workflow 编排 + Signal handler
│   └── OrderActivities.cs          5 个 Activity（模拟外部调用）
├── OrderWorker/Program.cs          Worker：Generic Host 托管服务（Temporalio.Extensions.Hosting）
├── OrderClient/Program.cs          Client：启动订单 + 2 秒后发送达 Signal
└── OrderWorkflow.Tests/            xUnit 测试（Temporalio.Testing 时间快进环境）
```

## 快速开始

前置：[.NET 10 SDK](https://dotnet.microsoft.com/download)、[Temporal CLI](https://docs.temporal.io/cli)。

```bash
# 终端 1：Temporal 开发服务器（localhost:7233，UI: http://localhost:8233）
temporal server start-dev

# 终端 2：Worker
cd OrderWorker && dotnet run

# 终端 3：Client（正常订单）
cd OrderClient && dotnet run

# 演示支付永久失败 + 释放库存
cd OrderClient && dotnet run -- decline
```

> 注意：demo 中 3 天 Timer 被改为 60 秒（`OrderWorkflow/OrderWorkflow.cs` 内有注释标记），便于实际观察；生产使用改回 `TimeSpan.FromDays(3)`。

Worker 基于 [`Temporalio.Extensions.Hosting`](https://www.nuget.org/packages/Temporalio.Extensions.Hosting) 以 Generic Host 托管服务运行（见 [OrderWorker/Program.cs](OrderWorker/Program.cs)）：Client 连接、task queue、Workflow/Activity 注册都通过 DI 配置，优雅关闭由 Host 管理。

```bash
# 运行测试：时间快进环境让 Timer 按真实时长（现为 60 秒演示值）秒级验证，无需改代码
dotnet test OrderWorkflow.Tests
```

## 演示场景

### 场景 1：正常订单

```
Started workflow: order-workflow-ORDER-...
Delivery signal sent.
Final status: Completed
Reservation: RES-...
Payment:     PAY-...
Shipment:    SHP-...
```

Worker 日志依次输出 Reserved → Charged（含幂等 key）→ Arranged → Review request sent。

### 场景 2：支付永久失败 + 补偿

`dotnet run -- decline`。`ChargePaymentAsync` 抛出 `PaymentDeclined`（nonRetryable，Temporal 不重试），Workflow 捕获后调用 `ReleaseInventoryAsync` 补偿：

```
Final status: PaymentDeclined
Reservation:  RES-...
Payment:      (空)
Shipment:     (空)
```

Worker 日志只有 Reserved → Released，没有任何重复扣款尝试。这说明 Temporal 不替代业务补偿逻辑——重试和持久化由平台负责，"支付失败后释放库存"是 Workflow 中的显式代码。

### 场景 3：Worker 崩溃恢复

1. 启动正常订单，Workflow 进入 Timer 等待后**强杀 Worker 进程**
2. Timer 到期时**没有任何 Worker 存活**，Event History 中照样出现 `TimerFired`（Timer 由 Temporal Service 管理）；server 反复调度 workflow task 并超时重试，Workflow 保持 Running
3. **重启 Worker**：新 Worker 从 Event History replay 追上进度，**只执行剩余的邮件 Activity**——日志中没有任何 Reserve/Charge/Ship 重复执行，PaymentId 与崩溃前一致

这正是 replay 的核心：已完成的 Activity 结果从历史复用，而不是再次调用外部服务。

## 生产前检查表

| 事项 | Demo 中的处理 | 生产建议 |
|---|---|---|
| 支付幂等 | 用 `orderId` 生成确定性 idempotencyKey | 将 key 传给真实支付提供商，并确认其幂等键保留窗口 |
| 等待 API | 已用 `Workflow.DelayAsync` / `WaitConditionAsync` | Workflow 内所有等待必须用 workflow-safe API，禁用 `Task.Delay` |
| 外部调用 | 全部放在 Activity 中 | 不要在 Workflow 中直接调用数据库、HTTP 或 `DateTime.Now` |
| 失败补偿 | 支付永久失败后显式释放库存 | 根据业务定义补偿边界，避免部分成功留下脏状态 |
| 重试策略 | 对 `PaymentDeclined` 禁用重试 | 瞬时错误保留重试，业务拒绝立即失败回 Workflow 处理 |

## 何时不需要 Temporal

不是所有后台任务都需要 Workflow 引擎。图片缩放这类简单的单步任务，**队列 + Worker** 就够了。Temporal 的价值在**长运行、多步骤、需要等待外部事件和协调**的流程——比如本 demo 的订单链路：步骤间有依赖、要等物流回调、要隔几天发邮件、失败要补偿。
