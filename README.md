# Temporal 订单工作流 Demo (.NET 10)

![架构图](TemporalWorkflow-architecture.svg)

> GitHub 上 SVG 静态渲染；在浏览器中打开 `.svg` 文件可查看流动动画。

流程：预留库存 → 幂等扣款 → 安排发货 → 等待送达 Signal → 持久化 3 天 Timer → 发送评价邮件。
支付永久失败（`PaymentDeclined`，不可重试）时释放库存并结束。

核心机制：多步骤编排、Activity 幂等（idempotency key）、永久失败不重试 + 业务补偿、Signal 外部事件、持久化 Timer、Worker 崩溃后从 Event History replay 恢复。

## 运行

```bash
# 终端 1：Temporal 开发服务器（localhost:7233，UI: http://localhost:8233）
temporal server start-dev

# 终端 2：Worker
cd OrderWorker && dotnet run

# 终端 3：Client
cd OrderClient && dotnet run

# 演示支付失败 + 释放库存
cd OrderClient && dotnet run -- decline
```

## 测试 Worker 崩溃恢复

正常订单启动后（workflow 在 3 天 Timer 等待中），Ctrl+C 停掉 Worker 再 `dotnet run` 重启，
workflow 从 Event History replay 继续，不会重新扣款或预留库存。

## 提示

测试时把 `OrderWorkflow.cs` 中的 `TimeSpan.FromDays(3)` 临时改为 `TimeSpan.FromSeconds(10)` 即可快速看到完整流程。
