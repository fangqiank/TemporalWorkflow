using Temporalio.Common;
using Temporalio.Exceptions;
using Temporalio.Workflows;

namespace OrderWorkflow;

[Workflow]
public class OrderWorkflow
{
    private bool _delivered;
    private string? _deliveryMessage;

    [WorkflowRun]
    public async Task<OrderResult> RunAsync(OrderInput input)
    {
        // 1. 预留库存
        var reservation = await Workflow.ExecuteActivityAsync(
            (OrderActivities act) => act.ReserveInventoryAsync(input),
            new ActivityOptions
            {
                StartToCloseTimeout = TimeSpan.FromSeconds(30),
                RetryPolicy = new RetryPolicy
                {
                    MaximumAttempts = 3,
                    InitialInterval = TimeSpan.FromSeconds(1),
                    BackoffCoefficient = 2
                }
            });

        // 2. 扣款（Activity 内部保证幂等）
        PaymentResult payment;
        try
        {
            payment = await Workflow.ExecuteActivityAsync(
                (OrderActivities act) => act.ChargePaymentAsync(input),
                new ActivityOptions
                {
                    StartToCloseTimeout = TimeSpan.FromSeconds(30),
                    RetryPolicy = new RetryPolicy
                    {
                        MaximumAttempts = 5,
                        InitialInterval = TimeSpan.FromSeconds(1),
                        BackoffCoefficient = 2,
                        // 永久拒绝不重试
                        NonRetryableErrorTypes = new[] { "PaymentDeclined" }
                    }
                });
        }
        catch (ActivityFailureException ex)
            when (ex.InnerException is ApplicationFailureException appEx
                  && appEx.ErrorType == "PaymentDeclined")
        {
            // 支付永久失败：释放库存，结束订单
            await Workflow.ExecuteActivityAsync(
                (OrderActivities act) => act.ReleaseInventoryAsync(
                    reservation.ReservationId, input.OrderId),
                new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });

            return new OrderResult(
                input.OrderId,
                "PaymentDeclined",
                reservation.ReservationId,
                null,
                null);
        }

        // 3. 安排发货
        var shipment = await Workflow.ExecuteActivityAsync(
            (OrderActivities act) => act.ArrangeShipmentAsync(
                input.OrderId, payment.PaymentId),
            new ActivityOptions
            {
                StartToCloseTimeout = TimeSpan.FromSeconds(30),
                RetryPolicy = new RetryPolicy { MaximumAttempts = 3 }
            });

        // 4. 等待物流送达 Signal（最多 7 天，防止永久挂起）
        var deliveredInTime = await Workflow.WaitConditionAsync(
            () => _delivered,
            TimeSpan.FromDays(7));

        if (!deliveredInTime)
        {
            return new OrderResult(
                input.OrderId,
                "DeliveryTimeout",
                reservation.ReservationId,
                payment.PaymentId,
                shipment.ShipmentId);
        }

        // 5. 送达后等 3 天再发评价邮件
        //    必须用 Workflow.DelayAsync（持久化 Timer），不能用 Task.Delay
        // ponytail: 演示用 60 秒代替 3 天，便于演示崩溃恢复；生产改回 TimeSpan.FromDays(3)
        await Workflow.DelayAsync(TimeSpan.FromSeconds(60));

        await Workflow.ExecuteActivityAsync(
            (OrderActivities act) => act.SendReviewEmailAsync(input.OrderId),
            new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });

        return new OrderResult(
            input.OrderId,
            "Completed",
            reservation.ReservationId,
            payment.PaymentId,
            shipment.ShipmentId);
    }

    [WorkflowSignal]
    public Task DeliveryConfirmedAsync(string message)
    {
        _delivered = true;
        _deliveryMessage = message;
        return Task.CompletedTask;
    }
}
