using Temporalio.Activities;
using Temporalio.Exceptions;

namespace OrderWorkflow;

public class OrderActivities
{
    [Activity]
    public async Task<InventoryReservation> ReserveInventoryAsync(OrderInput input)
    {
        // 模拟调用库存服务
        await Task.Delay(200);
        var reservationId = $"RES-{input.OrderId}-{Guid.NewGuid():N}";
        Console.WriteLine($"[Inventory] Reserved {input.OrderId}, reservation={reservationId}");
        return new InventoryReservation(reservationId, input.OrderId);
    }

    [Activity]
    public async Task<PaymentResult> ChargePaymentAsync(OrderInput input)
    {
        // 幂等键：同一订单的多次扣款尝试使用同一个键，真实支付商会据此避免重复扣款
        var idempotencyKey = $"payment-{input.OrderId}";

        // 模拟调用支付提供商
        await Task.Delay(300);

        if (input.SimulatePaymentDecline)
        {
            // 永久性失败，不应重试
            throw new ApplicationFailureException(
                "Card declined permanently.",
                errorType: "PaymentDeclined",
                nonRetryable: true);
        }

        var paymentId = $"PAY-{input.OrderId}-{idempotencyKey.GetHashCode():X8}";
        Console.WriteLine($"[Payment] Charged {input.OrderId}, payment={paymentId}, key={idempotencyKey}");
        return new PaymentResult(paymentId, input.OrderId, true);
    }

    [Activity]
    public async Task<ShipmentResult> ArrangeShipmentAsync(string orderId, string paymentId)
    {
        // 模拟调用物流服务
        await Task.Delay(200);
        var shipmentId = $"SHP-{orderId}-{Guid.NewGuid():N}";
        Console.WriteLine($"[Shipping] Arranged {orderId}, payment={paymentId}, shipment={shipmentId}");
        return new ShipmentResult(shipmentId, orderId);
    }

    [Activity]
    public async Task SendReviewEmailAsync(string orderId)
    {
        await Task.Delay(200);
        Console.WriteLine($"[Email] Review request sent for {orderId}");
    }

    [Activity]
    public async Task ReleaseInventoryAsync(string reservationId, string orderId)
    {
        await Task.Delay(100);
        Console.WriteLine($"[Inventory] Released {orderId}, reservation={reservationId}");
    }
}
