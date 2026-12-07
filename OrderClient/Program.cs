using OrderWorkflow;
using Temporalio.Client;

var client = await TemporalClient.ConnectAsync(
    new TemporalClientConnectOptions("localhost:7233")
    {
        Namespace = "default"
    });

var orderId = $"ORDER-{DateTime.UtcNow:yyyyMMddHHmmss}";

// 演示支付失败时改为 true（命令行参数也可：dotnet run -- decline）
var simulateDecline = args.Contains("decline");

var input = new OrderInput(
    OrderId: orderId,
    CustomerId: "CUST-001",
    Amount: 299.00m,
    SimulatePaymentDecline: simulateDecline);

var handle = await client.StartWorkflowAsync(
    (OrderWorkflow.OrderWorkflow wf) => wf.RunAsync(input),
    new WorkflowOptions
    {
        Id = $"order-workflow-{orderId}",
        TaskQueue = "order-task-queue"
    });

Console.WriteLine($"Started workflow: {handle.Id} (decline={simulateDecline})");

// 模拟物流 2 秒后送达
_ = Task.Run(async () =>
{
    await Task.Delay(TimeSpan.FromSeconds(2));
    await handle.SignalAsync(
        (OrderWorkflow.OrderWorkflow wf) => wf.DeliveryConfirmedAsync("Delivered to customer."));
    Console.WriteLine("Delivery signal sent.");
});

try
{
    var result = await handle.GetResultAsync();
    Console.WriteLine($"Final status: {result.FinalStatus}");
    Console.WriteLine($"Reservation: {result.ReservationId}");
    Console.WriteLine($"Payment:     {result.PaymentId}");
    Console.WriteLine($"Shipment:    {result.ShipmentId}");
}
catch (Temporalio.Exceptions.WorkflowFailedException ex)
{
    Console.WriteLine($"Workflow failed: {ex.Message}");
}
