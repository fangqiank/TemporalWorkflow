using OrderWorkflow;
using Temporalio.Client;
using Temporalio.Testing;
using Temporalio.Worker;
using WorkflowClass = OrderWorkflow.OrderWorkflow;

namespace OrderWorkflow.Tests;

public class OrderWorkflowTests
{
    // 时间快进测试环境：Timer 按真实时长（当前为演示用 60 秒）秒级快进，不用改代码
    private static TemporalWorker NewWorker(WorkflowEnvironment env) => new(
        env.Client,
        new TemporalWorkerOptions($"order-tq-{Guid.NewGuid()}")
            .AddWorkflow<WorkflowClass>()
            .AddAllActivities(new OrderActivities()));

    private static OrderInput NewInput(bool decline = false) => new(
        OrderId: $"ORDER-TEST-{Guid.NewGuid():N}",
        CustomerId: "CUST-TEST",
        Amount: 99.00m,
        SimulatePaymentDecline: decline);

    private static Task<WorkflowHandle<WorkflowClass, OrderResult>> StartOrderAsync(
        WorkflowEnvironment env, TemporalWorker worker, OrderInput input) =>
        env.Client.StartWorkflowAsync(
            (WorkflowClass wf) => wf.RunAsync(input),
            new WorkflowOptions { Id = $"wf-{input.OrderId}", TaskQueue = worker.Options.TaskQueue! });

    [Fact]
    public async Task RunAsync_SignalDelivered_CompletesWithAllResults()
    {
        await using var env = await WorkflowEnvironment.StartTimeSkippingAsync();
        using var worker = NewWorker(env);
        var input = NewInput();

        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartOrderAsync(env, worker, input);

            // Signal 可早于等待点到达：handler 先置位，WaitCondition 直接通过
            await handle.SignalAsync(
                (WorkflowClass wf) => wf.DeliveryConfirmedAsync("test delivery"));

            var result = await handle.GetResultAsync(); // 自动快进 Timer

            Assert.Equal("Completed", result.FinalStatus);
            Assert.StartsWith("RES-", result.ReservationId);
            Assert.StartsWith("PAY-", result.PaymentId);
            Assert.StartsWith("SHP-", result.ShipmentId);
        });
    }

    [Fact]
    public async Task RunAsync_PaymentDeclined_ReleasesReservation()
    {
        await using var env = await WorkflowEnvironment.StartTimeSkippingAsync();
        using var worker = NewWorker(env);
        var input = NewInput(decline: true);

        await worker.ExecuteAsync(async () =>
        {
            var handle = await StartOrderAsync(env, worker, input);

            var result = await handle.GetResultAsync();

            Assert.Equal("PaymentDeclined", result.FinalStatus);
            Assert.NotNull(result.ReservationId); // 库存先预留
            Assert.Null(result.PaymentId);        // 永久拒绝，未扣款
            Assert.Null(result.ShipmentId);       // 未发货
        });
    }
}
