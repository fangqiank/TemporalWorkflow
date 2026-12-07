using OrderWorkflow;
using Temporalio.Client;
using Temporalio.Worker;

var client = await TemporalClient.ConnectAsync(
    new TemporalClientConnectOptions("localhost:7233")
    {
        Namespace = "default"
    });

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

using var worker = new TemporalWorker(
    client,
    new TemporalWorkerOptions("order-task-queue")
        .AddWorkflow<OrderWorkflow.OrderWorkflow>()
        .AddAllActivities(new OrderActivities()));

Console.WriteLine("Order worker started. Press Ctrl+C to stop.");
await worker.ExecuteAsync(cts.Token);
