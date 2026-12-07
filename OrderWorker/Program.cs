using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderWorkflow;
using Temporalio.Common;
using Temporalio.Extensions.Hosting;
using Temporalio.Worker;

var builder = Host.CreateApplicationBuilder(args);

builder.Services
    .AddHostedTemporalWorker(
        "localhost:7233",
        "default",
        "order-task-queue",
        new WorkerDeploymentOptions(
            new WorkerDeploymentVersion("order-worker", "1.0.0"),
            useWorkerVersioning: false))
    .AddScopedActivities<OrderActivities>()
    .AddWorkflow<OrderWorkflow.OrderWorkflow>();

var host = builder.Build();
// 必须用 RunAsync 而不是 Run（见 temporalio/sdk-dotnet#220）
await host.RunAsync();
