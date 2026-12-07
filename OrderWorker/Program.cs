using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderWorkflow;
using Temporalio.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);

builder.Services
    .AddHostedTemporalWorker("localhost:7233", "default", "order-task-queue", "order-worker-1.0.0")
    .AddScopedActivities<OrderActivities>()
    .AddWorkflow<OrderWorkflow.OrderWorkflow>();

var host = builder.Build();
// 必须用 RunAsync 而不是 Run（见 temporalio/sdk-dotnet#220）
await host.RunAsync();
