using AspireStartOnServicebusMessage.AppHost;
using Projects;

var builder = DistributedApplication.CreateBuilder(args);

var queueResource = builder
    .AddAzureServiceBus("servicebus")
    .RunAsEmulator()
    .AddServiceBusQueue("queued")
    .WithPublishMessageCommand();

builder
    .AddProject<ConsoleApp>("console-app")
    .WithStartOnMessage(queueResource);

builder.Build().Run();