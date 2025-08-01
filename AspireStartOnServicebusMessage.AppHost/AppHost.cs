#pragma warning disable ASPIREINTERACTION001

using AspireStartOnServicebusMessage.AppHost;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Projects;

var builder = DistributedApplication.CreateBuilder(args);

var queueResource = builder
    .AddAzureServiceBus("servicebus")
    .RunAsEmulator()
    .AddServiceBusQueue("queued");

queueResource.WithCommand("Publish", "Publish message", async ctx =>
{
    var shouldPublish = await ctx.ServiceProvider
        .GetRequiredService<IInteractionService>()
        .PromptConfirmationAsync(
            "Send message",
            "Do you want to publish a message?",
            cancellationToken: ctx.CancellationToken);

    if (shouldPublish.Canceled)
    {
        return CommandResults.Failure("Publish message is canceled.");
    }

    var connectionString = await queueResource.Resource
        .ConnectionStringExpression
        .GetValueAsync(ctx.CancellationToken);
    
    await using var client = new ServiceBusClient(connectionString!);

    await client
        .CreateSender(queueResource.Resource.QueueName)
        .SendMessageAsync(new ServiceBusMessage());
    
    return CommandResults.Success();
});

var console = builder
    .AddProject<ConsoleApp>("console-app")
    .WithStartOnMessage(queueResource);

builder.Build().Run();