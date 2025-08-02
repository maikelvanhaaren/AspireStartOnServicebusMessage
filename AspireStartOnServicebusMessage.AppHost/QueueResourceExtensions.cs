using Aspire.Hosting.Azure;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
#pragma warning disable ASPIREINTERACTION001

namespace AspireStartOnServicebusMessage.AppHost;

public static class QueueResourceExtensions
{
    public static IResourceBuilder<AzureServiceBusQueueResource> WithPublishMessageCommand(
        this IResourceBuilder<AzureServiceBusQueueResource> queueResource)
    {
        return queueResource.WithCommand("Publish", "Publish message", async ctx =>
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
    }
}