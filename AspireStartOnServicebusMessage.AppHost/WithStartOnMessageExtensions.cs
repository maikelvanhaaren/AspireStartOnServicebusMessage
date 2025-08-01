using Aspire.Hosting.Azure;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace AspireStartOnServicebusMessage.AppHost;

public static class WithStartOnMessageExtensions
{
    public static IResourceBuilder<ProjectResource> WithStartOnMessage(this IResourceBuilder<ProjectResource> resourceBuilder,
        IResourceBuilder<AzureServiceBusQueueResource> queueResource)
    {
        resourceBuilder.ApplicationBuilder.Services.AddHostedService(sp => new StartOnMessageBackgroundService(
            resourceBuilder.Resource,
            queueResource.Resource,
            sp.GetRequiredService<ResourceCommandService>()));

        return resourceBuilder
            .WaitFor(queueResource)
            .WithExplicitStart();
    }
    
    private class StartOnMessageBackgroundService(ProjectResource startResource,
        AzureServiceBusQueueResource queueResource,
        ResourceCommandService commandService) : BackgroundService
    {
        private long _lastSequenceNumber;

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var serviceBusConnectionString = await queueResource
                .ConnectionStringExpression
                .GetValueAsync(stoppingToken);

            if (string.IsNullOrEmpty(serviceBusConnectionString))
            {
                return;
            }
            
            await using var client = new ServiceBusClient(serviceBusConnectionString);
            await using var receiver = client.CreateReceiver(queueResource.QueueName);
            
            using PeriodicTimer timer = new(TimeSpan.FromSeconds(5));
            
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var messages = await receiver
                    .PeekMessagesAsync(int.MaxValue, _lastSequenceNumber + 1, stoppingToken);

                foreach (var serviceBusReceivedMessage in messages)
                {
                    await commandService.ExecuteCommandAsync(startResource, "resource-start", stoppingToken);
                    _lastSequenceNumber = serviceBusReceivedMessage.SequenceNumber;
                }
            }
        }
    }
}