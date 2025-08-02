using Aspire.Hosting.Azure;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace AspireStartOnServicebusMessage.AppHost;

public static class WithStartOnMessageExtensions
{
    public static IResourceBuilder<T> WithStartOnMessage<T>(this IResourceBuilder<T> resourceBuilder,
        IResourceBuilder<AzureServiceBusQueueResource> queueResource) where T : IResourceWithWaitSupport
    {
        resourceBuilder
            // .WaitFor(queueResource)
            // .WithExplicitStart()
            .OnBeforeResourceStarted(async (_, _, cancellationToken) =>
            {
                var serviceBusConnectionString = await queueResource
                    .Resource
                    .ConnectionStringExpression
                    .GetValueAsync(cancellationToken);

                if (string.IsNullOrEmpty(serviceBusConnectionString))
                {
                    return;
                }

                // var commandService = evt.Services.GetRequiredService<ResourceCommandService>();

                await using var client = new ServiceBusClient(serviceBusConnectionString);
                await using var receiver = client.CreateReceiver(queueResource.Resource.QueueName);

                using PeriodicTimer timer = new(TimeSpan.FromSeconds(5));

                long lastSequenceNumber = 0;

                while (await timer.WaitForNextTickAsync(cancellationToken))
                {
                    try
                    {
                        var messages = await receiver
                            .PeekMessageAsync(lastSequenceNumber + 1, cancellationToken);

                        if (messages is not null)
                        {
                            break;
                        }
                    }
                    catch (ServiceBusException)
                    {
                        Console.WriteLine("Servicebus connection not established, retrying in a bit..");
                    }
                }
            });

        // resourceBuilder.ApplicationBuilder.Services.AddHostedService(sp => 
        //     new StartOnMessageBackgroundService<T>(
        //         resourceBuilder.Resource,
        //         queueResource.Resource,
        //         sp.GetRequiredService<ResourceCommandService>()));

        return resourceBuilder;
    }

    // private class StartOnMessageBackgroundService<T>(
    //     T startResource,
    //     AzureServiceBusQueueResource queueResource,
    //     ResourceCommandService commandService) : BackgroundService where T : IResourceWithWaitSupport
    // {
    //     private long _lastSequenceNumber;
    //
    //     protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    //     {
    //         var serviceBusConnectionString = await queueResource
    //             .ConnectionStringExpression
    //             .GetValueAsync(stoppingToken);
    //
    //         if (string.IsNullOrEmpty(serviceBusConnectionString))
    //         {
    //             return;
    //         }
    //
    //         await using var client = new ServiceBusClient(serviceBusConnectionString);
    //         await using var receiver = client.CreateReceiver(queueResource.QueueName);
    //
    //         using PeriodicTimer timer = new(TimeSpan.FromSeconds(5));
    //
    //         while (await timer.WaitForNextTickAsync(stoppingToken))
    //         {
    //             var messages = await receiver
    //                 .PeekMessagesAsync(int.MaxValue, _lastSequenceNumber + 1, stoppingToken);
    //
    //             foreach (var serviceBusReceivedMessage in messages)
    //             {
    //                 await commandService.ExecuteCommandAsync(startResource, "resource-start", stoppingToken);
    //                 _lastSequenceNumber = serviceBusReceivedMessage.SequenceNumber;
    //             }
    //         }
    //     }
    // }
}