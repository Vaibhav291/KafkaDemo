using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Kafka;

public class KafkaConsumerHostedService : BackgroundService
{
    private readonly KafkaSettings _settings;
    private readonly ILogger<KafkaConsumerHostedService> _logger;
    private IConsumer<string, string>? _consumer;

    public KafkaConsumerHostedService(IOptions<KafkaSettings> options, ILogger<KafkaConsumerHostedService> logger)
    {
        _settings = options.Value;
        _logger = logger;
    }

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = _settings.GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };
        KafkaClientConfigFactory.ApplySecurity(config, _settings);

        _consumer = new ConsumerBuilder<string, string>(config).Build();
        _consumer.Subscribe(_settings.Topic);

        return Task.Run(() => Consume(stoppingToken), stoppingToken);
    }

    private void Consume(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Kafka consumer started. Topic: {Topic}, GroupId: {GroupId}", _settings.Topic, _settings.GroupId);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = _consumer!.Consume(stoppingToken);
                    _logger.LogInformation("Consumed message: Key={Key}, Value={Value}, Offset={Offset}",
                        result.Message.Key, result.Message.Value, result.TopicPartitionOffset);
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(ex, "Error consuming Kafka message");
                }
            }
        }
        catch (OperationCanceledException)
        {
            // expected on shutdown
        }
        finally
        {
            _consumer?.Close();
        }
    }

    public override void Dispose()
    {
        _consumer?.Dispose();
        base.Dispose();
    }
}
