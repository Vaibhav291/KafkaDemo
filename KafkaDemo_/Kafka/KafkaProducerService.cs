using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Kafka;

public interface IKafkaProducerService
{
    Task<DeliveryResult<string, string>> PublishAsync(string key, string value, CancellationToken cancellationToken = default);
}

public class KafkaProducerService : IKafkaProducerService, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<KafkaProducerService> _logger;

    public KafkaProducerService(IOptions<KafkaSettings> options, ILogger<KafkaProducerService> logger)
    {
        _settings = options.Value;
        _logger = logger;

        var config = new ProducerConfig
        {
            BootstrapServers = _settings.BootstrapServers
        };
        KafkaClientConfigFactory.ApplySecurity(config, _settings);

        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task<DeliveryResult<string, string>> PublishAsync(string key, string value, CancellationToken cancellationToken = default)
    {
        var message = new Message<string, string> { Key = key, Value = value };

        var result = await _producer.ProduceAsync(_settings.Topic, message, cancellationToken);
        _logger.LogInformation("Published message with key {Key} to {TopicPartitionOffset}", key, result.TopicPartitionOffset);

        return result;
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}
