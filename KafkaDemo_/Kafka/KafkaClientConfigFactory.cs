using Confluent.Kafka;

namespace KafkaDemo.Kafka;

public static class KafkaClientConfigFactory
{
    public static void ApplySecurity(ClientConfig config, KafkaSettings settings)
    {
        config.SecurityProtocol = Enum.Parse<SecurityProtocol>(settings.SecurityProtocol, ignoreCase: true);

        if (!string.IsNullOrWhiteSpace(settings.SaslMechanism))
        {
            config.SaslMechanism = Enum.Parse<SaslMechanism>(settings.SaslMechanism, ignoreCase: true);
            config.SaslUsername = settings.SaslUsername;
            config.SaslPassword = settings.SaslPassword;
        }
    }
}
