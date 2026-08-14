using KafkaDemo.Kafka;
using Microsoft.AspNetCore.Mvc;

namespace KafkaDemo.Controllers;

[ApiController]
[Route("api/[controller]")]
public class MessagesController : ControllerBase
{
    private readonly IKafkaProducerService _producerService;

    public MessagesController(IKafkaProducerService producerService)
    {
        _producerService = producerService;
    }

    public record PublishMessageRequest(string Key, string Value);

    [HttpPost]
    public async Task<IActionResult> Publish([FromBody] PublishMessageRequest request, CancellationToken cancellationToken)
    {
        var result = await _producerService.PublishAsync(request.Key, request.Value, cancellationToken);

        return Ok(new
        {
            result.Topic,
            result.Partition,
            result.Offset,
            result.Status
        });
    }
}
