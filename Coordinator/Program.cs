using Confluent.Kafka;
using System.Text.Json;

var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092"
};

using var producer = new ProducerBuilder<Null, string>(config).Build();

Console.WriteLine("Kad svi senzori budu spremni, pritisni Enter za Start.");
if (Console.ReadLine() is null)
{
    return;
}

await producer.ProduceAsync("Command", new Message<Null, string>
{
    Value = JsonSerializer.Serialize(new { type = "Start" })
});

Console.WriteLine("Start je poslan. Pritisni Enter za Stop.");
if (Console.ReadLine() is null)
{
    return;
}

await producer.ProduceAsync("Command", new Message<Null, string>
{
    Value = JsonSerializer.Serialize(new { type = "Stop" })
});

Console.WriteLine("Stop je poslan.");