using System.Diagnostics;
using System.Text.Json;
using System.Threading;
using Confluent.Kafka;


int nodeId = int.Parse(Console.ReadLine());

var config1 = new ConsumerConfig
{ 
    BootstrapServers = "localhost:9092",
    GroupId = $"sensor-{nodeId}-{Guid.NewGuid():N}",
    AutoOffsetReset = AutoOffsetReset.Latest
};

var config2 = new ProducerConfig
{
    BootstrapServers = "localhost:9092"
};

using var producer = new ProducerBuilder<Null, string>(config2).Build();
using var consumer = new ConsumerBuilder<Null, string>(config1).Build();

consumer.Subscribe(new[] { "Command", "Register", "Readings" });
bool started = false;

var b = new Dictionary<int, int> { [nodeId] = 0 };

var scalarClock = new EmulatedSystemClock();

var printTimer = new Stopwatch();
var readingTimer = new Stopwatch();

var collectedReadings = new List<Reading>();
var pendingReadings = new List<string>();

var activeTimer = new Stopwatch();
string csvPath = Path.Combine(AppContext.BaseDirectory, "readings.csv");
var readings = new CsvReadings(csvPath, activeTimer);

try
{
    while (true)
    {
        if (started && printTimer.ElapsedMilliseconds >= 5000)
        {
            PrintReadings(collectedReadings);
            collectedReadings.Clear();
            printTimer.Restart();
        }

        if (started && readingTimer.ElapsedMilliseconds >= 1000)
        {
            b[nodeId]++;

            var readingToSend = new Reading
            {
                id = nodeId,
                reading = readings.Current().No2,
                scalarTimestamp = scalarClock.OnSend(),
                vectorTimestamp = new Dictionary<int, int>(b)
            };

            
            await producer.ProduceAsync("Readings", new Message<Null, string>
            {
                Value = JsonSerializer.Serialize(readingToSend)
            });
            
            collectedReadings.Add(readingToSend);
            readingTimer.Restart();
        }

        var response = consumer.Consume(TimeSpan.FromMilliseconds(100));

        if (response?.Message?.Value is not string value)
        {
            continue;
        }

        if (response.Topic == "Register")
        {
            using var registrationJson = JsonDocument.Parse(value);
            int registeredId = registrationJson.RootElement.GetProperty("id").GetInt32();

            b.TryAdd(registeredId, 0);
            continue;
        }

        if (response.Topic == "Readings")
        {
            if (started)
            {
                ProcessReading(value);
            }
            else
            {
                pendingReadings.Add(value);
            }
            continue;
        }

        if (response.Topic == "Command")
        {
            using var json = JsonDocument.Parse(value);
            string? command = json.RootElement.GetProperty("type").GetString();

            if (command == "Stop")
            {
                Console.WriteLine($"Senzor {nodeId} primio stop.");

                if (collectedReadings.Count > 0)
                {
                    PrintReadings(collectedReadings);
                }
                break;
            }

            if (command == "Start" && !started)
            {
                await producer.ProduceAsync("Register", new Message<Null, string>
                {
                    Value = JsonSerializer.Serialize(new { id = nodeId })
                });

                started = true;
                
                readingTimer.Start();
                printTimer.Start();
                activeTimer.Start();

                foreach (var pendingReading in pendingReadings)
{
                    ProcessReading(pendingReading);
                }

                pendingReadings.Clear();
            }
        }
    }
}
catch(ProduceException<Null, string> exc)
{
    Console.WriteLine(exc.Message);
}
finally
{
    consumer.Close();
}


static void PrintReadings(List<Reading> readings)
{
    Console.WriteLine("\nOčitanja po skalarnoj oznaci");
    foreach (var item in readings.OrderBy(item => item.scalarTimestamp))
    {
        var sortedVector = new SortedDictionary<int, int>(item.vectorTimestamp);
        string vector = JsonSerializer.Serialize(sortedVector);

        Console.WriteLine(
            $"Senzor {item.id}, NO₂ = {item.reading}, " +
            $"skalarna = {item.scalarTimestamp}, vektorska = {vector}");
    }

    Console.WriteLine("\nOčitanja po vektorskoj oznaci");
    var sortedByVector = readings.OrderBy(reading =>
    {
        var vectorTimestamp = reading.vectorTimestamp;
        var components = vectorTimestamp.Values;

        long sum = 0;

        foreach (int component in components)
        {
            sum += component;
        }

        return sum;
    });

    foreach (var item in sortedByVector)
    {
        var sortedVector = new SortedDictionary<int, int>(item.vectorTimestamp);
        string vector = JsonSerializer.Serialize(sortedVector);

        Console.WriteLine(
            $"Senzor {item.id}, NO₂ = {item.reading}, " +
            $"skalarna = {item.scalarTimestamp}, vektorska = {vector}");
    }
}

void ProcessReading(string value)
{
    using var readingJson = JsonDocument.Parse(value);
    var message = readingJson.RootElement;

    int senderId = int.Parse(message.GetProperty("id").ToString());
    if (senderId == nodeId)
    {
        return;
    }

    double? reading = message.GetProperty("reading").Deserialize<double?>();
    long scalarTimestamp = message.GetProperty("scalarTimestamp").GetInt64();

    var vectorTimestamp = message.GetProperty("vectorTimestamp").Deserialize<Dictionary<int, int>>()!;

    scalarClock.OnReceive(scalarTimestamp);

    b.TryAdd(senderId, 0);
    foreach (var entry in vectorTimestamp)
    {
        b[entry.Key] = Math.Max(b.GetValueOrDefault(entry.Key), entry.Value);
    }

    b[nodeId]++;

    collectedReadings.Add(new Reading
    {
        id = senderId,
        reading = reading,
        scalarTimestamp = scalarTimestamp,
        vectorTimestamp = vectorTimestamp
    });

    var sortedVector = new SortedDictionary<int, int>(vectorTimestamp);
    Console.WriteLine(
        $"Senzor {nodeId} primio je NO₂ = {reading} od senzora {senderId}. " +
        $"Skalarna oznaka: {scalarTimestamp}, " +
        $"vektorska oznaka: {JsonSerializer.Serialize(sortedVector)}");
}