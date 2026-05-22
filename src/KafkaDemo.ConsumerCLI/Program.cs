// See https://aka.ms/new-console-template for more information
using Confluent.Kafka;

Console.WriteLine("==== Kafka Demo Consumer ======");


const string TopicName = "purchases";

var config = new ConsumerConfig
{
    BootstrapServers = "localhost:29092,localhost:29093,localhost:29094",
    SaslUsername = "local",
    SaslPassword = "ZETVJENWRjaECDUEExP_eg",

    SecurityProtocol = SecurityProtocol.Plaintext,
    GroupId = "kafka-demo",
    AutoOffsetReset = AutoOffsetReset.Earliest
};


CancellationTokenSource cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

using (var consumer = new ConsumerBuilder<string, string>(config).Build())
{
    consumer.Subscribe(TopicName);
    try
    {
        while (true)
        {
            var cr = consumer.Consume(cts.Token);
            Console.WriteLine($"[INF] Consumed event from topic '{TopicName}': key = {cr.Message.Key,-10}, value = {cr.Message.Value}");
        }

    }
    catch (OperationCanceledException e)
    {
        //Was press Ctrl-C

    }
    finally
    {
        consumer.Close();
    }
}