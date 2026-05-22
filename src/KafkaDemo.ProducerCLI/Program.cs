// See https://aka.ms/new-console-template for more information
using Confluent.Kafka;

Console.WriteLine("==== Kafka Demo Producer ======");


const string TopicName = "purchases";

var config = new ProducerConfig
{
    BootstrapServers = "localhost:29092,localhost:29093,localhost:29094",
    SaslUsername = "local",
    SaslPassword = "ZETVJENWRjaECDUEExP_eg",

    SecurityProtocol = SecurityProtocol.Plaintext,
    Acks = Acks.All
};

string[] users = { "eabara", "jsmith", "sgarcia", "jbernard", "htanaka", "awalther" };
string[] items = { "book", "alarm clock", "t-shirts", "gift card", "batteries" };

using (var producer = new ProducerBuilder<string, string>(config).Build())
{
    var numProduced = 0;
    Random rnd = new Random();
    const int numMessages = 10;
    for (int i = 0; i < numMessages; ++i)
    {
        var user = users[rnd.Next(users.Length)];
        var item = items[rnd.Next(items.Length)];

        producer.Produce(TopicName, new Message<string, string> { Key = user, Value = item },
            (deliveryReport) =>
            {
                if (deliveryReport.Error.Code != ErrorCode.NoError)
                {
                    Console.WriteLine($"Failed to deliver message: {deliveryReport.Error.Reason}");
                }
                else
                {
                    Console.WriteLine($"Produced event to topic {TopicName}: key = {user,-10} value = {item}");
                    numProduced += 1;
                }
            });
        
       await Task.Delay(2000);
    }

    producer.Flush(TimeSpan.FromSeconds(10));
    Console.WriteLine($"{numProduced} messages were produced to topic {TopicName}");
}
