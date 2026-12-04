using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Types;
using InfluxDB3.Client.Config;
using InfluxDB3.Client.Internal;
using InfluxDB3.Client.Query;
using InfluxDB3.Client.Test.Utils.FlightMock;
using Moq;

namespace InfluxDB3.Client.Test;

public class InfluxDBClientQueryTest : MockServerTest
{
    private InfluxDBClient _client;

    [TearDown]
    public new void TearDown()
    {
        _client?.Dispose();
    }

    [Test]
    public void AlreadyDisposed()
    {
        _client = new InfluxDBClient(MockServerUrl);
        _client.Dispose();
        var ae = Assert.ThrowsAsync<ObjectDisposedException>(async () =>
        {
            await foreach (var unused in _client.Query("SELECT 1"))
            {
            }
        });

        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Is.EqualTo($"Cannot access a disposed object.{Environment.NewLine}Object name: 'InfluxDBClient'."));
    }

    [Test]
    public void NotSpecifiedDatabase()
    {
        _client = new InfluxDBClient(MockServerUrl);
        var ae = Assert.Throws<InvalidOperationException>(() => { _client.QueryBatches("SELECT 1"); });

        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Is.EqualTo("Please specify the 'database' as a method parameter or use default configuration at 'ClientConfig.Database'."));
    }

    [Test]
    public async Task PassNamedParametersToFlightClient()
    {
        //
        // Mock the FlightSqlClient
        //
        var mockFlightSqlClient = new Mock<IFlightSqlClient>();
        mockFlightSqlClient
            .Setup(m => m.Execute(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<QueryType>(),
                It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>>(), It.IsAny<TimeSpan>()))
            .Returns(new List<RecordBatch>().ToAsyncEnumerable());

        //
        // Setup the client with the mocked FlightSqlClient
        //
        _client = new InfluxDBClient(MockServerUrl);
        _client.FlightSqlClient.Dispose();
        _client.FlightSqlClient = mockFlightSqlClient.Object;

        const string query = "select * from cpu where location = $location and core_count = $core-count and production = $production and max_frequency > $max-frequency";
        const QueryType queryType = QueryType.SQL;
        var namedParameters = new Dictionary<string, object>
        {
            { "location", "us" },
            { "core-count", 4 },
            { "production", true },
            { "max-frequency", 3.5 }
        };

        _ = await _client.QueryPoints(query, database: "my-db", queryType: queryType, namedParameters: namedParameters, timeout: TimeSpan.MaxValue)
            .ToListAsync();
        mockFlightSqlClient.Verify(m => m.Execute(query, "my-db", queryType, namedParameters, new Dictionary<string, string>(), TimeSpan.MaxValue), Times.Exactly(1));
    }

    [Test]
    public void NotSupportedQueryParameterType()
    {
        _client = new InfluxDBClient(MockServerUrl);
        var ae = Assert.ThrowsAsync<ArgumentException>(async () =>
        {
            _ = await _client
                .Query("select * from cpu where location = $location", database: "my-db",
                    queryType: QueryType.SQL, namedParameters: new Dictionary<string, object>
                    {
                        { "location", DateTime.UtcNow }
                    })
                .ToListAsync();
        });

        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message,
            Is.EqualTo(
                "The parameter 'location' has unsupported type 'System.DateTime'. The supported types are 'string', 'bool', 'int' and 'float'."));
    }

    [Test]
    public async Task PassHeadersToFlightClient()
    {
        //
        // Mock the FlightSqlClient
        //
        var mockFlightSqlClient = new Mock<IFlightSqlClient>();
        mockFlightSqlClient
            .Setup(m => m.Execute(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<QueryType>(),
                It.IsAny<Dictionary<string, object>>(), It.IsAny<Dictionary<string, string>>(), It.IsAny<TimeSpan?>()))
            .Returns(new List<RecordBatch>().ToAsyncEnumerable());

        //
        // Setup the client with the mocked FlightSqlClient
        //
        _client = new InfluxDBClient(MockServerUrl);
        _client.FlightSqlClient.Dispose();
        _client.FlightSqlClient = mockFlightSqlClient.Object;

        const string query = "select * from cpu";
        const QueryType queryType = QueryType.SQL;

        var headers = new Dictionary<string, string>{
        {
            "X-Tracing-Id", "123"
        }};
        _ = await _client.QueryPoints(query, database: "my-db", queryType: queryType, headers: headers)
            .ToListAsync();
        mockFlightSqlClient.Verify(m => m.Execute(query, "my-db", queryType, new Dictionary<string, object>(), headers, null), Times.Exactly(1));
    }

    [Test]
    public async Task QueryPointSuccessWithNullField()
    {
        var stringField = new Field("measurement", StringType.Default, true);
        var stringArray = new StringArray.Builder().Append("host").Append("host").Build();

        var stringField1 = new Field("stringField1", StringType.Default, true);
        var stringArray1 = new StringArray.Builder().AppendNull().Append("normal string").Build();

        var schema = new Schema(new[] { stringField, stringField1 }, null);
        var recordBatch = new RecordBatch(schema, new[] { stringArray, stringArray1 }, 2);

        using var testWebFactory = new TestWebFactory(new SimpleProducer
        {
            Schema = schema,
            RecordBatches = new List<RecordBatch> { recordBatch }
        }, null, null, null, false);
        using var client = new InfluxDBClient(new ClientConfig
        {
            Host = testWebFactory.GetAddress(),
            Token = "token",
            Database = "bucket0",
        });

        var points = await client.QueryPoints("Select * from table").ToListAsync();
        Assert.That(points, Has.Count.EqualTo(2));

        using (Assert.EnterMultipleScope())
        {
            Assert.That(points[0].GetMeasurement(), Is.EqualTo("host"));
            Assert.That(points[0].GetField("stringField1"), Is.Null);

            Assert.That(points[1].GetMeasurement(), Is.EqualTo("host"));
            Assert.That(points[1].GetField("stringField1"), Is.EqualTo("normal string"));
        }
    }

    [Test]
    public async Task QuerySuccessWithNullField()
    {
        var stringField = new Field("measurement", StringType.Default, true);
        var stringArray = new StringArray.Builder().Append("host").Append("host").Build();

        var stringField1 = new Field("stringField1", StringType.Default, true);
        var stringArray1 = new StringArray.Builder().AppendNull().Append("normal string").Build();

        var schema = new Schema(new[] { stringField, stringField1 }, null);
        var recordBatch = new RecordBatch(schema, new[] { stringArray, stringArray1 }, 2);

        using var testWebFactory = new TestWebFactory(new SimpleProducer
        {
            Schema = schema,
            RecordBatches = new List<RecordBatch> { recordBatch }
        }, null, null, null, false);
        using var client = new InfluxDBClient(new ClientConfig
        {
            Host = testWebFactory.GetAddress(),
            Token = "token",
            Database = "bucket0",
        });

        var results = await client.Query("Select * from table").ToListAsync();
        Assert.That(results, Has.Count.EqualTo(2));

        using (Assert.EnterMultipleScope())
        {
            Assert.That(results[0][0], Is.EqualTo("host"));
            Assert.That(results[0][1], Is.Null);

            Assert.That(results[1][0], Is.EqualTo("host"));
            Assert.That(results[1][1], Is.EqualTo("normal string"));
        }
    }
}