using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Security.Cryptography;
using System.Text;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Types;
using Grpc.Core;
using InfluxDB3.Client.Config;
using InfluxDB3.Client.Test.Utils;
using InfluxDB3.Client.Test.Utils.FlightMock;
using WireMock.RequestBuilders;
using WireMock.ResponseBuilders;

namespace InfluxDB3.Client.Test;

// Please run generate-self-signed-cert.sh script before run these TLS/mTLS tests.
public class InfluxDBClientHttpsTest : MockHttpsServerTest
{
    private InfluxDBClient _client;

    [TearDown]
    public new void TearDown()
    {
        _client?.Dispose();
    }

    [Test]
    public Task NonExistingCertificateFile()
    {
        var ae = Assert.ThrowsAsync<ArgumentException>(() =>
        {
            _client = new InfluxDBClient(new ClientConfig
            {
                Host = MockHttpsServerUrl,
                Token = "my-token",
                Organization = "my-org",
                Database = "my-database",
                DisableServerCertificateValidation = false,
                DisableCertificateRevocationListCheck = true,
                SslRootsFilePath = "./not-existing.pem"
            });
            return null;
        });

        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Does.Match("Certificate file '.*' not found"));
        return Task.CompletedTask;
    }

    [Test]
    public Task EmptyCertificateFile()
    {
        var ae = Assert.ThrowsAsync<ArgumentException>(() =>
        {
            _client = new InfluxDBClient(new ClientConfig
            {
                Host = MockHttpsServerUrl,
                Token = "my-token",
                Organization = "my-org",
                Database = "my-database",
                DisableServerCertificateValidation = false,
                DisableCertificateRevocationListCheck = true,
                SslRootsFilePath = "./TestData/OtherCerts/empty.pem"
            });
            return null;
        });

        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Does.Match("Certificate file '.*' is empty"));
        return Task.CompletedTask;
    }

    [Test]
    public Task InvalidCertificateFile()
    {
        try
        {
            _client = new InfluxDBClient(new ClientConfig
            {
                Host = MockHttpsServerUrl,
                Token = "my-token",
                Organization = "my-org",
                Database = "my-database",
                DisableServerCertificateValidation = false,
                DisableCertificateRevocationListCheck = true,
                SslRootsFilePath = "./TestData/OtherCerts/invalid.pem"
            });
        }
        catch (Exception e)
        {
            Assert.That(e, Is.Not.Null);
            Assert.That(e.Message, Does.Match("Failed to import custom certificates"));
        }

        return Task.CompletedTask;
    }

    [Test]
    public async Task WriteWithValidSslRootCertificate()
    {
        _client = new InfluxDBClient(new ClientConfig
        {
            Host = MockHttpsServerUrl,
            Token = "my-token",
            Organization = "my-org",
            Database = "my-database",
            DisableServerCertificateValidation = false,
            DisableCertificateRevocationListCheck = true,
            SslRootsFilePath = "./TestData/ServerCerts/rootCA.pem"
        });

        await WriteData();

        var requests = MockHttpsServer.LogEntries.ToList();
        Assert.That(requests[0].RequestMessage.BodyData?.BodyAsString, Is.EqualTo("mem,tag=a field=1"));
    }

    [Test]
    public async Task WriteWithDisabledCertificates()
    {
        _client = new InfluxDBClient(new ClientConfig
        {
            Host = MockHttpsServerUrl,
            Token = "my-token",
            Organization = "my-org",
            Database = "my-database",
            DisableServerCertificateValidation = true,
        });

        await WriteData();

        var requests = MockHttpsServer.LogEntries.ToList();
        Assert.That(requests[0].RequestMessage.BodyData?.BodyAsString, Is.EqualTo("mem,tag=a field=1"));
    }

    [Test]
    public Task WriteWithOtherSslRootCertificate()
    {
        _client = new InfluxDBClient(new ClientConfig
        {
            Host = MockHttpsServerUrl,
            Token = "my-token",
            Organization = "my-org",
            Database = "my-database",
            DisableServerCertificateValidation = false,
            DisableCertificateRevocationListCheck = true,
            SslRootsFilePath = "./TestData/OtherCerts/otherCA.pem"
        });

        var ae = Assert.ThrowsAsync<HttpRequestException>(async () =>
        {
            await _client.WriteRecordAsync("mem,tag=a field=1");
        });

        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Does.Contain("The SSL connection could not be established"));
        Assert.That(ae.InnerException?.Message,
            Does.Contain("The remote certificate was rejected by the provided RemoteCertificateValidationCallback"));
        return Task.CompletedTask;
    }

    [Test]
    public Task QueryWithValidSslRootCertificate()
    {
        _client = new InfluxDBClient(new ClientConfig
        {
            Host = MockHttpsServerUrl,
            Token = "my-token",
            Organization = "my-org",
            Database = "my-database",
            DisableServerCertificateValidation = false,
            DisableCertificateRevocationListCheck = true,
            SslRootsFilePath = "./TestData/ServerCerts/rootCA.pem"
        });

        var ae = Assert.ThrowsAsync<RpcException>(async () => { await QueryData(); });

        // Verify: server successfully sent back the configured 404 status 
        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Does.Contain("Bad gRPC response. HTTP status code: 404"));

        // Verify: the request reached the server
        var requests = MockHttpsServer.LogEntries.ToList();

        var requestMessageBodyAsBytes = requests[0].RequestMessage?.BodyAsBytes;
        if (requestMessageBodyAsBytes == null) return Task.CompletedTask;
        var responseString = Encoding.UTF8.GetString(requestMessageBodyAsBytes);
        Assert.That(responseString, Does.Contain("SELECT 1"));

        return Task.CompletedTask;
    }

    [Test]
    public Task QueryWithDisabledCertificates()
    {
        _client = new InfluxDBClient(new ClientConfig
        {
            Host = MockHttpsServerUrl,
            Token = "my-token",
            Organization = "my-org",
            Database = "my-database",
            DisableServerCertificateValidation = true,
        });

        var ae = Assert.ThrowsAsync<RpcException>(async () => { await QueryData(); });

        // Verify: server successfully sent back the configured 404 status 
        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Does.Contain("Bad gRPC response. HTTP status code: 404"));

        // Verify: the request reached the server
        var requests = MockHttpsServer.LogEntries.ToList();

        var requestMessageBodyAsBytes = requests[0].RequestMessage?.BodyAsBytes;
        if (requestMessageBodyAsBytes == null) return Task.CompletedTask;
        var responseString = Encoding.UTF8.GetString(requestMessageBodyAsBytes);
        Assert.That(responseString, Does.Contain("SELECT 1"));
        return Task.CompletedTask;
    }

    [Test]
    public Task QueryWithOtherSslRootCertificate()
    {
        _client = new InfluxDBClient(new ClientConfig
        {
            Host = MockHttpsServerUrl,
            Token = "my-token",
            Organization = "my-org",
            Database = "my-database",
            DisableServerCertificateValidation = false,
            DisableCertificateRevocationListCheck = true,
            SslRootsFilePath = "./TestData/OtherCerts/otherCA.pem"
        });

        var ae = Assert.ThrowsAsync<RpcException>(async () => { await QueryData(); });

        // Verify: the SSL connection was not established 
        Assert.That(ae, Is.Not.Null);
        Assert.That(ae.Message, Does.Contain("The SSL connection could not be established"));

        // Verify: the request did not reach the server
        var requests = MockHttpsServer.LogEntries.ToList();
        Assert.That(requests, Is.Empty);
        return Task.CompletedTask;
    }

    private static readonly string ServerRootCaPath = TestUtils.ResolveCertificatePath("ServerCerts/rootCA.pem");
    private static readonly string ServerCertificatePath = TestUtils.ResolveCertificatePath("ServerCerts/server.p12");

    private static readonly string ClientRootCaPath = TestUtils.ResolveCertificatePath("ClientCerts/rootCA.pem");
    private static readonly string ClientCertificatePath = TestUtils.ResolveCertificatePath("ClientCerts/client.p12");

    private const string Password = "password12";

    private record TlsTest(
        string Name,
        string? ClientCertPath,
        string? ClientCertPassword,
        string ServerRootCaPath,
        bool IsMtls,
        bool ExpectSuccess
    );

    private static List<TlsTest> TlsCases() => new()
    {
        new TlsTest(
            "Tls success with correct server ca root",
            null,
            null,
            ServerRootCaPath,
            false,
            true
        ),
        new TlsTest(
            "Tls fail with incorrect server ca root",
            null,
            null,
            ClientRootCaPath,
            false,
            false
        ),
        new TlsTest(
            "Tls fail with null server ca root",
            null,
            null,
            null,
            false,
            false
        ),
        new TlsTest(
            "mtls success with correct client certificate .p12 file",
            ClientCertificatePath,
            Password,
            ServerRootCaPath,
            true,
            true
        ),
        new TlsTest(
            "mtls fail with incorrect client certificate .p12 file",
            ServerCertificatePath,
            Password,
            ServerRootCaPath,
            true,
            false
        ),
        new TlsTest(
            "mtls fail with incorrect password for client certificate file",
            ClientCertificatePath,
            "wrong password",
            ServerRootCaPath,
            true,
            false
        ),
        new TlsTest(
            "mtls fail with null client certificate",
            null,
            null,
            ServerRootCaPath,
            true,
            false
        )
    };

    private TestWebFactory CreateSecureServer(
        string serverCertPath,
        string serverCertPassword,
        string clientRootCaPath,
        bool isMtls
    )
    {
        var stringField = new Field("measurement", StringType.Default, true);
        var stringArray = new StringArray.Builder().Append("host").Append("host").Build();
        var stringField1 = new Field("stringField1", StringType.Default, true);
        var stringArray1 = new StringArray.Builder().AppendNull().Append("normal string").Build();
        var schema = new Schema(new[] { stringField, stringField1 }, null);
        var recordBatch = new RecordBatch(schema, new[] { stringArray, stringArray1 }, 2);
        return new TestWebFactory(new SimpleProducer
        {
            Schema = schema,
            RecordBatches = new List<RecordBatch> { recordBatch }
        }, serverCertPath, serverCertPassword, clientRootCaPath, isMtls);
    }

    [Test]
    public async Task WriteWithSecureServer()
    {
        foreach (var tlsCase in TlsCases())
        {
            using var testWebFactory = CreateSecureServer(
                ServerCertificatePath,
                Password,
                ClientRootCaPath,
                tlsCase.IsMtls
            );

            var clientConfig = new ClientConfig
            {
                Host = testWebFactory.GetAddress(),
                Token = "my-token",
                Organization = "my-org",
                Database = "my-database",
                DisableServerCertificateValidation = false,
                DisableCertificateRevocationListCheck = true,
                SslRootsFilePath = tlsCase.ServerRootCaPath,
                ClientCertificateFilePath = tlsCase.ClientCertPath,
                ClientCertificateFilePassword = tlsCase.ClientCertPassword,
            };
            if (tlsCase.ExpectSuccess)
            {
                try
                {
                    _client = new InfluxDBClient(clientConfig);
                    await _client.WriteRecordAsync("mem,tag=a field=1");
                }
                catch (Exception e)
                {
                    Assert.Fail("Unexpected exception: " + e.Message);
                }
            }
            else
            {
                try
                {
                    _client = new InfluxDBClient(clientConfig);
                    await _client.WriteRecordAsync("mem,tag=a field=1");
                    Assert.Fail($"Expected TLS failure: {tlsCase.Name}");
                }
                catch (HttpRequestException e)
                {
                    Assert.That(e.Message, Contains.Substring("An error occurred while sending the request.").IgnoreCase
                        .Or.Contains("ssl").IgnoreCase);
                }
                catch (CryptographicException e)
                {
                    Assert.That(e.Message.ToLowerInvariant(), Contains.Substring("password"));
                }
                catch (Exception e)
                {
                    Assert.Fail("Unexpected exception: " + e.Message);
                }
            }
        }
    }

    [Test]
    public async Task QueryWithSecureServer()
    {
        foreach (var tlsCase in TlsCases())
        {
            using var testWebFactory = CreateSecureServer(
                ServerCertificatePath,
                Password,
                ClientRootCaPath,
                tlsCase.IsMtls
            );

            var clientConfig = new ClientConfig
            {
                Host = testWebFactory.GetAddress(),
                Token = "my-token",
                Organization = "my-org",
                Database = "my-database",
                DisableServerCertificateValidation = false,
                DisableCertificateRevocationListCheck = true,
                SslRootsFilePath = tlsCase.ServerRootCaPath,
                ClientCertificateFilePath = tlsCase.ClientCertPath,
                ClientCertificateFilePassword = tlsCase.ClientCertPassword,
            };
            if (tlsCase.ExpectSuccess)
            {
                _client = new InfluxDBClient(clientConfig);
                var points = await _client.QueryPoints("Select * from table").ToListAsync();
                Assert.That(points, Has.Count.EqualTo(2));
            }
            else
            {
                try
                {
                    _client = new InfluxDBClient(clientConfig);
                    await _client.Query("Select * from table").ToListAsync();
                    Assert.Fail($"Expected TLS failure: {tlsCase.Name}");
                }
                catch (RpcException e)
                {
                    Assert.That(e.Message, Contains.Substring("ssl").IgnoreCase
                        .Or.Contains("connection could not be established").IgnoreCase);
                }
                catch (CryptographicException e)
                {
                    Assert.That(e.Message.ToLowerInvariant(), Contains.Substring("password"));
                }
            }
        }
    }

    private async Task WriteData()
    {
        MockHttpsServer
            .Given(Request.Create().WithPath("/api/v2/write").UsingPost())
            .RespondWith(Response.Create().WithStatusCode(204));

        await _client.WriteRecordAsync("mem,tag=a field=1");
    }


    private async Task QueryData()
    {
        // Setup mock server: return 404 for simplicity, so we don't have to implement a valid response.
        MockHttpsServer
            .Given(Request.Create().WithPath("/arrow.flight.protocol.FlightService/DoGet").UsingPost())
            .RespondWith(Response.Create()
                .WithStatusCode(404)
            );

        // Query data.
        var query = "SELECT 1";
        await _client.Query(query).ToListAsync();
    }
}