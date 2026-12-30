using System;
using System.IO;
using System.Net.Http;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;
using InfluxDB3.Client.Config;
using InfluxDB3.Client.Test.Utils;
using InfluxDB3.Client.Test.Utils.FlightMock;

namespace InfluxDB3.Client.Test;

public class IntermediateClientCertificateTest
{
    private const string Password = "password12";

    [TestCase(true)]
    [TestCase(false)]
    public async Task WriteWithIntermediateIssuedClientPfx(bool trustClientRoot)
    {
        var directory = Path.Combine(TestContext.CurrentContext.WorkDirectory, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(directory);
        try
        {
            using var rootKey = RSA.Create(2048);
            var rootRequest = CreateCaRequest("CN=Test Client Root", rootKey, 1);
            using var root =
                rootRequest.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(7));

            using var intermediateKey = RSA.Create(2048);
            var intermediateRequest = CreateCaRequest("CN=Test Client Intermediate", intermediateKey, 0);
            using var intermediatePublic = intermediateRequest.Create(root, DateTimeOffset.UtcNow.AddHours(-1),
                DateTimeOffset.UtcNow.AddDays(3), RandomNumberGenerator.GetBytes(16));
            using var intermediate = intermediatePublic.CopyWithPrivateKey(intermediateKey);

            using var clientKey = RSA.Create(2048);
            var clientRequest = new CertificateRequest("CN=Test Client", clientKey, HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            clientRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
            clientRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature,
                true));
            clientRequest.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
                new OidCollection { new Oid("1.3.6.1.5.5.7.3.2") }, true));
            using var clientPublic = clientRequest.Create(intermediate, DateTimeOffset.UtcNow.AddMinutes(-30),
                DateTimeOffset.UtcNow.AddDays(1), RandomNumberGenerator.GetBytes(16));
            using var clientCertificate = clientPublic.CopyWithPrivateKey(clientKey);

            var pfxPath = Path.Combine(directory, "client.pfx");
            var rootPath = Path.Combine(directory, "root.pem");
            using var rootPublic = new X509Certificate2(root.Export(X509ContentType.Cert));
            var certificates = new X509Certificate2Collection { clientCertificate, intermediatePublic, rootPublic };
            File.WriteAllBytes(pfxPath, certificates.Export(X509ContentType.Pkcs12, Password)!);
            File.WriteAllText(rootPath, root.ExportCertificatePem());

            var imported = new X509Certificate2Collection();
            imported.Import(pfxPath, Password, X509KeyStorageFlags.DefaultKeySet);
            try
            {
                Assert.That(imported.Count, Is.EqualTo(3));
                Assert.That(imported.Find(X509FindType.FindByThumbprint, intermediate.Thumbprint, false).Count,
                    Is.EqualTo(1), "PFX must contain the intermediate");
                Assert.That(
                    imported.Find(X509FindType.FindByThumbprint, clientCertificate.Thumbprint, false)[0].HasPrivateKey,
                    Is.True);
            }
            finally
            {
                foreach (var certificate in imported)
                {
                    certificate.Dispose();
                }
            }

            using var chain = new X509Chain();
            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.CustomTrustStore.Add(root);
            chain.ChainPolicy.ExtraStore.Add(intermediate);
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            Assert.That(chain.Build(clientCertificate), Is.True, "Generated client chain must be valid");
            Assert.That(chain.ChainElements.Count, Is.EqualTo(3));

            var serverRoot = TestUtils.ResolveCertificatePath("ServerCerts/rootCA.pem");
            using var server = new TestWebFactory(null, TestUtils.ResolveCertificatePath("ServerCerts/server.p12"),
                Password, trustClientRoot ? rootPath : serverRoot, true);
            using var client = new InfluxDBClient(new ClientConfig
            {
                Host = server.GetAddress(),
                Token = "my-token",
                Organization = "my-org",
                Database = "my-database",
                DisableCertificateRevocationListCheck = true,
                SslRootsFilePath = serverRoot,
                ClientCertificateFilePath = pfxPath,
                ClientCertificateFilePassword = Password
            });

            if (trustClientRoot)
            {
                await client.WriteRecordAsync("mem,tag=a field=1");
            }
            else
            {
                Assert.ThrowsAsync<HttpRequestException>(async () =>
                    await client.WriteRecordAsync("mem,tag=a field=1"));
            }
        }
        finally
        {
            Directory.Delete(directory, true);
        }
    }

    private static CertificateRequest CreateCaRequest(string subject, RSA key, int pathLength)
    {
        var request = new CertificateRequest(subject, key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, true, pathLength, true));
        request.CertificateExtensions.Add(
            new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign, true));
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
        return request;
    }
}