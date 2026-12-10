using System;
using System.Diagnostics;
using System.IO;
using System.Linq;

namespace InfluxDB3.Client.Test;

[SetUpFixture]
public class CertificateSetup
{
    [OneTimeSetUp]
    public void EnsureCertificatesExist()
    {
        var outputTestData = Path.Combine(AppDomain.CurrentDomain.BaseDirectory, "TestData");
        var certificates = new[]
        {
            "ServerCerts/rootCA.pem",
            "ServerCerts/server.pem",
            "ServerCerts/server.p12",
            "ClientCerts/rootCA.pem",
            "ClientCerts/client.p12"
        };

        var directory = new DirectoryInfo(AppDomain.CurrentDomain.BaseDirectory);
        while (directory != null && !File.Exists(Path.Combine(directory.FullName, "Client.Test.csproj")))
        {
            directory = directory.Parent;
        }

        if (directory == null)
        {
            if (certificates.All(path => File.Exists(Path.Combine(outputTestData, path))))
            {
                return;
            }
            throw new InvalidOperationException("Could not locate Client.Test.csproj to generate test certificates.");
        }

        var testData = Path.Combine(directory.FullName, "TestData");

        if (certificates.Any(path => !File.Exists(Path.Combine(testData, path))))
        {
            var script = Path.Combine(testData, "generate-self-signed-cert.sh");
            var startInfo = new ProcessStartInfo("bash") { UseShellExecute = false };
            startInfo.ArgumentList.Add(script);
            startInfo.Environment["CERTS_DIR"] = testData;
            using var process = Process.Start(startInfo)
                                ?? throw new InvalidOperationException("Could not start certificate generation script.");
            process.WaitForExit();
            if (process.ExitCode != 0 || certificates.Any(path => !File.Exists(Path.Combine(testData, path))))
            {
                throw new InvalidOperationException($"Certificate generation failed (exit code {process.ExitCode}).");
            }
        }

        foreach (var certificate in certificates)
        {
            var source = Path.Combine(testData, certificate);
            var destination = Path.Combine(outputTestData, certificate);
            if (string.Equals(source, destination, StringComparison.Ordinal))
            {
                continue;
            }

            Directory.CreateDirectory(Path.GetDirectoryName(destination)!);
            File.Copy(source, destination, true);
        }
    }
}