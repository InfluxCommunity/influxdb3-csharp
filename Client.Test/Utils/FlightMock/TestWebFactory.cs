using System;
using System.Linq;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace InfluxDB3.Client.Test.Utils.FlightMock;

public class TestWebFactory : IDisposable
{
    private readonly IHost _host;
    private readonly int _port;
    private readonly Uri _uri;

    public TestWebFactory(
        SimpleProducer? simpleProducer,
        string serverPfxCert,
        string serverPfxCertPassword,
        string clientRootCaPath,
        bool isMtls
    )
    {
        _host = WebHostBuilder(simpleProducer, serverPfxCert, serverPfxCertPassword, clientRootCaPath, isMtls)
            .Build(); //Create the server
        _host.Start();
        var addressInfo = _host.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>();
        if (addressInfo == null)
        {
            throw new Exception("No address info could be found for configured server");
        }

        var address = addressInfo.Addresses.First();
        var addressUri = new Uri(address);
        _uri = addressUri;
        _port = addressUri.Port;
        AppContext.SetSwitch(
            "System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);
    }

    private static IHostBuilder WebHostBuilder(
        SimpleProducer? simpleProducer,
        string serverPfxCert,
        string serverPfxCertPassword,
        string clientRootCaPath,
        bool isMtls
    )
    {
        return Host.CreateDefaultBuilder()
            .ConfigureWebHostDefaults(webBuilder =>
            {
                webBuilder
                    .ConfigureKestrel(c =>
                    {
                        if (serverPfxCert != null)
                        {
                            c.Listen(IPAddress.Loopback, 0, l =>
                            {
                                l.Protocols = HttpProtocols.Http1AndHttp2;
                                l.UseHttps(httpsOptions =>
                                {
                                    httpsOptions.ServerCertificate =
                                        new X509Certificate2(serverPfxCert, serverPfxCertPassword);
                                    if (isMtls)
                                    {
                                        httpsOptions.ClientCertificateMode = ClientCertificateMode.RequireCertificate;
                                        httpsOptions.ClientCertificateValidation = (certificate, chain, _) =>
                                            ValidateClientCertificate(certificate, chain, clientRootCaPath);
                                    }
                                });
                            });
                        }
                        else
                        {
                            c.ListenAnyIP(0, l => l.Protocols = HttpProtocols.Http2);
                        }
                    })
                    .UseStartup<Startup>();
                if (simpleProducer != null)
                {
                    webBuilder.ConfigureServices(services => { services.AddSingleton(simpleProducer); });
                }

                ;
            });
    }

    // Validate the root ca
    internal static bool ValidateClientCertificate(X509Certificate2 certificate, X509Chain presentedChain,
        string clientRootCaPath)
    {
        if (certificate == null)
        {
            return false;
        }

        using var root = new X509Certificate2(clientRootCaPath);
        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(root);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.2"));
        if (presentedChain != null)
        {
            foreach (var element in presentedChain.ChainElements)
            {
                chain.ChainPolicy.ExtraStore.Add(element.Certificate);
            }
        }

        return chain.Build(certificate);
    }

    public string GetAddress()
    {
        return $"{_uri.Scheme}://127.0.0.1:{_port}";
    }

    private void Stop()
    {
        _host.StopAsync().Wait();
    }

    public void Dispose()
    {
        Stop();
    }
}