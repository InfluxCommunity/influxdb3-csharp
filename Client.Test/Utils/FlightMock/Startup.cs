using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace InfluxDB3.Client.Test.Utils.FlightMock;

public class Startup
{
    public static void ConfigureServices(IServiceCollection services)
    {
        services.AddGrpc()
            .AddFlightServer<FlightServerMock>();
        services.AddSingleton(new SimpleProducer());
    }

    public static void Configure(IApplicationBuilder app, IWebHostEnvironment env)
    {
        if (env.IsDevelopment())
        {
            app.UseDeveloperExceptionPage();
        }

        app.UseRouting();

        app.UseEndpoints(endpoints =>
        {
            endpoints.MapFlightEndpoint();

            endpoints.MapGet("/",
                async context =>
                {
                    await context.Response.WriteAsync(
                        "Communication with gRPC endpoints must be made through a gRPC client. To learn how to create a client, visit: https://go.microsoft.com/fwlink/?linkid=2086909");
                });

            endpoints.MapPost("api/v2/write",
                async context => { await context.Response.WriteAsync("Ok"); });
        });
    }
}