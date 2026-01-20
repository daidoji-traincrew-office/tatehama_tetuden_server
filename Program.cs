using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Net;
using System;
using RailwayPhoneServer;
using RailwayPhoneServer.Services;

namespace RailwayPhoneServer
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            builder.Services.AddSignalR();
            builder.Services.AddGrpc();

            builder.WebHost.ConfigureKestrel(options =>
            {
                // --- 1. SignalR用 (HTTP/1.1) ---
                options.Listen(IPAddress.Any, 8888, listenOptions =>
                {
                    listenOptions.Protocols = HttpProtocols.Http1;
                });

                // --- 2. gRPC音声用 (HTTP/2) ---
                options.Listen(IPAddress.Any, 8889, listenOptions =>
                {
                    listenOptions.Protocols = HttpProtocols.Http2;
                });
            });

            var app = builder.Build();

            app.MapHub<PhoneHub>("/phoneHub", options => {
                options.Transports = HttpTransportType.WebSockets;
            });

            app.MapGrpcService<VoiceService>();

            Console.WriteLine("=============================================");
            Console.WriteLine("   館浜電鉄 鉄道電話交換装置 (SignalR + gRPC)   ");
            Console.WriteLine("=============================================");
            Console.WriteLine($"[稼働] SignalR (制御): TCP 8888");
            Console.WriteLine($"[稼働] gRPC    (音声): TCP 8889");
            Console.WriteLine($"[状態] 接続待機中...");

            app.Run();
        }
    }
}