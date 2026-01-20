using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Net;
using System;

namespace RailwayPhoneServer
{
    public class Program
    {
        public static void Main(string[] args)
        {
            // Webアプリケーションビルダーの作成
            var builder = WebApplication.CreateBuilder(args);

            // SignalRサービスの追加
            builder.Services.AddSignalR();

            // Kestrelサーバーの設定 (ポート8888で待受)
            builder.WebHost.ConfigureKestrel(options =>
            {
                // IPv4の全インターフェース (0.0.0.0) でリッスン
                options.Listen(IPAddress.Any, 8888);
            });

            var app = builder.Build();

            // SignalR Hubのエンドポイントマッピング
            app.MapHub<PhoneHub>("/phoneHub", options => {
                // WebSocketを強制使用 (HTTPポーリングによる遅延を排除)
                options.Transports = HttpTransportType.WebSockets;
            });

            Console.WriteLine("=============================================");
            Console.WriteLine("   館浜電鉄 鉄道電話交換装置 (SignalR Server)   ");
            Console.WriteLine("=============================================");
            Console.WriteLine($"[稼働開始] ポート: 8888 / プロトコル: WebSocket");
            Console.WriteLine($"[状態] クライアントからの接続を待機中...");

            app.Run();
        }
    }
}