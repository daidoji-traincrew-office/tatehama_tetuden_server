using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using System.Collections.Concurrent;
using System.Net;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddSignalR();
builder.WebHost.ConfigureKestrel(options => { options.Listen(IPAddress.Any, 8888); });

var app = builder.Build();

app.MapHub<PhoneHub>("/phoneHub", options => {
    options.Transports = HttpTransportType.WebSockets;
});

Console.WriteLine("[SignalR交換機] 稼働開始 (ID管理強化版)...");
app.Run();

public class PhoneHub : Hub
{
    // ★CallSessionに「発信者の接続ID」を追加し、権利をロックする
    class CallSession
    {
        public string CallerNumber;       // 発信者番号
        public string CallerConnectionId; // ★重要: 発信者の固有ID (これで乗っ取りを防ぐ)

        public string TargetNumber;       // 着信者番号
        public int TotalTargets;
        public int BusyResponses;
        public HashSet<string> BusyConnectionIds = new HashSet<string>();
    }

    // 通話セッション (Key: 発信者番号)
    private static ConcurrentDictionary<string, CallSession> _activeCalls = new ConcurrentDictionary<string, CallSession>();

    // 接続ID -> 電話番号 の逆引き
    private static ConcurrentDictionary<string, string> _connectionToNumber = new ConcurrentDictionary<string, string>();

    // 電話番号 -> 接続IDリスト (グループ)
    private static ConcurrentDictionary<string, HashSet<string>> _groupMembers = new ConcurrentDictionary<string, HashSet<string>>();

    private async Task SendJson(IClientProxy client, object data)
    {
        string json = JsonSerializer.Serialize(data);
        await client.SendAsync("ReceiveMessage", json);
    }

    // --- 1. ログイン (ID管理) ---
    public async Task Login(string myNumber)
    {
        string connId = Context.ConnectionId;

        // 以前の登録があれば削除 (自局変更時の対応)
        if (_connectionToNumber.ContainsKey(connId))
        {
            string oldNumber = _connectionToNumber[connId];
            if (oldNumber != myNumber)
            {
                await Groups.RemoveFromGroupAsync(connId, oldNumber);
                if (_groupMembers.ContainsKey(oldNumber))
                {
                    lock (_groupMembers[oldNumber]) { _groupMembers[oldNumber].Remove(connId); }
                }
            }
        }

        // 新しい登録
        await Groups.AddToGroupAsync(connId, myNumber);
        _connectionToNumber[connId] = myNumber;

        _groupMembers.AddOrUpdate(myNumber,
            new HashSet<string> { connId },
            (k, v) => { lock (v) { v.Add(connId); } return v; });

        Console.WriteLine($"[ログイン] {myNumber} (ID: {connId})");
    }

    // --- 2. 発信 (所有権の確立) ---
    public async Task Call(string targetNumber, string myUdpPort)
    {
        string callerId = Context.ConnectionId;

        // ログインしていない場合は弾く
        if (!_connectionToNumber.ContainsKey(callerId)) return;

        string callerNumber = _connectionToNumber[callerId];
        string callerIp = GetRemoteIp();

        Console.WriteLine($"[発信] {callerNumber}(ID:{callerId}) -> {targetNumber}");

        // 既に自分が通話中ならリセット
        if (_activeCalls.ContainsKey(callerNumber)) _activeCalls.TryRemove(callerNumber, out _);

        if (_groupMembers.ContainsKey(targetNumber) && _groupMembers[targetNumber].Count > 0)
        {
            // セッション作成 (ここでIDを記録してロックする)
            var session = new CallSession
            {
                CallerNumber = callerNumber,
                CallerConnectionId = callerId, // ★所有者確定
                TargetNumber = targetNumber,
                TotalTargets = _groupMembers[targetNumber].Count,
                BusyResponses = 0
            };
            _activeCalls[callerNumber] = session;

            await SendJson(Clients.Group(targetNumber), new
            {
                type = "INCOMING",
                from = callerNumber,
                from_ip = callerIp,
                udp_port = myUdpPort
            });
        }
        else
        {
            await SendJson(Clients.Caller, new { type = "BUSY", from = targetNumber });
        }
    }

    // --- 3. 応答 ---
    public async Task Answer(string targetNumber, string myUdpPort)
    {
        string responderId = Context.ConnectionId;
        if (!_connectionToNumber.ContainsKey(responderId)) return;

        string responderNumber = _connectionToNumber[responderId];
        string responderIp = GetRemoteIp();

        Console.WriteLine($"[応答] {responderNumber} -> {targetNumber}");

        // セッション情報を削除 (通話成立)
        _activeCalls.TryRemove(targetNumber, out _);

        await SendJson(Clients.Group(targetNumber), new
        {
            type = "ANSWERED",
            from = responderNumber,
            from_ip = responderIp,
            udp_port = myUdpPort
        });

        // 他の端末にキャンセル通知
        await SendJson(Clients.GroupExcept(responderNumber, new[] { responderId }), new { type = "CANCEL", from = "" });
    }

    // --- 4. 切断 (乗っ取り防止) ---
    public async Task Hangup(string targetNumber)
    {
        string requesterId = Context.ConnectionId;
        string myNumber = _connectionToNumber.ContainsKey(requesterId) ? _connectionToNumber[requesterId] : "";

        // パターンA: 自分が「発信者」として通話セッションを持っている場合
        if (_activeCalls.ContainsKey(myNumber))
        {
            var session = _activeCalls[myNumber];

            // ★重要: セッション作成時のIDと、今の操作者のIDが一致するか？
            if (session.CallerConnectionId == requesterId)
            {
                _activeCalls.TryRemove(myNumber, out _);
                await SendJson(Clients.Group(targetNumber), new { type = "HANGUP", from = myNumber });
                return;
            }
            else
            {
                Console.WriteLine($"[警告] 乗っ取りの可能性: {myNumber} を名乗る別ID({requesterId})からの切断要求を拒否");
                return;
            }
        }

        // パターンB: 通話が成立した後、または着信側の操作
        // ここでは「相手のグループ」に対して切断信号を送る
        // 本来は成立後の通話ID管理も必要だが、簡易的に「名乗っている番号」を含めて送信し、クライアント側でフィルタする
        await SendJson(Clients.Group(targetNumber), new
        {
            type = "HANGUP",
            from = myNumber
        });
    }

    // --- 5. 話し中 ---
    public async Task Busy(string callerNumber)
    {
        if (_activeCalls.ContainsKey(callerNumber))
        {
            var session = _activeCalls[callerNumber];
            lock (session)
            {
                if (session.BusyConnectionIds.Add(Context.ConnectionId))
                {
                    session.BusyResponses++;
                    if (session.BusyResponses >= session.TotalTargets)
                    {
                        _activeCalls.TryRemove(callerNumber, out _);
                        _ = SendJson(Clients.Client(session.CallerConnectionId), new { type = "BUSY", from = session.TargetNumber });
                    }
                }
            }
        }
    }

    // ... (Hold, Resume は既存通りでOK) ...
    public async Task Hold(string targetNumber)
    {
        string myNumber = _connectionToNumber[Context.ConnectionId];
        await SendJson(Clients.Group(targetNumber), new { type = "HOLD_REQUEST", from = myNumber });
    }

    public async Task Resume(string targetNumber)
    {
        string myNumber = _connectionToNumber[Context.ConnectionId];
        await SendJson(Clients.Group(targetNumber), new { type = "RESUME_REQUEST", from = myNumber });
    }

    public override async Task OnDisconnectedAsync(Exception? exception)
    {
        string connId = Context.ConnectionId;
        if (_connectionToNumber.TryRemove(connId, out string number))
        {
            if (_groupMembers.ContainsKey(number))
            {
                lock (_groupMembers[number]) { _groupMembers[number].Remove(connId); }
            }

            // 自分が発信中のセッションがあれば破棄
            if (_activeCalls.ContainsKey(number))
            {
                var session = _activeCalls[number];
                if (session.CallerConnectionId == connId)
                {
                    _activeCalls.TryRemove(number, out _);
                    // 相手に通話終了を通知
                    await SendJson(Clients.Group(session.TargetNumber), new { type = "HANGUP", from = number });
                }
            }

            Console.WriteLine($"[切断] {number} (ID: {connId})");
        }
        await base.OnDisconnectedAsync(exception);
    }

    private string GetRemoteIp()
    {
        var ip = Context.GetHttpContext()?.Connection?.RemoteIpAddress;
        if (ip == null) return "127.0.0.1";
        if (ip.IsIPv4MappedToIPv6) return ip.MapToIPv4().ToString();
        if (ip.ToString() == "::1") return "127.0.0.1";
        return ip.ToString();
    }
}