using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

namespace RailwayPhoneServer
{
    class Program
    {
        const int PORT = 8888;

        static ConcurrentDictionary<string, List<ClientHandler>> _phoneBook
            = new ConcurrentDictionary<string, List<ClientHandler>>();

        static ConcurrentDictionary<string, CallSession> _activeCalls
            = new ConcurrentDictionary<string, CallSession>();

        class CallSession
        {
            public string TargetNumber;   // ★追加: 誰宛の電話だったか
            public int TotalTargets;
            public int BusyResponses;
            public HashSet<string> BusyConnectionIds = new HashSet<string>();
        }

        static void Main(string[] args)
        {
            TcpListener server = new TcpListener(IPAddress.Any, PORT);
            server.Start();
            Console.WriteLine($"[交換機] 稼働開始 port:{PORT}...");

            while (true)
            {
                TcpClient client = server.AcceptTcpClient();
                var handler = new ClientHandler(client);
                new Thread(handler.Run).Start();
            }
        }

        public class ClientHandler
        {
            private TcpClient _client;
            private NetworkStream _stream;
            public string PhoneNumber { get; private set; } = string.Empty;
            public string RemoteIP { get; private set; } = string.Empty;
            public string ConnectionId { get; private set; }

            public ClientHandler(TcpClient client)
            {
                _client = client;
                ConnectionId = Guid.NewGuid().ToString();
                if (client.Client.RemoteEndPoint is IPEndPoint endPoint)
                {
                    RemoteIP = endPoint.Address.ToString();
                    if (RemoteIP == "::1") RemoteIP = "127.0.0.1";
                }
            }

            public void Run()
            {
                _stream = _client.GetStream();
                byte[] buffer = new byte[4096];
                try
                {
                    while (true)
                    {
                        int bytesRead = _stream.Read(buffer, 0, buffer.Length);
                        if (bytesRead == 0) break;

                        string json = Encoding.UTF8.GetString(buffer, 0, bytesRead);
                        ProcessMessage(json);
                    }
                }
                catch { }
                finally { Cleanup(); }
            }

            private void ProcessMessage(string json)
            {
                try
                {
                    var data = JsonSerializer.Deserialize<Dictionary<string, string>>(json);
                    if (data == null || !data.ContainsKey("type")) return;

                    string type = data["type"];
                    Console.WriteLine($"[受信] {PhoneNumber}({RemoteIP}): {type}");

                    switch (type)
                    {
                        case "LOGIN":
                            if (!string.IsNullOrEmpty(PhoneNumber)) Unregister();
                            HandleLogin(data["number"]);
                            break;

                        case "CALL":
                            HandleCall(data["target"], data.ContainsKey("udp_port") ? data["udp_port"] : "0");
                            break;

                        case "BUSY":
                            // target は「発信者の番号」が入ってくる
                            HandleBusyAggregation(data["target"]);
                            break;

                        case "ANSWER":
                            ClearCallSession(data["target"]);
                            HandleForward(data["target"], "ANSWERED", data.ContainsKey("udp_port") ? data["udp_port"] : "0");
                            NotifyGroupMembers(this.PhoneNumber, "CANCEL", excludeSelf: true);
                            break;

                        case "HANGUP":
                            ClearCallSession(this.PhoneNumber);
                            HandleForward(data["target"], "HANGUP", "0");
                            break;

                        case "HOLD":
                            HandleForward(data["target"], "HOLD_REQUEST", "0");
                            break;

                        case "RESUME":
                            HandleForward(data["target"], "RESUME_REQUEST", "0");
                            break;
                    }
                }
                catch (Exception ex) { Console.WriteLine($"エラー: {ex.Message}"); }
            }

            private void HandleLogin(string number)
            {
                this.PhoneNumber = number;
                _phoneBook.AddOrUpdate(number,
                    new List<ClientHandler> { this },
                    (key, list) => { lock (list) { list.Add(this); } return list; });
                Console.WriteLine($"[ログイン] {number} (現在: {_phoneBook[number].Count}台)");
            }

            private void HandleCall(string targetNumber, string myUdpPort)
            {
                if (_phoneBook.ContainsKey(targetNumber))
                {
                    var targets = _phoneBook[targetNumber];

                    // ★修正: Sessionにターゲット番号を記録
                    var session = new CallSession
                    {
                        TargetNumber = targetNumber,
                        TotalTargets = targets.Count,
                        BusyResponses = 0
                    };
                    _activeCalls[this.PhoneNumber] = session;

                    foreach (var target in targets)
                    {
                        target.SendMessage(new
                        {
                            type = "INCOMING",
                            from = this.PhoneNumber,
                            from_ip = this.RemoteIP,
                            udp_port = myUdpPort
                        });
                    }
                }
                else
                {
                    // 相手がいない場合は即BUSY
                    // ★ここも修正: fromを付けて返す
                    SendMessage(new { type = "BUSY", from = targetNumber });
                }
            }

            private void HandleBusyAggregation(string callerNumber)
            {
                if (_activeCalls.ContainsKey(callerNumber))
                {
                    var session = _activeCalls[callerNumber];
                    lock (session)
                    {
                        if (session.BusyConnectionIds.Add(this.ConnectionId))
                        {
                            session.BusyResponses++;
                            Console.WriteLine($"[集計] {callerNumber} へのBUSY: {session.BusyResponses}/{session.TotalTargets}");

                            if (session.BusyResponses >= session.TotalTargets)
                            {
                                _activeCalls.TryRemove(callerNumber, out _);
                                if (_phoneBook.ContainsKey(callerNumber))
                                {
                                    foreach (var caller in _phoneBook[callerNumber])
                                    {
                                        // ★修正: 誰が話し中なのか(from)を付与して送る
                                        caller.SendMessage(new
                                        {
                                            type = "BUSY",
                                            from = session.TargetNumber
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
            }

            private void ClearCallSession(string callerNumber)
            {
                if (_activeCalls.ContainsKey(callerNumber))
                {
                    _activeCalls.TryRemove(callerNumber, out _);
                }
            }

            private void HandleForward(string targetNumber, string messageType, string myUdpPort)
            {
                if (_phoneBook.ContainsKey(targetNumber))
                {
                    foreach (var target in _phoneBook[targetNumber])
                    {
                        target.SendMessage(new
                        {
                            type = messageType,
                            from = this.PhoneNumber,
                            from_ip = this.RemoteIP,
                            udp_port = myUdpPort
                        });
                    }
                }
            }

            private void NotifyGroupMembers(string number, string messageType, bool excludeSelf)
            {
                if (_phoneBook.ContainsKey(number))
                {
                    var members = _phoneBook[number];
                    foreach (var member in members)
                    {
                        if (excludeSelf && member.ConnectionId == this.ConnectionId) continue;
                        member.SendMessage(new { type = messageType });
                    }
                }
            }

            private void Unregister()
            {
                if (!string.IsNullOrEmpty(PhoneNumber) && _phoneBook.ContainsKey(PhoneNumber))
                {
                    var list = _phoneBook[PhoneNumber];
                    lock (list)
                    {
                        list.Remove(this);
                        Console.WriteLine($"[変更/削除] {PhoneNumber} から端末が削除されました。");
                        if (list.Count == 0) _phoneBook.TryRemove(PhoneNumber, out _);
                    }
                }
            }

            public void SendMessage(object obj)
            {
                if (_client == null || !_client.Connected) return;
                try
                {
                    string json = JsonSerializer.Serialize(obj);
                    byte[] bytes = Encoding.UTF8.GetBytes(json);
                    _stream.Write(bytes, 0, bytes.Length);
                }
                catch { }
            }

            private void Cleanup()
            {
                Unregister();
                Console.WriteLine($"[切断] {RemoteIP}");
                _client.Close();
            }
        }
    }
}