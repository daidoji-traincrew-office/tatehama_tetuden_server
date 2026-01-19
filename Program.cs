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

        // 電話番号ごとの接続リスト
        static ConcurrentDictionary<string, List<ClientHandler>> _phoneBook
            = new ConcurrentDictionary<string, List<ClientHandler>>();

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
            public string RemoteIP { get; private set; } = string.Empty; // クライアントのIP

            public ClientHandler(TcpClient client)
            {
                _client = client;
                // 接続元のIPアドレスを取得しておく
                if (client.Client.RemoteEndPoint is IPEndPoint endPoint)
                {
                    RemoteIP = endPoint.Address.ToString();
                    // ローカルテスト用: IPv6のlocalhostが来たらIPv4に直す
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

                        // 受信データを処理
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
                    // JSONを辞書として読み込む
                    var data = JsonSerializer.Deserialize<Dictionary<string, string>>(json);
                    if (data == null || !data.ContainsKey("type")) return;

                    string type = data["type"];
                    Console.WriteLine($"[受信] {PhoneNumber}({RemoteIP}): {type}");

                    switch (type)
                    {
                        case "LOGIN":
                            if (!string.IsNullOrEmpty(PhoneNumber)) Cleanup();
                            HandleLogin(data["number"]);
                            break;

                        case "CALL":
                            // 発信: 相手に自分のポート番号を伝える
                            // data["udp_port"] に自分の音声ポートが入っている
                            HandleCall(data["target"], data.ContainsKey("udp_port") ? data["udp_port"] : "0");
                            break;

                        case "ANSWER":
                            // 応答: 相手に自分のポート番号を伝える
                            HandleForward(data["target"], "ANSWERED", data.ContainsKey("udp_port") ? data["udp_port"] : "0");
                            break;

                        case "HANGUP":
                            HandleForward(data["target"], "HANGUP", "0");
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
                    foreach (var target in targets)
                    {
                        // 相手(target)に対して、「誰から(from)」「どこのIP(from_ip)」「どのポート(udp_port)」かを送る
                        target.SendMessage(new
                        {
                            type = "INCOMING",
                            from = this.PhoneNumber,
                            from_ip = this.RemoteIP, // サーバーが見た発信者のIPを付与
                            udp_port = myUdpPort     // 発信者の音声ポート
                        });
                    }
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
                            from_ip = this.RemoteIP, // 応答者のIP
                            udp_port = myUdpPort     // 応答者の音声ポート
                        });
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
                if (!string.IsNullOrEmpty(PhoneNumber) && _phoneBook.ContainsKey(PhoneNumber))
                {
                    var list = _phoneBook[PhoneNumber];
                    lock (list) { list.Remove(this); }
                    if (list.Count == 0) _phoneBook.TryRemove(PhoneNumber, out _);
                    Console.WriteLine($"[切断] {PhoneNumber}");
                }
                _client.Close();
            }
        }
    }
}