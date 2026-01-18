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

            public ClientHandler(TcpClient client) { _client = client; }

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
                    Console.WriteLine($"[受信] {PhoneNumber}: {type}");

                    switch (type)
                    {
                        case "LOGIN":
                            // ★修正: 場所変更に対応するため、古い登録があれば消す
                            if (!string.IsNullOrEmpty(PhoneNumber)) Cleanup();
                            HandleLogin(data["number"]);
                            break;

                        case "CALL": // 発信
                            HandleCall(data["target"]);
                            break;

                        case "ANSWER": // 応答
                            HandleForward(data["target"], "ANSWERED");
                            break;

                        case "HANGUP": // 切断
                            HandleForward(data["target"], "HANGUP");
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

            // 相手を探して「着信(INCOMING)」を送る
            private void HandleCall(string targetNumber)
            {
                if (_phoneBook.ContainsKey(targetNumber))
                {
                    var targets = _phoneBook[targetNumber];
                    // 相手全員に着信を送る
                    foreach (var target in targets)
                    {
                        target.SendMessage(new { type = "INCOMING", from = this.PhoneNumber });
                    }
                }
            }

            // 特定の相手に信号を転送する (応答や切断)
            private void HandleForward(string targetNumber, string messageType)
            {
                if (_phoneBook.ContainsKey(targetNumber))
                {
                    foreach (var target in _phoneBook[targetNumber])
                    {
                        target.SendMessage(new { type = messageType, from = this.PhoneNumber });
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