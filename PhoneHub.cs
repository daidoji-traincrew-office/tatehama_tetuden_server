using Microsoft.AspNetCore.SignalR;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using System;

namespace RailwayPhoneServer
{
    /// <summary>
    /// 電話交換機のハブクラス。
    /// クライアント間の信号交換、通話セッション管理、接続IDの認証を行います。
    /// </summary>
    public class PhoneHub : Hub
    {
        #region 内部クラス・データ構造

        /// <summary>
        /// 通話セッション情報
        /// </summary>
        private class CallSession
        {
            public string CallerNumber;       // 発信者番号
            public string CallerConnectionId; // ★重要: 発信者の接続ID (乗っ取り防止用)

            public string TargetNumber;       // 着信先番号
            public int TotalTargets;          // 一斉着信数
            public int BusyResponses;         // 返ってきた話中応答数

            // 話中を返した端末IDリスト
            public HashSet<string> BusyConnectionIds = new HashSet<string>();
        }

        #endregion

        #region 静的フィールド (状態管理)

        // 進行中の通話セッション (Key: 発信者番号)
        private static ConcurrentDictionary<string, CallSession> _activeCalls = new ConcurrentDictionary<string, CallSession>();

        // 接続IDと電話番号の紐づけ (Key: ConnectionId, Value: 電話番号)
        private static ConcurrentDictionary<string, string> _connectionToNumber = new ConcurrentDictionary<string, string>();

        // 電話番号ごとの接続IDリスト (Key: 電話番号, Value: IDリスト) ※同じ番号で複数端末ログインした場合用
        private static ConcurrentDictionary<string, HashSet<string>> _groupMembers = new ConcurrentDictionary<string, HashSet<string>>();

        #endregion

        #region ヘルパーメソッド

        /// <summary>
        /// データをJSON文字列に変換してクライアントへ送信します。
        /// (SignalRの動的オブジェクト変換トラブルを防ぐため、文字列として送ります)
        /// </summary>
        private async Task SendJson(IClientProxy client, object data)
        {
            string json = JsonSerializer.Serialize(data);
            await client.SendAsync("ReceiveMessage", json);
        }

        /// <summary>
        /// クライアントのIPアドレスを取得します。
        /// </summary>
        private string GetRemoteIp()
        {
            var ip = Context.GetHttpContext()?.Connection?.RemoteIpAddress;
            if (ip == null) return "Unknown";
            if (ip.IsIPv4MappedToIPv6) return ip.MapToIPv4().ToString();
            if (ip.ToString() == "::1") return "127.0.0.1";
            return ip.ToString();
        }

        #endregion

        #region SignalR Hub メソッド (クライアントから呼ばれる処理)

        // --- 1. ログイン処理 ---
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

            // グループへの追加 (同一番号への一斉配信用)
            await Groups.AddToGroupAsync(connId, myNumber);

            // マッピング登録
            _connectionToNumber[connId] = myNumber;
            _groupMembers.AddOrUpdate(myNumber,
                new HashSet<string> { connId },
                (k, v) => { lock (v) { v.Add(connId); } return v; });

            Console.WriteLine($"[ログイン] {myNumber} (IP: {GetRemoteIp()}, ID: {connId})");
        }

        // --- 2. 発信処理 ---
        public async Task Call(string targetNumber, string myUdpPort)
        {
            string callerId = Context.ConnectionId;

            // 未ログインなら無視
            if (!_connectionToNumber.ContainsKey(callerId)) return;

            string callerNumber = _connectionToNumber[callerId];
            string callerIp = GetRemoteIp();

            Console.WriteLine($"[発信] {callerNumber} -> {targetNumber} (CallerID: {callerId})");

            // 既に自分が通話セッションを持っていればリセット
            if (_activeCalls.ContainsKey(callerNumber))
                _activeCalls.TryRemove(callerNumber, out _);

            // 着信先に誰かいるか確認
            if (_groupMembers.ContainsKey(targetNumber) && _groupMembers[targetNumber].Count > 0)
            {
                // 通話セッション作成 (ここで発信者IDを記録して権利をロック)
                var session = new CallSession
                {
                    CallerNumber = callerNumber,
                    CallerConnectionId = callerId, // ★重要: 所有権の確定
                    TargetNumber = targetNumber,
                    TotalTargets = _groupMembers[targetNumber].Count,
                    BusyResponses = 0
                };
                _activeCalls[callerNumber] = session;

                // ターゲットグループ全員に着信通知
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
                // 相手がいない -> 即座に話し中を返す
                await SendJson(Clients.Caller, new { type = "BUSY", from = targetNumber });
            }
        }

        // --- 3. 応答処理 ---
        public async Task Answer(string targetNumber, string myUdpPort)
        {
            string responderId = Context.ConnectionId;
            if (!_connectionToNumber.ContainsKey(responderId)) return;

            string responderNumber = _connectionToNumber[responderId];
            string responderIp = GetRemoteIp();

            Console.WriteLine($"[応答] {responderNumber} -> {targetNumber}");

            // 通話成立のためセッション情報を削除
            _activeCalls.TryRemove(targetNumber, out _);

            // 発信者グループへ応答通知 (通話開始合図)
            await SendJson(Clients.Group(targetNumber), new
            {
                type = "ANSWERED",
                from = responderNumber,
                from_ip = responderIp,
                udp_port = myUdpPort
            });

            // 自分以外の同僚(同じ番号の他端末)に着信キャンセル通知
            await SendJson(Clients.GroupExcept(responderNumber, new[] { responderId }),
                new { type = "CANCEL", from = "" });
        }

        // --- 4. 切断処理 (セキュリティ強化版) ---
        public async Task Hangup(string targetNumber)
        {
            string requesterId = Context.ConnectionId;
            string myNumber = _connectionToNumber.ContainsKey(requesterId) ? _connectionToNumber[requesterId] : "";

            // パターンA: 自分が「発信者」として通話セッションを持っている場合
            if (_activeCalls.ContainsKey(myNumber))
            {
                var session = _activeCalls[myNumber];

                // ★セキュリティチェック: セッション作成時のIDと、今の操作者のIDが一致するか？
                if (session.CallerConnectionId == requesterId)
                {
                    _activeCalls.TryRemove(myNumber, out _);
                    await SendJson(Clients.Group(targetNumber), new { type = "HANGUP", from = myNumber });
                    return;
                }
                else
                {
                    Console.WriteLine($"[警告] 乗っ取り防止: {myNumber} を名乗る別ID({requesterId})からの切断要求を拒否しました。");
                    return;
                }
            }

            // パターンB: 通話成立後、または着信側の操作
            // 相手グループに対して切断信号を送る
            // (クライアント側で「from」番号を検証して誤爆を防ぐ)
            await SendJson(Clients.Group(targetNumber), new
            {
                type = "HANGUP",
                from = myNumber
            });
        }

        // --- 5. 話し中 (Busy) ---
        public async Task Busy(string callerNumber)
        {
            if (_activeCalls.ContainsKey(callerNumber))
            {
                var session = _activeCalls[callerNumber];

                // ロックして集計
                lock (session)
                {
                    if (session.BusyConnectionIds.Add(Context.ConnectionId))
                    {
                        session.BusyResponses++;

                        // 全員がBusyなら発信者にBusy通知
                        if (session.BusyResponses >= session.TotalTargets)
                        {
                            _activeCalls.TryRemove(callerNumber, out _);

                            // lock内でのawaitはデッドロックの危険があるため、
                            // Taskを切り離して送信 (Fire and Forget)
                            _ = SendJson(Clients.Client(session.CallerConnectionId),
                                new { type = "BUSY", from = session.TargetNumber });
                        }
                    }
                }
            }
        }

        // --- 6. 保留・再開 ---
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

        #endregion

        #region 切断時のクリーンアップ

        public override async Task OnDisconnectedAsync(Exception? exception)
        {
            string connId = Context.ConnectionId;

            if (_connectionToNumber.TryRemove(connId, out string number))
            {
                // グループ管理から削除
                if (_groupMembers.ContainsKey(number))
                {
                    lock (_groupMembers[number])
                    {
                        _groupMembers[number].Remove(connId);
                    }
                }

                // 自分が発信中のセッションがあれば破棄して相手を切断
                if (_activeCalls.ContainsKey(number))
                {
                    var session = _activeCalls[number];
                    // 自分がオーナーの場合のみ
                    if (session.CallerConnectionId == connId)
                    {
                        _activeCalls.TryRemove(number, out _);
                        // 相手に通話終了を通知
                        await SendJson(Clients.Group(session.TargetNumber),
                            new { type = "HANGUP", from = number });
                    }
                }

                Console.WriteLine($"[切断] {number} (ID: {connId})");
            }
            await base.OnDisconnectedAsync(exception);
        }

        #endregion
    }
}