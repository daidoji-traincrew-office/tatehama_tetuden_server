using Microsoft.AspNetCore.SignalR;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;
using System;
using System.Linq;
using System.Text.Json; // 追加

namespace RailwayPhoneServer
{
    public class PhoneHub : Hub
    {
        private class CallSession
        {
            public string CallerNumber;
            public string CallerConnectionId;
            public string TargetNumber;
            public string TargetConnectionId;
        }

        private static ConcurrentDictionary<string, CallSession> _activeCalls = new ConcurrentDictionary<string, CallSession>();
        private static ConcurrentDictionary<string, string> _connectionToNumber = new ConcurrentDictionary<string, string>();
        private static ConcurrentDictionary<string, HashSet<string>> _groupMembers = new ConcurrentDictionary<string, HashSet<string>>();

        public async Task Login(string myNumber)
        {
            string connId = Context.ConnectionId;
            if (_connectionToNumber.ContainsKey(connId))
            {
                string oldNum = _connectionToNumber[connId];
                if (oldNum != myNumber)
                {
                    await Groups.RemoveFromGroupAsync(connId, oldNum);
                    if (_groupMembers.ContainsKey(oldNum)) lock (_groupMembers[oldNum]) _groupMembers[oldNum].Remove(connId);
                }
            }

            await Groups.AddToGroupAsync(connId, myNumber);
            _connectionToNumber[connId] = myNumber;
            _groupMembers.AddOrUpdate(myNumber, new HashSet<string> { connId }, (k, v) => { lock (v) { v.Add(connId); } return v; });

            await Clients.Caller.SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "LOGIN_SUCCESS", my_id = connId }));
            Console.WriteLine($"[Login] {myNumber} ({connId})");
        }

        public async Task Call(string targetNumber)
        {
            string callerId = Context.ConnectionId;
            if (!_connectionToNumber.ContainsKey(callerId)) return;
            string callerNumber = _connectionToNumber[callerId];

            Console.WriteLine($"[Call] {callerNumber} -> {targetNumber}");

            if (_activeCalls.ContainsKey(callerId)) _activeCalls.TryRemove(callerId, out _);

            if (_groupMembers.ContainsKey(targetNumber) && _groupMembers[targetNumber].Count > 0)
            {
                var session = new CallSession
                {
                    CallerNumber = callerNumber,
                    CallerConnectionId = callerId,
                    TargetNumber = targetNumber
                };
                _activeCalls[callerId] = session;

                // ★重要: グループ全員に「誰(ID)からの着信か」を伝える
                await Clients.Group(targetNumber).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new
                {
                    type = "INCOMING",
                    from = callerNumber,
                    caller_id = callerId
                }));
            }
            else
            {
                await Clients.Caller.SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "BUSY", from_id = "" }));
            }
        }

        public async Task Answer(string targetNumber, string callerConnectionId)
        {
            string responderId = Context.ConnectionId;

            if (!_activeCalls.TryGetValue(callerConnectionId, out var session))
            {
                await Clients.Caller.SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = callerConnectionId }));
                return;
            }

            session.TargetConnectionId = responderId;
            Console.WriteLine($"[Answer] {session.CallerNumber} -> {session.TargetNumber} (Resp: {responderId})");

            // 発信者へ: 応答通知
            await Clients.Client(session.CallerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new
            {
                type = "ANSWERED",
                responder_id = responderId
            }));

            // ★重要: 他の着信端末へ「キャンセル(鳴動停止)」を送るが、
            // 「どの発信者(caller_id)の件がキャンセルになったか」を明記する
            await Clients.GroupExcept(session.TargetNumber, new[] { responderId }).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new
            {
                type = "CANCEL",
                caller_id = callerConnectionId
            }));
        }

        public async Task Hangup(string targetConnectionId)
        {
            string myId = Context.ConnectionId;

            // 自分が発信者の場合
            if (_activeCalls.TryRemove(myId, out var session))
            {
                // 相手が決まっていればその人へ、決まってなければグループ全体へ「切断」を送る
                // ★重要: from_id を付けて「私からの電話は終わり」と伝える
                if (session.TargetConnectionId != null)
                {
                    await Clients.Client(session.TargetConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = myId }));
                }
                else
                {
                    await Clients.Group(session.TargetNumber).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = myId }));
                }
                return;
            }

            // 自分が着信者の場合 (通話中)
            var targetSession = _activeCalls.Values.FirstOrDefault(s => s.TargetConnectionId == myId);
            if (targetSession != null)
            {
                _activeCalls.TryRemove(targetSession.CallerConnectionId, out _);
                await Clients.Client(targetSession.CallerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = myId }));
            }
        }

        public async Task Busy(string callerConnectionId)
        {
            // 発信者にBusy通知
            await Clients.Client(callerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "BUSY", from_id = Context.ConnectionId }));
        }

        public async Task Hold(string targetId) => await Clients.Client(targetId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HOLD_REQUEST", from_id = Context.ConnectionId }));
        public async Task Resume(string targetId) => await Clients.Client(targetId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "RESUME_REQUEST", from_id = Context.ConnectionId }));

        public override async Task OnDisconnectedAsync(Exception? exception)
        {
            string connId = Context.ConnectionId;
            _connectionToNumber.TryRemove(connId, out _);

            // 切断時も同様に処理
            if (_activeCalls.TryRemove(connId, out var session))
            {
                if (session.TargetConnectionId != null)
                    await Clients.Client(session.TargetConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = connId }));
                else
                    await Clients.Group(session.TargetNumber).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = connId }));
            }

            var targetSession = _activeCalls.Values.FirstOrDefault(s => s.TargetConnectionId == connId);
            if (targetSession != null)
            {
                _activeCalls.TryRemove(targetSession.CallerConnectionId, out _);
                await Clients.Client(targetSession.CallerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = connId }));
            }

            await base.OnDisconnectedAsync(exception);
        }
    }
}