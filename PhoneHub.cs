using Microsoft.AspNetCore.SignalR;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading.Tasks;
using System;
using System.Linq;
using System.Text.Json;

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
            public int TotalTargets;
            public HashSet<string> BusyIds;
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

            if (_groupMembers.TryGetValue(targetNumber, out var members) && members.Count > 0)
            {
                int targetCount;
                lock (members) targetCount = members.Count;

                var session = new CallSession
                {
                    CallerNumber = callerNumber,
                    CallerConnectionId = callerId,
                    TargetNumber = targetNumber,
                    TotalTargets = targetCount,
                    BusyIds = new HashSet<string>()
                };
                _activeCalls[callerId] = session;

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

            await Clients.Client(session.CallerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new
            {
                type = "ANSWERED",
                responder_id = responderId
            }));

            await Clients.GroupExcept(session.TargetNumber, new[] { responderId }).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new
            {
                type = "CANCEL",
                caller_id = callerConnectionId
            }));
        }

        // ★このメソッドがないと着信拒否は動きません
        public async Task Reject(string callerConnectionId)
        {
            if (_activeCalls.TryRemove(callerConnectionId, out var session))
            {
                Console.WriteLine($"[Reject] Target refused call from {session.CallerNumber}");
                await Clients.Client(callerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new
                {
                    type = "REJECT",
                    from_id = Context.ConnectionId
                }));
            }
        }

        public async Task Hangup(string targetConnectionId)
        {
            string myId = Context.ConnectionId;

            if (_activeCalls.TryRemove(myId, out var session))
            {
                if (session.TargetConnectionId != null)
                    await Clients.Client(session.TargetConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = myId }));
                else
                    await Clients.Group(session.TargetNumber).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = myId }));
                return;
            }

            var targetSession = _activeCalls.Values.FirstOrDefault(s => s.TargetConnectionId == myId);
            if (targetSession != null)
            {
                _activeCalls.TryRemove(targetSession.CallerConnectionId, out _);
                await Clients.Client(targetSession.CallerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HANGUP", from_id = myId }));
            }
        }

        public async Task Busy(string callerConnectionId)
        {
            if (_activeCalls.TryGetValue(callerConnectionId, out var session))
            {
                bool allBusy = false;
                lock (session)
                {
                    session.BusyIds.Add(Context.ConnectionId);
                    if (session.BusyIds.Count >= session.TotalTargets) allBusy = true;
                }

                if (allBusy)
                {
                    _activeCalls.TryRemove(callerConnectionId, out _);
                    await Clients.Client(callerConnectionId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "BUSY", from_id = Context.ConnectionId }));
                }
            }
        }

        public async Task Hold(string targetId) => await Clients.Client(targetId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "HOLD_REQUEST", from_id = Context.ConnectionId }));
        public async Task Resume(string targetId) => await Clients.Client(targetId).SendAsync("ReceiveMessage", JsonSerializer.Serialize(new { type = "RESUME_REQUEST", from_id = Context.ConnectionId }));

        public override async Task OnDisconnectedAsync(Exception? exception)
        {
            string connId = Context.ConnectionId;
            _connectionToNumber.TryRemove(connId, out _);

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