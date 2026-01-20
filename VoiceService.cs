using Grpc.Core;
using RailwayPhone.Protos;
using System.Collections.Concurrent;

namespace RailwayPhoneServer.Services
{
    public class VoiceService : VoiceRelay.VoiceRelayBase
    {
        // 接続中のクライアントの「出口（書き込みストリーム）」をIDで管理する辞書
        private static ConcurrentDictionary<string, IServerStreamWriter<VoiceData>> _users = new();

        public override async Task JoinSession(IAsyncStreamReader<VoiceData> requestStream, IServerStreamWriter<VoiceData> responseStream, ServerCallContext context)
        {
            string myId = "";

            try
            {
                // クライアントからの最初のパケットを待つ（ここでID登録する）
                // ※本来はメタデータヘッダーで認証すべきだが、簡易的に最初のデータで登録する
                await foreach (var data in requestStream.ReadAllAsync())
                {
                    // 初回接続時の処理
                    if (string.IsNullOrEmpty(myId))
                    {
                        myId = data.ClientId;
                        _users[myId] = responseStream;
                        Console.WriteLine($"[Voice] Client Joined: {myId}");
                    }

                    // 送信処理: ターゲットが辞書にいれば、その人のストリームに書き込む
                    if (!string.IsNullOrEmpty(data.TargetId) && _users.TryGetValue(data.TargetId, out var targetStream))
                    {
                        try
                        {
                            // 相手に転送
                            await targetStream.WriteAsync(new VoiceData
                            {
                                ClientId = data.ClientId, // 誰から来たか
                                AudioContent = data.AudioContent
                            });
                        }
                        catch
                        {
                            // 送信失敗（相手が切断など）
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Voice] Error: {ex.Message}");
            }
            finally
            {
                // 切断時の後始末
                if (!string.IsNullOrEmpty(myId))
                {
                    _users.TryRemove(myId, out _);
                    Console.WriteLine($"[Voice] Client Left: {myId}");
                }
            }
        }
    }
}