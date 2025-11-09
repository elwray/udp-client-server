using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace ConsoleApp1s;

public sealed class UdpServerWithClientId : IDisposable
{
    private readonly int _port;
    private readonly int _bufferSize;
    private readonly int _initialPoolSize;
    private readonly int _clientTimeoutSeconds;
    private readonly IUdpServerWithIdEvents _events;
    private readonly ushort _maxClients;
    private readonly int _mtuSize;

    private readonly ArrayPool<byte> _pool = ArrayPool<byte>.Shared;
    private readonly ConcurrentQueue<SocketAsyncEventArgs> _free = new ConcurrentQueue<SocketAsyncEventArgs>();
    private readonly ConcurrentDictionary<IPEndPoint, ClientInfo> _clients = new ConcurrentDictionary<IPEndPoint, ClientInfo>();
    private readonly ConcurrentQueue<ushort> _availableIds = new ConcurrentQueue<ushort>();

    private Socket _socket;
    private CancellationTokenSource _cts;
    private int _activeCount;

    public bool IsRunning { get { return _socket != null; } }

    public UdpServerWithClientId(
        int port,
        IUdpServerWithIdEvents eventsHandler,
        ushort maxClients = 16,
        int mtuSize = 1500,
        int bufferSize = 2048,
        int initialPoolSize = 64,
        int clientTimeoutSeconds = 10)
    {
        _port = port;
        _bufferSize = bufferSize;
        _initialPoolSize = initialPoolSize;
        _clientTimeoutSeconds = clientTimeoutSeconds;
        _events = eventsHandler;
        _maxClients = maxClients;
        _mtuSize = mtuSize;

        for (ushort i = 1; i <= _maxClients; i++)
            _availableIds.Enqueue(i);
    }

    public void Start()
    {
        if (IsRunning) return;

        _socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        _socket.Bind(new IPEndPoint(IPAddress.Any, _port));
        _socket.ReceiveBufferSize = 2 * 1024 * 1024;
        _socket.SendBufferSize = 2 * 1024 * 1024;
        _socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);

        _cts = new CancellationTokenSource();

        for (int i = 0; i < _initialPoolSize; i++)
            CreateAndStartReceiver();

        Task.Run(() => CleanupLoop(_cts.Token), _cts.Token);
    }

    public void Stop()
    {
        if (!IsRunning) return;
        _cts.Cancel();
        _socket.Close();
        _socket = null;
    }

    public void Dispose()
    {
        Stop();
    }

    private void CreateAndStartReceiver()
    {
        var saea = new SocketAsyncEventArgs();
        saea.RemoteEndPoint = new IPEndPoint(IPAddress.Any, 0);
        saea.SetBuffer(_pool.Rent(_bufferSize), 0, _bufferSize);
        saea.Completed += IO_Completed;
        _free.Enqueue(saea);
        StartReceive(saea);
    }

    private void StartReceive(SocketAsyncEventArgs e)
    {
        if (_socket == null) return;
        Interlocked.Increment(ref _activeCount);
        bool pending = _socket.ReceiveMessageFromAsync(e);
        if (!pending)
            ProcessReceive(e);
    }

    private void IO_Completed(object sender, SocketAsyncEventArgs e)
    {
        ProcessReceive(e);
    }

    private void ProcessReceive(SocketAsyncEventArgs e)
    {
        try
        {
            if (_socket == null) return;

            if (e.SocketError != SocketError.Success || e.BytesTransferred == 0)
            {
                RecycleSaea(e, true);
                return;
            }

            IPEndPoint remote = (IPEndPoint) e.RemoteEndPoint;

            // проверка MTU и лимита клиентов
            if (e.BytesTransferred > _mtuSize)
            {
                RecycleSaea(e);
                return;
            }

            if (!_clients.ContainsKey(remote) && _clients.Count >= _maxClients)
            {
                RecycleSaea(e);
                return;
            }

            Span<byte> data = e.Buffer.AsSpan(e.Offset, e.BytesTransferred);

            ClientInfo client;
            if (!_clients.TryGetValue(remote, out client))
            {
                ushort newId;
                if (!_availableIds.TryDequeue(out newId))
                {
                    RecycleSaea(e);
                    return;
                }

                client = new ClientInfo(remote, DateTime.UtcNow, newId);
                _clients[remote] = client;
                _events.OnClientConnect(client.Id, remote);
            }
            else
            {
                client.LastSeen = DateTime.UtcNow;
                _clients[remote] = client;
            }

            _events.OnMessageReceived(client.Id, remote, data);

            RecycleSaea(e);
        }
        catch
        {
            RecycleSaea(e, true);
        }
    }

    private void RecycleSaea(SocketAsyncEventArgs e, bool error = false)
    {
        try
        {
            Interlocked.Decrement(ref _activeCount);

            if (error)
            {
                if (e.Buffer != null)
                {
                    _pool.Return(e.Buffer, false);
                    e.SetBuffer(null, 0, 0);
                }
                e.Dispose();
                CreateAndStartReceiver();
                return;
            }

            e.RemoteEndPoint = new IPEndPoint(IPAddress.Any, 0);
            e.SetBuffer(0, _bufferSize);
            _free.Enqueue(e);

            SocketAsyncEventArgs saea;
            if (_free.TryDequeue(out saea))
                StartReceive(saea);
        }
        catch { }
    }

    private async Task CleanupLoop(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            DateTime now = DateTime.UtcNow;
            foreach (var kv in _clients)
            {
                if ((now - kv.Value.LastSeen).TotalSeconds > _clientTimeoutSeconds)
                {
                    ClientInfo removed;
                    if (_clients.TryRemove(kv.Key, out removed))
                    {
                        _availableIds.Enqueue(removed.Id);
                        _events.OnClientDisconnect(removed.Id, removed.EndPoint);
                    }
                }
            }
            await Task.Delay(2000, token).ConfigureAwait(false);
        }
    }

    public void Send(ushort clientId, ReadOnlySpan<byte> data)
    {
        if (_socket == null || data.Length == 0) return;

        IPEndPoint ep = null;
        foreach (var kv in _clients)
        {
            if (kv.Value.Id == clientId)
            {
                ep = kv.Key;
                break;
            }
        }
        if (ep == null) return;

        var sendArgs = new SocketAsyncEventArgs();
        sendArgs.RemoteEndPoint = ep;

        byte[] buffer = _pool.Rent(data.Length);
        data.CopyTo(buffer);
        sendArgs.SetBuffer(buffer, 0, data.Length);
        sendArgs.Completed += (s, e) =>
        {
            _pool.Return(buffer, false);
            e.Dispose();
        };

        try
        {
            if (!_socket.SendToAsync(sendArgs))
            {
                _pool.Return(buffer, false);
                sendArgs.Dispose();
            }
        }
        catch
        {
            _pool.Return(buffer, false);
            sendArgs.Dispose();
        }
    }

    public bool DisconnectClient(ushort clientId)
    {
        foreach (var kv in _clients)
        {
            if (kv.Value.Id == clientId)
            {
                ClientInfo removed;
                if (_clients.TryRemove(kv.Key, out removed))
                {
                    _availableIds.Enqueue(removed.Id);
                    _events.OnClientDisconnect(removed.Id, removed.EndPoint);
                    return true;
                }
            }
        }
        return false;
    }

    // ==== простая структура вместо record ====
    private struct ClientInfo
    {
        public IPEndPoint EndPoint;
        public DateTime LastSeen;
        public ushort Id;

        public ClientInfo(IPEndPoint ep, DateTime seen, ushort id)
        {
            EndPoint = ep;
            LastSeen = seen;
            Id = id;
        }
    }
}

public interface IUdpServerWithIdEvents
{
    void OnClientConnect(ushort clientId, IPEndPoint endpoint);
    void OnClientDisconnect(ushort clientId, IPEndPoint endpoint);
    void OnMessageReceived(ushort clientId, IPEndPoint endpoint, ReadOnlySpan<byte> data);
}

