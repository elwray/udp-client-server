// File: HighPerfUdpClient.cs
// dotnet new console -o UdpClient && replace Program.cs && dotnet run

using System;
using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

class Program
{
    const string ServerHost = "127.0.0.1";
    const int ServerPort = 9000;
    const int BufferSize = 2048;

    static readonly ArrayPool<byte> _pool = ArrayPool<byte>.Shared;
    static Socket _socket = null!;
    static EndPoint _remoteEP = new IPEndPoint(IPAddress.Parse(ServerHost), ServerPort);
    static SocketAsyncEventArgs _recvArgs = null!;
    static bool _running = true;

    static async Task Main(string[] args)
    {
        Console.WriteLine($"[Client] Connecting to {ServerHost}:{ServerPort}...");

        _socket = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        //int localPort = args.Length > 0 ? int.Parse(args[0]) : 50001;
        var ip = IPAddress.Parse(args[0]);
        Console.WriteLine(args[0]);
        _socket.Bind(new IPEndPoint(ip, 0));
        _socket.Connect(_remoteEP);

        // буфер из пула для приёма
        _recvArgs = new SocketAsyncEventArgs();
        _recvArgs.RemoteEndPoint = new IPEndPoint(IPAddress.Any, 0);
        _recvArgs.SetBuffer(_pool.Rent(BufferSize), 0, BufferSize);
        _recvArgs.Completed += OnReceiveCompleted;

        StartReceive();

        // запускаем быструю отправку пакетов (пример)
        var sendTask = Task.Run(() => SendLoop());

        Console.WriteLine("[Client] Running. Press Ctrl+C to stop.");
        var tcs = new TaskCompletionSource();
        Console.CancelKeyPress += (s, e) => { e.Cancel = true; _running = false; tcs.TrySetResult(); };
        await tcs.Task;

        Console.WriteLine("[Client] Stopping...");
        _running = false;
        _socket.Close();

        // вернуть буфер в пул
        _pool.Return(_recvArgs.Buffer!, clearArray: false);
        _recvArgs.Dispose();
    }

    static void StartReceive()
    {
        try
        {
            bool pending = _socket.ReceiveFromAsync(_recvArgs);
            if (!pending)
                ProcessReceive(_recvArgs);
        }
        catch (ObjectDisposedException) { }
    }

    static void OnReceiveCompleted(object? sender, SocketAsyncEventArgs e)
    {
        ProcessReceive(e);
    }

    static void ProcessReceive(SocketAsyncEventArgs e)
    {
        try
        {
            if (e.SocketError != SocketError.Success || e.BytesTransferred == 0)
                return;

            var remote = (IPEndPoint)e.RemoteEndPoint!;
            int bytes = e.BytesTransferred;

            // без аллокаций: декодируем прямо из пула
            var span = e.Buffer.AsSpan(e.Offset, bytes);
            string msg = Encoding.UTF8.GetString(span); // если нужно совсем без аллокаций — парсим вручную
            Console.WriteLine($"[Recv] {remote}: {msg}");
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[Client] Receive error: {ex.Message}");
        }
        finally
        {
            // Реарм приёма
            _recvArgs.RemoteEndPoint = new IPEndPoint(IPAddress.Any, 0);
            _recvArgs.SetBuffer(0, BufferSize);
            StartReceive();
        }
    }

    static void SendLoop()
    {
        var sendArgs = new SocketAsyncEventArgs();
        sendArgs.RemoteEndPoint = _remoteEP;
        sendArgs.Completed += (s, e) => { /* no-op, сразу переиспользуем */ };

        Span<byte> buffer = stackalloc byte[256]; // без heap-аллокаций
        int counter = 0;

        while (_running)
        {
            int len = Encoding.UTF8.GetBytes($"Ping {counter++}", buffer);

            // временный массив из пула для отправки (не аллоцируется заново)
            byte[] rented = _pool.Rent(len);
            buffer.Slice(0, len).CopyTo(rented);

            sendArgs.SetBuffer(rented, 0, len);

            try
            {
                if (!_socket.SendToAsync(sendArgs))
                    ; // немедленно завершено, ок
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Client] Send error: {ex.Message}");
            }

            // вернуть буфер после отправки (в UDP оно моментально)
            _pool.Return(rented, clearArray: false);

            Thread.SpinWait(50000); // ≈ небольшой delay (регулируй частоту отправки)
        }
    }
}
