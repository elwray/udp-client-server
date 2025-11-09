using System.Net;
using System.Text;

namespace ConsoleApp1s
{
    class Program : IUdpServerWithIdEvents
    {
        static void Main()
        {
            var server = new UdpServerWithClientId(9000, new Program());
            server.Start();

            Console.WriteLine("Server running. Press ENTER to stop...");
            Console.ReadLine();

            server.Stop();
        }

        public void OnClientConnect(ushort clientId, IPEndPoint endpoint)
            => Console.WriteLine($"[Connect] ClientId={clientId}, Endpoint={endpoint}");

        public void OnClientDisconnect(ushort clientId, IPEndPoint endpoint)
            => Console.WriteLine($"[Disconnect] ClientId={clientId}, Endpoint={endpoint}");

        public void OnMessageReceived(ushort clientId, IPEndPoint endpoint, ReadOnlySpan<byte> data)
        {
            string msg = Encoding.UTF8.GetString(data);
            Console.WriteLine($"[Recv] ClientId={clientId}, Msg={msg}");

            if (msg.Trim().Equals("/exit", StringComparison.OrdinalIgnoreCase))
            {
                Console.WriteLine($"Disconnecting ClientId={clientId} by request");
                _server?.DisconnectClient(clientId);
                return;
            }

            string reply = $"Echo: {msg}";
            _server?.Send(clientId, Encoding.UTF8.GetBytes(reply));
        }

        private static UdpServerWithClientId? _server;

        public Program()
        {
            _server = null;
            // Присваиваем _server после создания
            _server = new UdpServerWithClientId(9000, this);
        }
    }
}
