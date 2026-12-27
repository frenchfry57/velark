// Both ends in one loop that never waits. Ends with 0 if everything came back.
using System;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using Velark;

static class Test
{
    static Config Settings(Keys keys)
    {
        return new Config(keys)
            .Channel(1, Mode.Latest).Set(1, ChannelSetting.Priority, 0)
            .Channel(2, Mode.Reliable).Set(2, ChannelSetting.QueueBytes, 1 << 20);
    }
    internal static void Must(bool fine, string what)
    {
        if (!fine) throw new Exception("not so: " + what);
    }
    internal static Error Fails(Action action)
    {
        try { action(); } catch (VelarkException e) { return e.Code; }
        throw new Exception("this should have failed");
    }

    /// With a buffer nothing is made for a message, except for one that is too long for it.
    static void NoGarbage(Socket server, Socket client, uint session)
    {
        byte[] data = new byte[1000], buffer = new byte[1500];
        Event e;
        int sent = 0, got = 0, collected = 0;
        long before = 0;
        while (got < 6000)
        {
            // The first ones let everything be compiled and grow.
            if (got >= 1000 && before == 0)
            {
                GC.Collect();
                collected = GC.CollectionCount(0);
                before = GC.GetTotalMemory(false);
            }
            while (sent < 6000 && sent < got + 50 && client.Send(session, 2, data)) sent++;
            client.Poll(buffer, out e);
            while (server.Poll(buffer, out e, 1))
            {
                if (e.Kind != EventKind.Message) continue;
                if (e.Data != buffer || e.Length != 1000) Must(false, "in the buffer");
                got++;
            }
        }
        long made = GC.GetTotalMemory(false) - before;
        Must(GC.CollectionCount(0) == collected && made < 100000, "no garbage, not " + made);

        byte[] large = Enumerable.Range(0, 5000).Select(i => (byte)i).ToArray();
        Must(client.Send(session, 2, large), "room for a large one");
        do
        {
            client.Poll(buffer, out e);
            server.Poll(buffer, out e, 1);
        } while (e.Length == 0);
        Must(e.Data != buffer && e.Data.SequenceEqual(large), "a large one");
    }

    /// A message with the handshake, then another with a token of the first session.
    static void Early(Keys host, Keys guest)
    {
        using (Config serverConfig = Settings(host).Allow(guest.Public).Set(2, ChannelSetting.Early, 1),
                      clientConfig = Settings(guest).Set(2, ChannelSetting.Early, 1))
        using (Socket server = Socket.Listen(serverConfig, "127.0.0.1:0"))
        {
            byte[] token = null;
            for (int round = 0; round < 2; round++)
            {
                uint session;
                using (Socket client = Socket.ConnectEarly(clientConfig, server.LocalAddress, host.Public, 2,
                                                           new byte[] { 7, 8 }, out session, token, "127.0.0.1:0"))
                {
                    Must(client.Token(session) == null, "no token yet");
                    bool heard = false;
                    Event e;
                    for (int i = 0; i < 5000 && (!heard || client.Token(session) == null); i++)
                    {
                        client.Poll(out e, 1);
                        if (server.Poll(out e, 1) && e.Kind == EventKind.Message)
                            heard = e.Data.SequenceEqual(new byte[] { 7, 8 });
                    }
                    Must(heard, "an early message");
                    token = client.Token(session);
                    Must(token != null, "a token");
                }
            }
        }
    }

    static int Main(string[] arguments)
    {
        Keys host = Keys.Generate(), guest = Keys.Generate();
        Must(Keys.FromSecret(host.Secret).Public.SequenceEqual(host.Public), "the same key again");
        byte[][] sent = Enumerable.Range(0, 300)
            .Select(n => Enumerable.Range(0, n * 200).Select(i => (byte)(i + n)).ToArray()).ToArray();

        using (Config serverConfig = Settings(host).Allow(guest.Public), clientConfig = Settings(guest))
        using (Socket server = Socket.Listen(serverConfig, "127.0.0.1:0"))
        {
            uint session;
            using (Socket client = Socket.Connect(clientConfig, server.LocalAddress, host.Public, out session, "127.0.0.1:0"))
            {
                bool up = false;
                int next = 0, back = 0;
                Stopwatch clock = Stopwatch.StartNew();
                while (back < sent.Length)
                {
                    Must(clock.Elapsed.TotalSeconds < 20, "in time, " + back);
                    Event e;
                    while (server.Poll(out e))
                    {
                        if (e.Kind == EventKind.Connected) Must(e.Key.SequenceEqual(guest.Public), "the guest");
                        if (e.Kind != EventKind.Message) continue;
                        // Its queue is as large as the one that this came from.
                        while (!server.Send(e.Session, e.Channel, e.Data)) Must(false, "room at the server");
                    }
                    while (client.Poll(out e))
                    {
                        if (e.Kind == EventKind.Connected) up = true;
                        else
                        {
                            Must(e.Kind == EventKind.Message, "still connected");
                            Must(e.Data.SequenceEqual(sent[back]), "message " + back);
                            back++;
                        }
                    }
                    // No more on the way than fits into the queue of the server.
                    while (up && next < sent.Length && next < back + 12 && client.Send(session, 2, sent[next])) next++;
                    Thread.Sleep(1);
                }
                NoGarbage(server, client, session);
                Must(client.Read(session, Stat.RttUs) > 0, "a round trip");
                Must(client.PeerAddress(session) == server.LocalAddress, "the address");
                Must(Fails(delegate { client.Send(session, 9, new byte[1]); }) == Error.UnknownChannel, "no channel 9");
                client.Close(session, 7);
                Event end;
                while (server.Poll(out end, 1000) && end.Kind != EventKind.Closed) { }
                Must(end.Reason == CloseReason.Peer && end.Code == 7, "the server knows");
            }
            Must(Fails(delegate { Socket.Listen(serverConfig, "localhost:1"); }) == Error.Address, "no names");
        }
        Early(host, guest);
        Console.WriteLine("C#: all came back");
        TestKit.Run(arguments[0]);
        return 0;
    }
}
