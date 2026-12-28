// A server and two clients with a room, its state, a stream, calls and a file. Test.cs starts it.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.RegularExpressions;
using Velark;
using Velark.Kit;

static class TestKit
{
    static readonly byte[] buffer = new byte[4];
    static readonly Dictionary<Node, List<NodeEvent>> passed = new Dictionary<Node, List<NodeEvent>>();

    /// The next event of this kind. Others stay for later.
    static NodeEvent Wait(Node node, NodeEventKind kind)
    {
        List<NodeEvent> waiting;
        if (!passed.TryGetValue(node, out waiting)) passed[node] = waiting = new List<NodeEvent>();
        Stopwatch clock = Stopwatch.StartNew();
        while (true)
        {
            int at = waiting.FindIndex(e => e.Kind == kind);
            if (at >= 0)
            {
                NodeEvent found = waiting[at];
                waiting.RemoveAt(at);
                return found;
            }
            Test.Must(clock.Elapsed.TotalSeconds < 10,
                      kind + ", but " + string.Join(", ", waiting.Select(e => e.Kind.ToString()).ToArray()));
            NodeEvent next;
            // What fits is in the buffer. The rest and what comes without one is the same.
            if (!node.Next(buffer, out next, 100)) continue;
            if (next.Data == buffer) next.Data = buffer.Take(next.Length).ToArray();
            waiting.Add(next);
        }
    }
    static byte[] Bytes(string text) { return Encoding.UTF8.GetBytes(text); }
    static string Text(NodeEvent e) { return Encoding.UTF8.GetString(e.Data); }

    static Node Client(Node server, Keys host)
    {
        Keys keys = Keys.Generate();
        using (NodeConfig config = new NodeConfig(keys))
        {
            Node client = Node.Connect(config, server.LocalAddress, host.Public);
            Test.Must(Wait(client, NodeEventKind.Connected).Key.SequenceEqual(host.Public), "the server");
            Test.Must(Wait(server, NodeEventKind.Connected).Key.SequenceEqual(keys.Public), "the client");
            return client;
        }
    }
    static ulong Enter(Node server, Node client, out ulong there, out uint member)
    {
        uint request = client.Join("hall \u00e9", Bytes("let me in"));
        NodeEvent asked = Wait(server, NodeEventKind.JoinRequest);
        Test.Must(asked.Name == "hall \u00e9" && Text(asked) == "let me in" && asked.Key.Length == 32, "the request");
        ulong room = server.Admit(asked.Request, out member);
        NodeEvent joined = Wait(client, NodeEventKind.Joined);
        Test.Must(joined.Request == request && joined.Member == member, "joined");
        there = joined.Room;
        return room;
    }

    public static void Run(string header)
    {
        Numbers(File.ReadAllText(header));
        Keys host = Keys.Generate();
        using (NodeConfig config = new NodeConfig(host).Set(NodeSetting.Strangers, 4))
        using (Node server = Node.Listen(config, "127.0.0.1:0"))
        using (Node a = Client(server, host), b = Client(server, host))
        {
            Rooms(server, a, b);
            RoomThatStays(server, a);
            Calls(server, a);
            Pipes(server, a);
            Meeting(server, a, b);

            Test.Must(Test.Fails(delegate { a.Refuse(99); }) == Error.Gone, "no such call");
            a.Send(5, Bytes("no such room"));
            NodeEvent failed = Wait(a, NodeEventKind.Failed);
            Test.Must(failed.Room == 5 && failed.Error == Error.Gone, "no such room");
            b.Dispose();
            try { b.Join("closed"); Test.Must(false, "closed"); } catch (ObjectDisposedException) { }
        }
        Console.WriteLine("C#: rooms, state, calls, streams and pipes work");
    }

    static void Rooms(Node server, Node a, Node b)
    {
        ulong atA, atB;
        uint whoA, whoB;
        ulong room = Enter(server, a, out atA, out whoA);
        server.Set(room, 7, Bytes("red"));
        Enter(server, b, out atB, out whoB);
        foreach (Node client in new[] { a, b })
        {
            NodeEvent state = Wait(client, NodeEventKind.State);
            Test.Must(state.Item == 7 && Text(state) == "red" && state.Value == 0, "the state");
        }
        server.Remove(room, 7);
        Test.Must(Wait(a, NodeEventKind.State).Value == 1, "removed");
        Test.Must(b.Members(atB).OrderBy(m => m).SequenceEqual(new[] { whoA, whoB }.OrderBy(m => m)), "members");

        // Only B learns of the first, so the second is what A hears of first.
        server.SetFor(room, 8, Bytes("ace"), new[] { whoB });
        NodeEvent card = Wait(b, NodeEventKind.State);
        if (card.Item == 7) card = Wait(b, NodeEventKind.State);
        Test.Must(card.Item == 8 && Text(card) == "ace", "a card");
        server.SetFor(room, 9, Bytes("two"), new[] { whoA });
        Test.Must(Wait(a, NodeEventKind.State).Item == 9, "only its own card");

        a.Send(atA, Bytes("\0hi"));
        NodeEvent said = Wait(server, NodeEventKind.Message);
        Test.Must(said.Room == room && said.Member == whoA && Text(said) == "\0hi", "to the server");
        server.SendToOthers(room, whoA, said.Data);
        server.SendTo(room, whoB, new byte[0]);
        server.Send(room, Bytes("all"));
        foreach (string expected in new[] { "\0hi", "", "all" })
        {
            NodeEvent heard = Wait(b, NodeEventKind.Message);
            uint from = expected == "\0hi" ? whoA : Node.Server;
            Test.Must(Text(heard) == expected && heard.Member == from, "to the others: " + expected);
        }

        uint stream = a.OpenStream(atA, StreamKind.Data);
        Test.Must(a.Push(stream, 1500000, Bytes("x=1")), "room for a frame");
        NodeEvent frame = Wait(b, NodeEventKind.Stream);
        Test.Must(frame.Member == whoA && frame.Value == 1500000 && Text(frame) == "x=1"
                  && frame.StreamKind == StreamKind.Data, "the frame");
        a.CloseStream(stream);
        Wait(b, NodeEventKind.StreamClosed);

        // The server chooses who hears whom.
        stream = a.OpenStream(atA, StreamKind.Data);
        foreach (string word in new[] { "none", "b", "all" })
        {
            server.Route(room, whoA, word == "all" ? null : word == "b" ? new[] { whoB } : new uint[0]);
            server.HearStreams(room, StreamKind.Data, Hear.Too); // waits until the route is there
            Test.Must(a.Push(stream, 0, Bytes(word)), "room for a routed frame");
            NodeEvent passed = Wait(server, NodeEventKind.Stream);
            Test.Must(Text(passed) == word, "the server hears all");
            if (word != "none") Test.Must(Text(Wait(b, NodeEventKind.Stream)) == word, "routed: " + word);
            if (word == "all") server.RouteStream(room, whoA, passed.Stream, new uint[0]);
        }
        a.CloseStream(stream);

        // What clients press is for the server alone, and each gets its own answer.
        server.HearStreams(room, StreamKind.Data, Hear.Alone);
        uint input = a.OpenStream(atA, StreamKind.Data);
        Test.Must(a.Push(input, 7, Bytes("left")), "room for an input");
        NodeEvent press = Wait(server, NodeEventKind.Stream);
        Test.Must(press.Room == room && press.Member == whoA && press.Value == 7
                  && Text(press) == "left", "the input");
        uint view = server.OpenStreamTo(room, whoA, StreamKind.Data);
        uint world = server.OpenStream(room, StreamKind.Data);
        Test.Must(server.Push(view, 8, Bytes("you")), "room for a view");
        NodeEvent seen = Wait(a, NodeEventKind.Stream);
        Test.Must(seen.Member == Node.Server && Text(seen) == "you", "the view");
        Test.Must(server.Push(world, 9, Bytes("all")), "room for the world");
        // Nothing of the input or of the view came to the other one before this.
        NodeEvent only = Wait(b, NodeEventKind.Stream);
        Test.Must(only.Member == Node.Server && Text(only) == "all", "the world");
        Test.Must(Test.Fails(delegate { server.OpenStream(room, StreamKind.Video); })
                  == Error.Unsupported, "no video of a server");

        b.Leave(atB);
        Test.Must(Wait(server, NodeEventKind.MemberLeft).Member == whoB, "b left");
        server.Kick(room, whoA, 9);
        Test.Must(Wait(a, NodeEventKind.Removed).Code == 9, "a was put out");
    }

    static void RoomThatStays(Node server, Node client)
    {
        ulong room = server.OpenRoom("hall \u00e9"), there;
        uint member;
        Test.Must(server.OpenRoom("hall \u00e9") == room, "the same room");
        foreach (string value in new[] { "red", "blue" })
        {
            server.Set(room, 70, Bytes(value)); // while nobody is there
            Test.Must(server.Members(room).Length == 0, "nobody is there");
            Test.Must(Enter(server, client, out there, out member) == room, "it stayed");
            NodeEvent state = Wait(client, NodeEventKind.State);
            while (state.Item != 70) state = Wait(client, NodeEventKind.State);
            Test.Must(Text(state) == value, "its state stayed: " + value);
            client.Leave(there);
            while (Wait(server, NodeEventKind.MemberLeft).Room != room) { }
        }
        Enter(server, client, out there, out member);
        server.CloseRoom(room, 9);
        NodeEvent removed = Wait(client, NodeEventKind.Removed);
        Test.Must(removed.Room == there && removed.Code == 9, "put out");
        Test.Must(Test.Fails(delegate { server.CloseRoom(room); }) == Error.Gone, "closed before");
        Test.Must(Test.Fails(delegate { client.OpenRoom("hall"); }) == Error.WrongRole, "not for clients");
        Test.Must(server.OpenRoom("hall \u00e9") != room, "another room");
    }

    static void Calls(Node server, Node client)
    {
        uint request = client.Call(3, Bytes("what?"));
        NodeEvent call = Wait(server, NodeEventKind.Call);
        Test.Must(call.Method == 3 && Text(call) == "what?", "the question");
        server.Answer(call.Request, Bytes("that"));
        NodeEvent answer = Wait(client, NodeEventKind.Answer);
        Test.Must(answer.Request == request && Text(answer) == "that", "the answer");

        request = server.Call(4, new byte[0], 5000, call.Peer);
        client.Refuse(Wait(client, NodeEventKind.Call).Request, 500);
        NodeEvent failed = Wait(server, NodeEventKind.CallFailed);
        Test.Must(failed.Request == request && failed.Code == 500 && failed.Error == Error.Refused, "refused");
    }

    static void Meeting(Node server, Node a, Node b)
    {
        a.Call(1, new byte[0]);
        ulong host = Wait(server, NodeEventKind.Call).Peer;
        b.Call(1, new byte[0]);
        server.Introduce(host, Wait(server, NodeEventKind.Call).Peer);
        NodeEvent toB = Wait(a, NodeEventKind.Introduced), toA = Wait(b, NodeEventKind.Introduced);
        Test.Must(toB.Value == 1 && toA.Value == 0, "who hosts");
        using (Node atA = a.Meet(toB.Request), atB = b.Meet(toA.Request))
        {
            NodeEvent guest = Wait(atA, NodeEventKind.Connected);
            Test.Must(guest.Key.SequenceEqual(toB.Key), "the key of the guest");
            Test.Must(Wait(atB, NodeEventKind.Connected).Key.SequenceEqual(toA.Key), "the key of the host");
            atA.Call(5, Bytes("past the server"), 5000, guest.Peer);
            Test.Must(Text(Wait(atB, NodeEventKind.Call)) == "past the server", "straight to the other");
        }
        Test.Must(Test.Fails(delegate { a.Decline(toB.Request); }) == Error.Gone, "no such introduction");
    }

    static void Pipes(Node server, Node client)
    {
        byte[] file = new byte[600000];
        for (int i = 0; i < file.Length; i++) file[i] = (byte)((long)i * i >> 7);
        uint ours = client.OpenPipe(Bytes("a file"));
        NodeEvent offer = Wait(server, NodeEventKind.PipeOffered);
        Test.Must(Text(offer) == "a file", "the label");
        server.AcceptPipe(offer.Request);
        MemoryStream got = new MemoryStream();
        byte[] large = new byte[16384];
        bool sent = false, complete = false;
        int at = 0;
        Stopwatch clock = Stopwatch.StartNew();
        while (!sent || !complete)
        {
            Test.Must(clock.Elapsed.TotalSeconds < 20, "a file in time");
            if (at < file.Length)
            {
                at = client.WritePipe(ours, file, at);
                if (at == file.Length)
                {
                    Test.Must(client.WritePipe(ours, file, at) == at, "nothing more");
                    client.FinishPipe(ours);
                }
            }
            NodeEvent e;
            while (client.Next(out e))
            {
                if (e.Kind != NodeEventKind.PipeEnded) continue;
                Test.Must(e.Request == ours && e.Error == Error.None, "sent");
                sent = true;
            }
            while (server.Next(large, out e, 1))
            {
                if (e.Kind == NodeEventKind.PipeData) got.Write(e.Data, 0, e.Length);
                if (e.Kind != NodeEventKind.PipeEnded) continue;
                Test.Must(e.Request == offer.Request && e.Error == Error.None, "complete");
                complete = true;
            }
        }
        Test.Must(got.ToArray().SequenceEqual(file), "the file");

        ours = server.OpenPipe(new byte[0], offer.Peer);
        client.StopPipe(Wait(client, NodeEventKind.PipeOffered).Request, 404);
        NodeEvent ended = Wait(server, NodeEventKind.PipeEnded);
        Test.Must(ended.Request == ours && ended.Error == Error.Refused && ended.Code == 404, "refused");
        Test.Must(Test.Fails(delegate { server.WritePipe(ours, file); }) == Error.Gone, "no such pipe");
    }

    /// Every number here is that of the header, and none is missing.
    static void Numbers(string header)
    {
        Same<NodeEventKind>(header, "KIT_", 0);
        Same<NodeSetting>(header, "NODE_", 0);
        Same<StreamKind>(header, "STREAM_", 0);
        Same<Hear>(header, "HEAR_", 0);
        Same<RouteTo>(header, "ROUTE_", 0);
        Same<Frame>(header, "FRAME_", 0);
        Same<EndReason>(header, "REASON_", 1);
        // Two pointers and two sizes are shorter where a pointer has 4 bytes.
        int size = Marshal.SizeOf(typeof(NativeKit.RawEvent));
        Test.Must(size == 104 + 4 * IntPtr.Size, "the size of an event, not " + size);
    }
    static void Same<T>(string header, string prefix, int ours)
    {
        MatchCollection lines = Regex.Matches(header, @"^#define VELARK_" + prefix + @"(\w+) (\d+)", RegexOptions.Multiline);
        foreach (Match line in lines)
        {
            string name = line.Groups[1].Value;
            object value = Enum.Parse(typeof(T), name.Replace("_", ""), true);
            Test.Must(Convert.ToUInt32(value) == uint.Parse(line.Groups[2].Value), prefix + name);
        }
        Test.Must(lines.Count > 0 && lines.Count + ours == Enum.GetNames(typeof(T)).Length, "all of " + prefix);
    }
}
