// velark-kit for C#: rooms, shared state, calls, streams and pipes. Needs Velark.cs beside it, and
// a library built with `cargo build --release -p velark-c --features kit`.
// ../include/velark_kit.h explains every event, setting and function.
//
// A node has a thread of its own for the network, and you take its events when you like. In Unity
// call Next from Update until it returns false. A node must only be used by one thread at a time.
// Experimental and unaudited, like the engine itself.
using System;
using System.Runtime.InteropServices;
using System.Text;

namespace Velark.Kit
{
    /// <summary>What happened. The comments name the fields of NodeEvent that are set.</summary>
    public enum NodeEventKind : uint
    {
        /// <summary>Peer, Key.</summary>
        Connected = 1,
        /// <summary>Peer, Reason, Code. Value is 1 if it dials again.</summary>
        Disconnected = 2,
        /// <summary>Error, Reason, Code. The last event: dispose of the node.</summary>
        Ended = 3,
        /// <summary>Something that was queued went wrong. Error, and Room if it was about one.</summary>
        Failed = 4,
        /// <summary>Server: Request, Peer, Key, Name, and Data is the ticket. Admit or TurnAway.</summary>
        JoinRequest = 5,
        /// <summary>Client: Request, Room, and Member is what we are.</summary>
        Joined = 6,
        /// <summary>Client: Request, Error, Code.</summary>
        JoinFailed = 7,
        /// <summary>Room, Member who said it, Data.</summary>
        Message = 8,
        /// <summary>Room, Member. On a server also Peer.</summary>
        MemberJoined = 9,
        /// <summary>Room, Member. On a server also Peer.</summary>
        MemberLeft = 10,
        /// <summary>Client: the server put us out. Room, Code.</summary>
        Removed = 11,
        /// <summary>Client: Room is the new one, Value the one that it was.</summary>
        Rejoined = 12,
        /// <summary>Client: Value is the room that it was. Error, Code.</summary>
        RejoinFailed = 13,
        /// <summary>Room, Item, Data. Value is 1 if it was removed.</summary>
        State = 14,
        /// <summary>Client: the state of Room is current again.</summary>
        Resynced = 15,
        /// <summary>Request, Peer, Method, Data. Answer or Refuse it.</summary>
        Call = 16,
        /// <summary>Request, Data.</summary>
        Answer = 17,
        /// <summary>Request, Error, Code.</summary>
        CallFailed = 18,
        /// <summary>Room, Member, Stream, StreamKind.</summary>
        StreamOpened = 19,
        /// <summary>The same with Number and Data. Value is when it was captured, in microseconds.</summary>
        Stream = 20,
        /// <summary>Room, Member, Stream.</summary>
        StreamClosed = 21,
        /// <summary>Our Stream, and Value is what it may use in bits per second.</summary>
        Bitrate = 22,
        /// <summary>Our Stream. Push a key frame.</summary>
        KeyWanted = 23,
        /// <summary>Peer. Code is 0 good, 1 fair, 2 poor. Value is the round trip in microseconds.</summary>
        Quality = 24,
        /// <summary>Request, Peer, and Data is the label. AcceptPipe or StopPipe.</summary>
        PipeOffered = 25,
        /// <summary>Request, Peer, Data: the next bytes of a pipe.</summary>
        PipeData = 26,
        /// <summary>Request, Peer. There is room again: WritePipe.</summary>
        PipeWritable = 27,
        /// <summary>Request, Peer. Without an Error nothing is missing. Else Error, and Code.</summary>
        PipeEnded = 28,
        /// <summary>Client: Request, Key of the other, Value is 1 if the new node is the server of the two.</summary>
        Introduced = 29
    }
    public enum StreamKind : uint { Voice = 0, Video = 1, Data = 2 }
    /// <summary>Who gets what members send: only members, the server too, or it alone.</summary>
    public enum Hear : uint { Off = 0, Too = 1, Alone = 2 }
    internal enum RouteTo : uint { Everyone = 0, Only = 1 }
    public enum Frame : uint { Key = 0, Delta = 1, Disposable = 2 }
    public enum EndReason : uint
    {
        None = 0, Local = 1, Remote = 2, Lost = 3, Version = 4, Violation = 5, Slow = 6, Replaced = 7,
        Shutdown = 8, Other = 9
    }
    public enum NodeSetting : uint
    {
        Sessions = 1, SessionsPerKey = 2, Strangers = 3, StrangersPerAddress = 4, IdleTimeoutMs = 5,
        MessageBytes = 6, Calls = 7, Rooms = 8, Members = 9, Streams = 10, IncomingStreams = 11,
        StateKeys = 12, StateBytes = 13, StateRate = 14, ReconnectMs = 15
    }

    /// <summary>Only what NodeEventKind names for this kind is set.</summary>
    public struct NodeEvent
    {
        public NodeEventKind Kind;
        public Error Error;
        public ulong Room, Peer, Value;
        public uint Request, Member, Stream, Number, Item, Method, Code;
        public StreamKind StreamKind;
        public EndReason Reason;
        /// <summary>Empty, but never null, for kinds without it.</summary>
        public byte[] Data;
        /// <summary>How much of Data it is. All of it, unless Next was given a buffer.</summary>
        public int Length;
        public string Name;
        /// <summary>Null for kinds without it.</summary>
        public byte[] Key;
    }

    /// <summary>Settings for one or more nodes.</summary>
    public sealed class NodeConfig : IDisposable
    {
        internal IntPtr At;

        public NodeConfig(Keys keys)
        {
            if (Native.velark_abi() != Native.Abi)
                throw new InvalidOperationException("this Velark library does not fit VelarkKit.cs");
            At = NativeKit.velark_node_config_new(keys.Secret);
        }
        ~NodeConfig() { Free(); }
        public void Dispose() { Free(); GC.SuppressFinalize(this); }
        void Free()
        {
            IntPtr at = At;
            At = IntPtr.Zero;
            if (at != IntPtr.Zero) NativeKit.velark_node_config_free(at);
        }

        public NodeConfig Set(NodeSetting setting, ulong value)
        {
            Native.Check(NativeKit.velark_node_config_set(At, (uint)setting, value));
            GC.KeepAlive(this);
            return this;
        }
        /// <summary>Let the holder of this key connect to a server.</summary>
        public NodeConfig Allow(byte[] key)
        {
            Native.Check(NativeKit.velark_node_config_allow(At, Native.Key(key)));
            GC.KeepAlive(this);
            return this;
        }
    }

    /// <summary>A server with rooms, or a client of one.</summary>
    public sealed class Node : IDisposable
    {
        /// <summary>The member number of the server.</summary>
        public const uint Server = 0;
        IntPtr at;

        Node(IntPtr at) { this.at = at; }
        ~Node() { Free(); }
        /// <summary>End all sessions, tell the peers, and stop. Takes a second at most.</summary>
        public void Dispose() { Free(); GC.SuppressFinalize(this); }
        void Free()
        {
            IntPtr old = at;
            at = IntPtr.Zero;
            if (old != IntPtr.Zero) NativeKit.velark_node_free(old);
        }
        IntPtr Open()
        {
            if (at == IntPtr.Zero) throw new ObjectDisposedException("Velark.Kit.Node");
            return at;
        }
        int Check(int code)
        {
            GC.KeepAlive(this);
            return Native.Check(code);
        }
        static UIntPtr Size(byte[] data) { return new UIntPtr((uint)data.Length); }

        /// <summary>Open a server at an address like "0.0.0.0:7000".</summary>
        public static Node Listen(NodeConfig config, string local)
        {
            IntPtr at;
            int code = NativeKit.velark_node_listen(config.At, local, out at);
            GC.KeepAlive(config);
            Native.Check(code);
            return new Node(at);
        }
        /// <summary>Start a client of the server that holds this key. Returns at once: a Connected
        /// or Ended event says how it went. Until then nothing else can be done.</summary>
        public static Node Connect(NodeConfig config, string remote, byte[] key)
        {
            IntPtr at;
            int code = NativeKit.velark_node_connect(config.At, remote, Native.Key(key), out at);
            GC.KeepAlive(config);
            Native.Check(code);
            return new Node(at);
        }

        /// <summary>The next event, waiting up to waitMs for it. False if there was none. Its
        /// data gets an array of its own, which is work for the garbage collector.</summary>
        public bool Next(out NodeEvent e, uint waitMs = 0) { return Next(null, out e, waitMs); }
        /// <summary>The same without garbage: the data is written to the start of your buffer,
        /// which is then e.Data, until you use the buffer again. Only what is longer than the
        /// buffer gets an array of its own. So always read the first e.Length bytes of e.Data.</summary>
        public bool Next(byte[] buffer, out NodeEvent e, uint waitMs = 0)
        {
            NativeKit.RawEvent raw;
            e = new NodeEvent { Data = buffer ?? Native.Nothing, Name = "" };
            if (Native.Check(NativeKit.velark_node_next(Open(), waitMs, out raw)) == 0) return false;
            e.Kind = (NodeEventKind)raw.Kind;
            e.Error = (Error)raw.Error;
            e.Room = raw.Room;
            e.Peer = raw.Peer;
            e.Value = raw.Value;
            e.Request = raw.Request;
            e.Member = raw.Member;
            e.Stream = raw.Stream;
            e.StreamKind = (StreamKind)raw.StreamKind;
            e.Number = raw.Number;
            e.Item = raw.Item;
            e.Method = raw.Method;
            e.Reason = (EndReason)raw.Reason;
            e.Code = raw.Code;
            e.Data = Native.Take(raw.Data, raw.Length, buffer, out e.Length);
            int length;
            byte[] name = Native.Take(raw.Name, raw.NameLength, null, out length);
            if (length > 0) e.Name = Encoding.UTF8.GetString(name);
            if (e.Kind == NodeEventKind.Connected || e.Kind == NodeEventKind.JoinRequest
                || e.Kind == NodeEventKind.Introduced) e.Key = raw.Key.ToArray();
            GC.KeepAlive(this);
            return true;
        }

        public string LocalAddress
        {
            get
            {
                byte[] text = new byte[64];
                Check(NativeKit.velark_node_local_address(Open(), text, Size(text)));
                return Native.Ascii(text);
            }
        }
        /// <summary>Server: let the holder of this key connect from now on.</summary>
        public void Allow(byte[] key) { Check(NativeKit.velark_node_allow(Open(), Native.Key(key))); }
        /// <summary>Server: end the sessions of a key and let it in no more.</summary>
        public void Revoke(byte[] key, byte code = 0)
        {
            Check(NativeKit.velark_node_revoke(Open(), Native.Key(key), code));
        }
        public void Disconnect(ulong peer, byte code = 0)
        {
            Check(NativeKit.velark_node_disconnect(Open(), peer, code));
        }

        // ---- straight to another client ----

        /// <summary>Server: suggest a direct connection to two clients, which both get Introduced.
        /// In that connection the host is the server, and the guest its client.</summary>
        public void Introduce(ulong host, ulong guest)
        {
            Check(NativeKit.velark_node_introduce(Open(), host, guest));
        }
        /// <summary>Client: go along with an Introduced. This tells the other the address of this
        /// device. The new node is for the two alone, with the settings of this one unless you give
        /// others. Connected says that it is there, and Ended that nothing comes of it. After a
        /// Disconnected it is of no more use.</summary>
        public Node Meet(uint request, NodeConfig config = null)
        {
            IntPtr direct;
            Check(NativeKit.velark_node_meet(Open(), request, config == null ? IntPtr.Zero : config.At, out direct));
            GC.KeepAlive(config);
            return new Node(direct);
        }
        /// <summary>Client: do not let the other wait.</summary>
        public void Decline(uint request) { Check(NativeKit.velark_node_decline(Open(), request)); }

        // ---- rooms ----

        /// <summary>Server: the room of this name, which is made if there is none. It stays when its
        /// last member leaves, with its state, until CloseRoom. Clients still ask to join it.</summary>
        public ulong OpenRoom(string name)
        {
            byte[] text = Encoding.UTF8.GetBytes(name);
            ulong room;
            Check(NativeKit.velark_node_open_room(Open(), text, Size(text), out room));
            return room;
        }
        /// <summary>Server: put everybody out, and end the room with its state.</summary>
        public void CloseRoom(ulong room, byte code = 0)
        {
            Check(NativeKit.velark_room_close(Open(), room, code));
        }
        /// <summary>Client: ask to join a room, with a ticket for the server to judge. Returns the
        /// Request that Joined or JoinFailed will have.</summary>
        public uint Join(string name, byte[] ticket = null)
        {
            byte[] text = Encoding.UTF8.GetBytes(name);
            if (ticket == null) ticket = Native.Nothing;
            uint request;
            Check(NativeKit.velark_node_join(Open(), text, Size(text), ticket, Size(ticket), out request));
            return request;
        }
        /// <summary>Server: let somebody in. Makes the room if there is none of this name, and such a
        /// room ends when its last member leaves.</summary>
        public ulong Admit(uint request, out uint member)
        {
            ulong room;
            Check(NativeKit.velark_node_admit(Open(), request, out room, out member));
            return room;
        }
        /// <summary>Server: keep somebody out.</summary>
        public void TurnAway(uint request, byte code = 0)
        {
            Check(NativeKit.velark_node_turn_away(Open(), request, code));
        }
        /// <summary>From a client to the server only. From the server to every member.</summary>
        public void Send(ulong room, byte[] data)
        {
            Check(NativeKit.velark_room_send(Open(), room, data, Size(data)));
        }
        /// <summary>Server: to one member. Say from whom if it is passed on.</summary>
        public void SendTo(ulong room, uint member, byte[] data, uint from = Server)
        {
            Check(NativeKit.velark_room_send_to(Open(), room, from, member, data, Size(data)));
        }
        /// <summary>Server: pass on what a member said to everybody else.</summary>
        public void SendToOthers(ulong room, uint from, byte[] data)
        {
            Check(NativeKit.velark_room_send_to_others(Open(), room, from, data, Size(data)));
        }
        /// <summary>Server: put a member out.</summary>
        public void Kick(ulong room, uint member, byte code = 0)
        {
            Check(NativeKit.velark_room_kick(Open(), room, member, code));
        }
        /// <summary>Client: no event of the room comes after this.</summary>
        public void Leave(ulong room) { Check(NativeKit.velark_room_leave(Open(), room)); }
        /// <summary>Who is in the room, ourselves included.</summary>
        public uint[] Members(ulong room)
        {
            uint[] members = new uint[1024];
            int count = Check(NativeKit.velark_room_members(Open(), room, members, new UIntPtr(1024)));
            Array.Resize(ref members, Math.Min(count, members.Length));
            return members;
        }
        /// <summary>Server: give an item of the shared state a value. All members get the newest,
        /// also those who join later.</summary>
        public void Set(ulong room, uint item, byte[] value)
        {
            Check(NativeKit.velark_room_set(Open(), room, item, value, Size(value)));
        }
        /// <summary>Server: the same for these members only. To others it is as if there were no
        /// such item. Every call names all it is for, and Set means everybody again.</summary>
        public void SetFor(ulong room, uint item, byte[] value, uint[] members)
        {
            UIntPtr count = (UIntPtr)members.Length;
            Check(NativeKit.velark_room_set_for(Open(), room, item, value, Size(value), members, count));
        }
        /// <summary>Server: take it away.</summary>
        public void Remove(ulong room, uint item) { Check(NativeKit.velark_room_remove(Open(), room, item)); }

        // ---- calls ----

        /// <summary>Ask a peer. For a client, 0 is the server. Returns the Request that Answer or
        /// CallFailed will have, after withinMs at the latest.</summary>
        public uint Call(uint method, byte[] data, uint withinMs = 5000, ulong peer = 0)
        {
            uint request;
            Check(NativeKit.velark_node_call(Open(), peer, method, data, Size(data), withinMs, out request));
            return request;
        }
        public void Answer(uint request, byte[] data)
        {
            Check(NativeKit.velark_node_answer(Open(), request, data, Size(data)));
        }
        public void Refuse(uint request, ushort code = 0)
        {
            Check(NativeKit.velark_node_refuse(Open(), request, code));
        }

        // ---- streams ----

        /// <summary>Start a stream to the members of a room. That of a server is for voice and data.</summary>
        public uint OpenStream(ulong room, StreamKind kind)
        {
            uint stream;
            Check(NativeKit.velark_room_open_stream(Open(), room, (uint)kind, out stream));
            return stream;
        }
        /// <summary>Server: the same for one member, and nobody else hears of it.</summary>
        public uint OpenStreamTo(ulong room, uint member, StreamKind kind)
        {
            uint stream;
            Check(NativeKit.velark_room_open_stream_to(Open(), room, member, (uint)kind, out stream));
            return stream;
        }
        /// <summary>Server: get what members send in streams of this kind.</summary>
        public void HearStreams(ulong room, StreamKind kind, Hear hear)
        {
            Check(NativeKit.velark_room_hear(Open(), room, (uint)kind, (uint)hear));
        }
        /// <summary>Server: only these members hear what a member sends, nobody if there are none,
        /// and with null everyone does again.</summary>
        public void Route(ulong room, uint member, uint[] listeners)
        {
            RouteTo route = listeners == null ? RouteTo.Everyone : RouteTo.Only;
            uint[] to = listeners ?? new uint[0];
            Check(NativeKit.velark_room_route(Open(), room, member, (uint)route, to, (UIntPtr)to.Length));
        }
        /// <summary>Server: the same for one stream, with its number from an event. For a stream of
        /// your own the member is Server and the number what OpenStream gave.</summary>
        public void RouteStream(ulong room, uint member, uint stream, uint[] listeners)
        {
            RouteTo route = listeners == null ? RouteTo.Everyone : RouteTo.Only;
            uint[] to = listeners ?? new uint[0];
            Check(NativeKit.velark_room_route_stream(Open(), room, member, stream, (uint)route, to, (UIntPtr)to.Length));
        }
        /// <summary>Send a frame that was captured at this time of a clock of your own. Never waits.
        /// False if it was dropped because too much is waiting.</summary>
        public bool Push(uint stream, ulong capturedUs, byte[] data, Frame frame = Frame.Key)
        {
            int code = NativeKit.velark_stream_push(Open(), stream, capturedUs, (uint)frame, data, Size(data));
            if (code == (int)Error.Full) return false;
            Check(code);
            return true;
        }
        public void CloseStream(uint stream) { Check(NativeKit.velark_stream_close(Open(), stream)); }

        // ---- pipes: files and all else that is large ----

        /// <summary>Start to send something. For a client, 0 is the server. The other side gets
        /// PipeOffered with the label. Returns the Request of every event of this pipe.</summary>
        public uint OpenPipe(byte[] label, ulong peer = 0)
        {
            uint pipe;
            Check(NativeKit.velark_node_open_pipe(Open(), peer, label, Size(label), out pipe));
            return pipe;
        }
        /// <summary>Take what PipeOffered offers. PipeData follows until PipeEnded.</summary>
        public void AcceptPipe(uint pipe) { Check(NativeKit.velark_pipe_accept(Open(), pipe)); }
        /// <summary>Send data from start on, as much as there is room for. Never waits. Returns where
        /// to go on. If that is not the end, do so at the next PipeWritable.</summary>
        public int WritePipe(uint pipe, byte[] data, int start = 0)
        {
            if (start < 0 || start > data.Length) throw new ArgumentOutOfRangeException("start");
            UIntPtr length = new UIntPtr((uint)(data.Length - start)), taken;
            if (start == data.Length) data = new byte[1];
            Check(NativeKit.velark_pipe_write(Open(), pipe, ref data[start % data.Length], length, out taken));
            return start + (int)taken.ToUInt32();
        }
        /// <summary>That was all. PipeEnded follows once the other side has all of it.</summary>
        public void FinishPipe(uint pipe) { Check(NativeKit.velark_pipe_finish(Open(), pipe)); }
        /// <summary>Refuse an offer, or stop reading or writing.</summary>
        public void StopPipe(uint pipe, ushort code = 0) { Check(NativeKit.velark_pipe_stop(Open(), pipe, code)); }
    }

    static class NativeKit
    {
        const string Library = Native.Library;
        const CallingConvention C = CallingConvention.Cdecl;

        [StructLayout(LayoutKind.Sequential)]
        internal struct RawEvent
        {
            public uint Kind;
            public int Error;
            public ulong Room, Peer, Value;
            public uint Request, Member, Stream, StreamKind, Number, Item, Method, Reason, Code, Reserved;
            public IntPtr Data;
            public UIntPtr Length;
            public IntPtr Name;
            public UIntPtr NameLength;
            public Native.RawKey Key;
        }

        [DllImport(Library, CallingConvention = C)] internal static extern IntPtr velark_node_config_new(byte[] secret);
        [DllImport(Library, CallingConvention = C)] internal static extern void velark_node_config_free(IntPtr config);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_config_set(IntPtr config, uint setting, ulong value);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_config_allow(IntPtr config, byte[] key);
        [DllImport(Library, CallingConvention = C, CharSet = CharSet.Ansi)] internal static extern int velark_node_listen(IntPtr config, string local, out IntPtr node);
        [DllImport(Library, CallingConvention = C, CharSet = CharSet.Ansi)] internal static extern int velark_node_connect(IntPtr config, string remote, byte[] key, out IntPtr node);
        [DllImport(Library, CallingConvention = C)] internal static extern void velark_node_free(IntPtr node);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_next(IntPtr node, uint waitMs, out RawEvent e);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_local_address(IntPtr node, [Out] byte[] text, UIntPtr capacity);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_allow(IntPtr node, byte[] key);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_revoke(IntPtr node, byte[] key, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_disconnect(IntPtr node, ulong peer, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_open_room(IntPtr node, byte[] name, UIntPtr nameLength, out ulong room);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_close(IntPtr node, ulong room, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_join(IntPtr node, byte[] name, UIntPtr nameLength, byte[] ticket, UIntPtr ticketLength, out uint request);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_admit(IntPtr node, uint request, out ulong room, out uint member);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_turn_away(IntPtr node, uint request, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_send(IntPtr node, ulong room, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_send_to(IntPtr node, ulong room, uint from, uint to, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_send_to_others(IntPtr node, ulong room, uint from, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_kick(IntPtr node, ulong room, uint member, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_leave(IntPtr node, ulong room);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_members(IntPtr node, ulong room, [Out] uint[] members, UIntPtr capacity);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_set(IntPtr node, ulong room, uint item, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_set_for(IntPtr node, ulong room, uint item, byte[] data, UIntPtr length, uint[] members, UIntPtr count);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_remove(IntPtr node, ulong room, uint item);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_call(IntPtr node, ulong peer, uint method, byte[] data, UIntPtr length, uint withinMs, out uint request);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_answer(IntPtr node, uint request, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_refuse(IntPtr node, uint request, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_open_stream(IntPtr node, ulong room, uint kind, out uint stream);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_open_stream_to(IntPtr node, ulong room, uint member, uint kind, out uint stream);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_introduce(IntPtr node, ulong host, ulong guest);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_meet(IntPtr node, uint request, IntPtr config, out IntPtr direct);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_decline(IntPtr node, uint request);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_hear(IntPtr node, ulong room, uint kind, uint hear);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_route(IntPtr node, ulong room, uint member, uint route, uint[] listeners, UIntPtr count);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_room_route_stream(IntPtr node, ulong room, uint member, uint stream, uint route, uint[] listeners, UIntPtr count);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_stream_push(IntPtr node, uint stream, ulong capturedUs, uint frame, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_stream_close(IntPtr node, uint stream);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_node_open_pipe(IntPtr node, ulong peer, byte[] label, UIntPtr length, out uint pipe);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_pipe_accept(IntPtr node, uint pipe);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_pipe_write(IntPtr node, uint pipe, ref byte data, UIntPtr length, out UIntPtr taken);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_pipe_finish(IntPtr node, uint pipe);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_pipe_stop(IntPtr node, uint pipe, uint code);
    }
}
