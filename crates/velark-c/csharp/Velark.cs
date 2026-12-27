// velark-native for C#: .NET, .NET Framework, Mono and Unity. Needs this file and the library.
// The syntax stays at C# 5 for old compilers. ../include/velark.h explains the settings.
//
// A socket must only be used by one thread at a time, and timers only run inside Poll. In Unity
// call it from Update until it returns false. Experimental and unaudited, like the engine itself.
using System;
using System.Runtime.InteropServices;
using System.Text;

namespace Velark
{
    public enum Mode : uint { Unordered = 1, Latest = 2, Reliable = 3 }
    public enum EventKind : uint { Connected = 1, Message = 2, Closed = 3 }
    public enum CloseReason : uint
    {
        None = 0, Local = 1, Peer = 2, Idle = 3, HandshakeTimeout = 4, Protocol = 5, Superseded = 6
    }
    public enum ChannelSetting : uint
    {
        Priority = 1, MaxMessage = 2, QueueBytes = 3, MaxAgeMs = 4, Window = 5, Ordered = 6, Repair = 7,
        /// <summary>1 allows ConnectEarly. Both ends need it.</summary>
        Early = 8,
        /// <summary>1 repairs lost unordered messages at once, for input.</summary>
        Prompt = 9
    }
    public enum Setting : uint
    {
        MaxSessions = 1, MaxSessionsPerPeer = 2, MaxStrangers = 3, MaxStrangersPerHost = 4,
        SessionQueueBytes = 5, IdleTimeoutMs = 6, KeepaliveMs = 7, Padding = 8
    }
    public enum Stat : uint
    {
        RttUs = 1, MinRttUs = 2, RttVariationUs = 3, LossPpm = 4, SendRate = 5, QueuedBytes = 6,
        PacketsSent = 7, PacketsReceived = 8, PacketsLost = 9, MessagesDropped = 10
    }
    public enum Error
    {
        None = 0, Argument = -1, Address = -2, Config = -3, System = -4, NotConnected = -5,
        UnknownChannel = -6, TooLarge = -7, Full = -8, Internal = -9,
        // Only from Velark.Kit.
        Gone = -10, Refused = -11, WrongRole = -12, NotRun = -13, Unknown = -14, Unsupported = -15
    }

    public sealed class VelarkException : Exception
    {
        public readonly Error Code;
        internal VelarkException(int code) : base(Native.Text(code)) { Code = (Error)code; }
    }

    /// <summary>Something that happened.</summary>
    public struct Event
    {
        public EventKind Kind;
        public uint Session;
        public byte Channel;
        public CloseReason Reason;
        /// <summary>What the peer gave to Close.</summary>
        public ushort Code;
        /// <summary>The message. Empty, but never null, for other kinds.</summary>
        public byte[] Data;
        /// <summary>How much of Data is the message. All of it, unless Poll was given a buffer.</summary>
        public int Length;
        /// <summary>Whose session it is, if Kind is Connected. Otherwise null.</summary>
        public byte[] Key;
    }

    public sealed class Keys
    {
        public readonly byte[] Secret;
        public readonly byte[] Public;
        Keys(byte[] secret, byte[] open) { Secret = secret; Public = open; }

        public static Keys Generate()
        {
            byte[] secret = new byte[32], open = new byte[32];
            Native.Check(Native.velark_key_generate(secret, open));
            return new Keys(secret, open);
        }
        /// <summary>From a secret key that was stored.</summary>
        public static Keys FromSecret(byte[] secret)
        {
            byte[] open = new byte[32];
            Native.Check(Native.velark_key_public(Native.Key(secret), open));
            return new Keys((byte[])secret.Clone(), open);
        }
    }

    /// <summary>Settings for one or more sockets. Both ends need the same channels.</summary>
    public sealed class Config : IDisposable
    {
        internal IntPtr At;

        public Config(Keys keys)
        {
            if (Native.velark_abi() != Native.Abi)
                throw new InvalidOperationException("this Velark library does not fit Velark.cs");
            At = Native.velark_config_new(keys.Secret);
        }
        ~Config() { Free(); }
        public void Dispose() { Free(); GC.SuppressFinalize(this); }
        void Free()
        {
            IntPtr at = At;
            At = IntPtr.Zero;
            if (at != IntPtr.Zero) Native.velark_config_free(at);
        }

        public Config Channel(byte id, Mode mode)
        {
            Native.Check(Native.velark_config_channel(At, id, (uint)mode));
            GC.KeepAlive(this);
            return this;
        }
        public Config Set(byte channel, ChannelSetting setting, ulong value)
        {
            Native.Check(Native.velark_config_channel_set(At, channel, (uint)setting, value));
            GC.KeepAlive(this);
            return this;
        }
        public Config Set(Setting setting, ulong value)
        {
            Native.Check(Native.velark_config_set(At, (uint)setting, value));
            GC.KeepAlive(this);
            return this;
        }
        public Config Allow(byte[] key)
        {
            Native.Check(Native.velark_config_allow(At, Native.Key(key)));
            GC.KeepAlive(this);
            return this;
        }
    }

    public sealed class Socket : IDisposable
    {
        IntPtr at;

        Socket(IntPtr at) { this.at = at; }
        ~Socket() { Free(); }
        /// <summary>Close the socket. Peers are not told, so Close their sessions first.</summary>
        public void Dispose() { Free(); GC.SuppressFinalize(this); }
        void Free()
        {
            IntPtr old = at;
            at = IntPtr.Zero;
            if (old != IntPtr.Zero) Native.velark_free(old);
        }
        IntPtr Open()
        {
            if (at == IntPtr.Zero) throw new ObjectDisposedException("Velark.Socket");
            return at;
        }

        /// <summary>Open a server at an address like "0.0.0.0:7000".</summary>
        public static Socket Listen(Config config, string local)
        {
            IntPtr at;
            Native.Check(Native.velark_listen(config.At, local, out at));
            GC.KeepAlive(config);
            return new Socket(at);
        }
        /// <summary>Start a session with the holder of a key. Returns at once: a Connected or
        /// Closed event says how it went. Without a local address the system chooses.</summary>
        public static Socket Connect(Config config, string remote, byte[] key, out uint session,
                                     string local = null)
        {
            IntPtr at;
            int code = Native.velark_connect(config.At, local, remote, Native.Key(key), out at, out session);
            GC.KeepAlive(config);
            Native.Check(code);
            return new Socket(at);
        }

        /// <summary>The same, faster for those who were here before: the message, of up to 1000
        /// bytes or null for none, travels with the handshake. With the token of an earlier session
        /// its answer takes one round trip and not two. Without one nothing is saved yet. Its
        /// channel needs ChannelSetting.Early on both ends. CAREFUL: whoever steals the key of the
        /// server can read such a message later, and can make them up. No secrets in it.</summary>
        public static Socket ConnectEarly(Config config, string remote, byte[] key, byte channel,
                                          byte[] message, out uint session, byte[] token = null,
                                          string local = null)
        {
            if (token != null && token.Length != 36) throw new ArgumentException("a token has 36 bytes");
            IntPtr at;
            int length = message == null ? 0 : message.Length;
            int code = Native.velark_connect_early(config.At, local, remote, Native.Key(key), token, channel,
                                                   message, new UIntPtr((uint)length), out at, out session);
            GC.KeepAlive(config);
            Native.Check(code);
            return new Socket(at);
        }
        /// <summary>For the next ConnectEarly to this server. It works once, for up to an hour. Null
        /// if there is none: only connected sessions of ConnectEarly have one.</summary>
        public byte[] Token(uint session)
        {
            byte[] token = new byte[36];
            int code = Native.velark_resume_token(Open(), session, token);
            GC.KeepAlive(this);
            if (code == (int)Error.NotConnected) return null;
            Native.Check(code);
            return token;
        }

        /// <summary>The next event, waiting up to waitMs for it. False if there was none. Each
        /// message gets an array of its own, which is work for the garbage collector.</summary>
        public bool Poll(out Event e, uint waitMs = 0) { return Poll(null, out e, waitMs); }
        /// <summary>The same without garbage: a message is written to the start of your buffer,
        /// which is then e.Data, until you use the buffer again. Only one that is longer than the
        /// buffer gets an array of its own. So always read the first e.Length bytes of e.Data.</summary>
        public bool Poll(byte[] buffer, out Event e, uint waitMs = 0)
        {
            Native.RawEvent raw;
            int got = Native.Check(Native.velark_poll(Open(), waitMs, out raw));
            e = new Event { Data = buffer ?? Native.Nothing };
            if (got == 0) return false;
            e.Kind = (EventKind)raw.Kind;
            e.Session = raw.Session;
            e.Channel = (byte)raw.Channel;
            e.Reason = (CloseReason)raw.Reason;
            e.Code = (ushort)raw.Code;
            e.Data = Native.Take(raw.Data, raw.Length, buffer, out e.Length);
            if (e.Kind == EventKind.Connected) e.Key = raw.Key.ToArray();
            GC.KeepAlive(this);
            return true;
        }

        /// <summary>False if too much is waiting: poll, then try again.</summary>
        public bool Send(uint session, byte channel, byte[] data) { return Send(session, channel, data, data.Length); }
        /// <summary>The same with the first bytes of a buffer.</summary>
        public bool Send(uint session, byte channel, byte[] data, int length)
        {
            if (length < 0 || length > data.Length) throw new ArgumentOutOfRangeException("length");
            int code = Native.velark_send(Open(), session, channel, data, new UIntPtr((uint)length));
            GC.KeepAlive(this);
            if (code == (int)Error.Full) return false;
            Native.Check(code);
            return true;
        }
        /// <summary>End a session and tell the peer a code.</summary>
        public void Close(uint session, ushort code = 0)
        {
            Native.Check(Native.velark_close(Open(), session, code));
            GC.KeepAlive(this);
        }
        public void Allow(byte[] key)
        {
            Native.Check(Native.velark_allow(Open(), Native.Key(key)));
            GC.KeepAlive(this);
        }
        /// <summary>End the sessions of a key and let it in no more.</summary>
        public void Revoke(byte[] key)
        {
            Native.Check(Native.velark_revoke(Open(), Native.Key(key)));
            GC.KeepAlive(this);
        }
        /// <summary>Move a client to another local address.</summary>
        public void Rebind(string local)
        {
            Native.Check(Native.velark_rebind(Open(), local));
            GC.KeepAlive(this);
        }
        public ulong Read(uint session, Stat stat)
        {
            ulong value;
            Native.Check(Native.velark_stat(Open(), session, (uint)stat, out value));
            GC.KeepAlive(this);
            return value;
        }
        public string LocalAddress
        {
            get
            {
                byte[] text = new byte[64];
                Native.Check(Native.velark_local_address(Open(), text, new UIntPtr(64)));
                GC.KeepAlive(this);
                return Native.Ascii(text);
            }
        }
        public string PeerAddress(uint session)
        {
            byte[] text = new byte[64];
            Native.Check(Native.velark_peer_address(Open(), session, text, new UIntPtr(64)));
            GC.KeepAlive(this);
            return Native.Ascii(text);
        }
    }

    static class Native
    {
        // On iOS a game cannot load a library, so there it is linked in.
#if UNITY_IOS && !UNITY_EDITOR
        internal const string Library = "__Internal";
#else
        internal const string Library = "velark_c";
#endif
        const CallingConvention C = CallingConvention.Cdecl;
        internal const uint Abi = 1;

        [StructLayout(LayoutKind.Sequential)]
        internal struct RawEvent
        {
            public uint Kind, Session, Channel, Reason, Code;
            public IntPtr Data;
            public UIntPtr Length;
            public RawKey Key;
        }
        /// An array here would be made anew for every event.
        [StructLayout(LayoutKind.Sequential)]
        internal struct RawKey
        {
            public uint a, b, c, d, e, f, g, h;
            internal byte[] ToArray()
            {
                byte[] key = new byte[32];
                uint[] parts = { a, b, c, d, e, f, g, h };
                Buffer.BlockCopy(parts, 0, key, 0, 32);
                return key;
            }
        }

        internal static readonly byte[] Nothing = new byte[0];
        /// Copy into the buffer if there is one and it is long enough, or else into a new array.
        internal static byte[] Take(IntPtr from, UIntPtr size, byte[] buffer, out int length)
        {
            length = checked((int)size.ToUInt64());
            if (length == 0) return buffer ?? Nothing;
            if (buffer == null || buffer.Length < length) buffer = new byte[length];
            Marshal.Copy(from, buffer, 0, length);
            return buffer;
        }

        internal static int Check(int code)
        {
            if (code < 0) throw new VelarkException(code);
            return code;
        }
        internal static byte[] Key(byte[] key)
        {
            // The library reads 32 bytes, whatever we give it.
            if (key == null || key.Length != 32) throw new ArgumentException("a key has 32 bytes");
            return key;
        }
        internal static string Text(int code) { return Marshal.PtrToStringAnsi(velark_error_text(code)); }
        internal static string Ascii(byte[] text)
        {
            return Encoding.ASCII.GetString(text, 0, Array.IndexOf(text, (byte)0));
        }

        [DllImport(Library, CallingConvention = C)] internal static extern uint velark_abi();
        [DllImport(Library, CallingConvention = C)] static extern IntPtr velark_error_text(int error);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_key_generate([Out] byte[] secret, [Out] byte[] open);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_key_public(byte[] secret, [Out] byte[] open);
        [DllImport(Library, CallingConvention = C)] internal static extern IntPtr velark_config_new(byte[] secret);
        [DllImport(Library, CallingConvention = C)] internal static extern void velark_config_free(IntPtr config);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_config_channel(IntPtr config, uint id, uint mode);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_config_channel_set(IntPtr config, uint id, uint setting, ulong value);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_config_set(IntPtr config, uint setting, ulong value);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_config_allow(IntPtr config, byte[] key);
        [DllImport(Library, CallingConvention = C, CharSet = CharSet.Ansi)] internal static extern int velark_listen(IntPtr config, string local, out IntPtr socket);
        [DllImport(Library, CallingConvention = C, CharSet = CharSet.Ansi)] internal static extern int velark_connect(IntPtr config, string local, string remote, byte[] key, out IntPtr socket, out uint session);
        [DllImport(Library, CallingConvention = C, CharSet = CharSet.Ansi)] internal static extern int velark_connect_early(IntPtr config, string local, string remote, byte[] key, byte[] token, uint channel, byte[] data, UIntPtr length, out IntPtr socket, out uint session);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_resume_token(IntPtr socket, uint session, [Out] byte[] token);
        [DllImport(Library, CallingConvention = C)] internal static extern void velark_free(IntPtr socket);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_poll(IntPtr socket, uint waitMs, out RawEvent e);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_send(IntPtr socket, uint session, uint channel, byte[] data, UIntPtr length);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_close(IntPtr socket, uint session, uint code);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_allow(IntPtr socket, byte[] key);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_revoke(IntPtr socket, byte[] key);
        [DllImport(Library, CallingConvention = C, CharSet = CharSet.Ansi)] internal static extern int velark_rebind(IntPtr socket, string local);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_stat(IntPtr socket, uint session, uint stat, out ulong value);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_local_address(IntPtr socket, [Out] byte[] text, UIntPtr capacity);
        [DllImport(Library, CallingConvention = C)] internal static extern int velark_peer_address(IntPtr socket, uint session, [Out] byte[] text, UIntPtr capacity);
    }
}
