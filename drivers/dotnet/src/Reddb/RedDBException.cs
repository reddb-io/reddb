using System;
namespace Reddb;
public class RedDBException : Exception
{
    public RedDBException(string message) : base(message) { }
    public RedDBException(string message, Exception inner) : base(message, inner) { }
    public sealed class AuthRefused : RedDBException
    {
        public AuthRefused(string message) : base(message) { }
        public AuthRefused(string message, Exception inner) : base(message, inner) { }
    }
    public class ProtocolError : RedDBException
    {
        public ProtocolError(string message) : base(message) { }
        public ProtocolError(string message, Exception inner) : base(message, inner) { }
    }
    public sealed class EngineError : RedDBException
    {
        public EngineError(string message) : base(message) { }
        public EngineError(string message, Exception inner) : base(message, inner) { }
    }
    public sealed class ParamsUnsupported : RedDBException
    {
        public ParamsUnsupported(string message) : base(message) { }
    }
    public sealed class FrameTooLarge : ProtocolError
    {
        public FrameTooLarge(string message) : base(message) { }
    }
    public sealed class UnknownFlags : ProtocolError
    {
        public UnknownFlags(string message) : base(message) { }
    }
    public sealed class CompressedButNoZstd : ProtocolError
    {
        public CompressedButNoZstd(string message) : base(message) { }
        public CompressedButNoZstd(string message, Exception inner) : base(message, inner) { }
    }
}
