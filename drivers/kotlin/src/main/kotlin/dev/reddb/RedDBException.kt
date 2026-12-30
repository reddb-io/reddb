package dev.reddb
public sealed class RedDBException(message: String, cause: Throwable? = null) : RuntimeException(message, cause) {
    public class AuthRefused(message: String) : RedDBException(message)
    public open class ProtocolError(message: String, cause: Throwable? = null) : RedDBException(message, cause)
    public class EngineError(message: String) : RedDBException(message)
    public class ParamsUnsupported(message: String) : RedDBException(message)
    public class FrameTooLarge(message: String) : ProtocolError(message)
    public class UnknownFlags(message: String) : ProtocolError(message)
    public class CompressedButNoZstd(message: String, cause: Throwable? = null) : ProtocolError(message, cause)
}
