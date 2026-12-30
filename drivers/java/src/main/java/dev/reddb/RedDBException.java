package dev.reddb;
public class RedDBException extends RuntimeException {
    public RedDBException(String message) { super(message); }
    public RedDBException(String message, Throwable cause) { super(message, cause); }
    public static class AuthRefused extends RedDBException {
        public AuthRefused(String message) { super(message); }
    }
    public static class ProtocolError extends RedDBException {
        public ProtocolError(String message) { super(message); }
        public ProtocolError(String message, Throwable cause) { super(message, cause); }
    }
    public static class EngineError extends RedDBException {
        public EngineError(String message) { super(message); }
    }
    public static class ParamsUnsupported extends RedDBException {
        public ParamsUnsupported(String message) { super(message); }
    }
    public static class FrameTooLarge extends ProtocolError {
        public FrameTooLarge(String message) { super(message); }
    }
    public static class UnknownFlags extends ProtocolError {
        public UnknownFlags(String message) { super(message); }
    }
    public static class CompressedButNoZstd extends ProtocolError {
        public CompressedButNoZstd(String message) { super(message); }
        public CompressedButNoZstd(String message, Throwable cause) { super(message, cause); }
    }
}
