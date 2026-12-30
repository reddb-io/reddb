package dev.reddb.helpers;
public class HelperException extends RuntimeException {
    public HelperException(String message) { super(message); }
    public HelperException(String message, Throwable cause) { super(message, cause); }
    public static class InvalidArgument extends HelperException {
        public InvalidArgument(String message) { super(message); }
    }
    public static class NotFound extends HelperException {
        public NotFound(String message) { super(message); }
    }
    public static class InvalidResponse extends HelperException {
        public InvalidResponse(String message) { super(message); }
    }
    public static class QueueHandlerTimeout extends HelperException {
        public QueueHandlerTimeout(String message) { super(message); }
    }
}
