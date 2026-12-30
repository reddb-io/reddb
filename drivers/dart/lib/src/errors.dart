class RedDBError implements Exception {
  RedDBError(this.code, this.message, [this.details]);

  final String code;
  final String message;
  final Object? details;

  @override
  String toString() => 'RedDBError($code): $message';
}

class AuthRefused extends RedDBError {
  AuthRefused(String message, [Object? details])
      : super('AUTH_REFUSED', message, details);
}

class ProtocolError extends RedDBError {
  ProtocolError(String message, [Object? details])
      : super('PROTOCOL', message, details);
}

class EngineError extends RedDBError {
  EngineError(String message, [Object? details])
      : super('ENGINE', message, details);
}

class ParamsUnsupported extends RedDBError {
  ParamsUnsupported(String message) : super('PARAMS_UNSUPPORTED', message);
}

class FrameTooLarge extends RedDBError {
  FrameTooLarge(int size, int max)
      : super('FRAME_TOO_LARGE', 'frame $size > $max');
}

class UnknownFlags extends RedDBError {
  UnknownFlags(int flags)
      : super('FRAME_UNKNOWN_FLAGS', 'flags=0x${flags.toRadixString(16)}');
}

class CompressedButNoZstd extends RedDBError {
  CompressedButNoZstd()
      : super(
          'COMPRESSED_BUT_NO_ZSTD',
          'incoming frame has COMPRESSED flag but pure-Dart driver '
              "can't decompress zstd. Disable redwire compression server-side.",
        );
}

class EmbeddedUnsupported extends RedDBError {
  EmbeddedUnsupported([
    String message = 'embedded RedDB needs the native reddb_ffi library',
  ]) : super(
          'EMBEDDED_UNSUPPORTED',
          message,
        );
}

class InvalidUri extends RedDBError {
  InvalidUri(String message) : super('INVALID_URI', message);
}

class UnsupportedScheme extends RedDBError {
  UnsupportedScheme(String message) : super('UNSUPPORTED_SCHEME', message);
}

class InvalidArgument extends RedDBError {
  InvalidArgument(String message) : super('INVALID_ARGUMENT', message);
}

class InvalidResponse extends RedDBError {
  InvalidResponse(String message) : super('INVALID_RESPONSE', message);
}

class QueueHandlerTimeout extends RedDBError {
  QueueHandlerTimeout(String message) : super('QUEUE_HANDLER_TIMEOUT', message);
}

class NotFound extends RedDBError {
  NotFound(String message) : super('NOT_FOUND', message);
}
