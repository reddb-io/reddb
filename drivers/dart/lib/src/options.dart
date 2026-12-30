import 'dart:io' show SecurityContext;

class ConnectOptions {
  const ConnectOptions({
    this.clientName = 'reddb-dart/0.1.0',
    this.timeout = const Duration(seconds: 30),
    this.token,
    this.username,
    this.password,
    this.tls,
  });

  final String clientName;
  final Duration timeout;

  final String? token;

  final String? username;
  final String? password;

  final TlsOptions? tls;

  ConnectOptions copyWith({
    String? clientName,
    Duration? timeout,
    String? token,
    String? username,
    String? password,
    TlsOptions? tls,
  }) {
    return ConnectOptions(
      clientName: clientName ?? this.clientName,
      timeout: timeout ?? this.timeout,
      token: token ?? this.token,
      username: username ?? this.username,
      password: password ?? this.password,
      tls: tls ?? this.tls,
    );
  }
}

class TlsOptions {
  const TlsOptions({
    this.context,
    this.servername,
    this.allowInsecure = false,
    this.alpnProtocols = const ['redwire/1'],
  });

  final SecurityContext? context;

  final String? servername;

  final bool allowInsecure;

  final List<String> alpnProtocols;
}
