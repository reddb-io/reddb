import 'dart:typed_data';

class Value {
  const Value._(this.kind, this.value);

  static const String kindBytes = 'bytes';
  static const String kindJson = 'json';
  static const String kindTimestamp = 'timestamp';
  static const String kindUuid = 'uuid';

  final String kind;
  final Object? value;

  static Value bytes(List<int> bytes) =>
      Value._(kindBytes, Uint8List.fromList(bytes));

  static Value json(Object? value) => Value._(kindJson, value);

  static Value timestamp(int seconds) => Value._(kindTimestamp, seconds);

  static Value uuid(String uuid) => Value._(kindUuid, uuid);
}
