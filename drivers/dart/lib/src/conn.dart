import 'dart:typed_data';

abstract class Conn {
  Future<Uint8List> query(String sql, {List<Object?>? params});

  Future<Uint8List> insert(String collection, Map<String, dynamic> payload);

  Future<Uint8List> bulkInsert(
    String collection,
    List<Map<String, dynamic>> rows,
  );

  Future<Uint8List> get(String collection, String id);

  Future<Uint8List> delete(String collection, String id);

  Future<void> ping();

  Future<void> close();
}
