import 'dart:typed_data';

abstract class ZstdCodec {
  Uint8List? encode(Uint8List data);

  Uint8List? decode(Uint8List data);
}
