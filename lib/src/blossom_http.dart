import 'dart:convert';
import 'dart:typed_data';

import 'package:http/http.dart' as http;
import 'package:ndk/ndk.dart';

/// Kind of the event a Blossom request authorizes itself with (BUD-11).
const blossomAuthorizationKind = 24242;

/// A server's answer to one Blossom request, or why none came back.
class BlossomAnswer {
  /// HTTP status, or null when no answer came back: see [error].
  final int? statusCode;

  /// The server's `X-Reason` header, to show but never to branch on.
  final String? reason;

  /// Why no answer came back.
  final String? error;

  const BlossomAnswer({this.statusCode, this.reason, this.error});

  bool get isSuccess {
    final code = statusCode;
    return code != null && code >= 200 && code < 300;
  }

  @override
  String toString() => switch (statusCode) {
    null => error ?? 'no answer',
    final code when reason == null => 'HTTP $code',
    final code => 'HTTP $code: $reason',
  };
}

/// The unsigned kind 24242 event authorizing an upload of [sha256] to
/// [servers] (BUD-11), scoped to their domains. Each of [pinFor] is a `p`
/// tag: the servers pin the blob for those pubkeys instead of the signer
/// (Blob pinning BUD).
Nip01Event uploadAuthorization({
  required String pubkey,
  required String sha256,
  required Iterable<String> servers,
  required int createdAt,
  required Duration validity,
  Iterable<String> pinFor = const [],
}) => Nip01Event(
  pubKey: pubkey,
  kind: blossomAuthorizationKind,
  createdAt: createdAt,
  content: 'Upload blob',
  tags: [
    ['t', 'upload'],
    ['x', sha256],
    ['expiration', '${createdAt + validity.inSeconds}'],
    for (final domain in servers.map((s) => Uri.parse(s).host).toSet())
      ['server', domain],
    for (final pubkey in pinFor) ['p', pubkey],
  ],
);

/// The `Authorization` header carrying [event], in base64url without padding
/// (BUD-11).
String authorizationHeader(Nip01Event event) {
  final json = jsonEncode(Nip01EventModel.fromEntity(event).toJson());
  return 'Nostr ${base64Url.encode(utf8.encode(json)).replaceAll('=', '')}';
}

/// Asks [server] whether it would accept the blob, before sending it (BUD-06).
/// Completing [abort] aborts the request.
Future<BlossomAnswer> checkUpload(
  http.Client client,
  String server, {
  required String sha256,
  required int size,
  required String authorization,
  String? contentType,
  Future<void>? abort,
}) => _answer(
  client,
  http.AbortableRequest(
      'HEAD',
      Uri.parse('$server/upload'),
      abortTrigger: abort,
    )
    ..headers.addAll({
      'Authorization': authorization,
      'X-SHA-256': sha256,
      'X-Content-Length': '$size',
      'X-Content-Type': ?contentType,
    }),
);

/// Sends the blob to [server] (BUD-02). Completing [abort] aborts the request.
Future<BlossomAnswer> upload(
  http.Client client,
  String server, {
  required Uint8List bytes,
  required String sha256,
  required String authorization,
  String? contentType,
  Future<void>? abort,
}) => _answer(
  client,
  http.AbortableRequest('PUT', Uri.parse('$server/upload'), abortTrigger: abort)
    ..headers.addAll({
      'Authorization': authorization,
      'X-SHA-256': sha256,
      'Content-Type': ?contentType,
    })
    ..bodyBytes = bytes,
);

Future<BlossomAnswer> _answer(
  http.Client client,
  http.BaseRequest request,
) async {
  try {
    final response = await http.Response.fromStream(await client.send(request));
    return BlossomAnswer(
      statusCode: response.statusCode,
      reason: response.headers['x-reason'],
    );
  } catch (e) {
    return BlossomAnswer(error: e.toString());
  }
}
