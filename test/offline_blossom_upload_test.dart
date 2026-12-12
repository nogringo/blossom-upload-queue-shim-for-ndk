import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:blossom_cache/blossom_cache.dart';
import 'package:blossom_upload_queue_shim_for_ndk/blossom_upload_queue_shim_for_ndk.dart';
import 'package:blossom_upload_queue_shim_for_ndk/sembast_store.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:idb_shim/idb_client_memory.dart' hide Database;
import 'package:ndk/ndk.dart';
import 'package:sembast/sembast_memory.dart';
import 'package:test/test.dart';

/// Hex sha256 placeholder. The cache treats it as an opaque key.
final _sha = 'a' * 64;

const _shimHolder = 'blossom_upload_queue_shim:blob_uploads';

Uint8List _bytes() => Uint8List.fromList(List<int>.generate(8, (i) => i));

/// The requests of one attempt, as the servers saw them: those carrying the
/// same authorization, which the shim signs once per attempt.
typedef FakeAttempt = ({
  List<String> servers,
  String? sha256,
  String? contentType,
  int? contentLength,
  String? pubkey,
  String header,
  Map<String, dynamic> authorization,
});

/// A fake Blossom network behind [client], with a [sign] function that signs
/// for any account.
class FakeBlossom {
  /// `PUT /upload` answers per server. A server without one is unreachable.
  final Map<String, http.Response Function()> responders = {};

  /// `HEAD /upload` answers per server, 200 when absent.
  final Map<String, http.Response Function()> checkResponders = {};

  /// Thrown by every `HEAD /upload` until cleared.
  Object? checkError;

  /// Thrown by [sign] until cleared.
  Object? signError;

  /// Awaited before a `PUT /upload` to that server is answered.
  Future<void> Function(String server)? beforeUpload;

  /// Awaited before a `HEAD /upload` to that server is answered.
  Future<void> Function(String server)? beforeCheck;

  /// Requests aborted before they were answered, in order.
  final List<http.Request> aborted = [];

  final List<http.Request> _uploads = [];
  final List<http.Request> _checks = [];
  final Set<String> _signed = {};

  /// Honors `abortTrigger` the way `IOClient` and `BrowserClient` do.
  late final http.Client client = MockClient.streaming((base, body) async {
    final request = http.Request(base.method, base.url)
      ..headers.addAll(base.headers)
      ..bodyBytes = await body.toBytes();
    final answer = Completer<http.Response>();
    if (base case http.Abortable(:final abortTrigger?)) {
      unawaited(
        abortTrigger.whenComplete(() {
          if (answer.isCompleted) return;
          aborted.add(request);
          answer.completeError(http.RequestAbortedException(base.url));
        }),
      );
    }
    _answer(request).then(
      (response) {
        if (!answer.isCompleted) answer.complete(response);
      },
      onError: (Object error, StackTrace stack) {
        if (!answer.isCompleted) answer.completeError(error, stack);
      },
    );
    final response = await answer.future;
    return http.StreamedResponse(
      http.ByteStream.fromBytes(response.bodyBytes),
      response.statusCode,
      headers: response.headers,
    );
  });

  Future<http.Response> _answer(http.Request request) async {
    final server = request.url.toString().replaceFirst(RegExp(r'/upload$'), '');
    if (request.method == 'HEAD') {
      _checks.add(request);
      await beforeCheck?.call(server);
      if (checkError != null) throw checkError!;
      return checkResponders[server]?.call() ?? http.Response('', 200);
    }
    _uploads.add(request);
    await beforeUpload?.call(server);
    final responder = responders[server];
    if (responder == null) throw http.ClientException('unreachable');
    return responder();
  }

  SignEventFn get sign => (event) async {
    if (signError != null) throw signError!;
    _signed.add(event.id);
    return event.copyWith(sig: 'fake-sig');
  };

  /// Upload attempts, in order.
  List<FakeAttempt> get calls => _attempts(_uploads);

  /// BUD-06 check attempts, in order.
  List<FakeAttempt> get checkCalls => _attempts(_checks);

  void ackAll(List<String> servers) {
    for (final s in servers) {
      responders[s] = () => http.Response('{}', 201);
    }
  }

  void fail(String server, {String error = 'connection refused'}) {
    responders[server] = () => throw http.ClientException(error);
  }

  void answer(String server, int statusCode, {String? reason}) =>
      responders[server] = () => _status(statusCode, reason);

  void answerCheck(String server, int statusCode, {String? reason}) =>
      checkResponders[server] = () => _status(statusCode, reason);

  static http.Response _status(int statusCode, String? reason) =>
      http.Response('', statusCode, headers: {'x-reason': ?reason});

  List<FakeAttempt> _attempts(List<http.Request> requests) {
    final byAuthorization = <String, List<http.Request>>{};
    for (final request in requests) {
      final id = decodeAuthorization(request)['id'] as String;
      byAuthorization.putIfAbsent(id, () => []).add(request);
    }
    return [
      for (final group in byAuthorization.values)
        _attempt(group, decodeAuthorization(group.first)),
    ];
  }

  FakeAttempt _attempt(
    List<http.Request> group,
    Map<String, dynamic> authorization,
  ) {
    final first = group.first;
    final isCheck = first.method == 'HEAD';
    return (
      servers: [
        for (final r in group)
          r.url.toString().replaceFirst(RegExp(r'/upload$'), ''),
      ],
      sha256: first.headers['x-sha-256'],
      contentType: isCheck
          ? first.headers['x-content-type']
          : first.headers['content-type'],
      contentLength: isCheck
          ? int.tryParse(first.headers['x-content-length'] ?? '')
          : first.bodyBytes.length,
      pubkey: _signed.contains(authorization['id'])
          ? authorization['pubkey'] as String
          : null,
      header: first.headers['authorization']!,
      authorization: authorization,
    );
  }
}

/// The kind 24242 event in [request]'s `Authorization: Nostr` header.
Map<String, dynamic> decodeAuthorization(http.BaseRequest request) {
  final token = request.headers['authorization']!.substring('Nostr '.length);
  return jsonDecode(utf8.decode(base64Url.decode(base64Url.normalize(token))))
      as Map<String, dynamic>;
}

/// Answers kind 10063 lookups from a table, `unavailable` when absent.
class FakeServerLists {
  final Map<String, UrlListLookup> answers = {};
  final List<String> calls = [];
  Completer<void>? gate;

  void set(String pubkey, UrlListKind kind, UrlListLookup answer) =>
      answers['${kind.name}|$pubkey'] = answer;

  void servers(String pubkey, List<String> urls) => this
    ..set(pubkey, UrlListKind.outbox, const UrlListLookup.notFound())
    ..set(pubkey, UrlListKind.blossom, UrlListLookup.found(urls));

  UrlListFn get fn => (pubkey, kind, outboxRelays) async {
    final id = '${kind.name}|$pubkey';
    calls.add(id);
    await gate?.future;
    return answers[id] ?? const UrlListLookup.unavailable('offline');
  };
}

Future<BlossomCache> _openCache() =>
    IdbBlossomCache.open(factory: newIdbFactoryMemory());

Future<QueuedBlobUpload> _waitFor(
  OfflineBlossomUpload outbox,
  String sha,
  bool Function(QueuedBlobUpload r) predicate, {
  String? pubkey,
}) async {
  for (var i = 0; i < 200; i++) {
    final r = await outbox.get(sha, pubkey: pubkey);
    if (r != null && predicate(r)) return r;
    await Future.delayed(const Duration(milliseconds: 5));
  }
  throw TimeoutException('condition not met for $sha');
}

void main() {
  late Database db;
  late UploadQueueStore store;
  late BlossomCache cache;

  setUp(() async {
    db = await newDatabaseFactoryMemory().openDatabase('test.db');
    store = SembastUploadQueueStore(db);
    cache = await _openCache();
    await cache.put(_bytes(), sha256: _sha, type: 'image/png');
  });

  tearDown(() async {
    await db.close();
  });

  test(
    'upload persists immediately and marks delivered once every server acks',
    () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a', 'https://b']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 10),
      );

      final record = await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a', 'https://b']),
      );
      expect(record.status, BlobUploadStatus.pending);

      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      expect(
        delivered.ackedServers,
        unorderedEquals(['https://a', 'https://b']),
      );
      expect(delivered.lastErrors, isEmpty);
      expect(fake.calls.length, 1);
      expect(fake.calls.single.contentType, 'image/png');

      await outbox.dispose();
    },
  );

  test('partial success leaves remaining servers pending', () async {
    final fake = FakeBlossom();
    fake.ackAll(['https://a']);
    fake.fail('https://b', error: 'quota exceeded');
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 5),
    );

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a', 'https://b']),
    );

    final pending = await _waitFor(outbox, _sha, (r) => r.attempts >= 1);
    expect(pending.status, BlobUploadStatus.pending);
    expect(pending.ackedServers, ['https://a']);
    expect(pending.remainingServers, ['https://b']);
    expect(pending.lastErrors['https://b'], contains('quota exceeded'));

    await outbox.dispose();
  });

  test('retryNow only targets remaining servers', () async {
    final fake = FakeBlossom();
    fake.ackAll(['https://a']);
    fake.fail('https://b');
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 1),
    );

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a', 'https://b']),
    );
    await _waitFor(outbox, _sha, (r) => r.attempts >= 1);

    fake.ackAll(['https://b']);
    await outbox.retryNow();
    final delivered = await _waitFor(
      outbox,
      _sha,
      (r) => r.status == BlobUploadStatus.delivered,
    );

    expect(delivered.ackedServers, unorderedEquals(['https://a', 'https://b']));
    expect(fake.calls.last.servers, ['https://b']);

    await outbox.dispose();
  });

  test(
    'reupload() forces a push to every server without losing acks or delivered status',
    () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a', 'https://b']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a', 'https://b']),
      );
      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      final originalDeliveredAt = delivered.deliveredAt!;
      final attemptsBefore = delivered.attempts;

      fake.responders.clear();
      fake.ackAll(['https://a']);
      fake.fail('https://b', error: 'temporary glitch');

      await outbox.reupload(_sha);

      final after = await _waitFor(
        outbox,
        _sha,
        (r) => r.attempts > attemptsBefore,
      );
      expect(
        after.ackedServers,
        unorderedEquals(['https://a', 'https://b']),
        reason: 'past acks must be monotonic',
      );
      expect(after.status, BlobUploadStatus.delivered);
      expect(
        after.deliveredAt,
        originalDeliveredAt,
        reason: 'deliveredAt is a historical fact and must not move',
      );
      expect(after.lastErrors, isEmpty);
      expect(
        fake.calls.last.servers,
        unorderedEquals(['https://a', 'https://b']),
      );

      await outbox.dispose();
    },
  );

  test(
    'reupload(sha, server:) adds a new server and only pushes to it',
    () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );

      fake.fail('https://c');
      await outbox.reupload(_sha, server: 'https://c');

      final withC = await _waitFor(
        outbox,
        _sha,
        (r) => r.servers.contains('https://c') && r.attempts >= 2,
      );
      expect(withC.servers, containsAll(['https://a', 'https://c']));
      expect(
        withC.status,
        BlobUploadStatus.pending,
        reason: 'a new unacked server demotes the entry from delivered',
      );
      expect(withC.ackedServers, [
        'https://a',
      ], reason: 'the original ack stays monotonic');
      expect(withC.remainingServers, ['https://c']);
      expect(fake.calls.last.servers, ['https://c']);

      await outbox.dispose();
    },
  );

  test(
    'reupload(sha, server:) on an already-acked server re-pushes without losing the ack',
    () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      final attemptsBefore = delivered.attempts;
      final originalDeliveredAt = delivered.deliveredAt!;

      fake.responders.clear();
      fake.fail('https://a');
      await outbox.reupload(_sha, server: 'https://a');

      final after = await _waitFor(
        outbox,
        _sha,
        (r) => r.attempts > attemptsBefore,
      );
      expect(after.ackedServers, ['https://a']);
      expect(after.status, BlobUploadStatus.delivered);
      expect(after.deliveredAt, originalDeliveredAt);
      expect(after.lastErrors, isEmpty);
      expect(fake.calls.last.servers, ['https://a']);

      await outbox.dispose();
    },
  );

  test('upload() throws on empty servers', () async {
    final outbox = OfflineBlossomUpload(
      httpClient: FakeBlossom().client,
      cache: cache,
      store: store,
    );
    expect(
      () => outbox.upload(sha256: _sha, serverSet: const UrlSet.explicit([])),
      throwsArgumentError,
    );
    await outbox.dispose();
  });

  test('upload() throws when the blob is not in the cache', () async {
    final outbox = OfflineBlossomUpload(
      httpClient: FakeBlossom().client,
      cache: cache,
      store: store,
    );
    final missing = 'b' * 64;
    expect(
      () => outbox.upload(
        sha256: missing,
        serverSet: const UrlSet.explicit(['https://a']),
      ),
      throwsStateError,
    );
    await outbox.dispose();
  });

  test('duplicate upload() merges servers and rearms', () async {
    final fake = FakeBlossom();
    fake.ackAll(['https://a']);
    fake.fail('https://b');
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 1),
    );

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a']),
    );
    await _waitFor(outbox, _sha, (r) => r.attempts >= 1);

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://b']),
    );
    final merged = await _waitFor(outbox, _sha, (r) => r.servers.length == 2);
    expect(merged.servers, containsAll(['https://a', 'https://b']));

    await outbox.dispose();
  });

  test(
    'server URLs are normalized (case, trailing slash) on storage',
    () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://blob.example']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit([
          'HTTPS://Blob.Example/',
          'https://blob.example',
        ]),
      );
      final r = await _waitFor(outbox, _sha, (r) => r.attempts >= 1);
      expect(r.servers, ['https://blob.example']);

      await outbox.dispose();
    },
  );

  test('a signing failure is recorded on remaining servers', () async {
    final fake = FakeBlossom()
      ..ackAll(['https://a'])
      ..signError = StateError('no signer');
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 1),
    );

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a']),
      pubkey: 'alice-pubkey',
    );
    final r = await _waitFor(
      outbox,
      _sha,
      (r) => r.attempts >= 1,
      pubkey: 'alice-pubkey',
    );
    expect(r.status, BlobUploadStatus.pending);
    expect(r.lastErrors['https://a'], contains('no signer'));
    expect(fake.calls, isEmpty);

    await outbox.dispose();
  });

  test('dispose() blocks further public calls', () async {
    final outbox = OfflineBlossomUpload(
      httpClient: FakeBlossom().client,
      cache: cache,
      store: store,
    );
    await outbox.dispose();
    expect(
      () => outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      ),
      throwsStateError,
    );
    expect(() => outbox.remove(_sha), throwsStateError);
  });

  test(
    'bytes evicted from cache mid-flight surface a "missing" error and keep pending',
    () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 5),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );

      // Force a re-attempt against a server we haven't covered, after wiping
      // the bytes from the cache.
      fake.responders.clear();
      fake.ackAll(['https://b']);
      // Manually unpin first since cache.delete bypasses the pin flag check
      // anyway, but be explicit.
      await cache.delete(_sha);

      await outbox.reupload(_sha, server: 'https://b');
      final after = await _waitFor(
        outbox,
        _sha,
        (r) => r.servers.contains('https://b') && r.attempts >= 2,
      );
      expect(after.status, BlobUploadStatus.pending);
      expect(after.lastErrors['https://b'], contains('blob bytes missing'));
      expect(
        fake.calls.where((c) => c.servers.contains('https://b')),
        isEmpty,
        reason: 'no network call should fire when bytes are gone',
      );

      await outbox.dispose();
    },
  );

  test('shim pins on upload and unpins on delivered', () async {
    final fake = FakeBlossom();
    fake.ackAll(['https://a']);
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 1),
    );

    final initial = await cache.head(_sha);
    expect(initial!.pinned, isFalse);

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a']),
    );
    expect((await cache.head(_sha))!.pinnedBy, [_shimHolder]);

    await _waitFor(outbox, _sha, (r) => r.status == BlobUploadStatus.delivered);
    // The unpin follows the delivered write; dispose waits for it.
    await outbox.dispose();
    expect((await cache.head(_sha))!.pinned, isFalse);
  });

  test('shim does not unpin a caller-owned pin', () async {
    // Caller pins before the shim ever sees the blob.
    await cache.pin(_sha);

    final fake = FakeBlossom();
    fake.ackAll(['https://a']);
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 1),
    );

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a']),
    );
    await _waitFor(outbox, _sha, (r) => r.status == BlobUploadStatus.delivered);
    await outbox.dispose();

    expect((await cache.head(_sha))!.pinnedBy, [BlossomCache.defaultHolder]);
  });

  test('a caller pin applied after upload survives delivery', () async {
    final fake = FakeBlossom();
    fake.fail('https://a');
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(milliseconds: 1),
    );

    await outbox.upload(
      sha256: _sha,
      serverSet: const UrlSet.explicit(['https://a']),
    );
    await cache.pin(_sha);
    fake.ackAll(['https://a']);
    await outbox.retryNow();
    await _waitFor(outbox, _sha, (r) => r.status == BlobUploadStatus.delivered);
    await outbox.dispose();

    expect((await cache.head(_sha))!.pinnedBy, [BlossomCache.defaultHolder]);
  });

  test('moves pins left by 0.8.0 to the shim holder', () async {
    final raw = stringMapStoreFactory.store('blob_uploads');
    final legacy = QueuedBlobUpload(
      sha256: _sha,
      contentType: 'image/png',
      servers: const ['https://a'],
      ackedServers: const [],
      lastErrors: const {},
      attempts: 0,
      firstAttemptAt: null,
      lastAttemptAt: null,
      nextAttemptAt: 0,
      deliveredAt: null,
      createdAt: 0,
    );
    await raw.record(legacy.key).put(db, {
      ...legacy.toMap(),
      'pinnedByShim': true,
    });
    await cache.pin(_sha);

    final fake = FakeBlossom();
    fake.fail('https://a');
    final outbox = OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      cache: cache,
      store: store,
      initialBackoff: const Duration(seconds: 30),
    );
    await outbox.retryNow();
    await outbox.dispose();

    expect((await cache.head(_sha))!.pinnedBy, [_shimHolder]);
    expect(
      (await raw.record(legacy.key).get(db))!.containsKey('pinnedByShim'),
      isFalse,
    );
  });

  group('account binding', () {
    const alice = 'alice-pubkey';
    const bob = 'bob-pubkey';

    test('pubkey is persisted and forwarded to the uploader', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
        pubkey: alice,
      );

      expect(delivered.pubkey, alice);
      expect(fake.calls.single.pubkey, alice);
      expect(
        await outbox.get(_sha),
        isNull,
        reason: 'the account-less key must stay free',
      );

      await outbox.dispose();
    });

    test('the same blob queued by two accounts yields two records', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a', 'https://b']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://b']),
        pubkey: bob,
      );

      final all = await outbox.listAll();
      expect(all.length, 2);
      expect(all.singleWhere((r) => r.pubkey == alice).servers, const [
        'https://a',
      ], reason: 'bob must not widen alice\'s target list');
      expect(all.singleWhere((r) => r.pubkey == bob).servers, const [
        'https://b',
      ]);

      await outbox.dispose();
    });

    test('an entry whose account cannot sign is deferred untouched', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
        canSignFor: (pubkey) => pubkey == bob,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.retryNow();
      await Future.delayed(const Duration(milliseconds: 50));

      expect(fake.calls, isEmpty, reason: 'alice cannot sign right now');
      final record = await outbox.get(_sha, pubkey: alice);
      expect(record!.status, BlobUploadStatus.pending);
      expect(
        record.attempts,
        0,
        reason: 'deferring must not burn an attempt or arm the backoff',
      );
      expect(record.lastErrors, isEmpty);

      await outbox.dispose();
    });

    test('a deferred entry resumes once its account can sign again', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      var loggedIn = false;
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
        canSignFor: (_) => loggedIn,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.retryNow();
      await Future.delayed(const Duration(milliseconds: 20));
      expect(fake.calls, isEmpty);

      loggedIn = true;
      await outbox.retryNow();

      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
        pubkey: alice,
      );
      expect(delivered.attempts, 1, reason: 'the deferrals cost nothing');
      expect(fake.calls.single.pubkey, alice);

      await outbox.dispose();
    });

    test('an account-less entry is attempted without a signer check', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(milliseconds: 1),
        canSignFor: (_) => false,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      expect(fake.calls.single.pubkey, isNull);

      await outbox.dispose();
    });
  });

  group('local data clearing', () {
    const alice = 'alice-pubkey';
    const bob = 'bob-pubkey';

    test('clearLocalAccountData only removes that account', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: bob,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );

      await outbox.clearLocalAccountData(pubkey: alice);

      expect(await outbox.get(_sha, pubkey: alice), isNull);
      expect(await outbox.get(_sha, pubkey: bob), isNotNull);
      expect(
        await outbox.get(_sha),
        isNotNull,
        reason: 'account-less entries are not owned by any account',
      );

      await outbox.dispose();
    });

    test('clearing one account keeps the pin a sibling still needs', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: bob,
      );
      expect((await cache.head(_sha))!.pinned, isTrue);

      await outbox.clearLocalAccountData(pubkey: alice);
      expect(
        (await cache.head(_sha))!.pinned,
        isTrue,
        reason: 'bob still owes an upload',
      );

      await outbox.clearLocalAccountData(pubkey: bob);
      expect((await cache.head(_sha))!.pinned, isFalse);

      await outbox.dispose();
    });

    test(
      'a delivered account does not unpin while another is pending',
      () async {
        final fake = FakeBlossom();
        fake.ackAll(['https://a']);
        fake.fail('https://b');
        final outbox = OfflineBlossomUpload(
          httpClient: fake.client,
          signEvent: fake.sign,
          cache: cache,
          store: store,
          initialBackoff: const Duration(seconds: 30),
        );

        await outbox.upload(
          sha256: _sha,
          serverSet: const UrlSet.explicit(['https://b']),
          pubkey: bob,
        );
        await outbox.upload(
          sha256: _sha,
          serverSet: const UrlSet.explicit(['https://a']),
          pubkey: alice,
        );

        await _waitFor(
          outbox,
          _sha,
          (r) => r.status == BlobUploadStatus.delivered,
          pubkey: alice,
        );
        expect(
          (await cache.head(_sha))!.pinned,
          isTrue,
          reason: 'bob would lose the bytes to eviction',
        );

        await outbox.dispose();
      },
    );

    test('both clear methods are idempotent', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );

      await outbox.clearLocalAccountData(pubkey: alice);
      await outbox.clearLocalAccountData(pubkey: alice);
      await outbox.clearLocalAccountData(pubkey: 'never-seen-pubkey');
      await outbox.clearAllLocalData();
      await outbox.clearAllLocalData();

      expect(await outbox.listAll(), isEmpty);
      expect((await cache.head(_sha))!.pinned, isFalse);

      await outbox.dispose();
    });

    test('clearAllLocalData empties the store and releases our pin', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );

      await outbox.clearAllLocalData();

      expect(await outbox.listAll(), isEmpty);
      expect((await cache.head(_sha))!.pinned, isFalse);
      expect(
        await cache.get(_sha),
        isNotNull,
        reason: 'blob bytes belong to the caller, not to the shim',
      );

      await outbox.dispose();
    });

    test('clearAllLocalData leaves a caller-owned pin alone', () async {
      await cache.pin(_sha);

      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await outbox.clearAllLocalData();

      expect((await cache.head(_sha))!.pinned, isTrue);

      await outbox.dispose();
    });

    test('remove deletes a pending entry and releases our pin', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await outbox.remove(_sha);

      expect(await outbox.get(_sha), isNull);
      expect((await cache.head(_sha))!.pinned, isFalse);
      expect(await cache.get(_sha), isNotNull);

      await outbox.dispose();
    });

    test('remove only touches the record it names', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(seconds: 30),
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: bob,
      );
      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );

      await outbox.remove(_sha, pubkey: alice);

      expect(await outbox.get(_sha, pubkey: alice), isNull);
      expect(await outbox.get(_sha, pubkey: bob), isNotNull);
      expect(await outbox.get(_sha), isNotNull);
      expect(
        (await cache.head(_sha))!.pinnedBy,
        unorderedEquals([_shimHolder, '$_shimHolder:$bob']),
      );

      await outbox.dispose();
    });

    test('remove deletes a delivered entry', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      await outbox.remove(_sha);

      expect(await outbox.listAll(), isEmpty);

      await outbox.dispose();
    });

    test('remove of a missing record leaves a caller pin alone', () async {
      await cache.pin(_sha);
      final outbox = OfflineBlossomUpload(
        httpClient: FakeBlossom().client,
        cache: cache,
        store: store,
      );

      await outbox.remove(_sha);
      await outbox.remove(_sha, pubkey: alice);
      await outbox.remove('b' * 64);

      expect((await cache.head(_sha))!.pinnedBy, [BlossomCache.defaultHolder]);

      await outbox.dispose();
    });

    test('remove aborts an attempt in flight for good', () async {
      final gate = Completer<void>();
      final fake = FakeBlossom()
        ..ackAll(['https://a'])
        ..beforeUpload = (_) => gate.future;
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        cache: cache,
        store: store,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await Future.delayed(const Duration(milliseconds: 20));
      await outbox.remove(_sha);
      gate.complete();
      await outbox.dispose();

      expect(fake.aborted.single.method, 'PUT');
      expect(await outbox.get(_sha), isNull);
      expect((await cache.head(_sha))!.pinned, isFalse);
    });
  });

  group('enqueue and sync', () {
    const alice = 'alice-pubkey';
    const bob = 'bob-pubkey';

    test('enqueue persists and pins without attempting', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
      );

      final record = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await Future.delayed(const Duration(milliseconds: 20));

      expect(record.status, BlobUploadStatus.pending);
      expect(fake.calls, isEmpty);
      expect((await outbox.get(_sha))!.attempts, 0);
      expect((await cache.head(_sha))!.pinnedBy, [_shimHolder]);

      await outbox.dispose();
    });

    test('sync delivers enqueued entries and reports them', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      final report = await outbox.sync();

      expect(report.delivered.single.sha256, _sha);
      expect(report.failed, isEmpty);
      expect(report.skipped, isEmpty);
      expect((await cache.head(_sha))!.pinned, isFalse);

      final again = await outbox.sync();
      expect(again.delivered, isEmpty, reason: 'delivered entries are done');
      expect(fake.calls.length, 1);

      await outbox.dispose();
    });

    test('sync ignores the backoff', () async {
      final fake = FakeBlossom();
      fake.fail('https://a');
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        initialBackoff: const Duration(minutes: 5),
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      final first = await outbox.sync();
      expect(
        first.failed.single.lastErrors['https://a'],
        contains('connection refused'),
      );

      fake.ackAll(['https://a']);
      final second = await outbox.sync();
      expect(second.delivered.single.sha256, _sha);
      expect(fake.calls.length, 2);

      await outbox.dispose();
    });

    test('sync skips entries whose account cannot sign', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
        canSignFor: (pubkey) => pubkey == bob,
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: bob,
      );
      final report = await outbox.sync();

      expect(report.delivered.single.pubkey, bob);
      expect(report.skipped.single.pubkey, alice);
      expect(report.skipped.single.attempts, 0);
      expect(fake.calls.single.pubkey, bob);

      await outbox.dispose();
    });

    test('sync(pubkey:) only attempts that account', () async {
      final fake = FakeBlossom();
      fake.ackAll(['https://a']);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
        pubkey: alice,
      );
      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      final report = await outbox.sync(pubkey: alice);

      expect(report.delivered.single.pubkey, alice);
      expect((await outbox.get(_sha))!.status, BlobUploadStatus.pending);

      await outbox.dispose();
    });

    test('sync keeps at most `concurrency` attempts in flight', () async {
      var active = 0;
      var peak = 0;
      final fake = FakeBlossom()
        ..ackAll(['https://a'])
        ..beforeUpload = (_) async {
          if (++active > peak) peak = active;
          await Future.delayed(const Duration(milliseconds: 5));
          active--;
        };
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        cache: cache,
        store: store,
      );

      for (var i = 0; i < 6; i++) {
        final sha = '$i' * 64;
        await cache.put(_bytes(), sha256: sha);
        await outbox.enqueue(
          sha256: sha,
          serverSet: const UrlSet.explicit(['https://a']),
        );
      }
      final report = await outbox.sync(concurrency: 2);

      expect(report.delivered.length, 6);
      expect(peak, 2);

      await outbox.dispose();
    });

    test('sync waits for an attempt already in flight', () async {
      final gate = Completer<void>();
      final fake = FakeBlossom()
        ..ackAll(['https://a'])
        ..beforeUpload = (_) => gate.future;
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        cache: cache,
        store: store,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      final syncing = outbox.sync();
      await Future.delayed(const Duration(milliseconds: 20));
      gate.complete();
      final report = await syncing;

      expect(report.delivered.single.sha256, _sha);
      expect(
        fake.calls,
        hasLength(1),
        reason: 'joining must not start a duplicate push',
      );

      await outbox.dispose();
    });

    test('sync rejects a concurrency below 1', () async {
      final outbox = OfflineBlossomUpload(
        httpClient: FakeBlossom().client,
        cache: cache,
        store: store,
      );
      expect(() => outbox.sync(concurrency: 0), throwsArgumentError);
      await outbox.dispose();
    });
  });

  group('server sets', () {
    const alice = 'alice-pubkey';

    OfflineBlossomUpload outboxFor(FakeBlossom fake, FakeServerLists? lists) =>
        OfflineBlossomUpload(
          httpClient: fake.client,
          signEvent: fake.sign,
          serverListFn: lists?.fn,
          cache: cache,
          store: store,
          initialBackoff: const Duration(minutes: 5),
        );

    test('persists unresolved and pinned without a lookup', () async {
      final lists = FakeServerLists()..gate = Completer<void>();
      final fake = FakeBlossom()..ackAll(['https://a']);
      final outbox = outboxFor(fake, lists);

      final record = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.blossom(alice),
      );
      expect(record.status, BlobUploadStatus.pending);
      expect(record.servers, isEmpty);
      expect(record.pendingServerSet, isA<BlossomUrls>());
      expect(lists.calls, isEmpty);
      expect((await cache.head(_sha))!.pinnedBy, [_shimHolder]);

      lists
        ..servers(alice, ['https://A/'])
        ..gate!.complete();
      final report = await outbox.sync();
      final delivered = report.delivered.single;
      expect(delivered.servers, ['https://a']);
      expect(delivered.pendingServerSet, isNull);
      expect(fake.calls.single.servers, ['https://a']);
      expect((await cache.head(_sha))!.pinned, isFalse);

      await outbox.dispose();
    });

    test('an unavailable lookup backs off and is retried', () async {
      final lists = FakeServerLists();
      final fake = FakeBlossom()..ackAll(['https://a']);
      final outbox = outboxFor(fake, lists);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.blossom(alice),
      );
      final first = await outbox.sync();
      final waiting = first.failed.single;
      expect(waiting.resolutionAttempts, 1);
      expect(waiting.resolutionError, contains('offline'));
      expect(waiting.attempts, 0);
      expect(fake.calls, isEmpty);

      lists.servers(alice, ['https://a']);
      final second = await outbox.sync();
      final delivered = second.delivered.single;
      expect(delivered.resolutionAttempts, 0);
      expect(delivered.resolutionError, isNull);

      await outbox.dispose();
    });

    test('falls back to default servers without a server list', () async {
      final lists = FakeServerLists()
        ..set(alice, UrlListKind.outbox, const UrlListLookup.notFound())
        ..set(alice, UrlListKind.blossom, const UrlListLookup.notFound());
      final fake = FakeBlossom()..ackAll(['https://default']);
      final outbox = outboxFor(fake, lists);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.fallback([
          UrlSet.blossom(alice),
          UrlSet.explicit(['https://default']),
        ]),
      );
      final report = await outbox.sync();
      expect(report.delivered.single.servers, ['https://default']);

      await outbox.dispose();
    });

    test('a set yielding no server stays pending and is retried', () async {
      final lists = FakeServerLists()
        ..set(alice, UrlListKind.outbox, const UrlListLookup.notFound())
        ..set(alice, UrlListKind.blossom, const UrlListLookup.notFound());
      final fake = FakeBlossom()..ackAll(['https://a']);
      final outbox = outboxFor(fake, lists);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.blossom(alice),
      );
      final first = await outbox.sync();
      expect(
        first.failed.single.resolutionError,
        'server set resolved to no server',
      );
      expect(first.failed.single.pendingServerSet, isNotNull);
      expect(fake.calls, isEmpty);

      lists.servers(alice, ['https://a']);
      final second = await outbox.sync();
      expect(second.delivered.single.servers, ['https://a']);

      await outbox.dispose();
    });

    test('freezes servers at the first resolution', () async {
      final lists = FakeServerLists()..servers(alice, ['https://a']);
      final fake = FakeBlossom()..fail('https://a');
      final outbox = outboxFor(fake, lists);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.blossom(alice),
      );
      await outbox.sync();
      lists.servers(alice, ['https://b']);
      final report = await outbox.sync();

      expect(report.failed.single.servers, ['https://a']);
      expect(fake.calls.map((c) => c.servers), [
        ['https://a'],
        ['https://a'],
      ]);
      expect(lists.calls, ['outbox|$alice', 'blossom|$alice']);

      await outbox.dispose();
    });

    test('a union with explicit servers resolves as a whole', () async {
      final lists = FakeServerLists()
        ..servers(alice, ['https://b', 'https://a']);
      final fake = FakeBlossom()..ackAll(['https://a', 'https://b']);
      final outbox = outboxFor(fake, lists);

      final record = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.union([
          UrlSet.explicit(['https://a']),
          UrlSet.blossom(alice),
        ]),
      );
      expect(record.servers, isEmpty);

      final report = await outbox.sync();
      expect(report.delivered.single.servers, ['https://a', 'https://b']);

      await outbox.dispose();
    });

    test('a set without lookup resolves at enqueue time', () async {
      final fake = FakeBlossom();
      final outbox = outboxFor(fake, null);

      final record = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.fallback([
          UrlSet.explicit([]),
          UrlSet.explicit(['https://b']),
        ]),
      );
      expect(record.servers, ['https://b']);
      expect(record.pendingServerSet, isNull);

      await outbox.dispose();
    });

    test('a new set on a delivered entry reopens it', () async {
      final lists = FakeServerLists()..servers(alice, ['https://b']);
      final fake = FakeBlossom()..ackAll(['https://a', 'https://b']);
      final outbox = outboxFor(fake, lists);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await outbox.sync();

      final reopened = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.blossom(alice),
      );
      expect(reopened.status, BlobUploadStatus.pending);
      expect((await cache.head(_sha))!.pinnedBy, [_shimHolder]);

      final report = await outbox.sync();
      final delivered = report.delivered.single;
      expect(delivered.servers, ['https://a', 'https://b']);
      expect(fake.calls.last.servers, ['https://b']);
      expect((await cache.head(_sha))!.pinned, isFalse);

      await outbox.dispose();
    });

    test('a set already covered by acks delivers without uploading', () async {
      final lists = FakeServerLists()..servers(alice, ['https://a']);
      final fake = FakeBlossom()..ackAll(['https://a']);
      final outbox = outboxFor(fake, lists);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit(['https://a']),
      );
      await outbox.sync();
      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.blossom(alice),
      );
      final report = await outbox.sync();

      expect(report.delivered.single.status, BlobUploadStatus.delivered);
      expect(fake.calls.length, 1);

      await outbox.dispose();
    });

    test('an unresolved set survives a restart', () async {
      final fake = FakeBlossom()..ackAll(['https://a']);
      final first = outboxFor(fake, FakeServerLists());
      await first.enqueue(sha256: _sha, serverSet: const UrlSet.blossom(alice));
      await first.sync();
      await first.dispose();

      final second = outboxFor(
        fake,
        FakeServerLists()..servers(alice, ['https://a']),
      );
      final report = await second.sync();
      expect(report.delivered.single.servers, ['https://a']);

      await second.dispose();
    });

    test('dispose abandons a resolution waiting on a lookup', () async {
      final lists = FakeServerLists()..gate = Completer<void>();
      final outbox = outboxFor(FakeBlossom(), lists);

      await outbox.upload(sha256: _sha, serverSet: const UrlSet.blossom(alice));
      while (lists.calls.isEmpty) {
        await Future.delayed(const Duration(milliseconds: 5));
      }
      await outbox.dispose().timeout(const Duration(seconds: 1));

      final record = await store.get(_sha);
      expect(record!.pendingServerSet, isA<BlossomUrls>());
      expect(record.resolutionAttempts, 0);
      lists.gate!.complete();
    });

    test('rejects invalid arguments', () async {
      final outbox = outboxFor(FakeBlossom(), null);
      await expectLater(
        outbox.enqueue(sha256: _sha, serverSet: const UrlSet.blossom(alice)),
        throwsStateError,
      );

      final withLookup = outboxFor(FakeBlossom(), FakeServerLists());
      for (final serverSet in const [
        UrlSet.explicit([]),
        UrlSet.explicit(['', ' /']),
        UrlSet.fallback([UrlSet.explicit([]), UrlSet.union([])]),
        UrlSet.dm(alice),
        UrlSet.fallback([UrlSet.blossom(alice), UrlSet.outbox(alice)]),
      ]) {
        await expectLater(
          withLookup.enqueue(sha256: _sha, serverSet: serverSet),
          throwsArgumentError,
        );
      }
      expect(await withLookup.listAll(), isEmpty);

      await outbox.dispose();
      await withLookup.dispose();
    });
  });

  group('refusals', () {
    const a = 'https://a';
    const b = 'https://b';
    const alice = 'alice-pubkey';

    OfflineBlossomUpload outboxFor(
      FakeBlossom fake, {
      int checkUploadMinSize = 0,
    }) => OfflineBlossomUpload(
      httpClient: fake.client,
      signEvent: fake.sign,
      checkUploadMinSize: checkUploadMinSize,
      cache: cache,
      store: store,
    );

    for (final status in [413, 415]) {
      test('a $status refuses the server for good', () async {
        final fake = FakeBlossom()
          ..ackAll([a])
          ..answer(b, status, reason: 'no thanks');
        final outbox = outboxFor(fake);

        await outbox.enqueue(
          sha256: _sha,
          serverSet: const UrlSet.explicit([a, b]),
        );
        final report = await outbox.sync();

        final entry = report.rejected.single;
        expect(entry.status, BlobUploadStatus.rejected);
        expect(entry.ackedServers, [a]);
        expect(entry.rejectedServers, {b: 'HTTP $status: no thanks'});
        expect(entry.lastErrors, isEmpty);
        expect(entry.remainingServers, isEmpty);
        expect((await cache.head(_sha))!.pinned, isFalse);
        expect(await outbox.watchPending().first, isEmpty);

        final again = await outbox.sync();
        expect(again.rejected, isEmpty);
        expect(fake.calls.length, 1, reason: 'a refusal is not retried');

        await outbox.dispose();
      });
    }

    test('any other status stays retryable', () async {
      final fake = FakeBlossom()..answer(a, 402);
      final outbox = outboxFor(fake);

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      final report = await outbox.sync();

      final entry = report.failed.single;
      expect(entry.status, BlobUploadStatus.pending);
      expect(entry.rejectedServers, isEmpty);
      expect(entry.lastErrors[a], 'HTTP 402');

      await outbox.dispose();
    });

    test('a refusal without a reason keeps its status code', () async {
      final fake = FakeBlossom()..answer(a, 413);
      final outbox = outboxFor(fake);

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      final report = await outbox.sync();

      expect(report.rejected.single.rejectedServers, {a: 'HTTP 413'});

      await outbox.dispose();
    });

    test('enqueue keeps a refusal', () async {
      final fake = FakeBlossom()..answer(a, 413);
      final outbox = outboxFor(fake);

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      await outbox.sync();
      final again = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a]),
      );
      await outbox.sync();

      expect(again.status, BlobUploadStatus.rejected);
      expect((await cache.head(_sha))!.pinned, isFalse);
      expect(fake.calls.length, 1);

      await outbox.dispose();
    });

    test('reupload(sha, server:) tries a refused server again', () async {
      final fake = FakeBlossom()
        ..ackAll([a])
        ..answer(b, 413);
      final outbox = outboxFor(fake);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a, b]),
      );
      await outbox.sync();

      fake.ackAll([b]);
      final reopened = await outbox.reupload(_sha, server: b);
      expect(reopened!.status, BlobUploadStatus.pending);
      expect(reopened.rejectedServers, isEmpty);

      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      expect(delivered.ackedServers, unorderedEquals([a, b]));
      expect(fake.calls.last.servers, [b]);

      await outbox.dispose();
    });

    test('reupload(sha) tries every refused server again', () async {
      final fake = FakeBlossom()
        ..ackAll([a])
        ..answer(b, 415);
      final outbox = outboxFor(fake);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a, b]),
      );
      await outbox.sync();

      fake.ackAll([b]);
      final reopened = await outbox.reupload(_sha);
      expect(reopened!.status, BlobUploadStatus.pending);

      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      expect(delivered.rejectedServers, isEmpty);
      expect(fake.calls.last.servers, unorderedEquals([a, b]));

      await outbox.dispose();
    });

    test('a server refusing the check never receives the blob', () async {
      final fake = FakeBlossom()
        ..ackAll([a, b])
        ..answerCheck(b, 413, reason: 'max 10 MB');
      final outbox = outboxFor(fake);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a, b]),
        pubkey: alice,
      );
      final report = await outbox.sync();

      final check = fake.checkCalls.single;
      expect(check.sha256, _sha);
      expect(check.contentLength, _bytes().length);
      expect(check.servers, [a, b]);
      expect(check.contentType, 'image/png');
      expect(check.pubkey, alice);
      expect(fake.calls.single.servers, [a]);
      expect(
        fake.calls.single.authorization,
        check.authorization,
        reason: 'one signature covers the check and the upload',
      );
      expect(report.rejected.single.rejectedServers, {
        b: 'HTTP 413: max 10 MB',
      });

      await outbox.dispose();
    });

    test('a refusal from every server skips the upload', () async {
      final fake = FakeBlossom()
        ..ackAll([a])
        ..answerCheck(a, 413);
      final outbox = outboxFor(fake);

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      final report = await outbox.sync();

      expect(fake.calls, isEmpty);
      expect(report.rejected.single.attempts, 1);

      await outbox.dispose();
    });

    test('an inconclusive check lets the upload go ahead', () async {
      final fake = FakeBlossom()
        ..ackAll([a, b])
        ..answerCheck(a, 404)
        ..answerCheck(b, 401);
      final outbox = outboxFor(fake);

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a, b]),
      );
      final report = await outbox.sync();

      expect(fake.calls.single.servers, [a, b]);
      expect(report.delivered.single.sha256, _sha);

      await outbox.dispose();
    });

    test('a failing check lets the upload go ahead', () async {
      final fake = FakeBlossom()
        ..ackAll([a])
        ..checkError = http.ClientException('offline');
      final outbox = outboxFor(fake);

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      final report = await outbox.sync();

      expect(fake.checkCalls, hasLength(1));
      expect(report.delivered.single.sha256, _sha);

      await outbox.dispose();
    });

    test(
      'a check without an answer in time is aborted, not waited for',
      () async {
        final fake = FakeBlossom()
          ..ackAll([a, b])
          ..beforeCheck = (server) =>
              server == b ? Completer<void>().future : Future.value();
        final outbox = OfflineBlossomUpload(
          httpClient: fake.client,
          checkUploadMinSize: 0,
          checkUploadTimeout: const Duration(milliseconds: 50),
          cache: cache,
          store: store,
        );

        await outbox.enqueue(
          sha256: _sha,
          serverSet: const UrlSet.explicit([a, b]),
        );
        final report = await outbox.sync();

        expect(fake.aborted.single.method, 'HEAD');
        expect(fake.aborted.single.url.toString(), '$b/upload');
        expect(fake.calls.single.servers, [a, b]);
        expect(report.delivered.single.sha256, _sha);

        await outbox.dispose();
      },
    );

    test('blobs under checkUploadMinSize are not checked', () async {
      final fake = FakeBlossom()
        ..ackAll([a])
        ..answerCheck(a, 413);
      final outbox = outboxFor(fake, checkUploadMinSize: _bytes().length + 1);

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      final report = await outbox.sync();

      expect(fake.checkCalls, isEmpty);
      expect(report.delivered.single.sha256, _sha);

      await outbox.dispose();
    });
  });

  group('pinning for others', () {
    const a = 'https://a';
    const b = 'https://b';
    const alice = 'alice-pubkey';
    const bob = 'bob-pubkey';
    const carol = 'carol-pubkey';

    test('pinFor puts one p tag each in a throwaway-signed token', () async {
      final fake = FakeBlossom()..ackAll([a]);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
      );

      final record = await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a]),
        pubkey: alice,
        pinFor: [carol, bob, carol],
      );
      expect(record.pinFor, [bob, carol]);
      final report = await outbox.sync();
      expect(report.delivered.single.key, '$alice|$_sha|p:$bob,$carol');

      final attempt = fake.calls.single;
      expect(attempt.pubkey, isNull, reason: 'the account must not sign');
      final event = Nip01EventModel.fromJson(attempt.authorization);
      expect(event.pubKey, isNot(alice));
      expect(
        await Bip340EventVerifier(useIsolate: false).verify(event),
        isTrue,
      );
      expect(
        [
          for (final tag in event.tags)
            if (tag[0] == 'p') tag[1],
        ],
        [bob, carol],
      );

      await outbox.dispose();
    });

    test('pinFor needs no signer, even bound to an account', () async {
      final fake = FakeBlossom()..ackAll([a]);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        canSignFor: (_) => false,
        cache: cache,
        store: store,
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a]),
        pubkey: alice,
        pinFor: [bob],
      );
      final report = await outbox.sync();
      expect(report.skipped, isEmpty);
      expect(report.delivered, hasLength(1));

      await outbox.dispose();
    });

    test('one blob queued for two recipients yields two records', () async {
      final fake = FakeBlossom()..ackAll([a, b]);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        cache: cache,
        store: store,
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a]),
        pubkey: alice,
        pinFor: [bob],
      );
      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([b]),
        pubkey: alice,
        pinFor: [carol],
      );
      expect(await outbox.get(_sha, pubkey: alice), isNull);
      expect((await outbox.get(_sha, pubkey: alice, pinFor: [bob]))!.servers, [
        a,
      ]);
      expect(
        (await outbox.get(_sha, pubkey: alice, pinFor: [carol]))!.servers,
        [b],
      );
      expect(
        (await cache.head(_sha))!.pinnedBy,
        unorderedEquals([
          '$_shimHolder:$alice|p:$bob',
          '$_shimHolder:$alice|p:$carol',
        ]),
      );

      await outbox.sync();
      final pins = {
        for (final attempt in fake.calls)
          attempt.servers.single: [
            for (final tag in attempt.authorization['tags'] as List)
              if (tag[0] == 'p') tag[1],
          ],
      };
      expect(pins, {
        a: [bob],
        b: [carol],
      });
      expect((await cache.head(_sha))!.pinned, isFalse);

      await outbox.dispose();
    });

    test(
      'clearing an account releases the pins of its pinFor records',
      () async {
        final fake = FakeBlossom();
        final outbox = OfflineBlossomUpload(
          httpClient: fake.client,
          signEvent: fake.sign,
          cache: cache,
          store: store,
        );

        await outbox.enqueue(
          sha256: _sha,
          serverSet: const UrlSet.explicit([a]),
          pubkey: alice,
          pinFor: [bob],
        );
        await outbox.clearLocalAccountData(pubkey: alice);
        expect(await outbox.listAll(), isEmpty);
        expect((await cache.head(_sha))!.pinned, isFalse);

        await outbox.dispose();
      },
    );

    test('resolves Blossom inbox servers, then Blossom servers', () async {
      final lists = FakeServerLists()
        ..set(bob, UrlListKind.outbox, const UrlListLookup.notFound())
        ..set(bob, UrlListKind.blossomInbox, const UrlListLookup.notFound())
        ..set(bob, UrlListKind.blossom, const UrlListLookup.found([b]))
        ..set(carol, UrlListKind.outbox, const UrlListLookup.notFound())
        ..set(carol, UrlListKind.blossomInbox, const UrlListLookup.found([a]));
      final fake = FakeBlossom()..ackAll([a, b]);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: fake.sign,
        serverListFn: lists.fn,
        cache: cache,
        store: store,
      );

      for (final recipient in [bob, carol]) {
        await outbox.enqueue(
          sha256: _sha,
          serverSet: UrlSet.fallback([
            UrlSet.blossomInbox(recipient),
            UrlSet.blossom(recipient),
          ]),
          pubkey: alice,
          pinFor: [recipient],
        );
      }
      final report = await outbox.sync();
      expect(
        {for (final r in report.delivered) r.pinFor.single: r.servers},
        {
          bob: [b],
          carol: [a],
        },
      );
      expect(lists.calls, isNot(contains('blossom|$carol')));

      await outbox.dispose();
    });
  });

  group('blossom requests', () {
    const a = 'https://a';
    const b = 'https://b.example:8443';
    const alice = 'alice-pubkey';

    test(
      'one BUD-11 authorization covers every server of an attempt',
      () async {
        final fake = FakeBlossom()..ackAll([a, b]);
        final outbox = OfflineBlossomUpload(
          httpClient: fake.client,
          signEvent: fake.sign,
          cache: cache,
          store: store,
          now: () => 1700000000000,
        );

        await outbox.enqueue(
          sha256: _sha,
          serverSet: const UrlSet.explicit([a, b]),
          pubkey: alice,
        );
        await outbox.sync();

        final attempt = fake.calls.single;
        expect(attempt.servers, [a, b]);
        expect(attempt.sha256, _sha);
        expect(attempt.contentType, 'image/png');
        expect(attempt.contentLength, _bytes().length);
        expect(attempt.pubkey, alice);
        expect(attempt.header, matches(RegExp(r'^Nostr [A-Za-z0-9_-]+$')));
        expect(attempt.authorization['kind'], 24242);
        expect(attempt.authorization['created_at'], 1700000000);
        expect(attempt.authorization['tags'], [
          ['t', 'upload'],
          ['x', _sha],
          ['expiration', '${1700000000 + 24 * 60 * 60}'],
          ['server', 'a'],
          ['server', 'b.example'],
        ]);

        await outbox.dispose();
      },
    );

    test('an account-less entry is signed by a fresh throwaway key', () async {
      final fake = FakeBlossom()..fail(a);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        cache: cache,
        store: store,
      );

      await outbox.enqueue(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      await outbox.sync();
      await outbox.sync();

      final events = [
        for (final attempt in fake.calls)
          Nip01EventModel.fromJson(attempt.authorization),
      ];
      expect(events, hasLength(2));
      for (final event in events) {
        expect(
          await Bip340EventVerifier(useIsolate: false).verify(event),
          isTrue,
        );
      }
      expect(events.first.pubKey, isNot(events.last.pubKey));

      await outbox.dispose();
    });

    test('a signature under another pubkey fails the attempt', () async {
      final fake = FakeBlossom()..ackAll([a]);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: (event) async =>
            event.copyWith(pubKey: 'mallory-pubkey', sig: 'fake-sig'),
        cache: cache,
        store: store,
      );

      await outbox.enqueue(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a]),
        pubkey: alice,
      );
      final report = await outbox.sync();

      expect(report.failed.single.lastErrors[a], contains('mallory-pubkey'));
      expect(fake.calls, isEmpty);

      await outbox.dispose();
    });

    test('a pubkey needs a signEvent', () async {
      final outbox = OfflineBlossomUpload(
        httpClient: FakeBlossom().client,
        cache: cache,
        store: store,
      );

      await expectLater(
        outbox.enqueue(
          sha256: _sha,
          serverSet: const UrlSet.explicit([a]),
          pubkey: alice,
        ),
        throwsStateError,
      );
      expect(await outbox.listAll(), isEmpty);

      await outbox.dispose();
    });

    test('an ack is saved without waiting for a slower server', () async {
      final gate = Completer<void>();
      final fake = FakeBlossom()
        ..ackAll([a, b])
        ..beforeUpload = (server) => server == b ? gate.future : Future.value();
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        cache: cache,
        store: store,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a, b]),
      );
      final partial = await _waitFor(
        outbox,
        _sha,
        (r) => r.ackedServers.isNotEmpty,
      );
      expect(partial.ackedServers, [a]);
      expect(partial.attempts, 0);

      gate.complete();
      final delivered = await _waitFor(
        outbox,
        _sha,
        (r) => r.status == BlobUploadStatus.delivered,
      );
      expect(delivered.ackedServers, [a, b]);
      expect(delivered.attempts, 1);

      await outbox.dispose();
    });

    test('dispose aborts an upload without counting the attempt', () async {
      final fake = FakeBlossom()
        ..ackAll([a, b])
        ..beforeUpload = (server) =>
            server == b ? Completer<void>().future : Future.value();
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        cache: cache,
        store: store,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a, b]),
      );
      await _waitFor(outbox, _sha, (r) => r.ackedServers.isNotEmpty);
      await outbox.dispose().timeout(const Duration(seconds: 1));

      expect(fake.aborted.single.url.toString(), '$b/upload');
      final entry = (await outbox.get(_sha))!;
      expect(entry.ackedServers, [a]);
      expect(entry.lastErrors, isEmpty);
      expect(entry.attempts, 0);
    });

    test('dispose does not wait for a client ignoring the abort', () async {
      final outbox = OfflineBlossomUpload(
        httpClient: MockClient((_) => Completer<http.Response>().future),
        cache: cache,
        store: store,
      );

      await outbox.upload(sha256: _sha, serverSet: const UrlSet.explicit([a]));
      await Future.delayed(const Duration(milliseconds: 20));
      await outbox.dispose().timeout(const Duration(seconds: 1));

      expect((await outbox.get(_sha))!.attempts, 0);
    });

    test('dispose does not wait for a pending signature', () async {
      final fake = FakeBlossom()..ackAll([a]);
      final outbox = OfflineBlossomUpload(
        httpClient: fake.client,
        signEvent: (_) => Completer<Nip01Event>().future,
        cache: cache,
        store: store,
      );

      await outbox.upload(
        sha256: _sha,
        serverSet: const UrlSet.explicit([a]),
        pubkey: alice,
      );
      await Future.delayed(const Duration(milliseconds: 20));
      await outbox.dispose().timeout(const Duration(seconds: 1));

      expect(fake.calls, isEmpty);
      expect((await outbox.get(_sha, pubkey: alice))!.attempts, 0);
    });
  });
}
