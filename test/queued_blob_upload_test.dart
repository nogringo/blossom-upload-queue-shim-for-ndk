import 'package:blossom_upload_queue_shim_for_ndk/blossom_upload_queue_shim_for_ndk.dart';
import 'package:test/test.dart';

QueuedBlobUpload _base({
  List<String> servers = const ['https://a'],
  List<String> ackedServers = const [],
  int? deliveredAt,
}) {
  return QueuedBlobUpload(
    sha256: 'a' * 64,
    contentType: 'image/png',
    servers: servers,
    ackedServers: ackedServers,
    lastErrors: const {},
    attempts: 0,
    firstAttemptAt: null,
    lastAttemptAt: null,
    nextAttemptAt: 0,
    deliveredAt: deliveredAt,
    createdAt: 0,
  );
}

void main() {
  group('QueuedBlobUpload', () {
    test('remainingServers excludes acked', () {
      final r = _base(
        servers: const ['https://a', 'https://b', 'https://c'],
        ackedServers: const ['https://b'],
      );
      expect(r.remainingServers, ['https://a', 'https://c']);
    });

    test('remainingServers excludes rejected', () {
      final r = _base(
        servers: const ['https://a', 'https://b'],
      ).copyWith(rejectedServers: const {'https://a': 'HTTP 413'});
      expect(r.remainingServers, ['https://b']);
    });

    test('status reflects deliveredAt', () {
      final pending = _base();
      expect(pending.status, BlobUploadStatus.pending);
      expect(
        pending.copyWith(deliveredAt: 1).status,
        BlobUploadStatus.delivered,
      );
    });

    test('status is rejected once settled with a refusal', () {
      final refused = _base().copyWith(
        rejectedServers: const {'https://a': 'HTTP 413'},
      );
      expect(refused.status, BlobUploadStatus.pending);
      expect(
        refused.copyWith(deliveredAt: 1).status,
        BlobUploadStatus.rejected,
      );
    });

    test('toMap → fromMap roundtrip preserves shape', () {
      final original = QueuedBlobUpload(
        sha256: 'b' * 64,
        contentType: 'application/pdf',
        servers: const ['https://cdn.example'],
        ackedServers: const [],
        lastErrors: const {'https://cdn.example': 'timeout'},
        attempts: 2,
        firstAttemptAt: 100,
        lastAttemptAt: 200,
        nextAttemptAt: 300,
        deliveredAt: null,
        createdAt: 50,
        forcedServers: const ['https://cdn.example'],
        rejectedServers: const {'https://other.example': 'HTTP 415'},
      );
      final restored = QueuedBlobUpload.fromMap(original.toMap());
      expect(restored.sha256, original.sha256);
      expect(restored.contentType, original.contentType);
      expect(restored.servers, original.servers);
      expect(restored.lastErrors, original.lastErrors);
      expect(restored.rejectedServers, original.rejectedServers);
      expect(restored.attempts, original.attempts);
      expect(restored.forcedServers, original.forcedServers);
    });

    test('toMap → fromMap roundtrip keeps the pending server set', () {
      final original = _base(servers: const []).copyWith(
        pendingServerSet: const UrlSet.fallback([
          UrlSet.blossom('p'),
          UrlSet.explicit(['https://default']),
        ]),
        resolutionAttempts: 3,
        resolutionError: 'offline',
      );
      final restored = QueuedBlobUpload.fromMap(original.toMap());
      expect(
        restored.pendingServerSet!.toMap(),
        original.pendingServerSet!.toMap(),
      );
      expect(restored.resolutionAttempts, 3);
      expect(restored.resolutionError, 'offline');
    });

    test('fromMap reads records stored before server sets', () {
      final map = _base().toMap()
        ..remove('pendingServerSet')
        ..remove('resolutionAttempts')
        ..remove('resolutionError');
      final restored = QueuedBlobUpload.fromMap(map);
      expect(restored.pendingServerSet, isNull);
      expect(restored.resolutionAttempts, 0);
      expect(restored.resolutionError, isNull);
    });

    test('fromMap reads records stored before refusals', () {
      final map = _base().toMap()..remove('rejectedServers');
      expect(QueuedBlobUpload.fromMap(map).rejectedServers, isEmpty);
    });

    test('toMap → fromMap roundtrip keeps pinFor and its key', () {
      final original = QueuedBlobUpload(
        sha256: 'b' * 64,
        pubkey: 'alice',
        pinFor: const ['bob', 'carol'],
        contentType: null,
        servers: const [],
        ackedServers: const [],
        lastErrors: const {},
        attempts: 0,
        firstAttemptAt: null,
        lastAttemptAt: null,
        nextAttemptAt: 0,
        deliveredAt: null,
        createdAt: 0,
      );
      final restored = QueuedBlobUpload.fromMap(original.toMap());
      expect(restored.pinFor, ['bob', 'carol']);
      expect(restored.key, 'alice|${'b' * 64}|p:bob,carol');
      expect(restored.copyWith(attempts: 1).pinFor, ['bob', 'carol']);
    });

    test('fromMap reads records stored before pinFor', () {
      final map = _base().toMap()..remove('pinFor');
      final restored = QueuedBlobUpload.fromMap(map);
      expect(restored.pinFor, isEmpty);
      expect(restored.key, 'a' * 64);
    });

    test('keyFor sorts and deduplicates pinFor', () {
      expect(
        QueuedBlobUpload.keyFor(sha256: 's', pinFor: ['C', 'b', 'c']),
        's|p:b,c',
      );
    });

    test('copyWith clearDelivered forces null even when arg is non-null', () {
      final delivered = _base(deliveredAt: 42);
      final cleared = delivered.copyWith(clearDelivered: true);
      expect(cleared.deliveredAt, isNull);
    });
  });
}
