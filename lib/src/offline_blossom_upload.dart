import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:blossom_cache/blossom_cache.dart';
import 'package:ndk/ndk.dart';
import 'package:url_set_for_ndk/url_set_for_ndk.dart';

import 'backoff.dart';
import 'legacy_pinned_records.dart';
import 'public_host_filter.dart';
import 'queued_blob_upload.dart';
import 'sync_report.dart';
import 'upload_queue_store.dart';

/// Function that hands a blob off to the network. Matches the call pattern of
/// `Ndk.blossom.uploadBlob` with `serverUrls` always provided. The shim always
/// uses [UploadStrategy.allSimultaneous] under the hood and never asks for
/// server-side media optimisation (which would alter the resulting sha256).
///
/// [precomputedSha256] is the hex sha256 of [data]; the shim already knows it
/// (it is part of the queue key) so it forwards it on every attempt to skip
/// re-hashing.
///
/// [pubkey] is the account the queued entry belongs to, or null for
/// account-less entries. Implementations must sign the Blossom authorization
/// with *that* account, not with whichever one is logged in when the retry
/// fires.
typedef BlobUploadFn =
    Future<List<BlobUploadResult>> Function({
      required Uint8List data,
      required List<String> serverUrls,
      required String precomputedSha256,
      String? contentType,
      String? pubkey,
    });

/// Asks servers whether they would accept a blob before it is sent, as
/// `Ndk.blossom.checkUpload` does (BUD-06). Like [BlobUploadFn], any
/// authorization must be signed by [pubkey]'s account.
typedef BlobUploadCheckFn =
    Future<List<BlobUploadCheck>> Function({
      required String sha256,
      required int contentLength,
      required List<String> serverUrls,
      String? contentType,
      String? pubkey,
    });

/// Whether [pubkey]'s signer is currently available, so an account-bound entry
/// can be signed by its owner. Returning false defers the entry untouched
/// rather than signing it with the wrong identity.
typedef CanSignForFn = bool Function(String pubkey);

/// Offline-first wrapper around NDK's Blossom upload.
///
/// Contract:
///  - `upload(sha256: ..., serverSet: ...)` and `enqueue(...)` persist the
///    queue entry in the [UploadQueueStore] before returning; only `upload`
///    attempts it right away. The blob bytes must already live in the
///    caller-provided [BlossomCache]; the shim pins them while delivery is
///    pending.
///  - Delivery is guaranteed in the eventual sense: the shim keeps retrying
///    each `pending` entry until every server in [QueuedBlobUpload.servers]
///    has acknowledged it or refused it for good, with an HTTP 413 or 415.
///  - Records are never auto-deleted. A delivered entry stays in the store
///    for manual `reupload` or inspection; `remove`, `clearLocalAccountData`
///    and `clearAllLocalData` are the only ways to remove entries.
///  - An entry queued with a `pubkey` is signed by that account on every
///    attempt, and is deferred rather than signed by anyone else when that
///    account cannot sign.
class OfflineBlossomUpload {
  final BlobUploadFn _uploadFn;
  final BlobUploadCheckFn? _checkUploadFn;
  final int _checkUploadMinSize;
  final BlossomCache _cache;
  final UploadQueueStore _store;
  final Duration _tickInterval;
  final Duration _initialBackoff;
  final Duration _maxBackoff;
  final Duration _perAttemptTimeout;
  final Random _random;
  final int Function() _now;
  final Stream<bool>? _onlineSignal;
  final CanSignForFn? _canSignFor;
  final UrlListFn? _serverListFn;
  final String _pinHolder;

  Timer? _tickTimer;
  StreamSubscription<bool>? _onlineSub;
  bool _isOnline = true;
  final Map<String, Future<void>> _inFlight = <String, Future<void>>{};
  bool _disposed = false;
  final Completer<void> _disposal = Completer<void>();
  late final Future<void> _legacyPinsMigrated = _migrateLegacyPins();

  OfflineBlossomUpload._({
    required BlobUploadFn uploadFn,
    required BlossomCache cache,
    required UploadQueueStore store,
    required Duration tickInterval,
    required Duration initialBackoff,
    required Duration maxBackoff,
    required Duration perAttemptTimeout,
    required int checkUploadMinSize,
    BlobUploadCheckFn? checkUploadFn,
    Stream<bool>? onlineSignal,
    CanSignForFn? canSignFor,
    UrlListFn? serverListFn,
    Random? random,
    int Function()? now,
  }) : _uploadFn = uploadFn,
       _checkUploadFn = checkUploadFn,
       _checkUploadMinSize = checkUploadMinSize,
       _canSignFor = canSignFor,
       _serverListFn = serverListFn,
       _cache = cache,
       _store = store,
       _pinHolder = 'blossom_upload_queue_shim:${store.name}',
       _tickInterval = tickInterval,
       _initialBackoff = initialBackoff,
       _maxBackoff = maxBackoff,
       _perAttemptTimeout = perAttemptTimeout,
       _onlineSignal = onlineSignal,
       _random = random ?? Random(),
       _now = now ?? (() => DateTime.now().millisecondsSinceEpoch);

  /// Default constructor: inject the upload function explicitly. Useful for
  /// tests or for callers who already wrap NDK.
  ///
  /// Pass [onlineSignal] to make the periodic retry loop connectivity-aware:
  /// while the latest emission is `false`, periodic ticks are no-ops, and the
  /// `false -> true` edge triggers an immediate retry pass. `retryNow()`
  /// always runs regardless of this signal. If [onlineSignal] is null the
  /// shim assumes it is always online.
  ///
  /// Pass [canSignFor] when queueing account-bound entries: it gates whether
  /// an entry whose `pubkey` is set may be attempted right now. Without it the
  /// shim attempts every due entry and leaves the identity question entirely
  /// to [uploadFn].
  ///
  /// Pass [serverListFn] to queue entries whose `serverSet` needs a lookup,
  /// such as [UrlSet.blossom]. The worker calls it, never [enqueue].
  ///
  /// Pass [checkUploadFn] to ask the servers about blobs of at least
  /// [checkUploadMinSize] bytes before sending them (BUD-06). A server that
  /// refuses one for good then never receives its bytes. The check is only a
  /// hint: when it fails, or a server does not support it, the upload goes
  /// ahead.
  factory OfflineBlossomUpload({
    required BlobUploadFn uploadFn,
    required BlossomCache cache,
    required UploadQueueStore store,
    Duration tickInterval = const Duration(seconds: 30),
    Duration initialBackoff = const Duration(seconds: 5),
    Duration maxBackoff = const Duration(minutes: 30),
    Duration perAttemptTimeout = const Duration(minutes: 5),
    BlobUploadCheckFn? checkUploadFn,
    int checkUploadMinSize = 1024 * 1024,
    Stream<bool>? onlineSignal,
    CanSignForFn? canSignFor,
    UrlListFn? serverListFn,
    Random? random,
    int Function()? now,
  }) {
    return OfflineBlossomUpload._(
      uploadFn: uploadFn,
      cache: cache,
      store: store,
      tickInterval: tickInterval,
      initialBackoff: initialBackoff,
      maxBackoff: maxBackoff,
      perAttemptTimeout: perAttemptTimeout,
      checkUploadFn: checkUploadFn,
      checkUploadMinSize: checkUploadMinSize,
      onlineSignal: onlineSignal,
      canSignFor: canSignFor,
      serverListFn: serverListFn,
      random: random,
      now: now,
    );
  }

  /// Convenience constructor wired to an [Ndk] instance.
  ///
  /// Blossom has no dedicated connectivity stream, so the shim reuses
  /// `ndk.connectivity.relayConnectivityChanges` as a proxy for "the device
  /// has internet": as long as one connected relay sits on a public-internet
  /// host, retries are allowed to run. Loopback, private IPv4/IPv6, and
  /// `.local` names are filtered out so a connected dev relay on localhost
  /// will not mask a real outage.
  ///
  /// Entries queued with a `pubkey` are signed by *that* account on every
  /// attempt, resolved from `ndk.accounts` and passed as
  /// `AuthPolicy.require`, which takes priority over the logged-in account.
  /// NDK keeps a signer per added account, so a retry fired while another
  /// account is active still uploads under the queueing identity. If the
  /// account can no longer sign (logged out, or read-only), the entry is
  /// deferred rather than failed: NDK would otherwise throw
  /// `BlossomAuthUnavailableException` and burn an attempt. Entries queued
  /// without a `pubkey` leave the identity to NDK at attempt time: the
  /// logged-in account on the servers an `AuthHandler` agrees to, a throwaway
  /// key when there is no handler or no account.
  ///
  /// Blobs of at least [checkUploadMinSize] bytes are first checked with
  /// `ndk.blossom.checkUpload` (BUD-06). The check signs as the entry's
  /// account only if a server asks for it, and account-less entries check
  /// anonymously, so it rarely costs a signature.
  ///
  /// A `serverSet` that needs a lookup reads kind 10063 through [ndk], cache
  /// first, on the owner's NIP-65 write relays and
  /// [serverListDiscoveryRelays]. [serverListQueryTimeout] bounds each query
  /// and defaults to NDK's query timeout.
  factory OfflineBlossomUpload.withNdk(
    Ndk ndk, {
    required BlossomCache cache,
    required UploadQueueStore store,
    Duration tickInterval = const Duration(seconds: 30),
    Duration initialBackoff = const Duration(seconds: 5),
    Duration maxBackoff = const Duration(minutes: 30),
    Duration perAttemptTimeout = const Duration(minutes: 5),
    int checkUploadMinSize = 1024 * 1024,
    Iterable<String> serverListDiscoveryRelays = defaultIndexerRelays,
    Duration? serverListQueryTimeout,
  }) {
    final onlineSignal = ndk.connectivity.relayConnectivityChanges
        .map(
          (relays) =>
              relays.any((rc) => rc.isConnected && isPublicHost(rc.url)),
        )
        .distinct();
    return OfflineBlossomUpload(
      uploadFn:
          ({
            required Uint8List data,
            required List<String> serverUrls,
            required String precomputedSha256,
            String? contentType,
            String? pubkey,
          }) => ndk.blossom.uploadBlob(
            data: data,
            serverUrls: serverUrls,
            contentType: contentType,
            strategy: UploadStrategy.allSimultaneous,
            precomputedSha256: precomputedSha256,
            auth: switch (ndk.accounts.accounts[pubkey]) {
              final account? => AuthPolicy.require(account),
              null => null,
            },
          ),
      checkUploadFn:
          ({
            required String sha256,
            required int contentLength,
            required List<String> serverUrls,
            String? contentType,
            String? pubkey,
          }) => ndk.blossom.checkUpload(
            sha256: sha256,
            contentLength: contentLength,
            serverUrls: serverUrls,
            contentType: contentType,
            auth: switch (ndk.accounts.accounts[pubkey]) {
              final account? => AuthPolicy.allow(account),
              null => const AuthPolicy.never(),
            },
          ),
      checkUploadMinSize: checkUploadMinSize,
      canSignFor: (pubkey) =>
          ndk.accounts.accounts[pubkey]?.signer.canSign() ?? false,
      serverListFn: ndkUrlListFn(
        ndk,
        discoveryRelays: serverListDiscoveryRelays,
        queryTimeout: serverListQueryTimeout,
      ),
      cache: cache,
      store: store,
      tickInterval: tickInterval,
      initialBackoff: initialBackoff,
      maxBackoff: maxBackoff,
      perAttemptTimeout: perAttemptTimeout,
      onlineSignal: onlineSignal,
    );
  }

  /// Same as [enqueue], then fires the first attempt in the background. The
  /// returned [QueuedBlobUpload] reflects the persisted state, not the attempt
  /// outcome.
  Future<QueuedBlobUpload> upload({
    required String sha256,
    required UrlSet serverSet,
    String? contentType,
    String? pubkey,
  }) async {
    final record = await enqueue(
      sha256: sha256,
      serverSet: serverSet,
      contentType: contentType,
      pubkey: pubkey,
    );
    unawaited(_attempt(record.key));
    return record;
  }

  /// Persists a queue entry for the blob identified by [sha256], to be
  /// delivered to every server [serverSet] resolves to, without attempting it.
  ///
  /// [serverSet] lists servers with [UrlSet.explicit], or describes them to
  /// look up later, such as
  /// `UrlSet.fallback([UrlSet.blossom(pubkey), UrlSet.explicit(defaults)])`.
  /// Only Blossom leaves are accepted: a relay leaf throws [ArgumentError], and
  /// so does a set that needs no lookup but yields no server.
  ///
  /// A set that needs a lookup is stored as is and resolved by the worker,
  /// once: the servers it yields are frozen into [QueuedBlobUpload.servers].
  /// Until then the entry stays pending, and nothing is uploaded. A lookup
  /// that is unavailable, or a set that yields no server at all, is retried
  /// with backoff and reported in [QueuedBlobUpload.resolutionError]. Without
  /// a `serverListFn`, such a set throws [StateError].
  ///
  /// The entry is due at once, so the next periodic tick, [retryNow] or [sync]
  /// sends it. Without [start] only the last two do, which suits apps that
  /// send on demand, such as a CLI with a `sync` command.
  ///
  /// The blob must already live in the [BlossomCache] passed to the
  /// constructor; the shim looks it up via `cache.head(sha256)` and throws
  /// [StateError] if it is absent. While the entry is pending, the shim pins
  /// the blob under its own holder to protect it from auto-eviction, and
  /// releases that pin on delivery. Pins held by anyone else are untouched.
  ///
  /// Pass [pubkey] to bind the entry to a nostr account: every attempt is then
  /// signed by that account rather than by whoever is logged in when the retry
  /// fires, and the entry can be purged with [clearLocalAccountData]. Entries
  /// are keyed by (pubkey, sha256), so the same blob queued by two accounts
  /// yields two independent records. Leave it null to keep the pre-0.5.0
  /// behaviour, where the signer is resolved at attempt time.
  ///
  /// If a record with the same [sha256] and [pubkey] already exists, the
  /// servers [serverSet] lists are merged into it, a set to look up joins its
  /// pending one, and it becomes due at once. A server that refused the blob
  /// for good stays refused: [reupload] tries it again.
  Future<QueuedBlobUpload> enqueue({
    required String sha256,
    required UrlSet serverSet,
    String? contentType,
    String? pubkey,
  }) async {
    _ensureNotDisposed();
    final relayKinds = serverSet.kinds.difference({UrlListKind.blossom});
    if (relayKinds.isNotEmpty) {
      throw ArgumentError.value(
        serverSet,
        'serverSet',
        'reads relay lists (${relayKinds.map((k) => k.name).join(', ')})',
      );
    }
    final pendingSet = serverSet.needsLookup ? serverSet : null;
    if (pendingSet != null && _serverListFn == null) {
      throw StateError('this serverSet needs a serverListFn to resolve');
    }
    final normalizedServers = pendingSet != null
        ? const <String>[]
        : _dedupNormalized(
            (await resolveUrlSet(serverSet, _noLookup) as UrlsResolved).urls,
          );
    if (normalizedServers.isEmpty && pendingSet == null) {
      throw ArgumentError.value(serverSet, 'serverSet', 'has no server');
    }
    await _legacyPinsMigrated;
    final now = _now();

    final descriptor = await _cache.head(sha256);
    if (descriptor == null) {
      throw StateError(
        'Blob $sha256 is not in the cache. Call cache.put(...) before upload().',
      );
    }
    final effectiveContentType = contentType ?? descriptor.type;

    final key = QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey);
    final existing = await _store.get(key);
    final QueuedBlobUpload record;
    if (existing != null) {
      final mergedServers = _dedupNormalized([
        ...existing.servers,
        ...normalizedServers,
      ]);
      final pending = existing.pendingServerSet;
      final mergedSet = pending == null || pendingSet == null
          ? pending ?? pendingSet
          : UrlSet.union([pending, pendingSet]);
      final settled =
          mergedSet == null &&
          mergedServers.every(
            (s) =>
                existing.ackedServers.contains(s) ||
                existing.rejectedServers.containsKey(s),
          );
      if (!settled) await _cache.pin(sha256, by: _holderFor(pubkey));
      record = existing.copyWith(
        servers: mergedServers,
        contentType: existing.contentType ?? effectiveContentType,
        nextAttemptAt: now,
        clearDelivered: !settled,
        pendingServerSet: mergedSet,
        resolutionAttempts: pendingSet == null ? null : 0,
        clearResolutionError: pendingSet != null,
      );
    } else {
      await _cache.pin(sha256, by: _holderFor(pubkey));
      record = QueuedBlobUpload(
        sha256: sha256,
        pubkey: pubkey,
        contentType: effectiveContentType,
        servers: normalizedServers,
        ackedServers: const [],
        lastErrors: const {},
        attempts: 0,
        firstAttemptAt: null,
        lastAttemptAt: null,
        nextAttemptAt: now,
        deliveredAt: null,
        createdAt: now,
        pendingServerSet: pendingSet,
      );
    }
    await _store.put(record);
    return record;
  }

  /// Re-pushes a queued blob without rewriting its delivery history.
  ///
  /// `ackedServers` is monotonic and append-only over an entry's lifetime: a
  /// server that has confirmed receipt stays confirmed forever. `reupload`
  /// never clears acks; it sets a one-shot `forcedServers` override that the
  /// next attempt consumes.
  ///
  /// - `server == null`: schedules an immediate attempt that pushes to every
  ///   server in the entry's `servers` list, including those already acked.
  ///   Refusals are cleared, so refusing servers are tried again.
  ///   `deliveredAt` is preserved unless a server had refused.
  /// - `server != null`: adds [server] to the entry's `servers` list if
  ///   absent, clears its refusal, and schedules an immediate one-shot push
  ///   to that single server. If the server is new or had refused,
  ///   `deliveredAt` is cleared (the entry is pending again until the server
  ///   answers); otherwise it is preserved.
  Future<QueuedBlobUpload?> reupload(
    String sha256, {
    String? server,
    String? pubkey,
  }) async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    final now = _now();
    final key = QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey);
    final updated = await _store.update(key, (current) {
      if (server == null) {
        return current.copyWith(
          forcedServers: current.servers.isEmpty
              ? null
              : List<String>.from(current.servers),
          rejectedServers: const {},
          nextAttemptAt: now,
          clearDelivered: current.rejectedServers.isNotEmpty,
        );
      }
      final normalized = _normalizeServer(server);
      final isNew = !current.servers.contains(normalized);
      final wasRejected = current.rejectedServers.containsKey(normalized);
      final servers = isNew
          ? [...current.servers, normalized]
          : current.servers;
      return current.copyWith(
        servers: servers,
        forcedServers: [normalized],
        rejectedServers: Map.of(current.rejectedServers)..remove(normalized),
        nextAttemptAt: now,
        clearDelivered: isNew || wasRejected,
      );
    });
    if (updated == null) return null;
    if (updated.deliveredAt == null) {
      await _cache.pin(sha256, by: _holderFor(pubkey));
    }
    unawaited(_attempt(key));
    return updated;
  }

  /// Triggers an immediate scan for due entries. Safe to call repeatedly;
  /// in-flight attempts are not duplicated.
  Future<void> retryNow() async {
    _ensureNotDisposed();
    await _tick();
  }

  /// Attempts every undelivered entry once, ignoring the backoff and the
  /// online signal, and completes when every attempt has finished.
  ///
  /// Meant for user-triggered syncs, paired with [enqueue]. Entries awaiting a
  /// [reupload] are included, and an attempt already in flight is awaited
  /// rather than duplicated. At most [concurrency] entries are attempted at
  /// once, since each attempt loads its blob into memory. Narrowed to
  /// [pubkey]'s entries when given.
  Future<SyncReport> sync({String? pubkey, int concurrency = 4}) async {
    _ensureNotDisposed();
    if (concurrency < 1) {
      throw ArgumentError.value(concurrency, 'concurrency', 'must be >= 1');
    }
    await _legacyPinsMigrated;
    final candidates = pubkey == null
        ? await _store.findAll()
        : await _store.findByPubkey(pubkey);
    final queued =
        candidates
            .where((r) => r.deliveredAt == null || r.forcedServers != null)
            .toList()
          ..sort((a, b) => a.createdAt.compareTo(b.createdAt));
    final attempted = queued.where(_canSign).toList(growable: false);

    final keys = attempted.map((r) => r.key).iterator;
    Future<void> drain() async {
      while (keys.moveNext()) {
        final key = keys.current;
        await (_inFlight[key] ?? _attempt(key));
      }
    }

    await Future.wait([for (var i = 0; i < concurrency; i++) drain()]);

    final delivered = <QueuedBlobUpload>[];
    final failed = <QueuedBlobUpload>[];
    final rejected = <QueuedBlobUpload>[];
    for (final record in attempted) {
      final current = await _store.get(record.key);
      if (current == null) continue;
      final bucket = switch (current.status) {
        BlobUploadStatus.pending => failed,
        BlobUploadStatus.delivered => delivered,
        BlobUploadStatus.rejected => rejected,
      };
      bucket.add(current);
    }
    return SyncReport(
      delivered: delivered,
      failed: failed,
      rejected: rejected,
      skipped: queued.where((r) => !_canSign(r)).toList(growable: false),
    );
  }

  /// Returns the currently persisted record for [sha256] under [pubkey], or
  /// `null` if none exists.
  Future<QueuedBlobUpload?> get(String sha256, {String? pubkey}) =>
      _store.get(QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey));

  /// Live snapshot of the record for [sha256] under [pubkey]. Emits `null`
  /// if/while the record is absent.
  Stream<QueuedBlobUpload?> watch(String sha256, {String? pubkey}) =>
      _store.watch(QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey));

  /// Live snapshot of every record still pending, across all accounts unless
  /// [pubkey] narrows it to one.
  Stream<List<QueuedBlobUpload>> watchPending({String? pubkey}) =>
      _store.watchPending(pubkey: pubkey);

  /// One-shot read of every record in the store, delivered or not.
  Future<List<QueuedBlobUpload>> listAll() => _store.findAll();

  /// Deletes the record for [sha256] under [pubkey], delivered or not, and
  /// releases the pin the shim held for it. The blob bytes stay in the cache.
  /// Does nothing if no such record exists. An attempt already in flight may
  /// still reach its servers, but does not bring the record back.
  Future<void> remove(String sha256, {String? pubkey}) async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    await _store.deleteKeys([
      QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey),
    ]);
    await _cache.unpin(sha256, by: _holderFor(pubkey));
  }

  /// Deletes every queue record bound to [pubkey], delivered or not.
  ///
  /// Records belonging to other accounts, and account-less records, are left
  /// alone, and so are their pins. Only the pins the shim held for this
  /// account are released. The blob bytes stay in the cache either way: they
  /// belong to the caller, not to the shim.
  Future<void> clearLocalAccountData({required String pubkey}) async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    final doomed = await _store.findByPubkey(pubkey);
    await _store.deleteKeys(doomed.map((r) => r.key).toList(growable: false));
    await _cache.unpinAll(_holderFor(pubkey));
  }

  /// Deletes every queue record, for all accounts. Blob bytes stay in the
  /// cache; only the shim's own pins are released.
  Future<void> clearAllLocalData() async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    final all = await _store.findAll();
    await _store.deleteAll();
    for (final pubkey in all.map((r) => r.pubkey).toSet()) {
      await _cache.unpinAll(_holderFor(pubkey));
    }
  }

  /// Starts the periodic retry timer and replays anything already due. Also
  /// subscribes to `onlineSignal` if one was provided. Idempotent: calling it
  /// more than once is a no-op.
  void start() {
    _ensureNotDisposed();
    if (_tickTimer != null) return;
    _tickTimer = Timer.periodic(_tickInterval, (_) => _periodicTick());
    if (_onlineSignal != null && _onlineSub == null) {
      _onlineSub = _onlineSignal.listen(_handleOnlineChange);
    }
    _periodicTick();
  }

  /// Stops the retry timer, cancels the connectivity subscription, and waits
  /// for any in-flight attempt to finish so the caller can safely close the
  /// underlying queue store and Blossom cache.
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _disposal.complete();
    _tickTimer?.cancel();
    _tickTimer = null;
    await _onlineSub?.cancel();
    _onlineSub = null;
    if (_inFlight.isNotEmpty) {
      await Future.wait(_inFlight.values);
    }
  }

  void _handleOnlineChange(bool online) {
    if (_disposed) return;
    final wasOnline = _isOnline;
    _isOnline = online;
    if (!wasOnline && online) {
      unawaited(_tick());
    }
  }

  void _periodicTick() {
    if (_disposed) return;
    if (!_isOnline) return;
    unawaited(_tick());
  }

  // ---------------------------------------------------------------------------
  // internals
  // ---------------------------------------------------------------------------

  Future<void> _tick() async {
    if (_disposed) return;
    final due = await _store.findDue(now: _now());
    for (final record in due) {
      if (_disposed) return;
      unawaited(_attempt(record.key));
    }
  }

  Future<void> _attempt(String key) async {
    if (_disposed) return;
    if (_inFlight.containsKey(key)) return;
    final completer = Completer<void>();
    _inFlight[key] = completer.future;

    try {
      await _legacyPinsMigrated;
      final stored = await _store.get(key);
      if (stored == null) return;
      if (stored.deliveredAt != null && stored.forcedServers == null) return;

      // Signing as the wrong account is worse than not uploading at all: NDK
      // would silently fall back to a throwaway keypair. Leave the record
      // untouched so it is retried once the account can sign again.
      if (!_canSign(stored)) return;

      final record = stored.pendingServerSet == null
          ? stored
          : await _resolvePendingServerSet(stored);
      if (record == null) return;
      final sha256 = record.sha256;
      final pubkey = record.pubkey;

      final targets = record.forcedServers ?? record.remainingServers;
      if (targets.isEmpty) {
        await _store.update(key, (current) {
          if (current.remainingServers.isEmpty && current.deliveredAt == null) {
            return current.copyWith(deliveredAt: _now());
          }
          return null;
        });
        await _releasePinIfDelivered(key);
        return;
      }

      final attemptStart = _now();
      final refusals = await _refusalsBeforeUpload(record, targets);
      final toSend = [
        for (final target in targets)
          if (!refusals.containsKey(target)) target,
      ];

      var results = const <BlobUploadResult>[];
      String? syncError;
      if (toSend.isNotEmpty) {
        final bytes = await _cache.get(sha256);
        if (bytes == null) {
          syncError = 'blob bytes missing from cache';
        } else {
          try {
            results = await _uploadFn(
              data: bytes,
              serverUrls: toSend,
              precomputedSha256: sha256,
              contentType: record.contentType,
              pubkey: pubkey,
            ).timeout(_perAttemptTimeout, onTimeout: () => const []);
          } catch (e) {
            syncError = e.toString();
          }
        }
      }

      await _store.update(key, (current) {
        final newAcked = Set<String>.from(current.ackedServers);
        final newErrors = Map<String, String>.from(current.lastErrors);
        final newRejected = Map<String, String>.from(current.rejectedServers);

        final byUrl = <String, BlobUploadResult>{};
        for (final r in results) {
          byUrl[_normalizeServer(r.serverUrl)] = r;
        }

        for (final target in targets) {
          final r = byUrl[target];
          final alreadyAcked = current.ackedServers.contains(target);
          final refusal =
              refusals[target] ??
              (r == null ? null : _permanentRefusal(r.statusCode, r.reason));
          if (r != null && r.success) {
            newAcked.add(target);
            newErrors.remove(target);
          } else if (!alreadyAcked && refusal != null) {
            newRejected[target] = refusal;
            newErrors.remove(target);
          } else if (!alreadyAcked) {
            final msg = r == null
                ? (syncError ?? 'no response (timeout or server unreachable)')
                : (r.error ?? 'upload failed');
            newErrors[target] = msg;
          }
        }
        for (final ok in newAcked) {
          newErrors.remove(ok);
          newRejected.remove(ok);
        }

        final settled = current.servers.every(
          (s) => newAcked.contains(s) || newRejected.containsKey(s),
        );
        final attempts = current.attempts + 1;
        final nextDelay = computeBackoff(
          attempts: attempts,
          initial: _initialBackoff,
          max: _maxBackoff,
          random: _random,
        );

        return current.copyWith(
          ackedServers: newAcked.toList(growable: false),
          lastErrors: newErrors,
          rejectedServers: newRejected,
          attempts: attempts,
          firstAttemptAt: current.firstAttemptAt ?? attemptStart,
          lastAttemptAt: attemptStart,
          nextAttemptAt: settled
              ? attemptStart
              : _now() + nextDelay.inMilliseconds,
          deliveredAt: settled
              ? (current.deliveredAt ?? _now())
              : current.deliveredAt,
          clearForcedServers: true,
        );
      });
      await _releasePinIfDelivered(key);
    } finally {
      _inFlight.remove(key);
      completer.complete();
    }
  }

  /// Resolves [record]'s pending server set and freezes the result. Returns
  /// the resolved record, or `null` when the set stays pending: a lookup was
  /// unavailable, no server came out of it, or `enqueue` changed the set
  /// meanwhile.
  Future<QueuedBlobUpload?> _resolvePendingServerSet(
    QueuedBlobUpload record,
  ) async {
    final set = record.pendingServerSet!;
    final resolution = await Future.any<UrlResolution?>([
      _resolve(set),
      _disposal.future.then((_) => null),
    ]);
    if (resolution == null) return null;

    final resolvedSet = jsonEncode(set.toMap());
    final updated = await _store.update(record.key, (current) {
      final pending = current.pendingServerSet;
      if (pending == null || jsonEncode(pending.toMap()) != resolvedSet) {
        return null;
      }
      final merged = switch (resolution) {
        UrlsResolved(:final urls) => _dedupNormalized([
          ...current.servers,
          ...urls,
        ]),
        UrlsUnavailable() => const <String>[],
      };
      if (merged.isEmpty) {
        final attempts = current.resolutionAttempts + 1;
        final delay = computeBackoff(
          attempts: attempts,
          initial: _initialBackoff,
          max: _maxBackoff,
          random: _random,
        );
        return current.copyWith(
          resolutionAttempts: attempts,
          resolutionError: switch (resolution) {
            UrlsUnavailable(:final reason) => reason,
            UrlsResolved() => 'server set resolved to no server',
          },
          nextAttemptAt: _now() + delay.inMilliseconds,
        );
      }
      return current.copyWith(
        servers: merged,
        clearPendingServerSet: true,
        resolutionAttempts: 0,
        clearResolutionError: true,
      );
    });
    if (updated == null || updated.pendingServerSet != null) return null;
    return updated;
  }

  /// Asks [targets] about [record]'s blob before it is sent (BUD-06), and
  /// returns the reason of each one refusing it for good. Any failure of the
  /// check lets the upload go ahead.
  Future<Map<String, String>> _refusalsBeforeUpload(
    QueuedBlobUpload record,
    List<String> targets,
  ) async {
    final checkUploadFn = _checkUploadFn;
    if (checkUploadFn == null) return const {};
    final descriptor = await _cache.head(record.sha256);
    if (descriptor == null || descriptor.size < _checkUploadMinSize) {
      return const {};
    }
    try {
      final checks = await checkUploadFn(
        sha256: record.sha256,
        contentLength: descriptor.size,
        serverUrls: targets,
        contentType: record.contentType,
        pubkey: record.pubkey,
      ).timeout(_perAttemptTimeout);
      return {
        for (final check in checks)
          _normalizeServer(check.serverUrl): ?_permanentRefusal(
            check.statusCode,
            check.reason,
          ),
      };
    } catch (_) {
      return const {};
    }
  }

  /// Too large, or of a type the server does not take: the same blob gets the
  /// same answer on every attempt. Any other status may change.
  static String? _permanentRefusal(int? statusCode, String? reason) {
    if (statusCode != 413 && statusCode != 415) return null;
    return reason == null ? 'HTTP $statusCode' : 'HTTP $statusCode: $reason';
  }

  Future<UrlResolution> _resolve(UrlSet set) async {
    final serverListFn = _serverListFn;
    if (serverListFn == null) {
      return const UrlsUnavailable('no serverListFn configured');
    }
    try {
      return await resolveUrlSet(set, serverListFn);
    } catch (e) {
      return UrlsUnavailable(e.toString());
    }
  }

  static Future<UrlListLookup> _noLookup(
    String _,
    UrlListKind _,
    List<String> _,
  ) => throw StateError('an explicit server set needs no lookup');

  bool _canSign(QueuedBlobUpload record) {
    final pubkey = record.pubkey;
    return pubkey == null || (_canSignFor?.call(pubkey) ?? true);
  }

  /// One holder per account, so each record owns exactly one pin on its blob
  /// and an account's pins can be dropped in one `unpinAll`.
  String _holderFor(String? pubkey) =>
      pubkey == null ? _pinHolder : '$_pinHolder:$pubkey';

  Future<void> _releasePinIfDelivered(String key) async {
    final record = await _store.get(key);
    if (record == null || record.deliveredAt == null) return;
    await _cache.unpin(record.sha256, by: _holderFor(record.pubkey));
  }

  /// Up to 0.8.0 the shim pinned under [BlossomCache.defaultHolder], shared
  /// with the caller, and flagged the records owning that pin. Moves those
  /// pins to the shim's own holders, then drops the flags.
  Future<void> _migrateLegacyPins() async {
    final legacy = switch (_store) {
      final LegacyPinnedRecords store => await store.findLegacyPinned(),
      _ => const <QueuedBlobUpload>[],
    };
    for (final record in legacy.where((r) => r.deliveredAt == null)) {
      await _cache.pin(record.sha256, by: _holderFor(record.pubkey));
    }
    for (final sha256 in legacy.map((r) => r.sha256).toSet()) {
      await _cache.unpin(sha256);
    }
    for (final record in legacy) {
      await _store.put(record);
    }
  }

  void _ensureNotDisposed() {
    if (_disposed) {
      throw StateError('OfflineBlossomUpload has been disposed');
    }
  }

  String _normalizeServer(String url) {
    var u = url.trim().toLowerCase();
    while (u.endsWith('/')) {
      u = u.substring(0, u.length - 1);
    }
    return u;
  }

  List<String> _dedupNormalized(Iterable<String> servers) {
    final seen = <String>{};
    final out = <String>[];
    for (final s in servers) {
      final n = _normalizeServer(s);
      if (n.isEmpty) continue;
      if (seen.add(n)) out.add(n);
    }
    return out;
  }
}
