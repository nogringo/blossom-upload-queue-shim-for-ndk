import 'dart:async';
import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:blossom_cache/blossom_cache.dart';
import 'package:http/http.dart' as http;
import 'package:ndk/ndk.dart';
import 'package:ndk/shared/nips/nip01/bip340.dart';
import 'package:url_set_for_ndk/url_set_for_ndk.dart';

import 'backoff.dart';
import 'blossom_http.dart' as blossom;
import 'legacy_pinned_records.dart';
import 'public_host_filter.dart';
import 'queued_blob_upload.dart';
import 'sync_report.dart';
import 'upload_queue_store.dart';

/// Signs [event], the kind 24242 authorization of an account-bound entry, as
/// the account named by its `pubKey`. Must not sign as anyone else: the shim
/// fails the attempt when the signature comes back under another pubkey.
typedef SignEventFn = Future<Nip01Event> Function(Nip01Event event);

/// Whether [pubkey]'s signer is currently available, so an account-bound entry
/// can be signed by its owner. Returning false defers the entry untouched
/// rather than signing it with the wrong identity.
typedef CanSignForFn = bool Function(String pubkey);

/// Offline-first Blossom upload queue.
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
///    account cannot sign. An account-less entry, and one queued with
///    `pinFor`, is signed by a throwaway key.
///  - The shim talks to the servers itself: BUD-06 `HEAD /upload`, then
///    BUD-02 `PUT /upload`, authorized by one kind 24242 event per attempt.
///  - Neither the signature nor the upload has a timeout: a remote signer may
///    wait on its user, and a slow link may take hours. An upload ends when
///    the network fails it, or when [remove], a `clear*` method or [dispose]
///    aborts it. Each server's answer is saved as soon as it comes back.
class OfflineBlossomUpload {
  final http.Client _httpClient;
  final bool _ownsHttpClient;
  final SignEventFn? _signEvent;
  final int _checkUploadMinSize;
  final BlossomCache _cache;
  final UploadQueueStore _store;
  final Duration _tickInterval;
  final Duration _initialBackoff;
  final Duration _maxBackoff;
  final Duration _checkUploadTimeout;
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
  final Map<String, Completer<void>> _cancellations = {};
  bool _disposed = false;
  final Completer<void> _disposal = Completer<void>();
  late final Future<void> _legacyPinsMigrated = _migrateLegacyPins();

  OfflineBlossomUpload._({
    required BlossomCache cache,
    required UploadQueueStore store,
    required Duration tickInterval,
    required Duration initialBackoff,
    required Duration maxBackoff,
    required Duration checkUploadTimeout,
    required int checkUploadMinSize,
    http.Client? httpClient,
    SignEventFn? signEvent,
    Stream<bool>? onlineSignal,
    CanSignForFn? canSignFor,
    UrlListFn? serverListFn,
    Random? random,
    int Function()? now,
  }) : _httpClient = httpClient ?? http.Client(),
       _ownsHttpClient = httpClient == null,
       _signEvent = signEvent,
       _checkUploadMinSize = checkUploadMinSize,
       _canSignFor = canSignFor,
       _serverListFn = serverListFn,
       _cache = cache,
       _store = store,
       _pinHolder = 'blossom_upload_queue_shim:${store.name}',
       _tickInterval = tickInterval,
       _initialBackoff = initialBackoff,
       _maxBackoff = maxBackoff,
       _checkUploadTimeout = checkUploadTimeout,
       _onlineSignal = onlineSignal,
       _random = random ?? Random(),
       _now = now ?? (() => DateTime.now().millisecondsSinceEpoch);

  /// Default constructor, for callers without an [Ndk] instance and for
  /// tests.
  ///
  /// Requests go through [httpClient], which stays the caller's to close.
  /// Without one the shim opens its own and closes it on [dispose].
  ///
  /// Pass [signEvent] to queue account-bound entries: it signs their
  /// authorization as their `pubkey`. Without it, [enqueue] with a `pubkey`
  /// and no `pinFor` throws [StateError]. Account-less entries never need it.
  ///
  /// Pass [onlineSignal] to make the periodic retry loop connectivity-aware:
  /// while the latest emission is `false`, periodic ticks are no-ops, and the
  /// `false -> true` edge triggers an immediate retry pass. `retryNow()`
  /// always runs regardless of this signal. If [onlineSignal] is null the
  /// shim assumes it is always online.
  ///
  /// Pass [canSignFor] alongside [signEvent]: it gates whether an entry whose
  /// `pubkey` is set may be attempted right now. Without it the shim attempts
  /// every due entry.
  ///
  /// Pass [serverListFn] to queue entries whose `serverSet` needs a lookup,
  /// such as [UrlSet.blossom] or [UrlSet.blossomInbox]. The worker calls it,
  /// never [enqueue].
  ///
  /// Blobs of at least [checkUploadMinSize] bytes are first checked with
  /// BUD-06 (`HEAD /upload`), so a server that refuses one for good never
  /// receives its bytes. The check is only a hint: when it fails, gets no
  /// answer within [checkUploadTimeout], or a server does not support it, the
  /// upload goes ahead.
  factory OfflineBlossomUpload({
    required BlossomCache cache,
    required UploadQueueStore store,
    http.Client? httpClient,
    SignEventFn? signEvent,
    Duration tickInterval = const Duration(seconds: 30),
    Duration initialBackoff = const Duration(seconds: 5),
    Duration maxBackoff = const Duration(minutes: 30),
    Duration checkUploadTimeout = const Duration(seconds: 30),
    int checkUploadMinSize = 1024 * 1024,
    Stream<bool>? onlineSignal,
    CanSignForFn? canSignFor,
    UrlListFn? serverListFn,
    Random? random,
    int Function()? now,
  }) {
    return OfflineBlossomUpload._(
      httpClient: httpClient,
      signEvent: signEvent,
      cache: cache,
      store: store,
      tickInterval: tickInterval,
      initialBackoff: initialBackoff,
      maxBackoff: maxBackoff,
      checkUploadTimeout: checkUploadTimeout,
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
  /// Entries queued with a `pubkey` are signed by *that* account's signer in
  /// `ndk.accounts`, whichever account is logged in. NDK keeps a signer per
  /// added account, so a retry fired while another account is active still
  /// uploads under the queueing identity. If the account can no longer sign
  /// (logged out, or read-only), the entry is deferred rather than failed.
  /// Entries queued without a `pubkey`, or with `pinFor`, are signed by a
  /// throwaway key.
  ///
  /// The uploads themselves go through [httpClient], as with the default
  /// constructor, not through `ndk.blossom`.
  ///
  /// A `serverSet` that needs a lookup reads kind 10063 or 11708 through
  /// [ndk], cache first, on the owner's NIP-65 write relays and
  /// [serverListDiscoveryRelays]. [serverListQueryTimeout] bounds each query
  /// and defaults to NDK's query timeout.
  factory OfflineBlossomUpload.withNdk(
    Ndk ndk, {
    required BlossomCache cache,
    required UploadQueueStore store,
    http.Client? httpClient,
    Duration tickInterval = const Duration(seconds: 30),
    Duration initialBackoff = const Duration(seconds: 5),
    Duration maxBackoff = const Duration(minutes: 30),
    Duration checkUploadTimeout = const Duration(seconds: 30),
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
      httpClient: httpClient,
      signEvent: (event) => switch (ndk.accounts.accounts[event.pubKey]) {
        final account? => account.signer.sign(event),
        null => throw StateError('no account ${event.pubKey} in ndk'),
      },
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
      checkUploadTimeout: checkUploadTimeout,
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
    Iterable<String> pinFor = const [],
  }) async {
    final record = await enqueue(
      sha256: sha256,
      serverSet: serverSet,
      contentType: contentType,
      pubkey: pubkey,
      pinFor: pinFor,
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
  /// yields two independent records. Without a `signEvent`, a [pubkey] throws
  /// [StateError]. Leave it null to sign every attempt with a throwaway key.
  ///
  /// Pass [pinFor] to have the servers pin the blob for those pubkeys instead
  /// of the signer (Blob pinning BUD), such as the recipient of a blob sent to
  /// its inbox servers: the authorization carries one `p` tag each. The signer
  /// gets no pin, so every attempt is signed by a throwaway key and the
  /// servers never learn who sent the blob, even for an entry bound to a
  /// [pubkey], which then needs no `signEvent`. [pinFor] is part of the record
  /// key: queue a blob once per recipient to pin it for each on its own
  /// servers, since a server may refuse a `p` tag naming someone else.
  ///
  /// If a record with the same [sha256], [pubkey] and [pinFor] already exists, the
  /// servers [serverSet] lists are merged into it, a set to look up joins its
  /// pending one, and it becomes due at once. A server that refused the blob
  /// for good stays refused: [reupload] tries it again.
  Future<QueuedBlobUpload> enqueue({
    required String sha256,
    required UrlSet serverSet,
    String? contentType,
    String? pubkey,
    Iterable<String> pinFor = const [],
  }) async {
    _ensureNotDisposed();
    final pins = QueuedBlobUpload.normalizePinFor(pinFor);
    final relayKinds = serverSet.kinds.difference({
      UrlListKind.blossom,
      UrlListKind.blossomInbox,
    });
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
    if (pubkey != null && pins.isEmpty && _signEvent == null) {
      throw StateError('a pubkey needs a signEvent to sign as it');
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

    final key = QueuedBlobUpload.keyFor(
      sha256: sha256,
      pubkey: pubkey,
      pinFor: pins,
    );
    final holder = _holderFor(pubkey, pins);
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
      if (!settled) await _cache.pin(sha256, by: holder);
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
      await _cache.pin(sha256, by: holder);
      record = QueuedBlobUpload(
        sha256: sha256,
        pubkey: pubkey,
        pinFor: pins,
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
    Iterable<String> pinFor = const [],
  }) async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    final now = _now();
    final key = QueuedBlobUpload.keyFor(
      sha256: sha256,
      pubkey: pubkey,
      pinFor: pinFor,
    );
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
      await _cache.pin(sha256, by: _holderOf(updated));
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

  /// Returns the currently persisted record for [sha256] under [pubkey] and
  /// [pinFor], or `null` if none exists.
  Future<QueuedBlobUpload?> get(
    String sha256, {
    String? pubkey,
    Iterable<String> pinFor = const [],
  }) => _store.get(
    QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey, pinFor: pinFor),
  );

  /// Live snapshot of the record for [sha256] under [pubkey] and [pinFor].
  /// Emits `null` if/while the record is absent.
  Stream<QueuedBlobUpload?> watch(
    String sha256, {
    String? pubkey,
    Iterable<String> pinFor = const [],
  }) => _store.watch(
    QueuedBlobUpload.keyFor(sha256: sha256, pubkey: pubkey, pinFor: pinFor),
  );

  /// Live snapshot of every record still pending, across all accounts unless
  /// [pubkey] narrows it to one.
  Stream<List<QueuedBlobUpload>> watchPending({String? pubkey}) =>
      _store.watchPending(pubkey: pubkey);

  /// One-shot read of every record in the store, delivered or not.
  Future<List<QueuedBlobUpload>> listAll() => _store.findAll();

  /// Deletes the record for [sha256] under [pubkey] and [pinFor], delivered
  /// or not, and releases the pin the shim held for it. The blob bytes stay in
  /// the cache. Does nothing if no such record exists. An attempt already in
  /// flight is aborted, and does not bring the record back.
  Future<void> remove(
    String sha256, {
    String? pubkey,
    Iterable<String> pinFor = const [],
  }) async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    final pins = QueuedBlobUpload.normalizePinFor(pinFor);
    final key = QueuedBlobUpload.keyFor(
      sha256: sha256,
      pubkey: pubkey,
      pinFor: pins,
    );
    await _store.deleteKeys([key]);
    _cancel([key]);
    await _cache.unpin(sha256, by: _holderFor(pubkey, pins));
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
    final keys = doomed.map((r) => r.key).toList(growable: false);
    await _store.deleteKeys(keys);
    _cancel(keys);
    await _cache.unpinAll(_holderFor(pubkey));
    for (final record in doomed.where((r) => r.pinFor.isNotEmpty)) {
      await _cache.unpin(record.sha256, by: _holderOf(record));
    }
  }

  /// Deletes every queue record, for all accounts. Blob bytes stay in the
  /// cache; only the shim's own pins are released.
  Future<void> clearAllLocalData() async {
    _ensureNotDisposed();
    await _legacyPinsMigrated;
    final all = await _store.findAll();
    await _store.deleteAll();
    _cancel([..._cancellations.keys]);
    for (final pubkey in all.map((r) => r.pubkey).toSet()) {
      await _cache.unpinAll(_holderFor(pubkey));
    }
    for (final record in all.where((r) => r.pinFor.isNotEmpty)) {
      await _cache.unpin(record.sha256, by: _holderOf(record));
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

  /// Stops the retry timer, cancels the connectivity subscription, aborts the
  /// attempts in flight, and waits for them to wind down so the caller can
  /// safely close the underlying queue store and Blossom cache. A signature
  /// still pending is not waited for. An aborted attempt does not count:
  /// the answers it got are kept, and the entry stays due. Closes the HTTP
  /// client if the shim opened it.
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _disposal.complete();
    _tickTimer?.cancel();
    _tickTimer = null;
    await _onlineSub?.cancel();
    _onlineSub = null;
    _cancel([..._cancellations.keys]);
    if (_inFlight.isNotEmpty) {
      await Future.wait(_inFlight.values);
    }
    if (_ownsHttpClient) _httpClient.close();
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
    final cancellation = Completer<void>();
    _cancellations[key] = cancellation;

    try {
      await _legacyPinsMigrated;
      final stored = await _store.get(key);
      if (stored == null) return;
      if (stored.deliveredAt != null && stored.forcedServers == null) return;

      // Signing as the wrong account is worse than not uploading at all. Leave
      // the record untouched so it is retried once the account can sign again.
      if (!_canSign(stored)) return;

      final record = stored.pendingServerSet == null
          ? stored
          : await _resolvePendingServerSet(stored);
      if (record == null) return;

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
      final answered = <String>{};
      String? attemptError;
      final bytes = await _cache.get(record.sha256);
      if (bytes == null) {
        attemptError = 'blob bytes missing from cache';
      } else {
        try {
          final authorization = await _authorize(
            record,
            targets,
            cancellation.future,
          );
          if (authorization == null) return;
          final refused = bytes.length < _checkUploadMinSize
              ? const <String>{}
              : await _refusalsBeforeUpload(
                  record,
                  targets,
                  bytes.length,
                  authorization,
                  cancellation.future,
                );
          if (cancellation.isCompleted) return;
          answered.addAll(refused);
          final sending = [
            for (final target in targets)
              if (!refused.contains(target)) target,
          ];
          await _uploadTo(
            sending,
            record,
            bytes,
            authorization,
            cancellation.future,
          );
          if (cancellation.isCompleted) return;
          answered.addAll(sending);
        } catch (e) {
          attemptError = e.toString();
        }
      }

      await _store.update(key, (current) {
        final newErrors = Map<String, String>.from(current.lastErrors);
        for (final target in targets) {
          if (!answered.contains(target) &&
              !current.ackedServers.contains(target)) {
            newErrors[target] = attemptError ?? 'no answer';
          }
        }

        final settled = current.servers.every(
          (s) =>
              current.ackedServers.contains(s) ||
              current.rejectedServers.containsKey(s),
        );
        final attempts = current.attempts + 1;
        final nextDelay = computeBackoff(
          attempts: attempts,
          initial: _initialBackoff,
          max: _maxBackoff,
          random: _random,
        );

        return current.copyWith(
          lastErrors: newErrors,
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
      _cancellations.remove(key);
      completer.complete();
    }
  }

  void _cancel(Iterable<String> keys) {
    for (final key in keys) {
      final cancellation = _cancellations[key];
      if (cancellation != null && !cancellation.isCompleted) {
        cancellation.complete();
      }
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

  /// Covers a signer waiting on its user and an upload taking hours. The event
  /// is scoped to the blob and its servers, so a replay can only send it there.
  static const _authorizationValidity = Duration(days: 1);

  /// Signs the one kind 24242 event every request of this attempt carries, as
  /// [record]'s account or as a throwaway key, and returns its header. Returns
  /// null when [cancelled] completes before the signer answers.
  Future<String?> _authorize(
    QueuedBlobUpload record,
    List<String> targets,
    Future<void> cancelled,
  ) async {
    final throwaway = _signsWithThrowaway(record)
        ? Bip340.generatePrivateKey()
        : null;
    final event = blossom.uploadAuthorization(
      pubkey: throwaway?.publicKey ?? record.pubkey!,
      sha256: record.sha256,
      servers: targets,
      createdAt: _now() ~/ 1000,
      validity: _authorizationValidity,
      pinFor: record.pinFor,
    );
    final signed = throwaway == null
        ? await Future.any<Nip01Event?>([
            _signEvent!(event),
            cancelled.then((_) => null),
          ])
        : await Bip340EventSigner(
            privateKey: throwaway.privateKey,
            publicKey: throwaway.publicKey,
          ).sign(event);
    if (signed == null) return null;
    if (signed.pubKey != event.pubKey) {
      throw StateError('signed as ${signed.pubKey} instead of ${event.pubKey}');
    }
    return blossom.authorizationHeader(signed);
  }

  /// Asks [targets] about [record]'s blob before it is sent (BUD-06), saves
  /// the refusals for good, and returns the servers that refused. Any other
  /// answer, failure or timeout included, lets the upload go ahead.
  Future<Set<String>> _refusalsBeforeUpload(
    QueuedBlobUpload record,
    List<String> targets,
    int size,
    String authorization,
    Future<void> cancelled,
  ) async {
    final answers = await Future.wait([
      for (final target in targets)
        _send(
          (abort) => blossom.checkUpload(
            _httpClient,
            target,
            sha256: record.sha256,
            size: size,
            contentType: record.contentType,
            authorization: authorization,
            abort: abort,
          ),
          cancelled,
          timeout: _checkUploadTimeout,
        ),
    ]);
    final refused = <String>{};
    for (final (i, answer) in answers.indexed) {
      if (answer != null && _permanentRefusal(answer) != null) {
        await _save(record.key, targets[i], answer);
        refused.add(targets[i]);
      }
    }
    return refused;
  }

  Future<void> _uploadTo(
    List<String> servers,
    QueuedBlobUpload record,
    Uint8List bytes,
    String authorization,
    Future<void> cancelled,
  ) => Future.wait([
    for (final server in servers)
      _send(
        (abort) => blossom.upload(
          _httpClient,
          server,
          bytes: bytes,
          sha256: record.sha256,
          contentType: record.contentType,
          authorization: authorization,
          abort: abort,
        ),
        cancelled,
      ).then((answer) async {
        if (answer != null) await _save(record.key, server, answer);
      }),
  ]);

  /// Sends one request, aborted once [cancelled] completes or [timeout]
  /// elapses. Resolves to null when cancelled. Stops waiting at that point
  /// even for a client that ignores the abort.
  Future<blossom.BlossomAnswer?> _send(
    Future<blossom.BlossomAnswer> Function(Future<void> abort) request,
    Future<void> cancelled, {
    Duration? timeout,
  }) {
    final stop = Completer<blossom.BlossomAnswer?>();
    void stopWith(blossom.BlossomAnswer? answer) {
      if (!stop.isCompleted) stop.complete(answer);
    }

    final timer = timeout == null
        ? null
        : Timer(
            timeout,
            () => stopWith(
              blossom.BlossomAnswer(
                error: 'no answer within ${timeout.inSeconds}s',
              ),
            ),
          );
    cancelled.then((_) => stopWith(null));
    return Future.any([
      stop.future,
      request(stop.future),
    ]).whenComplete(() => timer?.cancel());
  }

  /// Saves [server]'s answer as soon as it comes back, so a slower server
  /// never holds back the others.
  Future<void> _save(String key, String server, blossom.BlossomAnswer answer) =>
      _store.update(key, (current) {
        final errors = Map<String, String>.from(current.lastErrors);
        final rejected = Map<String, String>.from(current.rejectedServers);
        if (answer.isSuccess) {
          return current.copyWith(
            ackedServers: {
              ...current.ackedServers,
              server,
            }.toList(growable: false),
            lastErrors: errors..remove(server),
            rejectedServers: rejected..remove(server),
          );
        }
        if (current.ackedServers.contains(server)) return null;
        final refusal = _permanentRefusal(answer);
        if (refusal != null) {
          rejected[server] = refusal;
          errors.remove(server);
        } else {
          errors[server] = answer.toString();
        }
        return current.copyWith(lastErrors: errors, rejectedServers: rejected);
      });

  /// Too large, or of a type the server does not take: the same blob gets the
  /// same answer on every attempt. Any other status may change.
  static String? _permanentRefusal(blossom.BlossomAnswer answer) =>
      answer.statusCode == 413 || answer.statusCode == 415
      ? answer.toString()
      : null;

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

  bool _canSign(QueuedBlobUpload record) =>
      _signsWithThrowaway(record) ||
      (_signEvent != null && (_canSignFor?.call(record.pubkey!) ?? true));

  static bool _signsWithThrowaway(QueuedBlobUpload record) =>
      record.pubkey == null || record.pinFor.isNotEmpty;

  /// One holder per account and pins, so each record owns exactly one pin on
  /// its blob and an account's pins without [pinFor] can be dropped in one
  /// `unpinAll`.
  String _holderFor(String? pubkey, [List<String> pinFor = const []]) {
    final account = pubkey == null ? _pinHolder : '$_pinHolder:$pubkey';
    return pinFor.isEmpty ? account : '$account|p:${pinFor.join(',')}';
  }

  String _holderOf(QueuedBlobUpload record) =>
      _holderFor(record.pubkey, record.pinFor);

  Future<void> _releasePinIfDelivered(String key) async {
    final record = await _store.get(key);
    if (record == null || record.deliveredAt == null) return;
    await _cache.unpin(record.sha256, by: _holderOf(record));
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
      await _cache.pin(record.sha256, by: _holderOf(record));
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
