## Unreleased

- `upload()` and `enqueue()` take `pinFor`, pubkeys the servers pin the blob
  for instead of the signer (Blob pinning BUD): one `p` tag each in the
  authorization. Such an entry is always signed by a throwaway key, so it
  needs no `signEvent` and is never deferred for an account that cannot sign.
- `pinFor` is part of the record key (`pubkey|sha256|p:<pubkeys>`), so one
  blob can be queued once per recipient. `get()`, `watch()`, `reupload()` and
  `remove()` take it too. Records stored before keep their key.
- Server sets accept `UrlSet.blossomInbox` (kind 11708), and `withNdk` looks
  it up. Requires `url_set_for_ndk` with that leaf.

## 0.12.0

- **Breaking:** the shim uploads to Blossom servers itself, over
  `package:http`, instead of through `ndk.blossom`. The default constructor
  loses `uploadFn`, and the `BlobUploadFn` typedef is gone. It takes an
  optional `httpClient` instead, and a `signEvent` to sign account-bound
  entries: without one, `upload()` and `enqueue()` with a `pubkey` throw
  `StateError`. `withNdk` keeps its signature, plus an optional `httpClient`.
- Each attempt signs one kind 24242 event and sends it with every request of
  the attempt. With a remote signer, that is one prompt per attempt. The event
  carries `server` tags for the targeted domains and travels in base64url
  without padding, as BUD-11 asks.
- Account-less entries are always signed by a throwaway key, whether or not
  an account is logged in to NDK.
- A signature returned under another pubkey fails the attempt instead of
  uploading under the wrong identity.
- The upload sends `X-SHA-256`, so a server can refuse before reading the
  body.
- **Breaking:** `perAttemptTimeout` is gone from both constructors. Neither
  the signature nor the upload has a timeout any more: a remote signer may
  wait for its user, and a slow link may take hours to send a large blob. The
  BUD-06 check alone is bounded, by the new `checkUploadTimeout` (30 s by
  default), and goes ahead with the upload when it runs out.
- Requests are aborted rather than abandoned, so a stale upload no longer
  keeps sending its bytes alongside the next attempt. `remove()` and the
  `clear*` methods abort the attempts of the entries they delete. `dispose()`
  aborts every attempt in flight and does not wait for a pending signature; an
  attempt it aborts does not count, and the entry stays due.
- Each server's answer is saved as soon as it comes back, so a slow server no
  longer holds back the acks of the others.
- The kind 24242 authorization expires 24 hours after it is created, instead
  of 15 minutes.
- **Breaking:** a server answering 413 (too large) or 415 (type not accepted)
  refuses the blob for good. It moves to `QueuedBlobUpload.rejectedServers`
  and is no longer retried. Once every server has acked or refused, an entry
  with a refusal settles with the new `BlobUploadStatus.rejected`: its
  `deliveredAt` is set, its pin released, and it leaves `watchPending()`.
  `SyncReport` gains `rejected`. Exhaustive switches on `BlobUploadStatus`
  need the new case.
- `reupload()` clears the refusals of the servers it pushes to, so they are
  tried again.
- Blobs of at least 1 MiB are first checked with BUD-06 (`HEAD /upload`), so a
  server that would refuse one never receives its bytes. Both constructors
  take `checkUploadMinSize`.
- Records stored by earlier versions load unchanged.

## 0.11.1

- Accept `url_set_for_ndk` 0.2.0 alongside 0.1, so the queue can be used with
  `sync_engine_shim_for_ndk` 0.9.0. Nothing changed in the code.

## 0.11.0

- **Breaking:** `upload()` and `enqueue()` take a required `serverSet` instead
  of `servers`. It is a `UrlSet` from `url_set_for_ndk`, re-exported. Replace
  `servers: urls` with `serverSet: UrlSet.explicit(urls)`.
- A `serverSet` can also describe servers instead of listing them.
  `UrlSet.blossom(pubkey)` reads the account's kind 10063, and
  `UrlSet.fallback` gives default servers when it has none. A set that needs a
  lookup is stored as is and resolved once by the worker, offline included.
  Relay leaves such as `UrlSet.dm` are rejected.
- Blank URLs no longer count as servers: a set that yields only blank ones is
  rejected like an empty one.
- `withNdk` resolves server sets through NDK, configurable with
  `serverListDiscoveryRelays` and `serverListQueryTimeout`. The default
  constructor takes a `serverListFn`.
- `QueuedBlobUpload` gains `pendingServerSet`, `resolutionAttempts` and
  `resolutionError`. Records stored by earlier versions load unchanged.

## 0.10.0

- **Breaking:** queue storage is pluggable, so sembast is no longer required.
  `OfflineBlossomUpload()` and `OfflineBlossomUpload.withNdk()` take a
  `store: UploadQueueStore` instead of `db` and `storeName`. Implement
  `UploadQueueStore` to keep the queue in your own database.
- The sembast store moves to
  `package:blossom_upload_queue_shim_for_ndk/sembast_store.dart`. Replace
  `db: db, storeName: name` with
  `store: SembastUploadQueueStore(db, storeName: name)`. Existing databases and
  pins carry over unchanged.
- Add `InMemoryUploadQueueStore`, for tests or as a reference implementation.
- Add `enqueue()`, which persists a queue entry like `upload()` without
  attempting it, for apps that only send on demand.
- Add `sync()`, which attempts every undelivered entry once regardless of the
  backoff, waits for the outcome and returns a `SyncReport` of delivered,
  failed and skipped entries.
- Add `remove()`, which deletes a single queue entry and releases the shim's
  pin on its blob.

## 0.9.0

- Require `blossom_cache: ^0.5.0`. The shim now pins under its own holder, one
  per account, instead of sharing `BlossomCache.defaultHolder` with the
  caller. A pin the caller applies after `upload()` is no longer released on
  delivery.
- **Breaking:** `QueuedBlobUpload.pinnedByShim` is removed. Pins recorded by
  earlier versions are moved to the shim's holder on first use.

## 0.8.0

- Require `ndk: ^0.10.0-dev.7`, which replaces blossom's `customSigner` with
  `auth`. `withNdk` now passes `AuthPolicy.require` for account-bound entries.
  The shim's own API is unchanged.

## 0.7.1

- Widen the `ndk` constraint to `>=0.9.0 <0.11.0`, so the shim can be used
  alongside the 0.10.x line. The APIs it relies on (`blossom.uploadBlob`,
  `accounts`, `connectivity.relayConnectivityChanges`) are untouched by ndk's
  0.10.0 breaking changes, which cover relay requests and authentication.

## 0.7.0

- Require `ndk: ^0.9.0`.

## 0.6.0

- Require `blossom_cache: ^0.4.0`. Custom `BlossomCache` implementations must
  now provide `clearAllLocalData`; callers of the built-in caches are
  unaffected. The shim's own API is unchanged.

## 0.5.0

- **Breaking:** `BlobUploadFn` gains a `String? pubkey` named parameter.
  Custom `uploadFn` implementations must accept it and sign with that account.
  `OfflineBlossomUpload.withNdk` is unaffected.
- Add an optional `pubkey` to `upload()`, binding the entry to a nostr account.
  Records are then keyed by `(pubkey, sha256)` instead of `sha256` alone, so
  the same blob queued by two accounts yields two independent entries.
  Account-less entries keep the bare `sha256` key, so existing databases keep
  working without migration. `get()`, `watch()`, `watchPending()` and
  `reupload()` gain a matching optional `pubkey`.
- Account-bound entries are signed by their own account on every attempt, via
  NDK's `customSigner`, rather than by whichever account is logged in when the
  retry fires.
- Add `canSignFor`, and wire it in `withNdk`. An entry whose account can no
  longer sign (logged out, or read-only) is deferred untouched instead of being
  uploaded under the throwaway keypair NDK silently falls back to.
- Add `clearLocalAccountData(pubkey:)` and `clearAllLocalData()`. Blob bytes
  are left in the cache; only shim-owned pins are released.
- Fix pin ownership across accounts. The cache pin is a per-blob boolean while
  records are now per `(pubkey, sha256)`, so ownership is shared: the pin is
  released only once every record for that blob is delivered or deleted. One
  account finishing no longer exposes another's pending bytes to eviction.

## 0.4.1

- Fix `int64` overflow in `computeBackoff` on native platforms (Android, iOS,
  Linux, macOS, Windows). After ~52 failed attempts (with the default 5s
  initial delay), `pow(2, attempts)` wrapped to a negative integer, causing
  `double.clamp` to throw `Invalid argument(s)`. The calculation now uses
  double arithmetic (`pow(2.0, ...)`) to avoid the overflow.

## 0.4.0

- **Breaking (transitive on-disk):** Bump `blossom_cache` to `^0.3.0`. The
  cache database schema is bumped to version 2, so any cache written by
  `blossom_cache` 0.2.0 or earlier is dropped on first open after the
  upgrade. Queue records still in flight whose blob bytes lived only in the
  dropped cache will fail to retry. The `BlossomCache` API itself is
  unchanged, so no source changes are required in callers of this shim.
- `IdbBlossomCache.open()` now accepts a `chunkSize` parameter (default
  1 MB) that fixes the Android `CursorWindow` ~2 MB row limit for large
  blobs when backed by sqflite.

## 0.3.0

- **Breaking:** Bump `blossom_cache` to `^0.2.0`. The cache's `put()` now
  takes `bytes` positionally with `sha256` as a named argument
  (`cache.put(bytes, sha256: sha, type: 'image/png')` instead of
  `cache.put(sha, bytes, type: 'image/png')`). Callers that populate the
  cache themselves before scheduling an upload must update those call
  sites.

## 0.2.0

- Bump `ndk` to `^0.8.4-dev.1` and forward the queue's sha256 to
  `ndk.blossom.uploadBlob` via the new `precomputedSha256` parameter, so
  each retry skips re-hashing the blob bytes.
- **Breaking:** `BlobUploadFn` gains a `required String precomputedSha256`
  named parameter. Custom implementations passed via the default
  constructor must accept it.

## 0.1.0

- Initial release.
- `OfflineBlossomUpload` shim around `ndk.blossom.uploadBlob` with
  sembast-backed queue metadata and `blossom_cache`-backed blob bytes.
- 100% delivery guarantee: every targeted server must ack before a record is
  marked delivered. Monotonic `ackedServers` and `deliveredAt`.
- `upload()` and `reupload()` with `forcedServers` semantics matching the
  broadcast shim.
- Cache pin ownership: the shim only releases pins it applied itself.
- Connectivity-aware retry loop via NDK relay connectivity as a proxy for
  internet reachability, plus a generic `onlineSignal` injection point.
