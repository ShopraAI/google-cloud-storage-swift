import Foundation

public protocol StorageProtocol: Sendable {

  func insert(
    data: Data,
    contentType: String,
    object: Object,
    in bucket: Bucket
  ) async throws

  /// Uploads a file's contents in bounded memory — the streaming counterpart to
  /// `insert(data:…)`, and the write-side mirror of `download(object:in:to:)`.
  ///
  /// Conformers must uphold the semantics real GCS gives a resumable upload, because callers rely
  /// on them for correctness rather than only for tidiness:
  ///
  /// * **Nothing is published until the upload completes.** A failed or abandoned upload must
  ///   leave *no* object at `object.path`, and must leave any pre-existing object at that path
  ///   untouched. An existence check run concurrently with a failed upload must therefore never
  ///   see a truncated object. (Verified against GCS; see the DataPlatform doc
  ///   `platform/docs/sho-619-streaming-upload.md`.)
  /// * **One identity for the whole upload.** The upload is many requests; all of them use the
  ///   credentials this client was constructed with.
  ///
  /// - Parameter onProgress: cumulative committed bytes, called after each chunk. Intended for
  ///   heartbeating a long upload.
  func insert(
    file fileURL: URL,
    contentType: String,
    object: Object,
    in bucket: Bucket,
    onProgress: (@Sendable (Int) -> Void)?
  ) async throws

  func delete(object: Object, in bucket: Bucket) async throws

  func download(object: Object, in bucket: Bucket) async throws -> Data

  /// List objects in a bucket. Pass `prefix` to limit results to objects whose names start with it
  /// (e.g. `"circana/Geo/exports/"`). Pagination is handled internally — all matching objects are
  /// returned in a single call.
  func list(in bucket: Bucket, prefix: String?) async throws -> [Object]

  func generateSignedURL(
    for action: SignedAction,
    expiration: TimeInterval,
    object: Object,
    in bucket: Bucket
  ) async throws -> String
}

public enum SignedAction {
  case reading
  case writing
}

extension StorageProtocol {

  public func generateSignedURL(
    for action: SignedAction,
    expiration: TimeInterval = Storage.signedURLMaximumExpirationDuration,
    object: Object,
    in bucket: Bucket
  ) async throws -> String {
    try await generateSignedURL(for: action, expiration: expiration, object: object, in: bucket)
  }

  /// Convenience overload that lists every object in the bucket (no prefix filter).
  public func list(in bucket: Bucket) async throws -> [Object] {
    try await list(in: bucket, prefix: nil)
  }

  /// Convenience overload for callers that do not need progress callbacks.
  public func insert(
    file fileURL: URL,
    contentType: String,
    object: Object,
    in bucket: Bucket
  ) async throws {
    try await insert(
      file: fileURL, contentType: contentType, object: object, in: bucket, onProgress: nil)
  }
}
