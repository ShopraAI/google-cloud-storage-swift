import Foundation
import GoogleCloudStorage
import Synchronization

public final class InMemoryStorage: StorageProtocol {

  private let objects = Mutex<[String: Data]>([:])
  private let behaviour = Mutex<UploadBehaviour>(UploadBehaviour())
  private let chunkCounts = Mutex<[String: Int]>([:])

  /// How `insert(file:…)` emulates a chunked resumable upload.
  ///
  /// The double chunks for real so that tests can exercise the two cases that only exist once an
  /// upload is multi-request: a payload that ends exactly on a chunk boundary, and a failure
  /// part-way through.
  public struct UploadBehaviour: Sendable {

    /// Bytes per emulated chunk. Small by default so tests can force many chunks from a tiny
    /// fixture; real GCS requires a multiple of 256 KiB, which is not enforced here.
    public var chunkSize: Int

    /// Throw `StorageError.uploadInterrupted` once this many chunks have been staged. `nil`
    /// (default) uploads normally.
    public var failAfterChunks: Int?

    public init(chunkSize: Int = 1024, failAfterChunks: Int? = nil) {
      self.chunkSize = chunkSize
      self.failAfterChunks = failAfterChunks
    }
  }

  public var uploadBehaviour: UploadBehaviour {
    get { behaviour.withLock { $0 } }
    set { behaviour.withLock { $0 = newValue } }
  }

  public init() {}

  private func key(object: Object, in bucket: Bucket) -> String {
    bucket.name + "/" + object.path
  }

  /// How many chunks the last successful `insert(file:…)` for this object took, or `nil` if it
  /// was never uploaded that way. Lets a test assert the chunking actually happened rather than
  /// inferring it from the resulting bytes.
  public func chunkCount(for object: Object, in bucket: Bucket) -> Int? {
    chunkCounts.withLock { $0[key(object: object, in: bucket)] }
  }

  public func insert(data: Data, contentType: String, object: Object, in bucket: Bucket) {
    objects.withLock {
      $0[key(object: object, in: bucket)] = data
    }
  }

  /// Chunked upload with real GCS publish semantics: the object appears **only** when the whole
  /// file has been staged. An interrupted upload leaves nothing at `object.path` and leaves an
  /// object already there untouched — which is the property `stage`'s idempotency depends on, so
  /// it is modelled here rather than assumed.
  public func insert(
    file fileURL: URL,
    contentType: String,
    object: Object,
    in bucket: Bucket,
    onProgress: (@Sendable (Int) -> Void)?
  ) async throws {
    let behaviour = self.uploadBehaviour
    let handle = try FileHandle(forReadingFrom: fileURL)
    defer { try? handle.close() }

    // Staged, not stored: nothing is written to `objects` until the loop completes.
    var staged = Data()
    var chunks = 0

    while let chunk = try handle.read(upToCount: behaviour.chunkSize), !chunk.isEmpty {
      staged.append(chunk)
      chunks += 1
      onProgress?(staged.count)

      if let limit = behaviour.failAfterChunks, chunks >= limit {
        throw StorageError.uploadInterrupted(
          "Upload of \(object.path) interrupted after \(chunks) chunk(s), \(staged.count) bytes staged"
        )
      }
    }

    let key = key(object: object, in: bucket)
    objects.withLock { $0[key] = staged }
    chunkCounts.withLock { $0[key] = chunks }
  }

  public func delete(object: Object, in bucket: Bucket) {
    _ = objects.withLock {
      $0.removeValue(forKey: key(object: object, in: bucket))
    }
  }

  public func download(object: Object, in bucket: Bucket) async throws -> Data {
    guard let data = objects.withLock({ $0[key(object: object, in: bucket)] }) else {
      throw StorageError.objectNotFound("Object \(object.path) not found in bucket \(bucket.name)")
    }
    return data
  }

  public func list(in bucket: Bucket, prefix: String? = nil) async throws -> [Object] {
    let bucketPrefix = bucket.name + "/"
    return objects.withLock { storage in
      storage.keys
        .filter { $0.hasPrefix(bucketPrefix) }
        .map { Object(path: String($0.dropFirst(bucketPrefix.count))) }
        .filter { obj in
          guard let prefix else { return true }
          return obj.path.hasPrefix(prefix)
        }
    }
  }

  public func generateSignedURL(
    for action: SignedAction,
    expiration: TimeInterval,
    object: Object,
    in bucket: Bucket
  ) async throws -> String {
    // For in-memory storage, we can't generate actual signed URLs
    throw StorageError.unsupportedOperation("InMemoryStorage does not support signed URLs")
  }
}
