import Foundation
import GoogleCloudStorage
import Synchronization
import GoogleCloudStorageTesting
import Testing

/// `insert(file:…)` against both doubles.
///
/// The doubles exist so DataPlatform can test its staging path without a network, which means they
/// have to model the one property that path's correctness rests on: **a chunked upload publishes
/// nothing until it completes**. These tests pin that, alongside the ordinary round-trip and the
/// chunk-boundary arithmetic.
@Suite
struct ChunkedInsertTests {

  private let bucket = Bucket(name: "test-bucket")

  private func write(_ data: Data) throws -> URL {
    let url = FileManager.default.temporaryDirectory
      .appendingPathComponent("chunked-\(UUID().uuidString).bin")
    try data.write(to: url)
    return url
  }

  private func payload(_ count: Int) -> Data {
    Data((0..<count).map { UInt8($0 % 251) })
  }

  // MARK: - InMemoryStorage

  @Test func inMemoryRoundTripsAFileInChunks() async throws {
    let storage = InMemoryStorage()
    storage.uploadBehaviour = .init(chunkSize: 1024)
    let object = Object(path: "_platform/feed.jsonl")
    let bytes = payload(4096 + 7)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    let progress = ProgressRecorder()
    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket,
      onProgress: { progress.record($0) })

    #expect(try await storage.download(object: object, in: bucket) == bytes)
    #expect(storage.chunkCount(for: object, in: bucket) == 5)  // 4 full + 1 short
    #expect(progress.values == [1024, 2048, 3072, 4096, 4103])
  }

  /// Chunk boundary: the payload is a whole multiple of the chunk size, so the final chunk is also
  /// a full one and there is no short tail. Off-by-one bugs in chunking surface here.
  @Test func inMemoryHandlesAPayloadEndingExactlyOnAChunkBoundary() async throws {
    let storage = InMemoryStorage()
    storage.uploadBehaviour = .init(chunkSize: 1024)
    let object = Object(path: "_platform/aligned.jsonl")
    let bytes = payload(4096)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket, onProgress: nil)

    #expect(try await storage.download(object: object, in: bucket) == bytes)
    #expect(storage.chunkCount(for: object, in: bucket) == 4)
  }

  @Test func inMemoryHandlesAnEmptyFile() async throws {
    let storage = InMemoryStorage()
    let object = Object(path: "_platform/empty.jsonl")
    let file = try write(Data())
    defer { try? FileManager.default.removeItem(at: file) }

    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket, onProgress: nil)

    #expect(try await storage.download(object: object, in: bucket) == Data())
    #expect(storage.chunkCount(for: object, in: bucket) == 0)
  }

  /// Mid-upload failure, with nothing at the path beforehand: no object is published, so an
  /// existence-based idempotency check cannot mistake the failure for a success.
  @Test func inMemoryInterruptedUploadPublishesNoObject() async throws {
    let storage = InMemoryStorage()
    storage.uploadBehaviour = .init(chunkSize: 1024, failAfterChunks: 2)
    let object = Object(path: "_platform/interrupted.jsonl")
    let file = try write(payload(8192))
    defer { try? FileManager.default.removeItem(at: file) }

    await #expect(throws: StorageError.self) {
      try await storage.insert(
        file: file, contentType: "application/x-ndjson", object: object, in: bucket,
        onProgress: nil)
    }

    await #expect(throws: StorageError.self) {
      _ = try await storage.download(object: object, in: bucket)
    }
    #expect(try await storage.list(in: bucket, prefix: "_platform/").isEmpty)
    #expect(storage.chunkCount(for: object, in: bucket) == nil)
  }

  /// Mid-upload failure over an *existing* object: the old bytes survive. This is the retry case —
  /// `stage` re-running over a path it already wrote must never leave a half-replaced object.
  @Test func inMemoryInterruptedUploadLeavesAnExistingObjectIntact() async throws {
    let storage = InMemoryStorage()
    let object = Object(path: "_platform/feed.jsonl")
    let original = Data("ORIGINAL\n".utf8)
    storage.insert(data: original, contentType: "application/x-ndjson", object: object, in: bucket)

    storage.uploadBehaviour = .init(chunkSize: 1024, failAfterChunks: 1)
    let file = try write(payload(8192))
    defer { try? FileManager.default.removeItem(at: file) }

    await #expect(throws: StorageError.self) {
      try await storage.insert(
        file: file, contentType: "application/x-ndjson", object: object, in: bucket,
        onProgress: nil)
    }

    #expect(try await storage.download(object: object, in: bucket) == original)
  }

  /// A retry after a failure lands the whole object — the failure is not sticky.
  @Test func inMemoryRetryAfterFailureSucceeds() async throws {
    let storage = InMemoryStorage()
    let object = Object(path: "_platform/retried.jsonl")
    let bytes = payload(8192)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    storage.uploadBehaviour = .init(chunkSize: 1024, failAfterChunks: 3)
    await #expect(throws: StorageError.self) {
      try await storage.insert(
        file: file, contentType: "application/x-ndjson", object: object, in: bucket,
        onProgress: nil)
    }

    storage.uploadBehaviour = .init(chunkSize: 1024)
    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket, onProgress: nil)

    #expect(try await storage.download(object: object, in: bucket) == bytes)
  }

  /// `insert(file:…)` and `insert(data:…)` must be interchangeable as far as the stored bytes go —
  /// the equivalence DataPlatform's "byte-identical staged output" bar rests on.
  @Test func inMemoryFileAndDataInsertsAgree() async throws {
    let storage = InMemoryStorage()
    storage.uploadBehaviour = .init(chunkSize: 1024)
    let bytes = payload(10_000)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    let viaData = Object(path: "a.jsonl")
    let viaFile = Object(path: "b.jsonl")
    storage.insert(data: bytes, contentType: "application/x-ndjson", object: viaData, in: bucket)
    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: viaFile, in: bucket, onProgress: nil)

    let a = try await storage.download(object: viaData, in: bucket)
    let b = try await storage.download(object: viaFile, in: bucket)
    #expect(a == b)
  }

  // MARK: - LocalFileSystemStorage

  @Test func localFileSystemRoundTripsAFile() async throws {
    let storage = try LocalFileSystemStorage()
    let bucket = Bucket(name: "chunked-\(UUID().uuidString)")
    let object = Object(path: "_platform/feed.jsonl")
    let bytes = payload(200_000)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    let progress = ProgressRecorder()
    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket,
      onProgress: { progress.record($0) })

    #expect(try await storage.download(object: object, in: bucket) == bytes)
    #expect(progress.values.last == bytes.count)
    // Streamed rather than slurped: more than one write for a payload bigger than the buffer.
    #expect(progress.values.count > 1)

    try await storage.delete(object: object, in: bucket)
  }

  /// The staging file must not be left behind, and must never be visible as an object.
  @Test func localFileSystemLeavesNoStagingArtefact() async throws {
    let storage = try LocalFileSystemStorage()
    let bucket = Bucket(name: "chunked-\(UUID().uuidString)")
    let object = Object(path: "_platform/feed.jsonl")
    let file = try write(payload(200_000))
    defer { try? FileManager.default.removeItem(at: file) }

    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket, onProgress: nil)

    let listed = try await storage.list(in: bucket).map(\.path)
    #expect(listed == ["_platform/feed.jsonl"])
    #expect(!listed.contains { $0.contains(".partial") })

    try await storage.delete(object: object, in: bucket)
  }

  /// Replacing an existing object is atomic from a reader's point of view.
  @Test func localFileSystemReplacesAnExistingObject() async throws {
    let storage = try LocalFileSystemStorage()
    let bucket = Bucket(name: "chunked-\(UUID().uuidString)")
    let object = Object(path: "_platform/feed.jsonl")

    try await storage.insert(
      data: Data("OLD\n".utf8), contentType: "application/x-ndjson", object: object, in: bucket)

    let bytes = payload(150_000)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }
    try await storage.insert(
      file: file, contentType: "application/x-ndjson", object: object, in: bucket, onProgress: nil)

    #expect(try await storage.download(object: object, in: bucket) == bytes)
    #expect(try await storage.list(in: bucket).count == 1)

    try await storage.delete(object: object, in: bucket)
  }

  /// A source file that does not exist fails before anything is published.
  @Test func localFileSystemMissingSourceFilePublishesNothing() async throws {
    let storage = try LocalFileSystemStorage()
    let bucket = Bucket(name: "chunked-\(UUID().uuidString)")
    let object = Object(path: "_platform/feed.jsonl")
    let missing = FileManager.default.temporaryDirectory
      .appendingPathComponent("does-not-exist-\(UUID().uuidString).bin")

    await #expect(throws: (any Error).self) {
      try await storage.insert(
        file: missing, contentType: "application/x-ndjson", object: object, in: bucket,
        onProgress: nil)
    }

    #expect(try await storage.list(in: bucket).isEmpty)
  }
}

/// Collects `onProgress` callbacks without tripping strict concurrency.
final class ProgressRecorder: Sendable {
  private let storage = Mutex<[Int]>([])
  func record(_ bytes: Int) { storage.withLock { $0.append(bytes) } }
  var values: [Int] { storage.withLock { $0 } }
}
