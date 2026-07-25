import Foundation
import GoogleCloudAuthTesting
import Synchronization
import GoogleCloudStorage
import Testing

/// Live GCS tests for the chunked upload path. Needs `GOOGLE_CLOUD_STORAGE_TEST_BUCKET` and ADC;
/// skipped otherwise, like the other integration suites here.
///
/// The equivalence assertion is the important one: a multi-chunk resumable upload and a
/// single-shot `uploadType=media` upload of the same bytes must produce the same object. That is
/// the acceptance bar for SHO-619 — the change is only safe if staged output is unchanged.
@Suite(.enabledIfAuthenticatedWithGoogleCloud, .serialized)
struct ResumableUploadIntegrationTests {

  /// Three chunks at the 256 KiB minimum, so the upload is genuinely multi-request.
  private static let chunkSize = 256 * 1024
  private static let payloadBytes = 3 * chunkSize

  private func payload(_ count: Int) -> Data {
    Data((0..<count).map { UInt8($0 % 251) })
  }

  private func write(_ data: Data) throws -> URL {
    let url = FileManager.default.temporaryDirectory
      .appendingPathComponent("resumable-\(UUID().uuidString).bin")
    try data.write(to: url)
    return url
  }

  @Test func multiChunkUploadMatchesSingleShotByteForByte() async throws {
    let bucket = Bucket.test
    let chunked = Object.test()
    let singleShot = Object.test()
    let bytes = payload(Self.payloadBytes)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    let storage = Storage()
    let run = Task { try await storage.run() }
    defer { run.cancel() }

    let progress = ProgressRecorder()
    try await storage.insert(
      file: file,
      contentType: "application/x-ndjson",
      object: chunked,
      in: bucket,
      chunkSize: Self.chunkSize,
      timeout: .seconds(120),
      onProgress: { progress.record($0) }
    )
    try await storage.insert(
      data: bytes, contentType: "application/x-ndjson", object: singleShot, in: bucket)

    let fromChunked = try await storage.download(object: chunked, in: bucket)
    let fromSingleShot = try await storage.download(object: singleShot, in: bucket)

    #expect(fromChunked == bytes)
    #expect(fromChunked == fromSingleShot)
    // Actually chunked, rather than having quietly taken the small-object fast path.
    #expect(progress.values.count == 3)
    #expect(progress.values.last == Self.payloadBytes)

    try await storage.delete(object: chunked, in: bucket)
    try await storage.delete(object: singleShot, in: bucket)
  }

  /// The idempotency-critical property: an upload that fails part-way publishes nothing, and
  /// leaves an object already at that path untouched. Simulated by cancelling mid-upload.
  @Test func interruptedUploadPublishesNothing() async throws {
    let bucket = Bucket.test
    let object = Object.test()
    let file = try write(payload(8 * Self.chunkSize))
    defer { try? FileManager.default.removeItem(at: file) }

    let storage = Storage()
    let run = Task { try await storage.run() }
    defer { run.cancel() }

    // Seed a known object at the target path.
    try await storage.insert(
      data: Data("ORIGINAL".utf8), contentType: "text/plain", object: object, in: bucket)

    let upload = Task {
      try await storage.insert(
        file: file,
        contentType: "application/x-ndjson",
        object: object,
        in: bucket,
        chunkSize: Self.chunkSize,
        timeout: .seconds(120),
        onProgress: { _ in }
      )
    }
    // Let the session open and at least one chunk land, then abandon it.
    try await Task.sleep(for: .milliseconds(400))
    upload.cancel()
    _ = try? await upload.value

    // The pre-existing object is intact — no truncated object was ever visible.
    let after = try await storage.download(object: object, in: bucket)
    #expect(after == Data("ORIGINAL".utf8))

    try await storage.delete(object: object, in: bucket)
  }

  /// A payload at or under one chunk takes the single-request path, so the common small-object
  /// case makes exactly the request it always did.
  @Test func smallPayloadTakesTheSingleShotPath() async throws {
    let bucket = Bucket.test
    let object = Object.test()
    let bytes = payload(1024)
    let file = try write(bytes)
    defer { try? FileManager.default.removeItem(at: file) }

    let storage = Storage()
    let run = Task { try await storage.run() }
    defer { run.cancel() }

    let progress = ProgressRecorder()
    try await storage.insert(
      file: file,
      contentType: "application/x-ndjson",
      object: object,
      in: bucket,
      chunkSize: Self.chunkSize,
      timeout: .seconds(120),
      onProgress: { progress.record($0) }
    )

    #expect(try await storage.download(object: object, in: bucket) == bytes)
    #expect(progress.values.count == 1)

    try await storage.delete(object: object, in: bucket)
  }

  /// The chunk-boundary case for the sequence-driven API: the producer's output length is a whole
  /// multiple of the chunk size, so the last data-bearing chunk is also the last chunk and the
  /// upload has to be finalised with an empty `Content-Range: bytes */TOTAL`.
  @Test func chunkSequenceEndingExactlyOnABoundary() async throws {
    let bucket = Bucket.test
    let object = Object.test()
    let bytes = payload(2 * Self.chunkSize)

    let storage = Storage()
    let run = Task { try await storage.run() }
    defer { run.cancel() }

    let pieces = stride(from: 0, to: bytes.count, by: 1024).map {
      Data(bytes[$0..<min($0 + 1024, bytes.count)])
    }
    let stream = AsyncStream<Data> { continuation in
      for piece in pieces { continuation.yield(piece) }
      continuation.finish()
    }

    try await storage.insert(
      chunks: stream,
      contentType: "application/x-ndjson",
      object: object,
      in: bucket,
      chunkSize: Self.chunkSize,
      timeout: .seconds(120)
    )

    #expect(try await storage.download(object: object, in: bucket) == bytes)
    try await storage.delete(object: object, in: bucket)
  }
}

/// Collects `onProgress` callbacks from the upload's task without tripping strict concurrency.
final class ProgressRecorder: Sendable {
  private let storage = Mutex<[Int]>([])
  func record(_ bytes: Int) { storage.withLock { $0.append(bytes) } }
  var values: [Int] { storage.withLock { $0 } }
}
