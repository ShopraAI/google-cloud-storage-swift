import Foundation
import NIOHTTP1
import Testing

@testable import GoogleCloudStorage

/// Unit tests for the parts of the resumable upload that are decidable without a network: the
/// `Range` header arithmetic (which decides where the next chunk starts, so an off-by-one here
/// corrupts the object) and the chunk-size rule GCS enforces with a 400.
@Suite
struct ResumableUploadUnitTests {

  // MARK: - Range header

  @Test func acknowledgedBytesIsLastByteInclusivePlusOne() {
    let headers = HTTPHeaders([("Range", "bytes=0-262143")])
    #expect(Storage.ResumableSession.acknowledgedBytes(from: headers) == 262_144)
  }

  @Test func acknowledgedBytesAcrossMultipleChunks() {
    let headers = HTTPHeaders([("Range", "bytes=0-524287")])
    #expect(Storage.ResumableSession.acknowledgedBytes(from: headers) == 524_288)
  }

  /// GCS omits `Range` entirely when it holds nothing yet. Reading that as "0 bytes committed" is
  /// what makes a resume from the very beginning work.
  @Test func missingRangeHeaderMeansNothingCommitted() {
    #expect(Storage.ResumableSession.acknowledgedBytes(from: HTTPHeaders()) == 0)
  }

  @Test func unparsableRangeHeaderMeansNothingCommitted() {
    let headers = HTTPHeaders([("Range", "bytes=weird")])
    #expect(Storage.ResumableSession.acknowledgedBytes(from: headers) == 0)
  }

  // MARK: - Chunk size

  @Test(arguments: [256 * 1024, 512 * 1024, 8 * 1024 * 1024, 32 * 1024 * 1024])
  func alignedChunkSizesAreAccepted(size: Int) throws {
    try Storage.validate(chunkSize: size)
  }

  /// Verified against real GCS: a non-final chunk that is not a multiple of 256 KiB is rejected
  /// with a 400, not silently truncated. Catching it locally turns a confusing remote failure into
  /// a programming error at the call site.
  @Test(arguments: [0, -1, 1, 1000, 100_000, 256 * 1024 + 1, 5 * 1024 * 1024 + 1])
  func misalignedChunkSizesAreRejected(size: Int) {
    #expect(throws: Storage.ResumableUploadError.self) {
      try Storage.validate(chunkSize: size)
    }
  }

  @Test func defaultChunkSizeIsAligned() throws {
    try Storage.validate(chunkSize: Storage.defaultResumableChunkSize)
    #expect(Storage.defaultResumableChunkSize % Storage.resumableChunkAlignment == 0)
  }

  // MARK: - File size

  @Test func fileSizeMatchesWrittenBytes() throws {
    let url = FileManager.default.temporaryDirectory
      .appendingPathComponent("resumable-size-\(UUID().uuidString).bin")
    defer { try? FileManager.default.removeItem(at: url) }

    try Data(repeating: 0x41, count: 12_345).write(to: url)
    #expect(try Storage.fileSize(of: url) == 12_345)
  }

  @Test func emptyFileSizeIsZero() throws {
    let url = FileManager.default.temporaryDirectory
      .appendingPathComponent("resumable-empty-\(UUID().uuidString).bin")
    defer { try? FileManager.default.removeItem(at: url) }

    try Data().write(to: url)
    #expect(try Storage.fileSize(of: url) == 0)
  }
}
