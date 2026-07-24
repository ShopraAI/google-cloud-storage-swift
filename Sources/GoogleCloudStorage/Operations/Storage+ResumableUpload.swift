import AsyncHTTPClient
import Foundation
import NIO
import NIOHTTP1
import Tracing

// MARK: - Resumable / chunked upload
//
// `insert(data:…)` is `uploadType=media`: one request carrying the whole object, which means the
// caller must hold the whole object in memory. For a multi-hundred-MB payload that single copy is
// the memory floor of the whole pipeline (SHO-619).
//
// This file adds the chunked alternative. A GCS resumable upload is:
//
//   1. POST  …?uploadType=resumable   → 200 + a session URI in the `Location` header
//   2. PUT   <session URI>            → 308 Resume Incomplete, `Range: bytes=0-N`   (repeat)
//   3. PUT   <session URI>            → 200 + object metadata                        (finalises)
//
// and, on failure,
//
//   4. DELETE <session URI>           → 499, the partial bytes are discarded
//
// **Nothing is published until step 3.** Verified against real GCS (see
// `platform/docs/sho-619-streaming-upload.md` in the DataPlatform repo): after one chunk of three,
// `objects.get` is 404, `objects.list` is empty, and an existing object at the same path still has
// its old content. There is no window in which a reader can observe a truncated object.

extension Storage {

  /// Every chunk of a resumable upload except the last must be a multiple of this.
  /// Google enforces it: a misaligned non-final chunk answers `400`, it is not silently truncated.
  public static let resumableChunkAlignment = 256 * 1024

  /// Google's recommended minimum chunk size. Larger chunks mean fewer round trips but a larger
  /// live buffer, and a chunk is the unit of retry — 8 MiB is their published sweet spot.
  public static let defaultResumableChunkSize = 8 * 1024 * 1024

  /// Per-chunk deadline. Deliberately not the 30 s that `execute` uses for metadata calls, and
  /// deliberately per-*chunk* rather than per-upload: the point of chunking is that the deadline
  /// scales with the chunk, not with the object, so a 2 GB upload is no longer one 30 s cliff.
  public static let defaultResumableChunkTimeout: TimeAmount = .seconds(120)

  public enum ResumableUploadError: Error, CustomStringConvertible {

    /// `chunkSize` was not a positive multiple of ``resumableChunkAlignment``.
    case misalignedChunkSize(Int)

    /// The initiating POST returned 200 but no `Location` header.
    case sessionURIMissing

    /// A chunk PUT returned something that is neither 200/201 (finalised) nor 308 (more to come).
    case unexpectedStatus(code: UInt, body: String)

    /// The server acknowledged fewer bytes than were sent. Retrying from the acknowledged offset
    /// is the documented recovery, but silently continuing from the *sent* offset would corrupt
    /// the object, so this is surfaced rather than swallowed.
    case shortWrite(sent: Int, acknowledged: Int)

    /// The final chunk was sent but the server still reported the upload incomplete.
    case notFinalised(acknowledged: Int, expected: Int)

    public var description: String {
      switch self {
      case .misalignedChunkSize(let size):
        return
          "Resumable chunk size \(size) must be a positive multiple of \(Storage.resumableChunkAlignment) bytes"
      case .sessionURIMissing:
        return "Resumable upload was initiated but the response carried no Location header"
      case .unexpectedStatus(let code, let body):
        return "Resumable upload chunk failed with HTTP \(code): \(body)"
      case .shortWrite(let sent, let acknowledged):
        return "Resumable upload acknowledged \(acknowledged) bytes of the \(sent) sent"
      case .notFinalised(let acknowledged, let expected):
        return
          "Resumable upload sent all \(expected) bytes but the server acknowledged only \(acknowledged)"
      }
    }
  }

  // MARK: - Session

  /// One in-flight GCS resumable upload.
  ///
  /// ## Identity is pinned for the session's lifetime
  ///
  /// A resumable upload is **many** HTTP requests spread over as long as the object takes to
  /// transfer, where `insert(data:…)` was one. That difference matters for multi-tenancy: the
  /// caller's identity must be the same for the initiating POST, every chunk, the finalising PUT
  /// and any abort — otherwise a session opened as tenant A could have a later chunk signed as
  /// tenant B, which is a cross-tenant write.
  ///
  /// It is pinned structurally. A session holds its owning ``Storage``, and every request it makes
  /// goes through `storage.executeRaw`, which mints its bearer token from the `Authorization`
  /// built in `Storage.init` from the caller-supplied `Provider`. The session has no provider
  /// parameter, never reads `DefaultProvider.shared`, and never touches process-global state — so
  /// there is no code path by which the identity can change mid-session. A caller that wants a
  /// different identity must build a different `Storage`.
  ///
  /// Sessions are not resumable *across processes* here: the session URI is a bearer credential
  /// (anyone holding it can write to the target path without further auth), so it is deliberately
  /// kept in memory and never returned to, logged by, or persisted for the caller.
  public struct ResumableSession: Sendable {

    /// Where the next chunk goes, and how much the server has committed so far.
    public enum Progress: Sendable, Equatable {
      /// The server holds `acknowledgedBytes` bytes and wants more.
      case incomplete(acknowledgedBytes: Int)
      /// The object is finalised and visible in the bucket.
      case complete
    }

    let storage: Storage
    let uri: String
    let timeout: TimeAmount

    /// Sends one chunk.
    ///
    /// - Parameters:
    ///   - chunk: the bytes. Must be a multiple of ``resumableChunkAlignment`` unless this is the
    ///     final chunk.
    ///   - offset: the absolute offset of `chunk` within the object.
    ///   - totalBytes: the object's final size if this chunk completes it, or `nil` for
    ///     "more to come, total not yet known" (`Content-Range: bytes N-M/*`). Passing a total is
    ///     what finalises the upload.
    func send(_ chunk: Data, at offset: Int, totalBytes: Int?) async throws -> Progress {
      let range: String
      if chunk.isEmpty {
        // Finalising an upload whose bytes are all already committed (the producer ended exactly
        // on a chunk boundary), or creating a zero-byte object.
        range = "bytes */\(totalBytes ?? 0)"
      } else {
        let last = offset + chunk.count - 1
        range = "bytes \(offset)-\(last)/\(totalBytes.map(String.init) ?? "*")"
      }

      let response = try await storage.executeRaw(
        method: .PUT,
        url: uri,
        headers: [
          "Content-Length": String(chunk.count),
          "Content-Range": range,
        ],
        body: chunk.isEmpty ? nil : .bytes(chunk),
        timeout: timeout
      )

      switch response.status.code {
      case 200, 201:
        return .complete
      case 308:
        // `Range: bytes=0-N` — N is the last byte committed, so N+1 bytes are held. The header is
        // absent when the server holds nothing at all.
        let acknowledged = Self.acknowledgedBytes(from: response.headers)
        let sent = offset + chunk.count
        guard acknowledged >= sent else {
          throw ResumableUploadError.shortWrite(sent: sent, acknowledged: acknowledged)
        }
        return .incomplete(acknowledgedBytes: acknowledged)
      default:
        throw ResumableUploadError.unexpectedStatus(
          code: response.status.code,
          body: String(buffer: response.body)
        )
      }
    }

    /// Cancels the session. The bytes uploaded so far are discarded and no object is created —
    /// GCS answers `499 Client Closed Request` and the session URI stops working.
    ///
    /// Best-effort by design: it runs on the failure path, where the caller already has a more
    /// interesting error to throw. Skipping it is not a correctness problem (an abandoned session
    /// publishes nothing and expires on its own after a week), only a tidiness one.
    func abort() async {
      _ = try? await storage.executeRaw(
        method: .DELETE,
        url: uri,
        headers: ["Content-Length": "0"],
        timeout: .seconds(30)
      )
    }

    static func acknowledgedBytes(from headers: HTTPHeaders) -> Int {
      guard
        let range = headers.first(name: "Range"),
        let dash = range.lastIndex(of: "-"),
        let lastByte = Int(range[range.index(after: dash)...])
      else { return 0 }
      return lastByte + 1
    }
  }

  /// Opens a resumable upload session for `object`.
  ///
  /// - Parameter totalBytes: the object's size when it is known up front (a file). Sent as
  ///   `X-Upload-Content-Length`, which lets GCS fail fast on a quota or size problem instead of
  ///   at finalise. `nil` for a producer whose output length is not known until it ends.
  func beginResumableUpload(
    contentType: String,
    totalBytes: Int?,
    object: Object,
    in bucket: Bucket,
    timeout: TimeAmount
  ) async throws -> ResumableSession {
    var components = URLComponents(
      string: "https://storage.googleapis.com/upload/storage/v1/b/\(bucket.urlEncoded)/o")!
    components.queryItems = [
      .init(name: "uploadType", value: "resumable"),
      .init(name: "name", value: object.path),
    ]

    var headers: HTTPHeaders = [
      "Content-Type": "application/json; charset=UTF-8",
      "X-Upload-Content-Type": contentType,
    ]
    if let totalBytes {
      headers.add(name: "X-Upload-Content-Length", value: String(totalBytes))
    }

    let response = try await executeRaw(
      method: .POST,
      url: components.string!,
      headers: headers,
      body: .bytes(Data("{}".utf8)),
      timeout: timeout
    )

    guard (200..<300).contains(Int(response.status.code)) else {
      throw ResumableUploadError.unexpectedStatus(
        code: response.status.code,
        body: String(buffer: response.body)
      )
    }
    guard let location = response.headers.first(name: "Location") else {
      throw ResumableUploadError.sessionURIMissing
    }
    return ResumableSession(storage: self, uri: location, timeout: timeout)
  }

  // MARK: - Insert from a file

  /// Uploads a file's contents, holding at most one chunk in memory.
  ///
  /// This is the streaming counterpart to `insert(data:…)` and the write-side mirror of
  /// `download(object:in:to:)`. Peak memory is `chunkSize`, independent of the file's size, so a
  /// caller that can spool its payload to disk never has to hold it whole.
  ///
  /// Objects that fit in one chunk take the single-request `uploadType=media` path — byte-for-byte
  /// the same request `insert(data:…)` has always made, and two fewer round trips than the
  /// resumable handshake would cost.
  ///
  /// - Parameter onProgress: called with the cumulative committed byte count after each chunk. Use
  ///   it to heartbeat a long upload; it is never called from inside a lock.
  /// ``StorageProtocol`` conformance — the same upload at the default chunk size and deadline.
  /// Split out rather than defaulted because a protocol requirement cannot carry default arguments.
  public func insert(
    file fileURL: URL,
    contentType: String,
    object: Object,
    in bucket: Bucket,
    onProgress: (@Sendable (Int) -> Void)?
  ) async throws {
    try await insert(
      file: fileURL,
      contentType: contentType,
      object: object,
      in: bucket,
      chunkSize: Storage.defaultResumableChunkSize,
      timeout: Storage.defaultResumableChunkTimeout,
      onProgress: onProgress
    )
  }

  public func insert(
    file fileURL: URL,
    contentType: String,
    object: Object,
    in bucket: Bucket,
    chunkSize: Int,
    timeout: TimeAmount,
    onProgress: (@Sendable (Int) -> Void)?
  ) async throws {
    try Self.validate(chunkSize: chunkSize)

    let totalBytes = try Self.fileSize(of: fileURL)

    // Small object: one request, exactly as before.
    if totalBytes <= chunkSize {
      try await insert(
        data: try Data(contentsOf: fileURL),
        contentType: contentType,
        object: object,
        in: bucket
      )
      onProgress?(totalBytes)
      return
    }

    try await withSpan("storage-insert-resumable", ofKind: .client) { span in
      span.attributes["storage/bucket"] = bucket.name
      span.attributes["storage/upload_bytes"] = totalBytes

      let handle = try FileHandle(forReadingFrom: fileURL)
      defer { try? handle.close() }

      let session = try await beginResumableUpload(
        contentType: contentType,
        totalBytes: totalBytes,
        object: object,
        in: bucket,
        timeout: timeout
      )

      var offset = 0
      do {
        while offset < totalBytes {
          guard let chunk = try handle.read(upToCount: chunkSize), !chunk.isEmpty else { break }
          // Passing `totalBytes` on every chunk is what lets the *last* one finalise without an
          // extra request — GCS finalises when the committed range reaches the declared total.
          let progress = try await session.send(chunk, at: offset, totalBytes: totalBytes)
          offset += chunk.count
          onProgress?(offset)
          if case .complete = progress { break }
        }
        guard offset == totalBytes else {
          throw ResumableUploadError.notFinalised(acknowledged: offset, expected: totalBytes)
        }
      } catch {
        // Drop the partial bytes now rather than leaving the session to expire in a week. Either
        // way nothing was ever published — abort only reclaims the server-side scratch space.
        await session.abort()
        throw error
      }
    }
  }

  // MARK: - Insert from a chunk sequence

  /// Uploads the concatenation of an async sequence of byte chunks, holding at most
  /// `chunkSize` + one element in memory. The total length need not be known up front.
  ///
  /// Incoming elements are re-chunked to `chunkSize`, because GCS requires every non-final chunk to
  /// be a multiple of 256 KiB — a producer's natural element size (a row, a line, a read buffer)
  /// almost never is.
  ///
  /// A sequence whose total fits in one chunk takes the single-request `uploadType=media` path, so
  /// small payloads make exactly the request they always did.
  public func insert<Chunks: AsyncSequence & Sendable>(
    chunks: Chunks,
    contentType: String,
    object: Object,
    in bucket: Bucket,
    chunkSize: Int = Storage.defaultResumableChunkSize,
    timeout: TimeAmount = Storage.defaultResumableChunkTimeout,
    onProgress: (@Sendable (Int) -> Void)? = nil
  ) async throws where Chunks.Element == Data {
    try Self.validate(chunkSize: chunkSize)

    var pending = Data()
    var committed = 0
    var session: ResumableSession?

    do {
      for try await piece in chunks {
        pending.append(piece)
        while pending.count >= chunkSize {
          let started: ResumableSession
          if let existing = session {
            started = existing
          } else {
            started = try await beginResumableUpload(
              contentType: contentType,
              totalBytes: nil,
              object: object,
              in: bucket,
              timeout: timeout
            )
            session = started
          }

          let chunk = Data(pending.prefix(chunkSize))
          // `totalBytes: nil` ⇒ `Content-Range: bytes N-M/*` ⇒ "more to come".
          _ = try await started.send(chunk, at: committed, totalBytes: nil)
          committed += chunk.count
          pending.removeFirst(chunk.count)
          onProgress?(committed)
        }
      }
    } catch {
      if let session { await session.abort() }
      throw error
    }

    guard let session else {
      // Never exceeded one chunk — including the empty case, which yields a 0-byte object.
      try await insert(data: pending, contentType: contentType, object: object, in: bucket)
      onProgress?(pending.count)
      return
    }

    let totalBytes = committed + pending.count
    do {
      // `pending` is empty when the producer ended exactly on a chunk boundary; an empty PUT with
      // `Content-Range: bytes */TOTAL` is the documented way to finalise that case.
      let progress = try await session.send(pending, at: committed, totalBytes: totalBytes)
      guard case .complete = progress else {
        throw ResumableUploadError.notFinalised(acknowledged: committed, expected: totalBytes)
      }
      onProgress?(totalBytes)
    } catch {
      await session.abort()
      throw error
    }
  }

  // MARK: - Helpers

  static func validate(chunkSize: Int) throws {
    guard chunkSize > 0, chunkSize % Storage.resumableChunkAlignment == 0 else {
      throw ResumableUploadError.misalignedChunkSize(chunkSize)
    }
  }

  static func fileSize(of fileURL: URL) throws -> Int {
    let values = try fileURL.resourceValues(forKeys: [.fileSizeKey])
    guard let size = values.fileSize else {
      // `.fileSizeKey` is absent for non-regular files; fall back to the attribute dictionary.
      let attributes = try FileManager.default.attributesOfItem(atPath: fileURL.path)
      return (attributes[.size] as? NSNumber)?.intValue ?? 0
    }
    return size
  }
}
