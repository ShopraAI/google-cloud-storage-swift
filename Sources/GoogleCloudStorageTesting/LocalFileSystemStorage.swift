import Foundation
import GoogleCloudStorage

public final class LocalFileSystemStorage: StorageProtocol {

  private let baseURL: URL

  public init() throws {
    guard
      let homeDirectory = FileManager.default.homeDirectoryForCurrentUser.path(
        percentEncoded: false) as String?
    else {
      throw StorageError.initializationFailed("Could not determine home directory")
    }

    self.baseURL = URL(fileURLWithPath: homeDirectory)
      .appendingPathComponent(".google-cloud-storage")

    // Create the base directory if it doesn't exist
    try FileManager.default.createDirectory(at: baseURL, withIntermediateDirectories: true)
  }

  private func fileURL(for object: Object, in bucket: Bucket) -> URL {
    baseURL
      .appendingPathComponent(bucket.name)
      .appendingPathComponent(object.path)
  }

  private func bucketURL(for bucket: Bucket) -> URL {
    baseURL.appendingPathComponent(bucket.name)
  }

  public func insert(data: Data, contentType: String, object: Object, in bucket: Bucket)
    async throws
  {
    let fileURL = fileURL(for: object, in: bucket)
    let bucketURL = bucketURL(for: bucket)

    // Create bucket directory if it doesn't exist
    try FileManager.default.createDirectory(at: bucketURL, withIntermediateDirectories: true)

    // Create object directory structure if needed
    let objectDirectory = fileURL.deletingLastPathComponent()
    if objectDirectory != bucketURL {
      try FileManager.default.createDirectory(
        at: objectDirectory, withIntermediateDirectories: true)
    }

    // Write the data to the file
    try data.write(to: fileURL)
  }

  /// Chunked upload with the same publish-on-completion guarantee real GCS gives: the bytes are
  /// streamed into a sibling temp file and only moved into place once the whole file has been
  /// copied. A failure part-way leaves no object at the destination and leaves an existing one
  /// untouched, so an existence check can never observe a truncated object.
  ///
  /// Peak memory is one chunk, not the file — this double is the local stand-in for the streaming
  /// path, so it should not quietly materialise what the real one avoids.
  public func insert(
    file fileURL: URL,
    contentType: String,
    object: Object,
    in bucket: Bucket,
    onProgress: (@Sendable (Int) -> Void)?
  ) async throws {
    let destination = self.fileURL(for: object, in: bucket)
    let bucketURL = self.bucketURL(for: bucket)

    try FileManager.default.createDirectory(at: bucketURL, withIntermediateDirectories: true)
    let objectDirectory = destination.deletingLastPathComponent()
    if objectDirectory != bucketURL {
      try FileManager.default.createDirectory(
        at: objectDirectory, withIntermediateDirectories: true)
    }

    // Same directory as the destination so the final move is a rename, not a copy.
    let staging = objectDirectory.appendingPathComponent(
      ".\(destination.lastPathComponent).\(UUID().uuidString).partial")

    guard FileManager.default.createFile(atPath: staging.path, contents: nil) else {
      throw StorageError.initializationFailed("Could not create staging file at \(staging.path)")
    }

    do {
      let reader = try FileHandle(forReadingFrom: fileURL)
      defer { try? reader.close() }
      let writer = try FileHandle(forWritingTo: staging)
      defer { try? writer.close() }

      var written = 0
      while let chunk = try reader.read(upToCount: Self.chunkSize), !chunk.isEmpty {
        try writer.write(contentsOf: chunk)
        written += chunk.count
        onProgress?(written)
      }
      try writer.close()

      // Publish. `replaceItemAt` is atomic where the platform supports it and overwrites an
      // existing object, matching GCS's "a completed upload replaces the object at that name".
      if FileManager.default.fileExists(atPath: destination.path) {
        _ = try FileManager.default.replaceItemAt(destination, withItemAt: staging)
      } else {
        try FileManager.default.moveItem(at: staging, to: destination)
      }
    } catch {
      try? FileManager.default.removeItem(at: staging)
      throw error
    }
  }

  /// Copy buffer for `insert(file:…)`. Any value is correct; this one keeps the double's memory
  /// profile honest without making the tests slow.
  static let chunkSize = 64 * 1024

  public func delete(object: Object, in bucket: Bucket) async throws {
    let fileURL = fileURL(for: object, in: bucket)

    guard FileManager.default.fileExists(atPath: fileURL.path) else {
      throw StorageError.objectNotFound(
        "Object \(object.path) not found in bucket \(bucket.name)")
    }

    try FileManager.default.removeItem(at: fileURL)
  }

  public func download(object: Object, in bucket: Bucket) async throws -> Data {
    let fileURL = fileURL(for: object, in: bucket)

    guard FileManager.default.fileExists(atPath: fileURL.path) else {
      throw StorageError.objectNotFound(
        "Object \(object.path) not found in bucket \(bucket.name)")
    }

    return try Data(contentsOf: fileURL)
  }

  public func list(in bucket: Bucket, prefix: String? = nil) async throws -> [Object] {
    let bucketURL = bucketURL(for: bucket)

    guard FileManager.default.fileExists(atPath: bucketURL.path) else {
      return []
    }

    guard
      let enumerator = FileManager.default.enumerator(
        at: bucketURL,
        includingPropertiesForKeys: [.isRegularFileKey],
        options: .skipsHiddenFiles
      )
    else {
      return []
    }

    return enumerator.allObjects.compactMap { item -> Object? in
      guard let fileURL = item as? URL,
        let resourceValues = try? fileURL.resourceValues(forKeys: [.isRegularFileKey]),
        resourceValues.isRegularFile == true
      else { return nil }
      let relativePath = String(fileURL.path.dropFirst(bucketURL.path.count + 1))
      if let prefix, !relativePath.hasPrefix(prefix) { return nil }
      return Object(path: relativePath)
    }
  }

  public func generateSignedURL(
    for action: SignedAction,
    expiration: TimeInterval,
    object: Object,
    in bucket: Bucket
  ) async throws -> String {
    fileURL(for: object, in: bucket).absoluteString
  }
}
