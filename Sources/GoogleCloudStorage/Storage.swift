import AsyncHTTPClient
import Foundation
import GoogleCloudAuth
import NIO
import NIOHTTP1
import ServiceLifecycle
import Synchronization

public final class Storage: Service, StorageProtocol {

  let authorization: Authorization
  let client: HTTPClient

  private let _signingMethod = Mutex<SigningMethod>(.iam)

  public var signingMethod: SigningMethod {
    get { _signingMethod.withLock { $0 } }
    set { _signingMethod.withLock { $0 = newValue } }
  }

  /// Creates a `Storage` client.
  ///
  /// - Parameter authorizationProvider: The auth provider used to mint access tokens. Defaults to
  ///   `DefaultProvider.shared` (process-wide ADC / Workload Identity), so existing call sites that
  ///   call `Storage()` are unchanged. Pass a per-call provider (e.g. a
  ///   `ServiceAccountImpersonationProvider`) to act as a different identity for the lifetime of
  ///   this client — required for multi-tenant impersonation, where a shared host identity assumes
  ///   a per-tenant service account on each run.
  public init(authorizationProvider: GoogleCloudAuth.Provider = DefaultProvider.shared) {
    self.authorization = Authorization(
      scopes: [
        "https://www.googleapis.com/auth/cloud-platform",
        "https://www.googleapis.com/auth/iam",
        "https://www.googleapis.com/auth/devstorage.read_write",
      ],
      provider: authorizationProvider,
      eventLoopGroup: .singletonMultiThreadedEventLoopGroup)

    self.client = HTTPClient(eventLoopGroupProvider: .shared(.singletonMultiThreadedEventLoopGroup))
  }

  deinit {
    let client = self.client
    let authorization = self.authorization
    Task.detached {
      try? await client.shutdown()
      try? await authorization.shutdown()
    }
  }

  public func run() async throws {
    await cancelWhenGracefulShutdown {
      while !Task.isCancelled {
        try? await Task.sleep(nanoseconds: .max / 2)
      }
    }

    try await client.shutdown()
    try await authorization.shutdown()
  }

  // MARK: - Requests

  public struct UnparsableRemoteError: Error {

    public let statusCode: UInt
    public let description: String
  }

  public struct NotFoundError: Error {}

  public struct RemoteError: Error, Decodable {

    public let code: Int
    public let message: String

    // MARK: - Decodable

    private enum RootCodingKeys: String, CodingKey {
      case error = "error"
    }

    private enum CodingKeys: String, CodingKey {
      case code = "code"
      case message = "message"
    }

    public init(from decoder: Decoder) throws {
      let rootContainer = try decoder.container(keyedBy: RootCodingKeys.self)
      let container = try rootContainer.nestedContainer(keyedBy: CodingKeys.self, forKey: .error)

      self.code = try container.decode(Int.self, forKey: .code)
      self.message = try container.decode(String.self, forKey: .message)
    }
  }

  func executeData(
    method: HTTPMethod,
    path: String,
    queryItems: [URLQueryItem]? = nil,
    headers: HTTPHeaders? = nil,
    body: HTTPClientRequest.Body? = nil
  ) async throws -> Data {
    var urlComponents = URLComponents(string: "https://storage.googleapis.com" + path)!
    urlComponents.queryItems = queryItems

    var request = HTTPClientRequest(url: urlComponents.string!)
    request.method = method
    if let headers {
      request.headers = headers
    }
    if let body {
      request.body = body
    }

    let accessToken = try await authorization.accessToken()
    request.headers.add(name: "Authorization", value: "Bearer " + accessToken)

    let response = try await client.execute(request, timeout: .seconds(30))

    switch response.status {
    case .ok, .created, .accepted:
      let responseBody = try await response.body.collect(upTo: 100 * 1024 * 1024)  // 100 MB
      return Data(buffer: responseBody)
    case .notFound:
      _ = try? await response.body.collect(upTo: 1024 * 10)  // drain so the connection can be reused
      throw NotFoundError()
    default:
      let responseBody = try await response.body.collect(upTo: 1024 * 10)  // 10 KB

      let remoteError: RemoteError
      do {
        remoteError = try JSONDecoder().decode(RemoteError.self, from: responseBody)
      } catch {
        throw UnparsableRemoteError(
          statusCode: response.status.code, description: String(buffer: responseBody))
      }
      throw remoteError
    }
  }

  /// Streams a GET response body straight to `fileURL`, without buffering the whole object in
  /// memory or applying the 100 MB `collect(upTo:)` cap that `executeData` uses. Peak memory is a
  /// single chunk, so this handles arbitrarily large objects (e.g. a 152 MB VIP feed). Used for
  /// object downloads; small metadata reads stay on `executeData` / `execute`.
  func executeStreamingToFile(
    method: HTTPMethod,
    path: String,
    queryItems: [URLQueryItem]? = nil,
    headers: HTTPHeaders? = nil,
    to fileURL: URL,
    timeout: TimeAmount = .seconds(600)
  ) async throws {
    var urlComponents = URLComponents(string: "https://storage.googleapis.com" + path)!
    urlComponents.queryItems = queryItems

    var request = HTTPClientRequest(url: urlComponents.string!)
    request.method = method
    if let headers {
      request.headers = headers
    }

    let accessToken = try await authorization.accessToken()
    request.headers.add(name: "Authorization", value: "Bearer " + accessToken)

    // A longer deadline than the small metadata calls — a large object legitimately takes longer.
    let response = try await client.execute(request, timeout: timeout)

    switch response.status {
    case .ok, .created, .accepted:
      FileManager.default.createFile(atPath: fileURL.path, contents: nil)
      let handle = try FileHandle(forWritingTo: fileURL)
      defer { try? handle.close() }
      // Write each chunk as it arrives — bounded memory regardless of object size.
      for try await chunk in response.body {
        try handle.write(contentsOf: Data(buffer: chunk))
      }
    case .notFound:
      _ = try? await response.body.collect(upTo: 1024 * 10)  // drain so the connection can be reused
      throw NotFoundError()
    default:
      let responseBody = try await response.body.collect(upTo: 1024 * 10)  // 10 KB

      let remoteError: RemoteError
      do {
        remoteError = try JSONDecoder().decode(RemoteError.self, from: responseBody)
      } catch {
        throw UnparsableRemoteError(
          statusCode: response.status.code, description: String(buffer: responseBody))
      }
      throw remoteError
    }
  }

  /// A response with its status and headers intact.
  struct RawResponse: Sendable {

    let status: HTTPResponseStatus
    let headers: HTTPHeaders
    let body: ByteBuffer
  }

  /// Executes a request against an **absolute** URL and hands back the raw status, headers and a
  /// bounded body **without treating a non-2xx status as fatal**.
  ///
  /// Resumable uploads need all three things the other executors throw away:
  ///
  /// * `308 Resume Incomplete` is the *success* answer to every chunk except the last, so a
  ///   status-based `throw` is wrong here.
  /// * The number of bytes the server actually committed comes back in the `Range` response
  ///   header, and that is the only authority on where the next chunk starts.
  /// * A resumable session URI is opaque and already carries its own query string, so it cannot be
  ///   rebuilt from `path` + `queryItems` the way every other call site does.
  ///
  /// The `Authorization` header is minted from `self.authorization` — the provider captured at
  /// `Storage.init`. That is what pins one identity across a session's many requests; see
  /// ``ResumableSession``.
  func executeRaw(
    method: HTTPMethod,
    url: String,
    headers: HTTPHeaders = [:],
    body: HTTPClientRequest.Body? = nil,
    timeout: TimeAmount
  ) async throws -> RawResponse {
    var request = HTTPClientRequest(url: url)
    request.method = method
    request.headers = headers
    if let body {
      request.body = body
    }

    let accessToken = try await authorization.accessToken()
    request.headers.add(name: "Authorization", value: "Bearer " + accessToken)

    let response = try await client.execute(request, timeout: timeout)
    // 10 KB is ample: a chunk PUT answers with an empty body or a small JSON error, and the
    // finalising PUT answers with object metadata.
    let responseBody = try await response.body.collect(upTo: 1024 * 64)
    return RawResponse(status: response.status, headers: response.headers, body: responseBody)
  }

  func execute<T: Decodable>(
    method: HTTPMethod,
    path: String,
    queryItems: [URLQueryItem]? = nil,
    headers: HTTPHeaders? = nil,
    body: HTTPClientRequest.Body? = nil
  ) async throws -> T {
    var urlComponents = URLComponents(string: "https://storage.googleapis.com" + path)!
    urlComponents.queryItems = queryItems

    var request = HTTPClientRequest(url: urlComponents.string!)
    request.method = method
    if let headers {
      request.headers = headers
    }
    if let body {
      request.body = body
    }

    let accessToken = try await authorization.accessToken()
    request.headers.add(name: "Authorization", value: "Bearer " + accessToken)

    let response = try await client.execute(request, timeout: .seconds(30))

    switch response.status {
    case .ok, .created, .accepted:
      let responseBody = try await response.body.collect(upTo: 1024 * 1024)  // 1 MB
      return try JSONDecoder().decode(T.self, from: responseBody)
    case .notFound:
      _ = try? await response.body.collect(upTo: 1024 * 10)  // drain so the connection can be reused
      throw NotFoundError()
    default:
      let responseBody = try await response.body.collect(upTo: 1024 * 10)  // 10 KB

      let remoteError: RemoteError
      do {
        remoteError = try JSONDecoder().decode(RemoteError.self, from: responseBody)
      } catch {
        throw UnparsableRemoteError(
          statusCode: response.status.code, description: String(buffer: responseBody))
      }
      throw remoteError
    }
  }

  func execute(
    method: HTTPMethod,
    path: String,
    queryItems: [URLQueryItem]? = nil,
    headers: HTTPHeaders? = nil,
    body: HTTPClientRequest.Body? = nil
  ) async throws {
    var urlComponents = URLComponents(string: "https://storage.googleapis.com" + path)!
    urlComponents.queryItems = queryItems

    var request = HTTPClientRequest(url: urlComponents.string!)
    request.method = method
    if let headers {
      request.headers = headers
    }
    if let body {
      request.body = body
    }

    // Authorization
    let accessToken = try await authorization.accessToken()
    request.headers.add(name: "Authorization", value: "Bearer " + accessToken)

    // Perform
    let response = try await client.execute(request, timeout: .seconds(30))

    switch response.status {
    case .ok, .created, .accepted, .noContent:
      return
    case .notFound:
      _ = try? await response.body.collect(upTo: 1024 * 10)  // drain so the connection can be reused
      throw NotFoundError()
    default:
      let body = try await response.body.collect(upTo: 1024 * 10)  // 10 KB

      let remoteError: RemoteError
      do {
        remoteError = try JSONDecoder().decode(RemoteError.self, from: body)
      } catch {
        throw UnparsableRemoteError(
          statusCode: response.status.code, description: String(buffer: body))
      }
      throw remoteError
    }
  }
}
