import Foundation
import EventSource

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

/// HTTP methods supported by the client.
enum HTTPMethod: String, Hashable, Sendable {
    case get = "GET"
    case post = "POST"
    case put = "PUT"
    case delete = "DELETE"
    case patch = "PATCH"
    case head = "HEAD"
}

/// Base HTTP client with common functionality for all Hugging Face API clients.
final class HTTPClient: @unchecked Sendable {
    /// The host URL for requests.
    let host: URL

    /// The value for the `User-Agent` header sent in requests, if any.
    let userAgent: String?

    /// The token provider for authentication.
    let tokenProvider: TokenProvider

    /// The underlying URL session.
    let session: URLSession

    /// Whether the client invalidates `session` when it is deallocated,
    /// because the client created the session and nothing else uses it.
    private let invalidatesSession: Bool

    /// A shared JSON decoder with consistent configuration.
    private let jsonDecoder: JSONDecoder = {
        let decoder = JSONDecoder()
        decoder.dateDecodingStrategy = .iso8601WithFractionalSeconds
        return decoder
    }()

    /// Creates a new HTTP client.
    /// - Parameters:
    ///   - host: The host URL for requests.
    ///   - userAgent: The value for the `User-Agent` header sent in requests.
    ///   - tokenProvider: The token provider for authentication.
    ///   - session: The underlying URL session.
    ///   - invalidatesSession: Whether to invalidate `session` when the client is deallocated.
    init(
        host: URL,
        userAgent: String? = nil,
        tokenProvider: TokenProvider = .environment,
        session: URLSession = URLSession(configuration: .default),
        invalidatesSession: Bool = false
    ) {
        var host = host
        if !host.path.hasSuffix("/") {
            host = host.appendingPathComponent("")
        }

        self.host = host
        self.userAgent = userAgent
        self.tokenProvider = tokenProvider
        self.session = session
        self.invalidatesSession = invalidatesSession
    }

    deinit {
        if invalidatesSession {
            session.finishTasksAndInvalidate()
        }
    }

    private struct ClientErrorResponse: Decodable {
        let error: String
    }

    // MARK: - Request Methods

    func fetch<T: Decodable>(
        _ method: HTTPMethod,
        _ path: String,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> T {
        let request = try await createRequest(method, path, params: params, headers: headers)

        return try await performFetch(request: request)
    }

    func fetch<T: Decodable>(
        _ method: HTTPMethod,
        url: URL,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> T {
        let request = try await createRequest(method, url: url, params: params, headers: headers)
        return try await performFetch(request: request)
    }

    private func performFetch<T: Decodable>(request: URLRequest) async throws -> T {
        let (data, response) = try await session.data(for: request)
        let httpResponse = try validateResponse(response, data: data)

        if T.self == Bool.self {
            // If T is Bool, we return true for successful response
            return true as! T
        } else if data.isEmpty {
            throw HTTPClientError.responseError(response: httpResponse, detail: "Empty response body")
        } else {
            do {
                return try jsonDecoder.decode(T.self, from: data)
            } catch {
                throw HTTPClientError.decodingError(
                    response: httpResponse,
                    detail: "Error decoding response: \(error.localizedDescription)"
                )
            }
        }
    }

    func fetchPaginated<T: Decodable>(
        _ method: HTTPMethod,
        _ path: String,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> PaginatedResponse<T> {
        guard let url = URL(string: path, relativeTo: host) else {
            throw HTTPClientError.unexpectedError(
                "Invalid URL for path '\(path)' relative to host '\(host)'"
            )
        }
        return try await fetchPaginated(method, url: url, params: params, headers: headers)
    }

    func fetchPaginated<T: Decodable>(
        _ method: HTTPMethod,
        url: URL,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> PaginatedResponse<T> {
        let request = try await createRequest(method, url: url, params: params, headers: headers)
        let (data, response) = try await session.data(for: request)
        let httpResponse = try validateResponse(response, data: data)

        // Match performFetch, which reports an empty body as a response error.
        guard !data.isEmpty else {
            throw HTTPClientError.responseError(response: httpResponse, detail: "Empty response body")
        }

        do {
            let items = try jsonDecoder.decode([T].self, from: data)
            let nextURL = parseNextPageURL(from: httpResponse)
            return PaginatedResponse(items: items, nextURL: nextURL, requestURL: request.url)
        } catch {
            throw HTTPClientError.decodingError(
                response: httpResponse,
                detail: "Error decoding response: \(error.localizedDescription)"
            )
        }
    }

    func fetchStream<T: Decodable & Sendable>(
        _ method: HTTPMethod,
        _ path: String,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) -> AsyncThrowingStream<T, Swift.Error> {
        performFetchStream(
            method,
            requestBuilder: { [self] in
                try await self.createRequest(method, path, params: params, headers: headers)
            }
        )
    }

    func fetchStream<T: Decodable & Sendable>(
        _ method: HTTPMethod,
        url: URL,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) -> AsyncThrowingStream<T, Swift.Error> {
        performFetchStream(
            method,
            requestBuilder: { [self] in
                try await self.createRequest(method, url: url, params: params, headers: headers)
            }
        )
    }

    private func performFetchStream<T: Decodable & Sendable>(
        _ method: HTTPMethod,
        requestBuilder: @escaping @Sendable () async throws -> URLRequest
    ) -> AsyncThrowingStream<T, Swift.Error> {
        AsyncThrowingStream { @Sendable continuation in
            let task = Task {
                do {
                    let request = try await requestBuilder()

                    #if canImport(FoundationNetworking)
                        // Linux: Use buffered approach since true streaming is not available
                        let (data, response) = try await session.data(for: request)
                        let httpResponse = try validateResponse(response, data: data)

                        guard (200 ..< 300).contains(httpResponse.statusCode) else {
                            return
                        }

                        // Parse SSE events from the buffered response
                        guard let responseString = String(data: data, encoding: .utf8) else {
                            continuation.finish()
                            return
                        }

                        for line in responseString.components(separatedBy: "\n") {
                            let trimmed = line.trimmingCharacters(in: .whitespaces)
                            guard trimmed.hasPrefix("data:") else { continue }

                            let eventData = String(trimmed.dropFirst(5)).trimmingCharacters(
                                in: .whitespaces
                            )

                            // Check for [DONE] signal
                            if eventData == "[DONE]" {
                                continuation.finish()
                                return
                            }

                            guard let jsonData = eventData.data(using: .utf8) else {
                                continue
                            }

                            do {
                                let decoded = try jsonDecoder.decode(T.self, from: jsonData)
                                continuation.yield(decoded)
                            } catch {
                                print("Warning: Failed to decode streaming response chunk: \(error)")
                            }
                        }

                        continuation.finish()
                    #else
                        // Apple platforms: Use native streaming APIs
                        let (bytes, response) = try await session.bytes(for: request)
                        let httpResponse = try validateResponse(response)

                        guard (200 ..< 300).contains(httpResponse.statusCode) else {
                            var errorData = Data()
                            for try await byte in bytes {
                                errorData.append(byte)
                            }
                            // validateResponse will throw the appropriate error
                            _ = try validateResponse(response, data: errorData)
                            return  // This line will never be reached, but satisfies the compiler
                        }

                        for try await event in bytes.events {
                            // Check for [DONE] signal
                            if event.data.trimmingCharacters(in: .whitespacesAndNewlines) == "[DONE]" {
                                continuation.finish()
                                return
                            }

                            guard let jsonData = event.data.data(using: .utf8) else {
                                continue
                            }

                            do {
                                let decoded = try jsonDecoder.decode(T.self, from: jsonData)
                                continuation.yield(decoded)
                            } catch {
                                // Log decoding errors but don't fail the stream
                                // This allows the stream to continue even if individual chunks fail
                                print("Warning: Failed to decode streaming response chunk: \(error)")
                            }
                        }

                        continuation.finish()
                    #endif
                } catch {
                    continuation.finish(throwing: error)
                }
            }

            continuation.onTermination = { _ in
                task.cancel()
            }
        }
    }

    func fetchData(
        _ method: HTTPMethod,
        _ path: String,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> Data {
        let request = try await createRequest(method, path, params: params, headers: headers)
        return try await performFetchData(request: request)
    }

    func fetchData(
        _ method: HTTPMethod,
        url: URL,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> Data {
        let request = try await createRequest(method, url: url, params: params, headers: headers)
        return try await performFetchData(request: request)
    }

    private func performFetchData(request: URLRequest) async throws -> Data {
        let (data, response) = try await session.data(for: request)
        let _ = try validateResponse(response, data: data)

        return data
    }

    func createRequest(
        _ method: HTTPMethod,
        _ path: String,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil
    ) async throws -> URLRequest {
        var urlComponents = URLComponents(url: host, resolvingAgainstBaseURL: true)
        urlComponents?.path = path

        return try await createRequest(method, urlComponents: urlComponents, params: params, headers: headers)
    }

    func createRequest(
        _ method: HTTPMethod,
        url: URL,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil,
        cachePolicy: URLRequest.CachePolicy? = nil
    ) async throws -> URLRequest {
        let urlComponents = URLComponents(url: url, resolvingAgainstBaseURL: true)

        return try await createRequest(
            method,
            urlComponents: urlComponents,
            params: params,
            headers: headers,
            cachePolicy: cachePolicy
        )
    }

    private func createRequest(
        _ method: HTTPMethod,
        urlComponents: URLComponents?,
        params: [String: Value]? = nil,
        headers: [String: String]? = nil,
        cachePolicy: URLRequest.CachePolicy? = nil
    ) async throws -> URLRequest {
        var urlComponents = urlComponents

        var httpBody: Data? = nil
        switch method {
        case .get, .head:
            if let params {
                var queryItems: [URLQueryItem] = []
                for (key, value) in params {
                    queryItems.append(URLQueryItem(name: key, value: value.description))
                }
                urlComponents?.queryItems = queryItems
            }
        case .post, .put, .delete, .patch:
            if let params {
                let encoder = JSONEncoder()
                // Special-case: allow sending a top-level JSON value (e.g., array)
                // by passing a single empty-string key.
                // This is used for endpoints that require an array body instead of an object.
                if params.count == 1, let sole = params.first, sole.key == "" {
                    httpBody = try encoder.encode(sole.value)
                } else {
                    httpBody = try encoder.encode(params)
                }
            }
        }

        guard let url = urlComponents?.url else {
            throw HTTPClientError.requestError(
                #"Unable to construct URL from components \#(String(describing: urlComponents))"#
            )
        }
        var request: URLRequest = URLRequest(url: url)
        // A policy that is set, even the default one, takes the place of the session's.
        if let cachePolicy {
            request.cachePolicy = cachePolicy
        }
        request.httpMethod = method.rawValue

        request.addValue("application/json", forHTTPHeaderField: "Accept")
        if let userAgent {
            request.addValue(userAgent, forHTTPHeaderField: "User-Agent")
        }

        // Get authentication token from provider
        if let token = try await tokenProvider.getToken() {
            request.addValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        }

        if let httpBody {
            request.httpBody = httpBody
            request.addValue("application/json", forHTTPHeaderField: "Content-Type")
        }

        // Add custom headers
        if let headers {
            for (key, value) in headers {
                request.addValue(value, forHTTPHeaderField: key)
            }
        }

        // The body of a request, such as a prompt or an uploaded file, can be private too.
        let canHaveBody = method != .get && method != .head
        let configuration = session.configuration
        if canHaveBody || request.hasCredentials || configuration.hasCredentialHeaders {
            request.keepOutOfURLCache(in: configuration, policy: cachePolicy)
        }

        return request
    }

    func validateResponse(_ response: URLResponse, data: Data? = nil) throws -> HTTPURLResponse {
        guard let httpResponse = response as? HTTPURLResponse else {
            throw HTTPClientError.unexpectedError("Invalid response from server: \(response)")
        }

        // If we have data and it's an error status, parse and throw the error
        if let data = data, !(200 ..< 300).contains(httpResponse.statusCode) {
            if let errorDetail = try? jsonDecoder.decode(ClientErrorResponse.self, from: data) {
                throw HTTPClientError.responseError(response: httpResponse, detail: errorDetail.error)
            }

            if let string = String(data: data, encoding: .utf8) {
                throw HTTPClientError.responseError(response: httpResponse, detail: string)
            }

            throw HTTPClientError.responseError(response: httpResponse, detail: "Invalid response")
        }

        return httpResponse
    }
}

/// Represents errors that can occur during API operations.
///
/// Check ``code`` to find out what kind of error occurred.
/// New codes may be added in minor releases.
public struct HTTPClientError: Error, Hashable, Sendable, CustomStringConvertible {
    /// A code that identifies the kind of error.
    public struct Code: Hashable, Sendable, CustomStringConvertible {
        enum Base: String, Hashable, Sendable {
            case requestError
            case responseError
            case decodingError
            case unexpectedError
        }

        let base: Base

        private init(_ base: Base) {
            self.base = base
        }

        /// An error encountered while constructing the request.
        public static let requestError = Code(.requestError)

        /// An error returned by the HTTP API.
        ///
        /// ``HTTPClientError/response`` holds the response.
        public static let responseError = Code(.responseError)

        /// An error encountered while decoding the response.
        ///
        /// ``HTTPClientError/response`` holds the response.
        public static let decodingError = Code(.decodingError)

        /// An unexpected error.
        public static let unexpectedError = Code(.unexpectedError)

        public var description: String {
            base.rawValue
        }
    }

    /// The kind of error.
    public let code: Code

    /// A description of what went wrong.
    public let detail: String

    /// The HTTP response, for a response or decoding error.
    public let response: HTTPURLResponse?

    /// The HTTP status code of the response, if there is one.
    public var statusCode: Int? {
        response?.statusCode
    }

    init(code: Code, detail: String, response: HTTPURLResponse? = nil) {
        self.code = code
        self.detail = detail
        self.response = response
    }

    /// Creates an error encountered while constructing the request.
    ///
    /// - Parameter detail: A description of what went wrong.
    public static func requestError(_ detail: String) -> Self {
        Self(code: .requestError, detail: detail)
    }

    /// Creates an error returned by the HTTP API.
    ///
    /// - Parameters:
    ///   - response: The HTTP response.
    ///   - detail: A description of what went wrong.
    public static func responseError(response: HTTPURLResponse, detail: String) -> Self {
        Self(code: .responseError, detail: detail, response: response)
    }

    /// Creates an error encountered while decoding the response.
    ///
    /// - Parameters:
    ///   - response: The HTTP response.
    ///   - detail: A description of what went wrong.
    public static func decodingError(response: HTTPURLResponse, detail: String) -> Self {
        Self(code: .decodingError, detail: detail, response: response)
    }

    /// Creates an unexpected error.
    ///
    /// - Parameter detail: A description of what went wrong.
    public static func unexpectedError(_ detail: String) -> Self {
        Self(code: .unexpectedError, detail: detail)
    }

    public var description: String {
        switch code.base {
        case .requestError:
            return "Request error: \(detail)"
        case .responseError:
            return "Response error (Status \(statusCode ?? 0)): \(detail)"
        case .decodingError:
            return "Decoding error (Status \(statusCode ?? 0)): \(detail)"
        case .unexpectedError:
            return "Unexpected error: \(detail)"
        }
    }
}
