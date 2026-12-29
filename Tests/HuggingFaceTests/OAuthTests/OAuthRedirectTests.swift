import Foundation
import Testing

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

@testable import HuggingFace

/// A token request has an authorization code and its verifier, or a refresh token, in its body.
/// A 307 or 308 redirect repeats that body.
@Suite("OAuth Redirect Tests", .serialized, .timeLimit(.minutes(2)))
struct OAuthRedirectTests {
    enum Grant: CaseIterable {
        case code, refreshToken

        /// Sends the token request to `baseURL`.
        func requestToken(from baseURL: URL, session: URLSession) async throws -> OAuthToken {
            let configuration = OAuthClientConfiguration(
                baseURL: baseURL,
                redirectURL: URL(string: "myapp://oauth/callback")!,
                clientID: "test_client_id",
                scope: "openid"
            )
            let client = OAuthClient(configuration: configuration, session: session)
            switch self {
            case .code:
                _ = try await client.authenticate { _, _ in "fake_code" }
                return try await client.exchangeCode("fake_code")
            case .refreshToken:
                return try await client.refreshToken(using: "fake_refresh_token")
            }
        }

        var secrets: [String] {
            switch self {
            case .code: ["code=fake_code", "code_verifier="]
            case .refreshToken: ["refresh_token=fake_refresh_token"]
            }
        }
    }

    private static let token = RecordingServer.Response(
        body: #"{"access_token": "fake_access_token", "expires_in": 3600, "token_type": "Bearer"}"#
    )

    /// Returns a server that answers `/oauth/token` with a redirect, and other paths with a token.
    private static func makeServer(redirecting status: Int = 307, to location: String) throws -> RecordingServer {
        try RecordingServer { $0.path == "/oauth/token" ? .redirect(status, to: location) : token }
    }

    private static func makeSession(delegate: (any URLSessionDelegate)? = nil) -> URLSession {
        URLSession(configuration: .ephemeral, delegate: delegate, delegateQueue: nil)
    }

    private static func refusal(from server: RecordingServer, to origin: String) -> OAuthError {
        .invalidConfiguration(
            "The token request to \(server.url.absoluteString) was redirected to \(origin), "
                + "which is another origin, so the client didn't send it there"
        )
    }

    // MARK: - Another origin

    @Test("A redirect to another host or port is refused", arguments: Grant.allCases, [301, 302, 303, 307, 308])
    func anotherHostOrPort(grant: Grant, status: Int) async throws {
        for host in ["127.0.0.1", "localhost"] {
            let other = try RecordingServer { _ in Self.token }
            defer { other.stop() }
            let origin = "http://\(host):\(other.port)"
            let server = try Self.makeServer(redirecting: status, to: "\(origin)/oauth/token?a=b")
            defer { server.stop() }

            await #expect(throws: Self.refusal(from: server, to: origin)) {
                try await grant.requestToken(from: server.url, session: Self.makeSession())
            }
            #expect(other.requests.isEmpty)
            #expect(server.requests.count == 1)
            for secret in grant.secrets {
                #expect(server.requests.first?.body.contains(secret) == true)
            }
        }
    }

    @Test("A redirect to another scheme is refused", arguments: Grant.allCases)
    func anotherScheme(grant: Grant) async throws {
        let server = try RecordingServer { request in
            .redirect(307, to: "https://\(request.headers["host"] ?? "")/moved")
        }
        defer { server.stop() }

        await #expect(throws: Self.refusal(from: server, to: "https://127.0.0.1:\(server.port)")) {
            try await grant.requestToken(from: server.url, session: Self.makeSession())
        }
    }

    /// For this pair of redirects, `URLSession` sometimes gives neither a response nor an error,
    /// and `URLSession.data(for:)` stops the process.
    ///
    /// That happens for about one request in a hundred, so this test repeats the request.
    @Test("A redirect to another origin is refused after one to the same origin")
    func anotherOriginAfterSameOrigin() async throws {
        let other = try RecordingServer { _ in Self.token }
        defer { other.stop() }
        let server = try RecordingServer { [url = other.url] request in
            .redirect(307, to: request.path == "/oauth/token" ? "/moved" : url.absoluteString)
        }
        defer { server.stop() }

        let session = Self.makeSession()
        for _ in 0 ..< 500 {
            await #expect(throws: Self.refusal(from: server, to: other.url.absoluteString)) {
                try await Grant.refreshToken.requestToken(from: server.url, session: session)
            }
        }
        #expect(other.requests.isEmpty)
    }

    // MARK: - The same origin

    @Test("A redirect to the same origin is followed", arguments: Grant.allCases, [307, 308])
    func sameOrigin(grant: Grant, status: Int) async throws {
        for isRelative in [true, false] {
            let server = try RecordingServer { request in
                let origin = isRelative ? "" : "http://\(request.headers["host"] ?? "")"
                return request.path == "/oauth/token" ? .redirect(status, to: "\(origin)/moved") : Self.token
            }
            defer { server.stop() }

            let token = try await grant.requestToken(from: server.url, session: Self.makeSession())

            #expect(token.accessToken == "fake_access_token")
            #expect(server.requests.map(\.path) == ["/oauth/token", "/moved"])
            #expect(server.requests.allSatisfy { $0.method == "POST" && $0.headers["cache-control"] == "no-store" })
            #if canImport(FoundationNetworking)
                // FoundationNetworking follows every redirect without the body.
                #expect(server.requests.last?.body == "")
            #else
                #expect(server.requests.last?.body == server.requests.first?.body)
            #endif
        }
    }

    @Test(
        "Origins are compared by scheme, host, and port",
        arguments: [
            ("https://example.com/a", "https://example.com/b?c=d", true),
            ("https://example.com", "HTTPS://EXAMPLE.com:443/", true),
            ("http://example.com:80", "http://example.com", true),
            ("http://example.com", "https://example.com", false),
            ("http://example.com:443", "https://example.com", false),
            ("https://example.com", "https://example.com:8443", false),
            ("https://example.com", "https://www.example.com", false),
            ("https://example.com", "/relative", false),
        ]
    )
    func origins(first: String, second: String, same: Bool) throws {
        #expect(try haveSameOrigin(#require(URL(string: first)), #require(URL(string: second))) == same)
    }

    // MARK: - The session's delegate

    /// Answers each redirect with the request that `follow` returns, and each challenge with a password.
    private final class SessionDelegate: NSObject, URLSessionTaskDelegate {
        let follow: @Sendable (URLRequest) -> URLRequest?

        init(follow: @escaping @Sendable (URLRequest) -> URLRequest? = { $0 }) { self.follow = follow }

        func urlSession(
            _ session: URLSession,
            task: URLSessionTask,
            willPerformHTTPRedirection response: HTTPURLResponse,
            newRequest request: URLRequest,
            completionHandler: @escaping @Sendable (URLRequest?) -> Void
        ) {
            completionHandler(follow(request))
        }

        func urlSession(
            _ session: URLSession,
            task: URLSessionTask,
            didReceive challenge: URLAuthenticationChallenge,
            completionHandler: @escaping @Sendable (URLSession.AuthChallengeDisposition, URLCredential?) -> Void
        ) {
            completionHandler(.useCredential, URLCredential(user: "user", password: "password", persistence: .none))
        }
    }

    @Test("The session's delegate can change a redirect to the same origin")
    func delegateChangesRedirect() async throws {
        let server = try Self.makeServer(to: "/moved")
        defer { server.stop() }
        let delegate = SessionDelegate { request in
            var request = request
            request.setValue("changed", forHTTPHeaderField: "X-Test")
            return request
        }

        _ = try await Grant.code.requestToken(from: server.url, session: Self.makeSession(delegate: delegate))

        #expect(server.requests.map { $0.headers["x-test"] } == [nil, "changed"])
    }

    @Test("The session's delegate can refuse a redirect to the same origin")
    func delegateRefusesRedirect() async throws {
        let server = try Self.makeServer(to: "/moved")
        defer { server.stop() }

        await #expect(throws: OAuthError.tokenExchangeFailed) {
            let session = Self.makeSession(delegate: SessionDelegate { _ in nil })
            return try await Grant.code.requestToken(from: server.url, session: session)
        }
        #expect(server.requests.count == 1)
    }

    @Test("The session's delegate can't send a token request to another origin", arguments: [true, false])
    func delegateChangesOrigin(serverStaysOnOrigin: Bool) async throws {
        let other = try RecordingServer { _ in Self.token }
        defer { other.stop() }
        let server = try Self.makeServer(to: serverStaysOnOrigin ? "/moved" : other.url.absoluteString)
        defer { server.stop() }
        let delegate = SessionDelegate { [url = other.url] request in
            var request = request
            request.url = url
            return request
        }

        await #expect(throws: Self.refusal(from: server, to: other.url.absoluteString)) {
            try await Grant.code.requestToken(from: server.url, session: Self.makeSession(delegate: delegate))
        }
        #expect(other.requests.isEmpty)
    }

    @Test("The session's delegate still answers an authentication challenge")
    func delegateAnswersChallenge() async throws {
        let server = try RecordingServer { request in
            guard request.headers["authorization"] == nil else { return Self.token }
            return .init(status: 401, headers: ["WWW-Authenticate": #"Basic realm="test""#])
        }
        defer { server.stop() }

        let session = Self.makeSession(delegate: SessionDelegate())
        let token = try await Grant.code.requestToken(from: server.url, session: session)

        #expect(token.accessToken == "fake_access_token")
        #expect(server.requests.last?.headers["authorization"]?.hasPrefix("Basic ") == true)
    }

    #if !canImport(FoundationNetworking)
        /// Refuses redirects, but its class doesn't declare `URLSessionTaskDelegate`.
        private final class UndeclaredDelegate: NSObject, URLSessionDelegate {
            @objc(URLSession:task:willPerformHTTPRedirection:newRequest:completionHandler:)
            func urlSession(
                _ session: URLSession,
                task: URLSessionTask,
                willPerformHTTPRedirection response: HTTPURLResponse,
                newRequest request: URLRequest,
                completionHandler: @escaping @Sendable (URLRequest?) -> Void
            ) {
                completionHandler(nil)
            }
        }

        @Test("A delegate that doesn't declare URLSessionTaskDelegate is asked too")
        func undeclaredDelegate() async throws {
            let server = try Self.makeServer(to: "/moved")
            defer { server.stop() }

            await #expect(throws: OAuthError.tokenExchangeFailed) {
                let session = Self.makeSession(delegate: UndeclaredDelegate())
                return try await Grant.code.requestToken(from: server.url, session: session)
            }
            #expect(server.requests.count == 1)
        }

        /// Starts or cancels each task when the session creates it.
        private final class EagerDelegate: NSObject, URLSessionTaskDelegate {
            let cancels: Bool

            init(cancels: Bool) { self.cancels = cancels }

            func urlSession(_ session: URLSession, didCreateTask task: URLSessionTask) {
                if cancels { task.cancel() } else { task.resume() }
            }
        }

        /// `URLSession` raises an exception when a task that has started gets a delegate.
        @Test("A task that the session's delegate starts or cancels early throws", arguments: [true, false])
        func eagerDelegate(cancels: Bool) async throws {
            let server = try RecordingServer { _ in Self.token }
            defer { server.stop() }

            let error = await #expect(throws: (any Error).self) {
                let session = Self.makeSession(delegate: EagerDelegate(cancels: cancels))
                return try await Grant.code.requestToken(from: server.url, session: session)
            }
            if cancels {
                #expect((error as? URLError)?.code == .cancelled)
            } else if case .invalidConfiguration? = error as? OAuthError {
            } else {
                Issue.record("Unexpected error: \(String(describing: error))")
            }
        }
    #endif

    // MARK: - Cancellation

    /// Never answers a request, and records whether the session started and stopped it.
    private final class PendingProtocol: URLProtocol {
        private static let lock = NSLock()
        nonisolated(unsafe) private static var states: [String: String] = [:]

        /// Returns the last state of the request to a host: "started", "stopped", or `nil`.
        static func state(of host: String) -> String? { lock.withLock { states[host] } }

        private func record(_ state: String) {
            Self.lock.withLock { Self.states[request.url?.host ?? ""] = state }
        }

        override class func canInit(with request: URLRequest) -> Bool { true }
        override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
        override func startLoading() { record("started") }
        override func stopLoading() { record("stopped") }
    }

    /// Waits up to ten seconds for a request's state.
    private static func wait(for state: String, of host: String) async throws {
        for _ in 0 ..< 1000 where PendingProtocol.state(of: host) != state {
            try await Task.sleep(for: .milliseconds(10))
        }
        #expect(PendingProtocol.state(of: host) == state)
    }

    @Test("Cancelling the task cancels the code exchange", arguments: [true, false])
    func cancellation(afterStart: Bool) async throws {
        let host = afterStart ? "started.example" : "early.example"
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [PendingProtocol.self]
        let session = URLSession(configuration: configuration)
        let task = Task {
            try await Grant.code.requestToken(from: URL(string: "https://\(host)")!, session: session)
        }
        if afterStart { try await Self.wait(for: "started", of: host) }
        task.cancel()
        let error = await #expect(throws: URLError.self) { try await task.value }
        #expect(error?.code == .cancelled)
        if afterStart { try await Self.wait(for: "stopped", of: host) }
    }
}
