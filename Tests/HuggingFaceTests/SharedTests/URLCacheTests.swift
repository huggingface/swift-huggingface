import Foundation
import Testing

@testable import HuggingFace

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

/// A URL cache keeps a request's headers and body in a file as plain text,
/// so a token, a prompt, or an uploaded file must not reach one.
@Suite("URL Cache Tests", .timeLimit(.minutes(2)))
struct URLCacheTests {
    // MARK: - Requests

    private static let host = URL(string: "https://example.com")!

    private func makeClient(
        token: String? = "hf_secret",
        configure: (URLSessionConfiguration) -> Void = { _ in }
    ) -> HTTPClient {
        let configuration = URLSessionConfiguration.default
        configure(configuration)
        return HTTPClient(
            host: Self.host,
            tokenProvider: token.map { .fixed(token: $0) } ?? .none,
            session: URLSession(configuration: configuration)
        )
    }

    private static let loadingPolicies: [URLRequest.CachePolicy] = [
        .useProtocolCachePolicy, .reloadIgnoringLocalCacheData, .returnCacheDataElseLoad,
    ]

    @Test("A GET request without a token keeps its headers and policy")
    func requestWithoutTokenIsUnchanged() async throws {
        let client = makeClient(token: nil)
        for policy in Self.loadingPolicies + [.returnCacheDataDontLoad] {
            let request = try await client.createRequest(.get, url: Self.host, cachePolicy: policy)
            #expect(request.cachePolicy == policy)
            #expect(request.allHTTPHeaderFields == ["Accept": "application/json"])
        }
    }

    @Test("A request with a token neither uses nor stores a cached response")
    func requestWithTokenAvoidsCache() async throws {
        let client = makeClient()
        for policy in Self.loadingPolicies {
            for method in [HTTPMethod.get, .head, .post] {
                let request = try await client.createRequest(method, url: Self.host, cachePolicy: policy)
                #expect(request.cachePolicy == .reloadIgnoringLocalCacheData)
                #expect(request.value(forHTTPHeaderField: "Cache-Control") == "no-store")
                #expect(request.value(forHTTPHeaderField: "Authorization") == "Bearer hf_secret")
            }
        }
    }

    @Test("A request that can have a body avoids the cache without a token too")
    func requestWithBodyAvoidsCache() async throws {
        let client = makeClient(token: nil)
        for method in [HTTPMethod.post, .put, .patch, .delete] {
            let request = try await client.createRequest(method, "/", params: ["a": "prompt"])
            #expect(request.cachePolicy == .reloadIgnoringLocalCacheData)
            #expect(request.value(forHTTPHeaderField: "Cache-Control") == "no-store")
        }
    }

    @Test("A credential header counts as a token", arguments: ["Authorization", "authorization", "Cookie", "cookie"])
    func credentialHeaderAvoidsCache(header: String) async throws {
        let headers = [header: "hf_secret"]
        let requests = [
            try await makeClient(token: nil) { $0.httpAdditionalHeaders = headers }.createRequest(.get, "/"),
            try await makeClient(token: nil).createRequest(.get, "/", headers: headers),
        ]
        for request in requests {
            #expect(request.cachePolicy == .reloadIgnoringLocalCacheData)
            #expect(request.value(forHTTPHeaderField: "Cache-Control") == "no-store")
        }
    }

    @Test("A user or password in the URL counts as a token", arguments: ["hf_secret", "user:hf_secret", ":hf_secret"])
    func urlCredentialAvoidsCache(userInfo: String) async throws {
        let url = try #require(URL(string: "https://\(userInfo)@example.com/file"))
        let request = try await makeClient(token: nil).createRequest(.get, url: url)
        #expect(request.url == url)
        #expect(request.cachePolicy == .reloadIgnoringLocalCacheData)
        #expect(request.value(forHTTPHeaderField: "Cache-Control") == "no-store")
    }

    @Test("A request that must not load has no token", arguments: [false, true])
    func requestThatMustNotLoadHasNoToken(isSessionPolicy: Bool) async throws {
        let client = makeClient {
            if isSessionPolicy { $0.requestCachePolicy = .returnCacheDataDontLoad }
        }
        let request = try await client.createRequest(
            .get,
            url: Self.host,
            cachePolicy: isSessionPolicy ? nil : .returnCacheDataDontLoad
        )
        #if canImport(FoundationNetworking)
            // FoundationNetworking ignores the policy, so the request still needs its token.
            #expect(request.value(forHTTPHeaderField: "Authorization") == "Bearer hf_secret")
        #else
            #expect(request.cachePolicy == .returnCacheDataDontLoad)
            #expect(request.value(forHTTPHeaderField: "Authorization") == "")
        #endif
    }

    @Test("A request that can have a body keeps its token when it must not load", arguments: [false, true])
    func requestWithBodyKeepsToken(isSessionPolicy: Bool) async throws {
        let client = makeClient {
            if isSessionPolicy { $0.requestCachePolicy = .returnCacheDataDontLoad }
        }
        for method in [HTTPMethod.post, .put, .patch, .delete] {
            let request = try await client.createRequest(
                method,
                url: Self.host,
                cachePolicy: isSessionPolicy ? nil : .returnCacheDataDontLoad
            )
            #expect(request.cachePolicy == .reloadIgnoringLocalCacheData)
            #expect(request.value(forHTTPHeaderField: "Cache-Control") == "no-store")
            #expect(request.value(forHTTPHeaderField: "Authorization") == "Bearer hf_secret")
        }
    }

    // MARK: - Stored Bytes

    // FoundationNetworking stored none of these responses, so there's nothing to compare with.
    #if canImport(Network)
        /// A URL cache with files in a temporary directory.
        private final class TemporaryCache {
            let directory = FileManager.default.temporaryDirectory
                .appendingPathComponent("URLCacheTests-\(UUID().uuidString)")
            let cache: URLCache

            init() throws {
                try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
                cache = URLCache(memoryCapacity: 1_000_000, diskCapacity: 10_000_000, directory: directory)
            }

            deinit { try? FileManager.default.removeItem(at: directory) }

            func makeSession(headers: [String: String] = [:], policy: URLRequest.CachePolicy? = nil) -> URLSession {
                let configuration = URLSessionConfiguration.default
                configuration.urlCache = cache
                configuration.httpAdditionalHeaders = headers
                if let policy { configuration.requestCachePolicy = policy }
                return URLSession(configuration: configuration)
            }

            /// Waits for a response, which the cache can store after the caller has it.
            func waitForResponse(at url: URL) async throws {
                while cache.cachedResponse(for: URLRequest(url: url)) == nil {
                    try await Task.sleep(for: .milliseconds(10))
                }
            }

            /// Returns every byte in the cache's files, once all earlier responses are in them.
            ///
            /// `URLSession` writes responses in the background and in any order,
            /// so this waits for a response of its own, and then until the files stop changing.
            @discardableResult
            func contents() async throws -> Data {
                let server = try SlowDownloadServer { _ in .init(body: Data("{}".utf8), delay: 0) }
                defer { server.stop() }
                let marker = "marker-\(UUID().uuidString)"
                var request = URLRequest(url: try await server.start())
                request.setValue(marker, forHTTPHeaderField: "Authorization")
                _ = try await makeSession().data(for: request)
                var contents = Data()
                while true {
                    try await Task.sleep(for: .seconds(1))
                    let latest = files()
                    if latest == contents, latest.range(of: Data(marker.utf8)) != nil { return latest }
                    contents = latest
                }
            }

            private func files() -> Data {
                let files = FileManager.default.enumerator(at: directory, includingPropertiesForKeys: nil)
                var contents = Data()
                while let file = files?.nextObject() as? URL {
                    // A directory has no contents, and the cache can remove a file at any time.
                    if let data = try? Data(contentsOf: file) { contents.append(data) }
                }
                return contents
            }
        }

        /// The requests that a server received.
        private final class Requests: @unchecked Sendable {
            private let lock = NSLock()
            private var values: [String] = []

            func append(_ request: String) { lock.withLock { values.append(request) } }

            func count(where predicate: (String) -> Bool) -> Int {
                lock.withLock { values.filter(predicate).count }
            }

            func count(with text: String) -> Int { count { $0.contains(text) } }
        }

        /// Starts a server that answers like the Hub, with an entity tag and no cache directives.
        ///
        /// It redirects a path that starts with `/<status>/` to the rest of the path.
        private func startServer(
            _ requests: Requests,
            body: String = "{}",
            contentType: String = "application/json"
        ) async throws -> (server: SlowDownloadServer, url: URL) {
            let server = try SlowDownloadServer { request in
                requests.append(request)
                let path = request.split(separator: " ", maxSplits: 2)[1]
                if let status = Int(path.dropFirst().prefix(3)), (300 ..< 400).contains(status) {
                    let location = String(path.dropFirst(4))
                    return .init(status: status, headers: ["Location": location], body: Data("{}".utf8), delay: 0)
                }
                if request.lowercased().contains("if-none-match:") {
                    return .init(status: 304, headers: ["ETag": "\"etag\""], body: Data(), delay: 0)
                }
                var headers = ["ETag": "\"etag\"", "Content-Type": contentType, "Vary": "Origin"]
                if path.contains("page=1") { headers["Link"] = "</api/models?page=2>; rel=\"next\"" }
                return .init(headers: headers, body: Data(body.utf8), delay: 0)
            }
            return (server, try await server.start())
        }

        private func expectNoSecrets(in contents: Data, _ comment: Comment = "") {
            for secret in ["hf_secret", "hf_refresh", "hf_code", "prompt", "reply"] {
                #expect(contents.range(of: Data(secret.utf8)) == nil, "\(comment) The cache has \(secret).")
            }
        }

        /// - Parameter isStored: Whether the cache already has a response for each `GET` request,
        ///   from a client without a token.
        @Test("HubClient keeps its token out of the cache", arguments: [false, true])
        func hubRequestsAreNotStored(isStored: Bool) async throws {
            let requests = Requests()
            let (server, url) = try await startServer(requests)
            defer { server.stop() }
            let cache = try TemporaryCache()
            let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
            defer { try? FileManager.default.removeItem(at: directory) }
            try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
            let upload = directory.appendingPathComponent("upload.txt")
            try Data("prompt".utf8).write(to: upload)

            func load(token: String?) async {
                let client = HubClient(
                    session: cache.makeSession(),
                    host: url,
                    bearerToken: token,
                    cache: token == nil
                        ? nil : HubCache(location: .fixed(directory: directory.appendingPathComponent("hub")))
                )
                // Most of the answers aren't ones that the client can use.
                _ = try? await client.whoami()
                _ = try? await client.getModel("user/model")
                _ = try? await client.listModels()
                _ = try? await client.getFile(at: "file", in: "user/model")
                _ = try? await client.downloadContentsOfFile(at: "file", from: "user/model")
                _ = try? await client.downloadFile(
                    at: "file2",
                    from: "user/model",
                    to: directory.appendingPathComponent("file2")
                )
                for status in [301, 302, 307, 308] {
                    _ = try? await client.httpClient.fetchData(.get, "/\(status)/moved")
                }
                guard token != nil else { return }
                _ = try? await client.uploadFile(upload, to: "file", in: "user/model")
                for status in [301, 302, 307, 308] {
                    _ = try? await client.httpClient.fetchData(.post, "/\(status)/moved", params: ["a": "prompt"])
                }
            }

            if isStored {
                await load(token: nil)
                #expect(requests.count(with: "hf_secret") == 0)
                try await cache.contents()
            }
            await load(token: "hf_secret")

            #expect(requests.count(with: "hf_secret") >= 16)
            #expect(requests.count(with: "prompt") >= 5)
            expectNoSecrets(in: try await cache.contents())
        }

        @Test("Every page of a list stays out of the cache")
        func pagesAreNotStored() async throws {
            let requests = Requests()
            let (server, url) = try await startServer(requests, body: "[]")
            defer { server.stop() }
            let cache = try TemporaryCache()
            let client = HubClient(session: cache.makeSession(), host: url, bearerToken: "hf_secret", cache: nil)

            let first: PaginatedResponse<Model> = try await client.httpClient.fetchPaginated(
                .get,
                url: url.appending(path: "api/models").appending(queryItems: [.init(name: "page", value: "1")])
            )
            _ = try #require(try await client.nextPage(after: first))

            #expect(requests.count(with: "hf_secret") == 2)
            expectNoSecrets(in: try await cache.contents())
        }

        @Test("A token request with any policy leaves a stored response alone", arguments: [false, true])
        func storedResponseDoesNotGetToken(isSessionToken: Bool) async throws {
            let policies: [URLRequest.CachePolicy] = [
                .useProtocolCachePolicy, .reloadIgnoringLocalCacheData, .returnCacheDataElseLoad,
                .returnCacheDataDontLoad, .reloadRevalidatingCacheData,
            ]
            let requests = Requests()
            let (server, url) = try await startServer(requests, body: "stored")
            defer { server.stop() }
            let cache = try TemporaryCache()
            let anonymous = HubClient(session: cache.makeSession(), host: url, cache: nil)
            for index in policies.indices {
                _ = try await anonymous.downloadContentsOfFile(at: "\(index)", from: "user/model", transport: .lfs)
            }
            try await cache.contents()
            for (index, policy) in policies.enumerated() {
                let client = HubClient(
                    session: cache.makeSession(headers: isSessionToken ? ["Authorization": "Bearer hf_secret"] : [:]),
                    host: url,
                    bearerToken: isSessionToken ? nil : "hf_secret",
                    cache: nil
                )
                let contents = try await client.downloadContentsOfFile(
                    at: "\(index)",
                    from: "user/model",
                    transport: .lfs,
                    cachePolicy: policy
                )
                #expect(contents == Data("stored".utf8))
                let isLoaded = policy != .returnCacheDataDontLoad
                #expect(requests.count { $0.contains("/\(index) HTTP") } == (isLoaded ? 2 : 1))
            }
            expectNoSecrets(in: try await cache.contents())
        }

        @Test("A session's policy doesn't put the token in the cache")
        func sessionPolicyDoesNotStoreToken() async throws {
            let requests = Requests()
            let (server, url) = try await startServer(requests, body: "stored")
            defer { server.stop() }
            let cache = try TemporaryCache()
            let anonymous = HubClient(session: cache.makeSession(), host: url, cache: nil)
            _ = try await anonymous.httpClient.fetchData(.get, "/file")
            try await cache.contents()
            for policy in [URLRequest.CachePolicy.returnCacheDataElseLoad, .returnCacheDataDontLoad] {
                let client = HubClient(
                    session: cache.makeSession(policy: policy),
                    host: url,
                    bearerToken: "hf_secret",
                    cache: nil
                )
                #expect(try await client.httpClient.fetchData(.get, "/file") == Data("stored".utf8))
            }
            #expect(requests.count(with: "/file") == 2)
            expectNoSecrets(in: try await cache.contents())
        }

        /// `URLSession` adds `no-cache` for one policy, but only to a request without a `Cache-Control` value.
        @Test("Other cache directives still reach the server", arguments: ["no-cache", "max-stale=60"])
        func otherDirectivesAreSent(directive: String) async throws {
            let requests = Requests()
            let (server, url) = try await startServer(requests)
            defer { server.stop() }
            let cache = try TemporaryCache()
            let isPolicy = directive == "no-cache"
            let session = cache.makeSession(
                headers: isPolicy ? [:] : ["cache-control": directive],
                policy: isPolicy ? .reloadIgnoringLocalAndRemoteCacheData : nil
            )
            func load(token: String?) async throws {
                let client = HubClient(session: session, host: url, bearerToken: token, cache: nil)
                _ = try await client.httpClient.fetchData(.get, "/file")
                _ = try await client.httpClient.fetchData(.post, "/file", params: ["a": "prompt"])
            }
            try await load(token: nil)
            try await cache.contents()
            try await load(token: "hf_secret")
            if isPolicy {
                let client = HubClient(session: cache.makeSession(), host: url, bearerToken: "hf_secret", cache: nil)
                _ = try await client.downloadContentsOfFile(
                    at: "file",
                    from: "user/model",
                    transport: .lfs,
                    cachePolicy: .reloadIgnoringLocalAndRemoteCacheData
                )
            }

            func count(_ value: String) -> Int {
                requests.count { $0.lowercased().contains("cache-control: \(value)\r\n") }
            }
            #expect(count(directive) == 1)
            #expect(count("\(directive), no-store") == (isPolicy ? 4 : 3))
            expectNoSecrets(in: try await cache.contents())
        }

        /// With this policy, `URLSession` sends a `POST` request when the cache has a response for its URL.
        @Test("A prompt keeps its token when the session's policy is to not load")
        func promptKeepsTokenWithStoredResponse() async throws {
            let requests = Requests()
            let (server, url) = try await startServer(requests)
            defer { server.stop() }
            let cache = try TemporaryCache()
            var earlier = URLRequest(url: url.appending(path: "v1/chat/completions"))
            earlier.httpMethod = "POST"
            earlier.httpBody = Data("earlier".utf8)
            _ = try await cache.makeSession().data(for: earlier)
            #expect(try await cache.contents().range(of: Data("earlier".utf8)) != nil)

            let session = cache.makeSession(policy: .returnCacheDataDontLoad)
            let client = InferenceClient(session: session, host: url, bearerToken: "hf_secret")
            _ = try? await client.chatCompletion(model: "model", messages: [.user("prompt")])

            #expect(requests.count { $0.contains("prompt") && $0.contains("Bearer hf_secret") } == 1)
            #expect(requests.count(with: "prompt") == 1)
            expectNoSecrets(in: try await cache.contents())
        }

        @Test("A cookie or a password stays out of the cache", arguments: [false, true])
        func otherCredentialsAreNotStored(isPassword: Bool) async throws {
            let policies: [URLRequest.CachePolicy] = [
                .useProtocolCachePolicy, .returnCacheDataElseLoad, .returnCacheDataDontLoad,
            ]
            let requests = Requests()
            let (server, url) = try await startServer(requests)
            defer { server.stop() }
            let cache = try TemporaryCache()
            let anonymous = HubClient(session: cache.makeSession(), host: url, cache: nil)
            for index in policies.indices {
                _ = try await anonymous.httpClient.fetchData(.get, "/stored\(index)")
            }
            try await cache.contents()

            var components = try #require(URLComponents(url: url, resolvingAgainstBaseURL: false))
            if isPassword { (components.user, components.password) = ("user", "hf_secret") }
            let host = try #require(components.url)
            for (index, policy) in policies.enumerated() {
                let headers = isPassword ? [:] : ["Cookie": "token=hf_secret"]
                let session = cache.makeSession(headers: headers, policy: policy)
                let client = HubClient(session: session, host: host, cache: nil)
                // A request that must not load fails when the cache has no response.
                _ = try? await client.httpClient.fetchData(.get, "/stored\(index)")
                _ = try? await client.httpClient.fetchData(.get, "/new\(index)")
            }

            #expect(requests.count(with: "/stored") == 5)
            #expect(requests.count(with: "/new") == 2)
            expectNoSecrets(in: try await cache.contents())
        }

        /// Resume data has the original request, which the client can't change.
        @Test("A resumed download keeps its token out of the cache", arguments: [301, 308])
        func resumedDownloadIsNotStored(status: Int) async throws {
            let file = Data(repeating: 0xAB, count: 512 * 1024)
            let requests = Requests()
            let server = try SlowDownloadServer { request in
                requests.append(request)
                var headers = ["ETag": "\"etag\"", "Accept-Ranges": "bytes"]
                guard let range = request.lowercased().firstMatch(of: #/range: bytes=(\d+)-/#),
                    let offset = Int(range.1)
                else { return .init(headers: headers, body: file) }
                if request.contains(" /file ") {
                    return .init(status: status, headers: ["Location": "/moved"], body: Data(), delay: 0)
                }
                headers["Content-Range"] = "bytes \(offset)-\(file.count - 1)/\(file.count)"
                return .init(status: 206, headers: headers, body: Data(file.dropFirst(offset)), delay: 0)
            }
            defer { server.stop() }
            let url = try await server.start()
            let cache = try TemporaryCache()
            let session = cache.makeSession()

            var request = URLRequest(url: url.appending(path: "file"))
            request.setValue("Bearer hf_secret", forHTTPHeaderField: "Authorization")
            let task = session.downloadTask(with: request)
            task.resume()
            while task.countOfBytesReceived == 0 { try await Task.sleep(for: .milliseconds(10)) }
            let resumeData = try #require(await task.cancelByProducingResumeData())

            let destination = cache.directory.appendingPathExtension("download")
            defer { try? FileManager.default.removeItem(at: destination) }
            let client = HubClient(session: session, host: url, cache: nil)
            _ = try await client.resumeDownloadFile(resumeData: resumeData, to: destination)

            #expect(try Data(contentsOf: destination) == file)
            #expect(requests.count { $0.contains(" /file ") && $0.contains("hf_secret") } == 2)
            #expect(requests.count(with: " /moved ") == 1)
            expectNoSecrets(in: try await cache.contents())
        }

        @Test("A request without a token can still use a stored response")
        func requestWithoutTokenUsesCache() async throws {
            let requests = Requests()
            let (server, url) = try await startServer(requests, body: "stored")
            let cache = try TemporaryCache()
            let client = HubClient(session: cache.makeSession(), host: url, cache: nil)

            // The second request asks the server whether the response is still current.
            for _ in 0 ..< 2 {
                let contents = try await client.downloadContentsOfFile(
                    at: "file",
                    from: "user/model",
                    transport: .lfs
                )
                #expect(contents == Data("stored".utf8))
                try await cache.waitForResponse(at: url.appending(path: "user/model/resolve/main/file"))
            }
            #expect(requests.count { $0.lowercased().contains("if-none-match:") } == 1)

            server.stop()
            for policy in [URLRequest.CachePolicy.returnCacheDataElseLoad, .returnCacheDataDontLoad] {
                let contents = try await client.downloadContentsOfFile(
                    at: "file",
                    from: "user/model",
                    transport: .lfs,
                    cachePolicy: policy
                )
                #expect(contents == Data("stored".utf8))
            }
        }

        @Test("InferenceClient keeps prompts out of the cache", arguments: ["hf_secret", nil])
        func promptsAreNotStored(token: String?) async throws {
            let requests = Requests()
            let (server, url) = try await startServer(
                requests,
                body: "data: {\"a\":\"reply\"}\n\ndata: [DONE]\n\n",
                contentType: "text/event-stream"
            )
            defer { server.stop() }
            let cache = try TemporaryCache()
            let client = InferenceClient(session: cache.makeSession(), host: url, bearerToken: token)

            _ = try? await client.chatCompletion(model: "model", messages: [.user("prompt")])
            for try await _ in client.chatCompletionStream(model: "model", messages: [.user("prompt")]) {}

            #expect(requests.count(with: "prompt") == 2)
            expectNoSecrets(in: try await cache.contents())
        }

        #if swift(>=6.1)
            @Test("OAuthClient keeps codes and tokens out of the cache")
            func oauthTokensAreNotStored() async throws {
                let requests = Requests()
                let answer = """
                    {"access_token":"hf_secret","refresh_token":"hf_refresh","expires_in":3600,"token_type":"bearer"}
                    """
                let (server, url) = try await startServer(requests, body: answer)
                defer { server.stop() }
                let cache = try TemporaryCache()
                let client = OAuthClient(
                    configuration: OAuthClientConfiguration(
                        baseURL: url,
                        redirectURL: URL(string: "app://callback")!,
                        clientID: "client",
                        scope: "openid"
                    ),
                    session: cache.makeSession()
                )

                _ = try await client.authenticate { _, _ in "" }
                #expect(try await client.exchangeCode("hf_code").accessToken == "hf_secret")
                #expect(try await client.refreshToken(using: "hf_refresh").accessToken == "hf_secret")

                #expect(requests.count(with: "hf_code") == 1)
                #expect(requests.count(with: "refresh_token=hf_refresh") == 1)
                expectNoSecrets(in: try await cache.contents())
            }
        #endif
    #endif
}
