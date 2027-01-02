import Foundation

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif
import Testing

@testable import HuggingFace

#if swift(>=6.1) && !os(Linux)
    private final class ProgressCallCounter: @unchecked Sendable {
        private let lock = NSLock()
        private var _count = 0
        var count: Int {
            lock.lock()
            defer { lock.unlock() }
            return _count
        }
        func increment() {
            lock.lock()
            _count += 1
            lock.unlock()
        }
    }

    private final class ProgressValueRecorder: @unchecked Sendable {
        private let lock = NSLock()
        private var _values: [Double] = []

        func append(_ value: Double) {
            lock.lock()
            _values.append(value)
            lock.unlock()
        }

        var values: [Double] {
            lock.lock()
            defer { lock.unlock() }
            return _values
        }
    }

    private final class RequestRecorder: @unchecked Sendable {
        private let lock = NSLock()
        private var _getCount = 0
        private var _rangeHeaders: [String] = []

        func recordGet(rangeHeader: String?) -> Int {
            lock.lock()
            defer { lock.unlock() }
            _getCount += 1
            if let rangeHeader {
                _rangeHeaders.append(rangeHeader)
            }
            return _getCount
        }

        var getCount: Int {
            lock.lock()
            defer { lock.unlock() }
            return _getCount
        }

        var rangeHeaders: [String] {
            lock.lock()
            defer { lock.unlock() }
            return _rangeHeaders
        }
    }

    private final class SnapshotRequestRecorder: @unchecked Sendable {
        private let lock = NSLock()
        private var _startedPaths: [String] = []
        private var _activeRequests = 0
        private var _maxConcurrentRequests = 0
        private var _smallCompleted = false
        private var _maxProgressBeforeSmallCompleted = 0.0

        func begin(path: String) {
            lock.lock()
            _startedPaths.append(path)
            _activeRequests += 1
            _maxConcurrentRequests = max(_maxConcurrentRequests, _activeRequests)
            lock.unlock()
        }

        func end(path: String) {
            lock.lock()
            _activeRequests = max(0, _activeRequests - 1)
            if path == "small.bin" {
                _smallCompleted = true
            }
            lock.unlock()
        }

        func recordProgress(_ value: Double) {
            lock.lock()
            if !_smallCompleted {
                _maxProgressBeforeSmallCompleted = max(_maxProgressBeforeSmallCompleted, value)
            }
            lock.unlock()
        }

        var startedPaths: [String] {
            lock.lock()
            defer { lock.unlock() }
            return _startedPaths
        }

        var maxConcurrentRequests: Int {
            lock.lock()
            defer { lock.unlock() }
            return _maxConcurrentRequests
        }

        var maxProgressBeforeSmallCompleted: Double {
            lock.lock()
            defer { lock.unlock() }
            return _maxProgressBeforeSmallCompleted
        }
    }

    private final class PerFileProgressRecorder: @unchecked Sendable {
        private let lock = NSLock()
        private var _emissions: [[SnapshotFileProgress]] = []

        func record(files: [SnapshotFileProgress]) {
            lock.lock()
            _emissions.append(files)
            lock.unlock()
        }

        var emissions: [[SnapshotFileProgress]] {
            lock.lock()
            defer { lock.unlock() }
            return _emissions
        }
    }

    private final class ProgressUnitRecorder: @unchecked Sendable {
        private let lock = NSLock()
        private var _totals: [Int64] = []
        private var _lastCompleted: Int64 = 0
        private var _lastTotal: Int64 = 0

        func record(progress: Progress) {
            lock.lock()
            _totals.append(progress.totalUnitCount)
            _lastCompleted = progress.completedUnitCount
            _lastTotal = progress.totalUnitCount
            lock.unlock()
        }

        var totals: [Int64] {
            lock.lock()
            defer { lock.unlock() }
            return _totals
        }

        var lastCompleted: Int64 {
            lock.lock()
            defer { lock.unlock() }
            return _lastCompleted
        }

        var lastTotal: Int64 {
            lock.lock()
            defer { lock.unlock() }
            return _lastTotal
        }
    }

    @Suite("File Operations Tests", .serialized)
    struct FileOperationsTests {
        func createMockClient(bearerToken: String? = "test_token") -> HubClient {
            let configuration = URLSessionConfiguration.ephemeral
            configuration.protocolClasses = [MockURLProtocol.self]
            let session = URLSession(configuration: configuration)
            return HubClient(
                session: session,
                host: URL(string: "https://huggingface.co")!,
                userAgent: "TestClient/1.0",
                bearerToken: bearerToken
            )
        }

        func createMockClientWithCache(bearerToken: String? = "test_token") -> (HubClient, URL) {
            let configuration = URLSessionConfiguration.ephemeral
            configuration.protocolClasses = [MockURLProtocol.self]
            let session = URLSession(configuration: configuration)
            let cacheDirectory = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-cache-\(UUID().uuidString)", isDirectory: true)
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let client = HubClient(
                session: session,
                host: URL(string: "https://huggingface.co")!,
                userAgent: "TestClient/1.0",
                bearerToken: bearerToken,
                cache: cache
            )
            return (client, cacheDirectory)
        }

        func createMockClientWithoutCache(bearerToken: String? = "test_token") -> HubClient {
            let configuration = URLSessionConfiguration.ephemeral
            configuration.protocolClasses = [MockURLProtocol.self]
            let session = URLSession(configuration: configuration)
            return HubClient(
                session: session,
                host: URL(string: "https://huggingface.co")!,
                userAgent: "TestClient/1.0",
                bearerToken: bearerToken,
                cache: nil
            )
        }

        func createLocalClient(host: URL, session: URLSession = URLSession(configuration: .ephemeral)) -> HubClient {
            HubClient(
                session: session,
                host: host,
                userAgent: "TestClient/1.0",
                bearerToken: nil,
                cache: nil
            )
        }

        /// Refuses every redirect.
        private final class RefusingRedirectDelegate: NSObject, URLSessionTaskDelegate {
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

        // MARK: - List Files Tests

        @Test("List files in repository", .mockURLSession)
        func testListFiles() async throws {
            let mockResponse = """
                [
                    {
                        "path": "README.md",
                        "type": "file",
                        "oid": "abc123",
                        "size": 1234
                    },
                    {
                        "path": "config.json",
                        "type": "file",
                        "oid": "def456",
                        "size": 567
                    },
                    {
                        "path": "model",
                        "type": "directory"
                    }
                ]
                """

            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == "/api/models/facebook/bart-large/tree/main")
                #expect(request.url?.query?.contains("recursive=true") == true)
                #expect(request.httpMethod == "GET" || request.httpMethod == "HEAD")

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/json"]
                )!

                return (response, Data(mockResponse.utf8))
            }

            let client = createMockClient()
            let repoID: Repo.ID = "facebook/bart-large"
            let files = try await client.listFiles(in: repoID, kind: .model, revision: "main")

            #expect(files.count == 3)
            #expect(files[0].path == "README.md")
            #expect(files[0].type == .file)
            #expect(files[1].path == "config.json")
            #expect(files[2].path == "model")
            #expect(files[2].type == .directory)
        }

        @Test("List files without recursive", .mockURLSession)
        func testListFilesNonRecursive() async throws {
            let mockResponse = """
                [
                    {
                        "path": "README.md",
                        "type": "file",
                        "oid": "abc123",
                        "size": 1234
                    }
                ]
                """

            await MockURLProtocol.setHandler { request in
                // Verify recursive is NOT in query
                #expect(
                    request.url?.query?.contains("recursive") == false
                        || request.url?.query == nil
                )

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/json"]
                )!

                return (response, Data(mockResponse.utf8))
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/repo"
            let files = try await client.listFiles(in: repoID, kind: .model, recursive: false)

            #expect(files.count == 1)
        }

        // MARK: - File Info Tests

        @Test("Get file info - file exists", .mockURLSession)
        func testFileInfoExists() async throws {
            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == "/facebook/bart-large/resolve/main/README.md")
                #expect(request.httpMethod == "HEAD")
                #expect(request.value(forHTTPHeaderField: "Range") == "bytes=0-0")

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 206,
                    httpVersion: "HTTP/1.1",
                    headerFields: [
                        "Content-Length": "12345",
                        "ETag": "\"abc123def\"",
                        "X-Repo-Commit": "commit-sha-123",
                    ]
                )!

                return (response, Data())
            }

            let client = createMockClient()
            let repoID: Repo.ID = "facebook/bart-large"
            let info = try await client.getFile(
                at: "README.md",
                in: repoID,
                kind: .model,
                revision: "main"
            )

            #expect(info.exists == true)
            #expect(info.size == 12345)
            #expect(info.etag == "\"abc123def\"")
            #expect(info.revision == "commit-sha-123")
            #expect(info.isLFS == false)
        }

        @Test("Get file info - LFS file", .mockURLSession)
        func testFileInfoLFS() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: [
                        "Content-Length": "100000000",
                        "X-Linked-Size": "100000000",
                        "X-Linked-Etag":
                            "\"5e92f2a20e7735792c048457f6dd9c2ae03d4159738746bf6aab42389df99205\"",
                        "X-Xet-Hash": "096d9d0bdbc17fb6ea215db711d39c5f8f3810c431fcb24765f138eeaa999d9e",
                    ]
                )!

                return (response, Data())
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            let info = try await client.getFile(at: "pytorch_model.bin", in: repoID)

            #expect(info.exists == true)
            #expect(info.isLFS == true)
        }

        @Test("Get file info - regular file with linked size is not LFS", .mockURLSession)
        func testFileInfoRegularFileWithLinkedSizeIsNotLFS() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: [
                        "Content-Length": "2596",
                        "ETag": "\"1910fd84163eed9053d072c9a729a2f8e0c9ba97\"",
                        "X-Linked-Size": "2596",
                        "X-Repo-Commit": "cb48c1365bd826bd521f650dc2e0940aee54720c",
                    ]
                )!

                return (response, Data())
            }

            let info = try await createMockClient().getFile(
                at: "README.md",
                in: "facebook/bart-large"
            )

            #expect(info.exists == true)
            #expect(info.size == 2596)
            #expect(info.isLFS == false)
            #expect(info.etag == "\"1910fd84163eed9053d072c9a729a2f8e0c9ba97\"")
            #expect(info.revision == "cb48c1365bd826bd521f650dc2e0940aee54720c")
        }

        @Test("Get file info - LFS metadata survives a CDN redirect")
        func testFileInfoLFSDoesNotFollowCDNRedirect() async throws {
            let commit = "cb48c1365bd826bd521f650dc2e0940aee54720c"
            let linkedEtag = "\"5e92f2a20e7735792c048457f6dd9c2ae03d4159738746bf6aab42389df99205\""
            let cdn = try RecordingServer { _ in
                .init(
                    status: 206,
                    headers: [
                        "Content-Range": "bytes 0-0/1018571383",
                        "ETag": "\"096d9d0bdbc17fb6ea215db711d39c5f8f3810c431fcb24765f138eeaa999d9e\"",
                    ]
                )
            }
            defer { cdn.stop() }
            let hub = try RecordingServer { [cdnURL = cdn.url] _ in
                .init(
                    status: 302,
                    headers: [
                        "Location": cdnURL.appending(path: "pytorch_model.bin").absoluteString,
                        "X-Linked-Size": "1018571383",
                        "X-Linked-Etag": linkedEtag,
                        "X-Repo-Commit": commit,
                        "X-Xet-Hash": "096d9d0bdbc17fb6ea215db711d39c5f8f3810c431fcb24765f138eeaa999d9e",
                    ]
                )
            }
            defer { hub.stop() }

            let info = try await createLocalClient(host: hub.url).getFile(
                at: "pytorch_model.bin",
                in: "facebook/bart-large"
            )

            #expect(cdn.requests.isEmpty)
            #expect(hub.requests.count == 1)
            #expect(hub.requests.first?.method == "HEAD")
            #expect(hub.requests.first?.path == "/facebook/bart-large/resolve/main/pytorch_model.bin")
            #expect(info.exists == true)
            #expect(info.size == 1_018_571_383)
            #expect(info.isLFS == true)
            #expect(info.etag == linkedEtag)
            #expect(info.revision == commit)
        }

        @Test("Get file info - a redirect with only an ETag is not an existing file", .mockURLSession)
        func testFileInfoRedirectWithOnlyETagIsNotExisting() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 302,
                    httpVersion: "HTTP/1.1",
                    headerFields: [
                        "Location": "https://login.example/session",
                        "ETag": "\"abc123def\"",
                    ]
                )!
                return (response, Data())
            }

            let info = try await createMockClient().getFile(
                at: "README.md",
                in: "facebook/bart-large"
            )

            #expect(info.exists == false)
        }

        @Test("Get file info - the session's delegate can refuse a same-host redirect")
        func testFileInfoHonorsSessionDelegateRedirectRefusal() async throws {
            let commit = "cb48c1365bd826bd521f650dc2e0940aee54720c"
            let hub = try RecordingServer { request in
                if request.path.hasSuffix("/resolve/main/README.md") {
                    return .init(
                        status: 307,
                        headers: [
                            "Location": "/moved",
                            "X-Linked-Size": "2596",
                            "X-Repo-Commit": commit,
                            "ETag": "\"1910fd84163eed9053d072c9a729a2f8e0c9ba97\"",
                        ]
                    )
                }
                return .init(
                    status: 200,
                    headers: [
                        "Content-Length": "2596",
                        "X-Repo-Commit": commit,
                    ]
                )
            }
            defer { hub.stop() }

            let session = URLSession(
                configuration: .ephemeral,
                delegate: RefusingRedirectDelegate(),
                delegateQueue: nil
            )
            let info = try await createLocalClient(host: hub.url, session: session).getFile(
                at: "README.md",
                in: "facebook/bart-large"
            )

            #expect(hub.requests.map(\.path) == ["/facebook/bart-large/resolve/main/README.md"])
            #expect(info.exists == true)
            #expect(info.size == 2596)
            #expect(info.revision == commit)
        }

        @Test("Get file info - ranged response uses the Content-Range total", .mockURLSession)
        func testFileInfoUsesContentRangeTotal() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 206,
                    httpVersion: "HTTP/1.1",
                    headerFields: [
                        "Content-Length": "1",
                        "Content-Range": "bytes 0-0/12345",
                        "ETag": "\"abc123def\"",
                        "X-Repo-Commit": "commit-sha-123",
                    ]
                )!

                return (response, Data())
            }

            let info = try await createMockClient().getFile(
                at: "README.md",
                in: "facebook/bart-large"
            )

            #expect(info.exists == true)
            #expect(info.size == 12345)
        }

        @Test("Get file info - file does not exist", .mockURLSession)
        func testFileInfoNotExists() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data())
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            let info = try await client.getFile(at: "nonexistent.txt", in: repoID)

            #expect(info.exists == false)
        }

        // MARK: - File Exists Tests

        @Test("Check if file exists - true", .mockURLSession)
        func testFileExists() async {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data())
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            let exists = await client.fileExists(at: "README.md", in: repoID)

            #expect(exists == true)
        }

        @Test("Check if file exists - false", .mockURLSession)
        func testFileNotExists() async {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data())
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            let exists = await client.fileExists(at: "nonexistent.txt", in: repoID)

            #expect(exists == false)
        }

        // MARK: - Download Tests

        #if HUGGINGFACE_ENABLE_XET
            @Test(
                "Xet metadata requests honor repository kind",
                .mockURLSession,
                arguments: [
                    (Repo.Kind.model, "/user/repo/resolve/test-revision/nested/test.bin"),
                    (Repo.Kind.dataset, "/datasets/user/repo/resolve/test-revision/nested/test.bin"),
                    (Repo.Kind.space, "/spaces/user/repo/resolve/test-revision/nested/test.bin"),
                ]
            )
            func testXetMetadataRepositoryKind(location: (Repo.Kind, String)) async throws {
                let (kind, expectedPath) = location
                let requests = ProgressCallCounter()
                await MockURLProtocol.setHandler { request in
                    requests.increment()
                    #expect(request.httpMethod == "HEAD")
                    #expect(request.url?.path == expectedPath)
                    // Stop after metadata lookup: no CAS connection or HTTP fallback.
                    throw URLError(.cancelled)
                }
                let client = createMockClientWithoutCache()
                await #expect(throws: URLError.self) {
                    _ = try await client.downloadContentsOfFile(
                        at: "nested/test.bin",
                        from: "user/repo",
                        kind: kind,
                        revision: "test-revision",
                        transport: .xet
                    )
                }
                let destination = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
                defer { try? FileManager.default.removeItem(at: destination) }
                await #expect(throws: URLError.self) {
                    _ = try await client.downloadFile(
                        at: "nested/test.bin",
                        from: "user/repo",
                        to: destination,
                        kind: kind,
                        revision: "test-revision",
                        transport: .xet
                    )
                }
                #expect(requests.count == 2)
            }
        #endif

        @Test(
            "File downloads honor repository kind",
            .mockURLSession,
            arguments: [
                (Repo.Kind.model, "/user/repo"),
                (Repo.Kind.dataset, "/datasets/user/repo"),
                (Repo.Kind.space, "/spaces/user/repo"),
            ],
            [FileDownloadEndpoint.resolve, .raw]
        )
        func testDownloadRepositoryKind(location: (Repo.Kind, String), endpoint: FileDownloadEndpoint) async throws {
            let (kind, prefix) = location
            let expectedPath = "\(prefix)/\(endpoint.rawValue)/main/nested/test.txt"
            let payload = Data("repository fixture".utf8)
            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == expectedPath)
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Length": String(payload.count)]
                )!
                return (response, payload)
            }
            let client = createMockClientWithoutCache()
            let contents = try await client.downloadContentsOfFile(
                at: "nested/test.txt",
                from: "user/repo",
                kind: kind,
                endpoint: endpoint
            )
            #expect(contents == payload)
            let destination = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
            defer { try? FileManager.default.removeItem(at: destination) }
            let file = try await client.downloadFile(
                at: "nested/test.txt",
                from: "user/repo",
                to: destination,
                kind: kind,
                endpoint: endpoint
            )
            #expect(try Data(contentsOf: file) == payload)
        }

        @Test(
            "File metadata honors repository kind",
            .mockURLSession,
            arguments: [
                (Repo.Kind.model, "/user/repo/resolve/main/test.txt"),
                (Repo.Kind.dataset, "/datasets/user/repo/resolve/main/test.txt"),
                (Repo.Kind.space, "/spaces/user/repo/resolve/main/test.txt"),
            ]
        )
        func testFileMetadataRepositoryKind(location: (Repo.Kind, String)) async throws {
            let (kind, expectedPath) = location
            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == expectedPath)
                #expect(request.httpMethod == "HEAD")
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Length": "3"]
                )!
                return (response, Data())
            }
            let info = try await createMockClientWithoutCache().getFile(at: "test.txt", in: "user/repo", kind: kind)
            #expect(info.exists)
        }

        @Test("Download file data", .mockURLSession)
        func testDownloadData() async throws {
            let expectedData = "Hello, World!".data(using: .utf8)!

            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == "/user/model/resolve/main/test.txt")
                #expect(request.httpMethod == "GET" || request.httpMethod == "HEAD")

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "text/plain"]
                )!

                return (response, expectedData)
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            let data = try await client.downloadContentsOfFile(at: "test.txt", from: repoID)

            #expect(data == expectedData)
        }

        @Test("Download with raw endpoint", .mockURLSession)
        func testDownloadRaw() async throws {
            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == "/user/model/raw/main/test.txt")

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data())
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            _ = try await client.downloadContentsOfFile(at: "test.txt", from: repoID, endpoint: .raw)
        }

        #if !HUGGINGFACE_ENABLE_XET
            @Test("Force Xet download throws when Xet trait is disabled", .mockURLSession)
            func testForcedXetDownloadThrowsWhenTraitDisabled() async throws {
                let requestCounter = ProgressCallCounter()
                await MockURLProtocol.setHandler { _ in
                    requestCounter.increment()
                    let response = HTTPURLResponse(
                        url: URL(string: "https://huggingface.co/user/model/resolve/main/test.txt")!,
                        statusCode: 500,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let client = createMockClient()
                let repoID: Repo.ID = "user/model"
                await #expect(throws: HTTPClientError.self) {
                    _ = try await client.downloadContentsOfFile(
                        at: "test.txt",
                        from: repoID,
                        transport: .xet
                    )
                }
                #expect(requestCounter.count == 0)
            }

            @Test("Force Xet file download throws when Xet trait is disabled", .mockURLSession)
            func testForcedXetFileDownloadThrowsWhenTraitDisabled() async throws {
                let requestCounter = ProgressCallCounter()
                await MockURLProtocol.setHandler { _ in
                    requestCounter.increment()
                    let response = HTTPURLResponse(
                        url: URL(string: "https://huggingface.co/user/model/resolve/main/test.txt")!,
                        statusCode: 500,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let client = createMockClient()
                let repoID: Repo.ID = "user/model"
                let destination = FileManager.default.temporaryDirectory
                    .appendingPathComponent(UUID().uuidString)
                defer { try? FileManager.default.removeItem(at: destination) }

                await #expect(throws: HTTPClientError.self) {
                    _ = try await client.downloadFile(
                        at: "test.txt",
                        from: repoID,
                        to: destination,
                        transport: .xet
                    )
                }
                #expect(requestCounter.count == 0)
            }
        #endif

        @Test("downloadFile localFilesOnly returns cached file without network", .mockURLSession)
        func testDownloadFileLocalFilesOnlyUsesCache() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let fileBody = Data("cached-file".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/main/test.txt" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        } else {
                            ["Content-Type": "text/plain"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"

            _ = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                revision: "main"
            )

            await MockURLProtocol.setHandler { _ in
                throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
            }
            let cachedPath = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                revision: "main",
                localFilesOnly: true
            )
            let cachedData = try Data(contentsOf: cachedPath)
            #expect(cachedData == fileBody)
        }

        @Test("downloadFile destination is treated as a file path", .mockURLSession)
        func testDownloadFileDestinationIsFilePath() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let fileBody = Data("cached-file".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/main/test.txt" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        } else {
                            ["Content-Type": "text/plain"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"

            _ = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                revision: "main"
            )

            await MockURLProtocol.setHandler { _ in
                throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
            }

            let destinationRoot = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-\(UUID().uuidString)", isDirectory: true)
            let destination = destinationRoot.appendingPathComponent("custom-name.bin")
            defer { try? FileManager.default.removeItem(at: destinationRoot) }

            let resolvedPath = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: destination,
                revision: "main",
                localFilesOnly: true
            )

            #expect(resolvedPath == destination)
            #expect(FileManager.default.fileExists(atPath: destination.path))
            #expect(
                FileManager.default.fileExists(atPath: destination.appendingPathComponent("test.txt").path) == false
            )
            #expect(try Data(contentsOf: destination) == fileBody)
        }

        @Test("downloadFile rejects directory destination path", .mockURLSession)
        func testDownloadFileRejectsDirectoryDestinationPath() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let fileBody = Data("cached-file".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/main/test.txt" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        } else {
                            ["Content-Type": "text/plain"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"

            _ = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                revision: "main"
            )

            await MockURLProtocol.setHandler { _ in
                throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
            }

            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-directory-destination-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }
            try FileManager.default.createDirectory(at: destination, withIntermediateDirectories: true)

            let marker = destination.appendingPathComponent("keep.txt")
            try Data("keep".utf8).write(to: marker, options: .atomic)

            do {
                _ = try await client.downloadContentsOfFile(
                    at: "test.txt",
                    from: repoID,
                    to: destination,
                    revision: "main",
                    localFilesOnly: true
                )
                Issue.record("Expected directory destination to be rejected")
            } catch {
                guard case HubCacheError.invalidFileDestination(let invalidPath) = error else {
                    Issue.record("Expected HubCacheError.invalidFileDestination, got \(error)")
                    return
                }
                #expect(invalidPath == destination.path)
            }

            #expect(FileManager.default.fileExists(atPath: destination.path))
            #expect(FileManager.default.fileExists(atPath: marker.path))
        }

        @Test("downloadFile no-ops when destination resolves to source", .mockURLSession)
        func testDownloadFileNoOpWhenDestinationIsSource() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let fileBody = Data("cached-file".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        } else {
                            ["Content-Type": "text/plain"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"

            let cachedPath = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )

            await MockURLProtocol.setHandler { _ in
                throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
            }

            let resolvedPath = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: cachedPath,
                revision: "main",
                localFilesOnly: true
            )

            #expect(resolvedPath == cachedPath)
            #expect(FileManager.default.fileExists(atPath: cachedPath.path))
            #expect(try Data(contentsOf: cachedPath) == fileBody)
        }

        @Test("downloadFile cache-only blob hit without mapping throws", .mockURLSession)
        func testDownloadFileCacheOnlyBlobHitWithoutMappingThrows() async throws {
            let blobBody = Data("blob-only".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/main/test.txt", request.httpMethod == "HEAD" {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["ETag": "\"shared-etag\""]
                    )!
                    return (response, Data())
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let repoID: Repo.ID = "user/model"

            let blobPath = try cache.blobPath(repo: repoID, kind: .model, etag: "shared-etag")
            try FileManager.default.createDirectory(
                at: blobPath.deletingLastPathComponent(),
                withIntermediateDirectories: true
            )
            try blobBody.write(to: blobPath, options: .atomic)

            do {
                _ = try await client.downloadContentsOfFile(
                    at: "test.txt",
                    from: repoID,
                    to: nil,
                    revision: "main"
                )
                Issue.record("Expected cache-only blob hit without mapping to throw")
            } catch {
                guard case HubCacheError.cachedPathResolutionFailed(let value) = error else {
                    Issue.record("Expected HubCacheError.cachedPathResolutionFailed, got \(error)")
                    return
                }
                #expect(value == "test.txt")
            }
        }

        @Test("downloadFile resumes from incomplete blob with range request", .mockURLSession)
        func testDownloadFileResumesFromIncompleteBlob() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let partial = Data("hello ".utf8)
            let remainder = Data("world".utf8)
            let full = Data("hello world".utf8)
            let expectedRange = "bytes=\(partial.count)-"

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                    if request.httpMethod == "HEAD" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        )!
                        return (response, Data())
                    }
                    #expect(request.value(forHTTPHeaderField: "Range") == expectedRange)
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 206,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "text/plain",
                            "Content-Length": "\(remainder.count)",
                            "Content-Range": "bytes \(partial.count)-\(full.count - 1)/\(full.count)",
                        ]
                    )!
                    return (response, remainder)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let blobsDir = cache.blobsDirectory(repo: repoID, kind: .model)
            try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
            let incompletePath = blobsDir.appendingPathComponent("etag-123.incomplete")
            try partial.write(to: incompletePath, options: .atomic)

            let cachedPath = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )
            let blobPath = blobsDir.appendingPathComponent("etag-123")
            #expect(FileManager.default.fileExists(atPath: blobPath.path))
            #expect(FileManager.default.fileExists(atPath: incompletePath.path) == false)
            #expect(try Data(contentsOf: blobPath) == full)
            #expect(try Data(contentsOf: cachedPath) == full)
        }

        @Test("downloadFile handles server ignoring range by treating as fresh download", .mockURLSession)
        func testDownloadFileResumeRangeIgnoredReturnsFullBody() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let partial = Data("hello ".utf8)
            let full = Data("hello world".utf8)
            let expectedRange = "bytes=\(partial.count)-"

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                    if request.httpMethod == "HEAD" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        )!
                        return (response, Data())
                    }
                    #expect(request.value(forHTTPHeaderField: "Range") == expectedRange)
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "text/plain",
                            "Content-Length": "\(full.count)",
                        ]
                    )!
                    return (response, full)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let blobsDir = cache.blobsDirectory(repo: repoID, kind: .model)
            try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
            let incompletePath = blobsDir.appendingPathComponent("etag-123.incomplete")
            try partial.write(to: incompletePath, options: .atomic)

            let cachedPath = try await client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )
            let blobPath = blobsDir.appendingPathComponent("etag-123")
            #expect(FileManager.default.fileExists(atPath: incompletePath.path) == false)
            #expect(try Data(contentsOf: blobPath) == full)
            #expect(try Data(contentsOf: cachedPath) == full)
        }

        #if !canImport(FoundationNetworking)
            @Test("downloadFile progress tracks final byte totals", .mockURLSession)
            func testDownloadFileProgressTracksFinalByteTotals() async throws {
                let fileBody = Data(repeating: 0xAB, count: 500)

                await MockURLProtocol.setHandler { request in
                    #expect(request.url?.path == "/user/model/resolve/main/large.bin")
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "application/octet-stream",
                            "Content-Length": "\(fileBody.count)",
                        ]
                    )!
                    return (response, fileBody)
                }

                let client = createMockClientWithoutCache()
                let destination = FileManager.default.temporaryDirectory
                    .appendingPathComponent(UUID().uuidString)
                defer { try? FileManager.default.removeItem(at: destination) }
                let progress = Progress(totalUnitCount: 0)

                let resolved = try await client.downloadFile(
                    at: "large.bin",
                    from: "user/model",
                    to: destination,
                    progress: progress
                )

                #expect(resolved == destination)
                #expect(progress.totalUnitCount == Int64(fileBody.count))
                #expect(progress.completedUnitCount == Int64(fileBody.count))
                #expect(try Data(contentsOf: resolved) == fileBody)
            }

            @Test("downloadFile resumed progress includes existing bytes", .mockURLSession)
            func testDownloadFileResumedProgressIncludesExistingBytes() async throws {
                let commit = "1234567890123456789012345678901234567890"
                let partial = Data("hello ".utf8)
                let remainder = Data("world".utf8)
                let full = Data("hello world".utf8)
                let expectedRange = "bytes=\(partial.count)-"

                await MockURLProtocol.setHandler { request in
                    let path = request.url?.path ?? ""
                    if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                        if request.httpMethod == "HEAD" {
                            let response = HTTPURLResponse(
                                url: request.url!,
                                statusCode: 200,
                                httpVersion: "HTTP/1.1",
                                headerFields: [
                                    "ETag": "\"etag-123\"",
                                    "X-Repo-Commit": commit,
                                ]
                            )!
                            return (response, Data())
                        }
                        #expect(request.value(forHTTPHeaderField: "Range") == expectedRange)
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 206,
                            httpVersion: "HTTP/1.1",
                            headerFields: [
                                "Content-Type": "text/plain",
                                "Content-Length": "\(remainder.count)",
                                "Content-Range": "bytes \(partial.count)-\(full.count - 1)/\(full.count)",
                            ]
                        )!
                        return (response, remainder)
                    }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let (client, cacheDirectory) = createMockClientWithCache()
                defer { try? FileManager.default.removeItem(at: cacheDirectory) }
                let repoID: Repo.ID = "user/model"
                let cache = HubCache(cacheDirectory: cacheDirectory)
                let blobsDir = cache.blobsDirectory(repo: repoID, kind: .model)
                try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
                let incompletePath = blobsDir.appendingPathComponent("etag-123.incomplete")
                try partial.write(to: incompletePath, options: .atomic)
                let progress = Progress(totalUnitCount: 0)

                let resolved = try await client.downloadFile(
                    at: "test.txt",
                    from: repoID,
                    progress: progress
                )

                #expect(progress.totalUnitCount == Int64(full.count))
                #expect(progress.completedUnitCount == Int64(full.count))
                #expect(try Data(contentsOf: resolved) == full)
            }
        #endif

        @Test("downloadFile serializes concurrent resume before ranged request", .mockURLSession)
        func testDownloadFileConcurrentResumeSerializesRangedRequest() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let partial = Data("hello ".utf8)
            let remainder = Data("world".utf8)
            let full = Data("hello world".utf8)
            let expectedRange = "bytes=\(partial.count)-"
            let requestRecorder = RequestRecorder()

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                    if request.httpMethod == "HEAD" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        )!
                        return (response, Data())
                    }
                    let getIndex = requestRecorder.recordGet(
                        rangeHeader: request.value(forHTTPHeaderField: "Range")
                    )
                    if getIndex == 1 {
                        Thread.sleep(forTimeInterval: 0.25)
                    }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 206,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "text/plain",
                            "Content-Length": "\(remainder.count)",
                            "Content-Range": "bytes \(partial.count)-\(full.count - 1)/\(full.count)",
                        ]
                    )!
                    return (response, remainder)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let blobsDir = cache.blobsDirectory(repo: repoID, kind: .model)
            try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
            let incompletePath = blobsDir.appendingPathComponent("etag-123.incomplete")
            try partial.write(to: incompletePath, options: .atomic)

            async let firstPath = client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )
            async let secondPath = client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )
            let (resolvedFirstPath, resolvedSecondPath) = try await (firstPath, secondPath)

            #expect(requestRecorder.getCount == 1)
            #expect(requestRecorder.rangeHeaders == [expectedRange])
            #expect(try Data(contentsOf: resolvedFirstPath) == full)
            #expect(try Data(contentsOf: resolvedSecondPath) == full)
        }

        @Test("downloadFile concurrent resume produces uncorrupted blob", .mockURLSession)
        func testDownloadFileConcurrentResumeNoCorruption() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let partial = Data("hello ".utf8)
            let remainder = Data("world".utf8)
            let full = Data("hello world".utf8)
            let requestRecorder = RequestRecorder()

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                    if request.httpMethod == "HEAD" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        )!
                        return (response, Data())
                    }
                    let getIndex = requestRecorder.recordGet(
                        rangeHeader: request.value(forHTTPHeaderField: "Range")
                    )
                    if getIndex == 1 {
                        Thread.sleep(forTimeInterval: 0.25)
                    }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 206,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "text/plain",
                            "Content-Length": "\(remainder.count)",
                            "Content-Range": "bytes \(partial.count)-\(full.count - 1)/\(full.count)",
                        ]
                    )!
                    return (response, remainder)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let blobsDir = cache.blobsDirectory(repo: repoID, kind: .model)
            try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
            let incompletePath = blobsDir.appendingPathComponent("etag-123.incomplete")
            try partial.write(to: incompletePath, options: .atomic)

            let resolvedPaths = try await withThrowingTaskGroup(of: URL.self) { group in
                for _ in 0 ..< 4 {
                    group.addTask {
                        try await client.downloadContentsOfFile(
                            at: "test.txt",
                            from: repoID,
                            to: nil,
                            revision: "main"
                        )
                    }
                }
                var paths: [URL] = []
                for try await path in group {
                    paths.append(path)
                }
                return paths
            }

            let blobPath = blobsDir.appendingPathComponent("etag-123")
            #expect(requestRecorder.getCount == 1)
            #expect(FileManager.default.fileExists(atPath: blobPath.path))
            #expect(FileManager.default.fileExists(atPath: incompletePath.path) == false)
            #expect(try Data(contentsOf: blobPath) == full)
            for path in resolvedPaths {
                #expect(try Data(contentsOf: path) == full)
            }
        }

        @Test("downloadFile waiter does not fail while lock is held for long resume", .mockURLSession)
        func testDownloadFileResumeWaiterDoesNotFailOnLongLock() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let partial = Data("hello ".utf8)
            let remainder = Data("world".utf8)
            let full = Data("hello world".utf8)
            let requestRecorder = RequestRecorder()

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/test.txt" {
                    if request.httpMethod == "HEAD" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        )!
                        return (response, Data())
                    }
                    let getIndex = requestRecorder.recordGet(
                        rangeHeader: request.value(forHTTPHeaderField: "Range")
                    )
                    if getIndex == 1 {
                        Thread.sleep(forTimeInterval: 6.5)
                    }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 206,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "text/plain",
                            "Content-Length": "\(remainder.count)",
                            "Content-Range": "bytes \(partial.count)-\(full.count - 1)/\(full.count)",
                        ]
                    )!
                    return (response, remainder)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let repoID: Repo.ID = "user/model"
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let blobsDir = cache.blobsDirectory(repo: repoID, kind: .model)
            try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
            let incompletePath = blobsDir.appendingPathComponent("etag-123.incomplete")
            try partial.write(to: incompletePath, options: .atomic)

            async let firstPath = client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )
            async let secondPath = client.downloadContentsOfFile(
                at: "test.txt",
                from: repoID,
                to: nil,
                revision: "main"
            )
            let (resolvedFirstPath, resolvedSecondPath) = try await (firstPath, secondPath)

            let blobPath = blobsDir.appendingPathComponent("etag-123")
            #expect(requestRecorder.getCount == 1)
            #expect(FileManager.default.fileExists(atPath: blobPath.path))
            #expect(FileManager.default.fileExists(atPath: incompletePath.path) == false)
            #expect(try Data(contentsOf: blobPath) == full)
            #expect(try Data(contentsOf: resolvedFirstPath) == full)
            #expect(try Data(contentsOf: resolvedSecondPath) == full)
        }

        #if !canImport(FoundationNetworking)
            // Disabled on Linux: FoundationNetworking URLProtocol client can crash during finishLoading.
            @Test("downloadSnapshot invokes progressHandler during file download", .mockURLSession)
            func testDownloadSnapshotProgressHandlerCalledDuringDownload() async throws {
                let listResponse = """
                    [
                        {"path": "large.bin", "type": "file", "oid": "abc", "size": 500}
                    ]
                    """
                let fileBody = Data(repeating: 0xAB, count: 500)

                MockURLProtocol.setChunkSize(100)
                await MockURLProtocol.setHandler { request in
                    let path = request.url?.path ?? ""
                    if path.contains("/api/models/user/model/tree/") {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: ["Content-Type": "application/json"]
                        )!
                        return (response, Data(listResponse.utf8))
                    }
                    if path == "/user/model/resolve/main/large.bin" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: ["Content-Type": "application/octet-stream"]
                        )!
                        return (response, fileBody)
                    }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let callCount = ProgressCallCounter()
                let (client, cacheDirectory) = createMockClientWithCache()
                defer { try? FileManager.default.removeItem(at: cacheDirectory) }
                let destination = FileManager.default.temporaryDirectory
                    .appendingPathComponent(UUID().uuidString, isDirectory: true)
                defer { try? FileManager.default.removeItem(at: destination) }

                let result = try await client.downloadSnapshot(
                    of: "user/model",
                    kind: .model,
                    to: destination,
                    revision: "main",
                    matching: [],
                    progressHandler: { _ in callCount.increment() }
                )

                #expect(result == destination)
                #expect(FileManager.default.fileExists(atPath: destination.appendingPathComponent("large.bin").path))
                #if canImport(FoundationNetworking)
                    let minimumExpectedCalls = 2
                #else
                    let minimumExpectedCalls = 3
                #endif
                #expect(
                    callCount.count >= minimumExpectedCalls,
                    "progressHandler should be called at least \(minimumExpectedCalls) times; got \(callCount.count)"
                )
            }
        #endif

        @Test("downloadSnapshot rejects path traversal entries", .mockURLSession)
        func testDownloadSnapshotRejectsPathTraversalEntry() async throws {
            let listResponse = """
                [
                    {"path": "../outside.txt", "type": "file", "oid": "abc", "size": 10}
                ]
                """

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                #expect(path.contains("/api/models/user/model/tree/"))

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/json"]
                )!
                return (response, Data(listResponse.utf8))
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            await #expect(throws: HubCacheError.self) {
                _ = try await client.downloadSnapshot(
                    of: "user/model",
                    kind: .model,
                    revision: "main"
                )
            }
        }

        @Test("downloadSnapshot requires cache or destination", .mockURLSession)
        func testDownloadSnapshotRequiresCacheOrDestination() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 500,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data("network should not be reached".utf8))
            }

            let client = createMockClientWithoutCache()
            await #expect(throws: HubCacheError.self) {
                _ = try await client.downloadSnapshot(
                    of: "user/model",
                    kind: .model,
                    revision: "main",
                    matching: ["*.json"]
                )
            }
        }

        #if !canImport(FoundationNetworking)
            // Disabled on Linux: FoundationNetworking URLProtocol client can crash during finishLoading.
            @Test("downloadSnapshot progress does not regress", .mockURLSession)
            func testDownloadSnapshotProgressDoesNotRegress() async throws {
                let listResponse = """
                    [
                        {"path": "large.bin", "type": "file", "oid": "abc", "size": 500}
                    ]
                    """
                let fileBody = Data(repeating: 0xAB, count: 500)

                MockURLProtocol.setChunkSize(100)
                await MockURLProtocol.setHandler { request in
                    let path = request.url?.path ?? ""
                    if path.contains("/api/models/user/model/tree/") {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: ["Content-Type": "application/json"]
                        )!
                        return (response, Data(listResponse.utf8))
                    }
                    if path == "/user/model/resolve/main/large.bin" {
                        let response = HTTPURLResponse(
                            url: request.url!,
                            statusCode: 200,
                            httpVersion: "HTTP/1.1",
                            headerFields: ["Content-Type": "application/octet-stream"]
                        )!
                        return (response, fileBody)
                    }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let recorder = ProgressValueRecorder()
                let (client, cacheDirectory) = createMockClientWithCache()
                defer { try? FileManager.default.removeItem(at: cacheDirectory) }
                let destination = FileManager.default.temporaryDirectory
                    .appendingPathComponent(UUID().uuidString, isDirectory: true)
                defer { try? FileManager.default.removeItem(at: destination) }

                let result = try await client.downloadSnapshot(
                    of: "user/model",
                    kind: .model,
                    to: destination,
                    revision: "main",
                    matching: [],
                    progressHandler: { progress in
                        recorder.append(progress.fractionCompleted)
                    }
                )

                #expect(result == destination)
                let values = recorder.values
                #expect(values.isEmpty == false)
                for index in 1 ..< values.count {
                    #expect(
                        values[index] >= values[index - 1],
                        "progress fraction should be non-decreasing"
                    )
                }
                #expect(values.last ?? 0.0 >= 1.0 - 0.0001)
            }
        #endif

        @Test("downloadSnapshot parallelizes only LFS entries", .mockURLSession)
        func testDownloadSnapshotParallelizesOnlyLFSEntries() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "small-a.bin", "type": "file", "oid": "a", "size": 8},
                    {"path": "small-b.bin", "type": "file", "oid": "b", "size": 4},
                    {"path": "huge.bin", "type": "file", "oid": "c", "size": 20000000}
                ]
                """
            let recorder = SnapshotRequestRecorder()
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/main") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }

                guard path.hasPrefix("/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/") else {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let filename = String(
                    path.dropFirst("/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/".count)
                )
                if request.httpMethod == "HEAD" {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["ETag": "\"etag-\(filename)\"", "X-Repo-Commit": commit]
                    )!
                    return (response, Data())
                }

                recorder.begin(path: filename)
                defer { recorder.end(path: filename) }
                if filename != "huge.bin" {
                    Thread.sleep(forTimeInterval: 0.2)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/octet-stream"]
                )!
                return (response, Data(repeating: 0x1, count: 16))
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            _ = try await client.downloadSnapshot(of: "user/model", kind: .model, revision: "main")

            let starts = recorder.startedPaths
            #expect(starts.contains("small-a.bin"))
            #expect(starts.contains("small-b.bin"))
            #expect(starts.contains("huge.bin"))
            let hugeStartIndex = starts.firstIndex(of: "huge.bin")!
            #if HUGGINGFACE_ENABLE_XET
                let firstTwo = Set(starts.prefix(2))
                #expect(firstTwo == Set(["small-a.bin", "small-b.bin"]))
                #expect(hugeStartIndex >= 2)
            #endif
        }

        @Test("downloadSnapshot progress is size weighted", .mockURLSession)
        func testDownloadSnapshotProgressIsSizeWeighted() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "large.bin", "type": "file", "oid": "a", "size": 900},
                    {"path": "small.bin", "type": "file", "oid": "b", "size": 100}
                ]
                """
            let progressRecorder = ProgressUnitRecorder()
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/main") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }

                guard path.hasPrefix("/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/") else {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let filename = String(
                    path.dropFirst("/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/".count)
                )
                if request.httpMethod == "HEAD" {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["ETag": "\"etag-\(filename)\"", "X-Repo-Commit": commit]
                    )!
                    return (response, Data())
                }

                let bodySize = filename == "small.bin" ? 100 : 900
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/octet-stream"]
                )!
                return (response, Data(repeating: 0x3, count: bodySize))
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: "main",
                progressHandler: { progress in
                    progressRecorder.record(progress: progress)
                }
            )

            #expect(progressRecorder.totals.contains(1000))
            #expect(progressRecorder.lastTotal == 1000)
            #expect(progressRecorder.lastCompleted == 1000)
        }

        /// Serves two files, holding the first response long enough that the
        /// 100 ms sampler is guaranteed to publish at least one mid-flight
        /// emission before the terminal one.
        private func perFileProgressHandler(
            commit: String,
            holdFirstRequestFor delay: TimeInterval,
            includeDirectory: Bool = false
        ) -> @Sendable (URLRequest) throws -> (HTTPURLResponse, Data) {
            let directoryEntry = includeDirectory ? #"{"path": "sub", "type": "directory", "oid": "c"},"# : ""
            let listResponse = """
                [
                    \(directoryEntry)
                    {"path": "large.bin", "type": "file", "oid": "a", "size": 900},
                    {"path": "small.bin", "type": "file", "oid": "b", "size": 100}
                ]
                """
            let held = NSLock()
            nonisolated(unsafe) var alreadyHeld = false
            return { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }

                guard path.hasPrefix("/user/model/resolve/") else {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }

                let filename = String(path.split(separator: "/").dropFirst(4).joined(separator: "/"))
                if request.httpMethod == "HEAD" {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["ETag": "\"etag-\(filename)\"", "X-Repo-Commit": commit]
                    )!
                    return (response, Data())
                }

                if delay > 0 {
                    held.lock()
                    let shouldHold = !alreadyHeld
                    alreadyHeld = true
                    held.unlock()
                    if shouldHold { Thread.sleep(forTimeInterval: delay) }
                }

                let bodySize = filename == "small.bin" ? 100 : 900
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/octet-stream"]
                )!
                return (response, Data(repeating: 0x3, count: bodySize))
            }
        }

        @Test("downloadSnapshot reports per-file progress", .mockURLSession)
        func testDownloadSnapshotReportsPerFileProgress() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler(
                perFileProgressHandler(commit: commit, holdFirstRequestFor: 0.25, includeDirectory: true)
            )

            let recorder = PerFileProgressRecorder()
            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: "main",
                fileProgressHandler: { files in
                    recorder.record(files: files)
                }
            )

            let emissions = recorder.emissions
            // The sampler must contribute: a terminal emission alone cannot
            // produce more than one.
            #expect(emissions.count >= 2)

            let mid = try #require(emissions.first)
            #expect(mid.count == 2)
            #expect(mid.contains { $0.fractionCompleted < 1.0 })

            let last = try #require(emissions.last)
            #expect(last.count == 2)
            #expect(last.allSatisfy { $0.fractionCompleted == 1.0 })
            // Sizes come from the tree listing, so they are stable across every
            // emission rather than tracking transferred bytes.
            #expect(last.first { $0.path == "large.bin" }?.sizeBytes == 900)
            #expect(last.first { $0.path == "small.bin" }?.sizeBytes == 100)
            #expect(mid.first { $0.path == "large.bin" }?.sizeBytes == 900)
        }

        @Test("downloadSnapshot reports per-file progress from cache", .mockURLSession)
        func testDownloadSnapshotReportsPerFileProgressFromCache() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler(
                perFileProgressHandler(commit: commit, holdFirstRequestFor: 0)
            )

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            // Seed the cache under the commit hash itself. Snapshot metadata is
            // only written when the revision IS a commit hash, and the fast path
            // refuses to look without it, so a "main" seed is never reused.
            _ = try await client.downloadSnapshot(of: "user/model", kind: .model, revision: commit)

            // Second call is served entirely from cache: nothing downloads, so
            // the sampler never runs and the caller would otherwise see no rows
            // at all while the aggregate handler reports 100%.
            let recorder = PerFileProgressRecorder()
            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit,
                fileProgressHandler: { files in
                    recorder.record(files: files)
                }
            )

            let emissions = recorder.emissions
            #expect(emissions.count == 1)
            let rows = try #require(emissions.first)
            #expect(Set(rows.map(\.path)) == ["large.bin", "small.bin"])
            #expect(rows.allSatisfy { $0.fractionCompleted == 1.0 })
            #expect(rows.first { $0.path == "large.bin" }?.sizeBytes == 900)
            #expect(rows.first { $0.path == "small.bin" }?.sizeBytes == 100)
        }

        @Test(
            "downloadSnapshot per-file progress from cache ignores pre-existing destination files",
            .mockURLSession
        )
        func testDownloadSnapshotReportsPerFileProgressFromCacheIgnoresPreexistingDestinationFiles() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler(
                perFileProgressHandler(commit: commit, holdFirstRequestFor: 0)
            )

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            // Seed the cache under the commit hash so the fast path applies.
            _ = try await client.downloadSnapshot(of: "user/model", kind: .model, revision: commit)

            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-preexisting-dest-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }
            try FileManager.default.createDirectory(at: destination, withIntermediateDirectories: true)
            let unrelatedFile = destination.appendingPathComponent("leftover.txt")
            try Data("leftover".utf8).write(to: unrelatedFile)

            let recorder = PerFileProgressRecorder()
            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                to: destination,
                revision: commit,
                fileProgressHandler: { files in
                    recorder.record(files: files)
                }
            )

            let emissions = recorder.emissions
            #expect(emissions.count == 1)
            let rows = try #require(emissions.first)
            #expect(Set(rows.map(\.path)) == ["large.bin", "small.bin"])
            #expect(FileManager.default.fileExists(atPath: unrelatedFile.path))
        }

        @Test(
            "downloadSnapshot per-file progress never shows all-complete when the final copy throws",
            .mockURLSession
        )
        func testDownloadSnapshotPerFileProgressExcludesTerminalStateWhenCopyThrows() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler(
                perFileProgressHandler(commit: commit, holdFirstRequestFor: 0.25)
            )

            let recorder = PerFileProgressRecorder()
            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            // A destination that already exists as a regular file makes the
            // final `copySnapshotToLocalDirectoryIfNeeded` throw.
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-file-\(UUID().uuidString)")
            defer { try? FileManager.default.removeItem(at: destination) }
            try Data("not a directory".utf8).write(to: destination)

            await #expect(throws: (any Error).self) {
                _ = try await client.downloadSnapshot(
                    of: "user/model",
                    kind: .model,
                    to: destination,
                    revision: commit,
                    fileProgressHandler: { files in
                        recorder.record(files: files)
                    }
                )
            }

            let emissions = recorder.emissions
            #expect(
                emissions.allSatisfy { rows in
                    rows.isEmpty || rows.contains { $0.fractionCompleted < 1.0 }
                }
            )
        }

        @Test(
            "downloadSnapshot per-file progress from cache filters nested paths by glob",
            .mockURLSession
        )
        func testDownloadSnapshotReportsPerFileProgressFromCacheFiltersNestedGlob() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "top.bin", "type": "file", "oid": "a", "size": 10},
                    {"path": "sub/nested.bin", "type": "file", "oid": "b", "size": 20}
                ]
                """
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                guard path.hasPrefix("/user/model/resolve/") else {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }
                let filename = String(path.split(separator: "/").dropFirst(4).joined(separator: "/"))
                if request.httpMethod == "HEAD" {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "ETag": "\"etag-\(filename.replacingOccurrences(of: "/", with: "-"))\"",
                            "X-Repo-Commit": commit,
                        ]
                    )!
                    return (response, Data())
                }
                let bodySize = filename == "top.bin" ? 10 : 20
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/octet-stream"]
                )!
                return (response, Data(repeating: 0x1, count: bodySize))
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            // Seed the cache under the commit hash with both a top-level and a
            // nested file.
            _ = try await client.downloadSnapshot(of: "user/model", kind: .model, revision: commit)

            let recorder = PerFileProgressRecorder()
            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit,
                matching: ["sub/*"],
                fileProgressHandler: { files in
                    recorder.record(files: files)
                }
            )

            let emissions = recorder.emissions
            #expect(emissions.count == 1)
            let rows = try #require(emissions.first)
            #expect(Set(rows.map(\.path)) == ["sub/nested.bin"])
            #expect(rows.allSatisfy { $0.fractionCompleted == 1.0 })
            #expect(rows.first?.sizeBytes == 20)
        }

        @Test("downloadSnapshot returns the uncached destination", .mockURLSession, arguments: [true, false])
        @MainActor
        func testDownloadSnapshotWithoutCache(matchesFile: Bool) async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler(perFileProgressHandler(commit: commit, holdFirstRequestFor: 0))
            let client = createMockClientWithoutCache()
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }

            var fractionCompleted: Double?
            var finalRows: [SnapshotFileProgress]?
            let result = try await client.downloadSnapshot(
                of: "user/model",
                to: destination,
                revision: commit,
                matching: [matchesFile ? "small.bin" : "*.txt"],
                progressHandler: { fractionCompleted = $0.fractionCompleted },
                fileProgressHandler: { finalRows = $0 }
            )

            #expect(result == destination)
            let files = try FileManager.default.contentsOfDirectory(atPath: destination.path)
            #expect(files == (matchesFile ? ["small.bin"] : []))
            #expect(fractionCompleted == 1)
            let rows = try #require(finalRows)
            #expect(rows.map(\.path) == files)
            if matchesFile {
                let contents = try Data(contentsOf: result.appendingPathComponent("small.bin"))
                #expect(contents == Data(repeating: 3, count: 100))
                #expect(rows.first?.fractionCompleted == 1)
            }
        }

        @Test("downloadSnapshot copies to destination when provided", .mockURLSession)
        func testDownloadSnapshotCopiesToDestinationWhenProvided() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "config.json", "type": "file", "oid": "abc", "size": 12}
                ]
                """
            let fileBody = Data("{\"ok\":true}".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/\(commit)") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path == "/user/model/resolve/\(commit)/config.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            [
                                "ETag": "\"etag-123\"",
                                "X-Repo-Commit": commit,
                            ]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }

            let result = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                to: destination,
                revision: commit
            )

            #expect(result == destination)
            #expect(FileManager.default.fileExists(atPath: destination.appendingPathComponent("config.json").path))
        }

        @Test("downloadSnapshot downloads files from every tree page", .mockURLSession)
        func testDownloadSnapshotFollowsTreePages() async throws {
            await MockURLProtocol.setHandler { request in
                let url = request.url!
                if url.path == "/api/models/user/model/tree/main" {
                    let cursor = URLComponents(url: url, resolvingAgainstBaseURL: true)?
                        .queryItems?.first { $0.name == "cursor" }?.value
                    var headers = ["Content-Type": "application/json"]
                    let body: String
                    if cursor == nil {
                        body = #"[{"path": "a.json", "type": "file", "oid": "a", "size": 2}]"#
                        headers["Link"] =
                            "<https://huggingface.co/api/models/user/model/tree/main?recursive=true&cursor=two>; rel=\"next\""
                    } else {
                        body = #"[{"path": "b.json", "type": "file", "oid": "b", "size": 2}]"#
                    }
                    let response = HTTPURLResponse(
                        url: url,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, Data(body.utf8))
                }
                if url.path == "/user/model/resolve/main/a.json" || url.path == "/user/model/resolve/main/b.json" {
                    let response = HTTPURLResponse(
                        url: url,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data("{}".utf8))
                }
                let response = HTTPURLResponse(
                    url: url,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let client = createMockClientWithoutCache()
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }

            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                to: destination,
                revision: "main",
                matching: ["*.json"]
            )

            #expect(FileManager.default.fileExists(atPath: destination.appendingPathComponent("a.json").path))
            #expect(FileManager.default.fileExists(atPath: destination.appendingPathComponent("b.json").path))
        }

        @Test("downloadSnapshot throws when a later tree page fails", .mockURLSession)
        func testDownloadSnapshotThrowsOnLaterTreePageFailure() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler { request in
                let url = request.url!
                if url.path == "/api/models/user/model/tree/main" {
                    let response = HTTPURLResponse(
                        url: url,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    let body = #"[{"path": "a.json", "type": "file", "oid": "a", "size": 2}]"#
                    return (response, Data(body.utf8))
                }
                if url.path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/a.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"etag-a\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: url,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : Data("{}".utf8))
                }
                let response = HTTPURLResponse(
                    url: url,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            // Cache a snapshot that holds only a.json.
            _ = try await client.downloadSnapshot(of: "user/model", kind: .model, revision: "main")

            await MockURLProtocol.setHandler { request in
                let url = request.url!
                guard url.path == "/api/models/user/model/tree/main" else {
                    let response = HTTPURLResponse(
                        url: url,
                        statusCode: 404,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data())
                }
                let cursor = URLComponents(url: url, resolvingAgainstBaseURL: true)?
                    .queryItems?.first { $0.name == "cursor" }?.value
                if cursor == nil {
                    let body = """
                        [
                            {"path": "a.json", "type": "file", "oid": "a", "size": 2},
                            {"path": "b.json", "type": "file", "oid": "b", "size": 2}
                        ]
                        """
                    let response = HTTPURLResponse(
                        url: url,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: [
                            "Content-Type": "application/json",
                            "Link":
                                "<https://huggingface.co/api/models/user/model/tree/main?recursive=true&cursor=two>; rel=\"next\"",
                        ]
                    )!
                    return (response, Data(body.utf8))
                }
                let response = HTTPURLResponse(
                    url: url,
                    statusCode: 503,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            await #expect {
                try await client.downloadSnapshot(of: "user/model", kind: .model, revision: "main")
            } throws: { error in
                (error as? HTTPClientError)?.statusCode == 503
            }
        }

        @Test("downloadSnapshot reports an empty tree body as a response error", .mockURLSession)
        func testDownloadSnapshotEmptyTreeBodyIsResponseError() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: request.url?.path == "/api/models/user/model/tree/main" ? 200 : 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/json"]
                )!
                return (response, Data())
            }

            let client = createMockClientWithoutCache()
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }

            await #expect {
                try await client.downloadSnapshot(
                    of: "user/model",
                    kind: .model,
                    to: destination,
                    revision: "main"
                )
            } throws: { error in
                let error = error as? HTTPClientError
                return error?.code == .responseError && error?.statusCode == 200
            }
        }

        @Test("downloadSnapshot accepts an empty tree listing", .mockURLSession)
        func testDownloadSnapshotEmptyTreeListing() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: request.url?.path == "/api/models/user/model/tree/main" ? 200 : 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: ["Content-Type": "application/json"]
                )!
                return (response, Data("[]".utf8))
            }

            let client = createMockClientWithoutCache()
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-destination-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }

            let result = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                to: destination,
                revision: "main"
            )
            #expect(result == destination)
        }

        @Test("downloadSnapshot can return cache path instead of copying", .mockURLSession)
        func testDownloadSnapshotReturnsCachePathWhenRequested() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "config.json", "type": "file", "oid": "abc", "size": 12}
                ]
                """
            let fileBody = Data("{\"ok\":true}".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/\(commit)") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path == "/user/model/resolve/\(commit)/config.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"etag-123\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let result = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit
            )
            let expectedSnapshotPath = cache.snapshotsDirectory(repo: "user/model", kind: .model)
                .appendingPathComponent(commit)
            #expect(result == expectedSnapshotPath)
            #expect(FileManager.default.fileExists(atPath: result.appendingPathComponent("config.json").path))
        }

        @Test("downloadSnapshot localFilesOnly uses cache without network", .mockURLSession)
        func testDownloadSnapshotLocalFilesOnlyUsesCache() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "config.json", "type": "file", "oid": "abc", "size": 12}
                ]
                """
            let fileBody = Data("{\"ok\":true}".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/main") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/config.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"etag-123\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: "main"
            )

            await MockURLProtocol.setHandler { _ in
                throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
            }
            let recorder = PerFileProgressRecorder()
            let result = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: "main",
                localFilesOnly: true,
                fileProgressHandler: { files in
                    recorder.record(files: files)
                }
            )
            #expect(FileManager.default.fileExists(atPath: result.appendingPathComponent("config.json").path))

            let emissions = recorder.emissions
            #expect(emissions.count == 1)
            let rows = try #require(emissions.first)
            #expect(Set(rows.map(\.path)) == ["config.json"])
            #expect(rows.allSatisfy { $0.fractionCompleted == 1.0 })
        }

        @Test("downloadSnapshot shared blob creates both snapshot entries", .mockURLSession)
        func testDownloadSnapshotSharedBlobCreatesBothSnapshotEntries() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "prompts/conversational_a.txt", "type": "file", "oid": "a1", "size": 3},
                    {"path": "prompts/conversational_b.txt", "type": "file", "oid": "b1", "size": 3}
                ]
                """
            // Shared blob/ETag means both repo paths resolve to identical bytes.
            let sharedBody = Data("one".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/main") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path
                    == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/prompts/conversational_a.txt"
                {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"shared-etag\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "text/plain"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : sharedBody)
                }
                if path
                    == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/prompts/conversational_b.txt"
                {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            // Intentionally omit X-Repo-Commit to exercise fallback commit resolution.
                            ["ETag": "\"shared-etag\""]
                        } else {
                            ["Content-Type": "text/plain"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : sharedBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let cache = HubCache(cacheDirectory: cacheDirectory)
            let destination = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-shared-blob-\(UUID().uuidString)", isDirectory: true)
            defer { try? FileManager.default.removeItem(at: destination) }

            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                to: destination,
                revision: "main",
                matching: ["prompts/*.txt"],
                maxConcurrentDownloads: 1
            )

            let outputA = destination.appendingPathComponent("prompts/conversational_a.txt")
            let outputB = destination.appendingPathComponent("prompts/conversational_b.txt")
            let nestedA = outputA.appendingPathComponent("prompts/conversational_a.txt")
            let nestedB = outputB.appendingPathComponent("prompts/conversational_b.txt")
            let snapshotRoot = cache.snapshotsDirectory(repo: "user/model", kind: .model)
                .appendingPathComponent(commit)
            let snapshotA = snapshotRoot.appendingPathComponent("prompts/conversational_a.txt")
            let snapshotB = snapshotRoot.appendingPathComponent("prompts/conversational_b.txt")

            #expect(FileManager.default.fileExists(atPath: outputA.path))
            #expect(FileManager.default.fileExists(atPath: outputB.path))
            #expect(FileManager.default.fileExists(atPath: nestedA.path) == false)
            #expect(FileManager.default.fileExists(atPath: nestedB.path) == false)
            #expect(FileManager.default.fileExists(atPath: snapshotA.path))
            #expect(FileManager.default.fileExists(atPath: snapshotB.path))
            #expect(try Data(contentsOf: outputA) == sharedBody)
            #expect(try Data(contentsOf: outputB) == sharedBody)
        }

        @Test("downloadSnapshot falls back to cache when tree request fails", .mockURLSession)
        func testDownloadSnapshotFallsBackToCacheOnTreeFailure() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "config.json", "type": "file", "oid": "abc", "size": 12}
                ]
                """
            let fileBody = Data("{\"ok\":true}".utf8)
            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/main") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path == "/user/model/resolve/\(request.httpMethod == "HEAD" ? "main" : commit)/config.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"etag-123\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: "main"
            )

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/main") {
                    throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }
            let recorder = PerFileProgressRecorder()
            let result = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: "main",
                fileProgressHandler: { files in
                    recorder.record(files: files)
                }
            )
            #expect(FileManager.default.fileExists(atPath: result.appendingPathComponent("config.json").path))

            let emissions = recorder.emissions
            #expect(emissions.count == 1)
            let rows = try #require(emissions.first)
            #expect(Set(rows.map(\.path)) == ["config.json"])
            #expect(rows.allSatisfy { $0.fractionCompleted == 1.0 })
            // Reached via a "main" revision, which never gets snapshot
            // metadata saved (only a resolved commit hash does), so there is
            // no declared size to report here.
            #expect(rows.first?.sizeBytes == nil)
        }

        @Test("downloadSnapshot commit fast path skips API when metadata complete", .mockURLSession)
        func testDownloadSnapshotCommitFastPathSkipsAPI() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "config.json", "type": "file", "oid": "abc", "size": 12}
                ]
                """
            let fileBody = Data("{\"ok\":true}".utf8)
            let treeCalls = ProgressCallCounter()

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/") {
                    treeCalls.increment()
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path == "/user/model/resolve/\(commit)/config.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"etag-123\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit,
                matching: ["config.json"]
            )
            #expect(treeCalls.count == 1)

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/") {
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 500,
                        httpVersion: "HTTP/1.1",
                        headerFields: [:]
                    )!
                    return (response, Data("unexpected tree call".utf8))
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let second = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit,
                matching: ["config.json"]
            )
            #expect(FileManager.default.fileExists(atPath: second.appendingPathComponent("config.json").path))
        }

        @Test("downloadSnapshot commit fast path falls through when metadata missing", .mockURLSession)
        func testDownloadSnapshotCommitFastPathFallsThroughWithoutMetadata() async throws {
            let commit = "1234567890123456789012345678901234567890"
            let listResponse = """
                [
                    {"path": "config.json", "type": "file", "oid": "abc", "size": 12}
                ]
                """
            let fileBody = Data("{\"ok\":true}".utf8)
            let treeCalls = ProgressCallCounter()

            await MockURLProtocol.setHandler { request in
                let path = request.url?.path ?? ""
                if path.contains("/api/models/user/model/tree/") {
                    treeCalls.increment()
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "application/json"]
                    )!
                    return (response, Data(listResponse.utf8))
                }
                if path == "/user/model/resolve/\(commit)/config.json" {
                    let headers: [String: String] =
                        if request.httpMethod == "HEAD" {
                            ["ETag": "\"etag-123\"", "X-Repo-Commit": commit]
                        } else {
                            ["Content-Type": "application/json"]
                        }
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: headers
                    )!
                    return (response, request.httpMethod == "HEAD" ? Data() : fileBody)
                }
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 404,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!
                return (response, Data())
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit,
                matching: ["config.json"]
            )
            #expect(treeCalls.count == 1)

            let metadataFile = HubCache(cacheDirectory: cacheDirectory)
                .metadataDirectory(repo: "user/model", kind: .model)
                .appendingPathComponent("\(commit).json")
            try? FileManager.default.removeItem(at: metadataFile)

            _ = try await client.downloadSnapshot(
                of: "user/model",
                kind: .model,
                revision: commit,
                matching: ["config.json"]
            )
            #expect(treeCalls.count == 2)
        }

        // MARK: - Delete Tests

        @Test("Delete single file", .mockURLSession)
        func testDeleteFile() async throws {
            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == "/api/models/user/model/commit/main")
                #expect(request.httpMethod == "POST")
                #expect(
                    request.value(forHTTPHeaderField: "Content-Type") == "application/json"
                )

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data("true".utf8))
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"
            try await client.deleteFile(at: "test.txt", from: repoID, message: "Delete test file")
        }

        @Test("Delete multiple files", .mockURLSession)
        func testDeleteBatch() async throws {
            await MockURLProtocol.setHandler { request in
                #expect(request.url?.path == "/api/datasets/org/dataset/commit/dev")

                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data("true".utf8))
            }

            let client = createMockClient()
            let repoID: Repo.ID = "org/dataset"
            try await client.deleteFiles(
                at: ["file1.txt", "file2.txt", "dir/file3.txt"],
                from: repoID,
                kind: .dataset,
                branch: "dev",
                message: "Delete old files"
            )
        }

        // MARK: - FileBatch Tests

        @Test("FileBatch dictionary literal initialization")
        func testFileBatchDictionaryLiteral() {
            let batch: FileBatch = [
                "README.md": .path("/tmp/readme.md"),
                "config.json": .path("/tmp/config.json"),
            ]

            let items = Array(batch)
            #expect(items.count == 2)
            #expect(items.contains { $0.key == "README.md" && $0.value.url.path == "/tmp/readme.md" })
            #expect(items.contains { $0.key == "config.json" && $0.value.url.path == "/tmp/config.json" })
        }

        @Test("FileBatch add and remove")
        func testFileBatchMutations() {
            var batch = FileBatch()
            #expect(batch.count == 0)

            batch["file1.txt"] = .path("/tmp/file1.txt")
            #expect(batch.count == 1)

            batch["file2.txt"] = .path("/tmp/file2.txt")
            #expect(batch.count == 2)

            batch["file1.txt"] = nil
            #expect(batch.count == 1)
            #expect(batch["file2.txt"]?.url.path == "/tmp/file2.txt")
        }

        // MARK: - Error Handling Tests

        // MARK: - Temporary File Cleanup Tests

        /// Returns the URLSession download temp files currently in the temporary directory.
        func downloadTempFiles() -> Set<String> {
            let contents =
                (try? FileManager.default.contentsOfDirectory(atPath: FileManager.default.temporaryDirectory.path))
                ?? []
            return Set(contents.filter { $0.hasPrefix("CFNetworkDownload_") || $0.hasPrefix("hf-download-") })
        }

        /// Waits briefly for any download temp files created since `before` to be removed.
        func newDownloadTempFiles(since before: Set<String>) async -> Set<String> {
            for _ in 0 ..< 20 {
                let new = downloadTempFiles().subtracting(before)
                if new.isEmpty { return new }
                try? await Task.sleep(nanoseconds: 100_000_000)
            }
            return downloadTempFiles().subtracting(before)
        }

        #if !canImport(FoundationNetworking)
            @Test("Download temp file has a recognizable name", .mockURLSession)
            func testDownloadTempFileHasRecognizableName() async throws {
                await MockURLProtocol.setHandler { request in
                    let response = HTTPURLResponse(
                        url: request.url!,
                        statusCode: 200,
                        httpVersion: "HTTP/1.1",
                        headerFields: ["Content-Type": "text/plain"]
                    )!
                    return (response, Data("content".utf8))
                }

                let configuration = URLSessionConfiguration.ephemeral
                configuration.protocolClasses = [MockURLProtocol.self]
                let session = URLSession(configuration: configuration)
                let request = URLRequest(url: URL(string: "https://huggingface.co/user/model/resolve/main/test.txt")!)

                let (tempURL, _) = try await session.hfAsyncDownload(for: request)
                defer { try? FileManager.default.removeItem(at: tempURL) }

                #expect(tempURL.lastPathComponent.hasPrefix("hf-download-"))
                #expect(tempURL.pathExtension == "tmp")
                #expect(tempURL.deletingLastPathComponent().path == FileManager.default.temporaryDirectory.path)
            }
        #endif

        @Test("downloadFile removes the download temp file after caching (ETag flow)", .mockURLSession)
        func testDownloadFileRemovesTempFileAfterCachingWithETag() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler { request in
                let headers = [
                    "ETag": "\"etag-123\"",
                    "X-Repo-Commit": commit,
                    "Content-Type": "text/plain",
                ]
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: headers
                )!
                return (response, request.httpMethod == "HEAD" ? Data() : Data("content".utf8))
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            let before = downloadTempFiles()
            _ = try await client.downloadFile(at: "test.txt", from: "user/model", revision: "main")

            let leaked = await newDownloadTempFiles(since: before)
            #expect(leaked.isEmpty, "Leaked download temp files: \(leaked)")
        }

        @Test("downloadFile removes the download temp file after caching (fallback flow)", .mockURLSession)
        func testDownloadFileRemovesTempFileAfterCachingWithoutPreflightMetadata() async throws {
            let commit = "1234567890123456789012345678901234567890"
            await MockURLProtocol.setHandler { request in
                // HEAD carries no cache metadata, so the generic fallback path is used;
                // the GET response carries it, so the file is still stored in the cache.
                let headers: [String: String] =
                    request.httpMethod == "HEAD"
                    ? ["Content-Type": "text/plain"]
                    : ["ETag": "\"etag-123\"", "X-Repo-Commit": commit, "Content-Type": "text/plain"]
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 200,
                    httpVersion: "HTTP/1.1",
                    headerFields: headers
                )!
                return (response, request.httpMethod == "HEAD" ? Data() : Data("content".utf8))
            }

            let (client, cacheDirectory) = createMockClientWithCache()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }

            let before = downloadTempFiles()
            _ = try await client.downloadFile(at: "test.txt", from: "user/model", revision: "main")

            let leaked = await newDownloadTempFiles(since: before)
            #expect(leaked.isEmpty, "Leaked download temp files: \(leaked)")
        }

        @Test("Handle network error", .mockURLSession)
        func testNetworkError() async throws {
            await MockURLProtocol.setHandler { request in
                throw NSError(
                    domain: NSURLErrorDomain,
                    code: NSURLErrorNotConnectedToInternet
                )
            }

            let client = createMockClient()
            let repoID: Repo.ID = "user/model"

            await #expect(throws: Error.self) {
                _ = try await client.downloadContentsOfFile(at: "test.txt", from: repoID)
            }
        }

        @Test("Handle unauthorized access", .mockURLSession)
        func testUnauthorized() async throws {
            await MockURLProtocol.setHandler { request in
                let response = HTTPURLResponse(
                    url: request.url!,
                    statusCode: 401,
                    httpVersion: "HTTP/1.1",
                    headerFields: [:]
                )!

                return (response, Data("{\"error\": \"Unauthorized\"}".utf8))
            }

            let client = createMockClient(bearerToken: nil)
            let repoID: Repo.ID = "user/private-model"

            await #expect(throws: HTTPClientError.self) {
                _ = try await client.downloadContentsOfFile(at: "test.txt", from: repoID)
            }
        }
    }

#endif  // swift(>=6.1)
