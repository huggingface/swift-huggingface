import Foundation

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif
import Testing

@testable import HuggingFace

#if swift(>=6.1) && !os(Linux)
    /// Two Hub endpoints that serve the same repository, commit, and ETags.
    struct EndpointPair: Sendable, CustomTestStringConvertible {
        let first: URL
        let second: URL
        let testDescription: String

        init(_ first: String, _ second: String, differ testDescription: String) {
            self.first = URL(string: first)!
            self.second = URL(string: second)!
            self.testDescription = testDescription
        }

        static let all: [EndpointPair] = [
            .init("https://huggingface.co", "https://mirror.example.com", differ: "default and custom"),
            .init("https://hub-a.example.com", "https://hub-b.example.com", differ: "host"),
            .init("https://hub.example.com:8443", "https://hub.example.com:9443", differ: "port"),
            .init("https://hub.example.com/a", "https://hub.example.com/b", differ: "base path"),
        ]
    }

    final class EndpointRequestLog: @unchecked Sendable {
        private let lock = NSLock()
        private var _urls: [URL] = []

        func record(_ url: URL) {
            lock.lock()
            _urls.append(url)
            lock.unlock()
        }

        var urls: [URL] {
            lock.lock()
            defer { lock.unlock() }
            return _urls
        }
    }

    @Suite("HubCache Endpoint Tests", .serialized)
    struct HubCacheEndpointTests {
        static let commit = "1234567890123456789012345678901234567890"

        /// Returns the body that the endpoint for `url` serves for `config.json`.
        ///
        /// The body names the endpoint, so a test can see which endpoint a cached file came from.
        static func body(for url: URL, prefix: String) -> Data {
            let port = url.port.map { ":\($0)" } ?? ""
            return Data("{\"endpoint\":\"\(url.host ?? "")\(port)\(prefix)\"}".utf8)
        }

        /// Serves `user/model` with one file, `config.json`, from every endpoint.
        ///
        /// All endpoints report the same commit and ETag, so only the cache layout keeps their files apart.
        static func serveModel(log: EndpointRequestLog? = nil) async {
            await MockURLProtocol.setHandler { request in
                let url = request.url!
                log?.record(url)
                let path = url.path
                let ok = { (headers: [String: String], body: Data) in
                    (
                        HTTPURLResponse(url: url, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: headers)!,
                        body
                    )
                }
                if let range = path.range(of: "/api/models/user/model/tree/") {
                    let prefix = String(path[..<range.lowerBound])
                    let size = body(for: url, prefix: prefix).count
                    let listing = #"[{"path":"config.json","type":"file","oid":"abc","size":\#(size)}]"#
                    return ok(["Content-Type": "application/json"], Data(listing.utf8))
                }
                if let range = path.range(of: "/user/model/resolve/"), path.hasSuffix("/config.json") {
                    let prefix = String(path[..<range.lowerBound])
                    if request.httpMethod == "HEAD" {
                        return ok(["ETag": "\"etag-shared\"", "X-Repo-Commit": commit], Data())
                    }
                    return ok(["Content-Type": "application/json"], body(for: url, prefix: prefix))
                }
                return (
                    HTTPURLResponse(url: url, statusCode: 404, httpVersion: "HTTP/1.1", headerFields: [:])!,
                    Data()
                )
            }
        }

        static func goOffline() async {
            await MockURLProtocol.setHandler { _ in
                throw NSError(domain: NSURLErrorDomain, code: NSURLErrorNotConnectedToInternet)
            }
        }

        static func client(host: URL, cacheDirectory: URL) -> HubClient {
            let configuration = URLSessionConfiguration.ephemeral
            configuration.protocolClasses = [MockURLProtocol.self]
            return HubClient(
                session: URLSession(configuration: configuration),
                host: host,
                cache: HubCache(cacheDirectory: cacheDirectory)
            )
        }

        static func expectedBody(for host: URL) -> Data {
            body(for: host, prefix: host.path)
        }

        static func temporaryDirectory() -> URL {
            FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-endpoint-cache-\(UUID().uuidString)", isDirectory: true)
        }

        // MARK: - Fresh Writes and Offline Reads

        @Test("Files from different endpoints don't collide", .mockURLSession, arguments: EndpointPair.all)
        func filesDoNotCollide(pair: EndpointPair) async throws {
            let cacheDirectory = Self.temporaryDirectory()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let first = Self.client(host: pair.first, cacheDirectory: cacheDirectory)
            let second = Self.client(host: pair.second, cacheDirectory: cacheDirectory)

            await Self.serveModel()
            let firstFile = try await first.downloadFile(at: "config.json", from: "user/model")
            let secondFile = try await second.downloadFile(at: "config.json", from: "user/model")
            #expect(try Data(contentsOf: firstFile) == Self.expectedBody(for: pair.first))
            #expect(try Data(contentsOf: secondFile) == Self.expectedBody(for: pair.second))

            await Self.goOffline()
            for (client, host) in [(first, pair.first), (second, pair.second)] {
                let file = try await client.downloadFile(at: "config.json", from: "user/model", localFilesOnly: true)
                #expect(try Data(contentsOf: file) == Self.expectedBody(for: host))
            }
        }

        @Test("Snapshots from different endpoints don't collide", .mockURLSession, arguments: EndpointPair.all)
        func snapshotsDoNotCollide(pair: EndpointPair) async throws {
            let cacheDirectory = Self.temporaryDirectory()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let first = Self.client(host: pair.first, cacheDirectory: cacheDirectory)
            let second = Self.client(host: pair.second, cacheDirectory: cacheDirectory)

            await Self.serveModel()
            let firstSnapshot = try await first.downloadSnapshot(of: "user/model")
            let secondSnapshot = try await second.downloadSnapshot(of: "user/model")
            #expect(firstSnapshot != secondSnapshot)
            #expect(
                try Data(contentsOf: secondSnapshot.appendingPathComponent("config.json"))
                    == Self.expectedBody(for: pair.second)
            )

            await Self.goOffline()
            for (client, host) in [(first, pair.first), (second, pair.second)] {
                let snapshot = try await client.downloadSnapshot(of: "user/model", localFilesOnly: true)
                #expect(
                    try Data(contentsOf: snapshot.appendingPathComponent("config.json"))
                        == Self.expectedBody(for: host)
                )
            }
        }

        // MARK: - Legacy Entries

        /// Stores `config.json` in the shared layout, as a cache without endpoint scoping did.
        static func storeLegacyEntry(in cacheDirectory: URL) async throws -> Data {
            let body = Data("{\"endpoint\":\"legacy\"}".utf8)
            try await HubCache(cacheDirectory: cacheDirectory).storeData(
                body,
                repo: "user/model",
                kind: .model,
                revision: commit,
                filename: "config.json",
                etag: "etag-shared",
                ref: "main"
            )
            return body
        }

        @Test("The default endpoint reads legacy entries offline", .mockURLSession)
        func defaultEndpointReadsLegacyEntries() async throws {
            let cacheDirectory = Self.temporaryDirectory()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let legacyBody = try await Self.storeLegacyEntry(in: cacheDirectory)
            let client = Self.client(host: HubClient.defaultHost, cacheDirectory: cacheDirectory)

            await Self.goOffline()
            let file = try await client.downloadFile(at: "config.json", from: "user/model", localFilesOnly: true)
            #expect(try Data(contentsOf: file) == legacyBody)
            let snapshot = try await client.downloadSnapshot(of: "user/model", localFilesOnly: true)
            #expect(try Data(contentsOf: snapshot.appendingPathComponent("config.json")) == legacyBody)
        }

        @Test("A custom endpoint ignores legacy entries offline", .mockURLSession)
        func customEndpointIgnoresLegacyEntriesOffline() async throws {
            let cacheDirectory = Self.temporaryDirectory()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            _ = try await Self.storeLegacyEntry(in: cacheDirectory)
            let client = Self.client(host: URL(string: "https://mirror.example.com")!, cacheDirectory: cacheDirectory)

            await Self.goOffline()
            await #expect(throws: (any Error).self) {
                _ = try await client.downloadFile(at: "config.json", from: "user/model", localFilesOnly: true)
            }
            await #expect(throws: (any Error).self) {
                _ = try await client.downloadSnapshot(of: "user/model", localFilesOnly: true)
            }
        }

        @Test("A custom endpoint downloads again instead of reading legacy entries", .mockURLSession)
        func customEndpointDownloadsAgain() async throws {
            let cacheDirectory = Self.temporaryDirectory()
            defer { try? FileManager.default.removeItem(at: cacheDirectory) }
            let legacyBody = try await Self.storeLegacyEntry(in: cacheDirectory)
            let host = URL(string: "https://mirror.example.com")!
            let client = Self.client(host: host, cacheDirectory: cacheDirectory)
            let log = EndpointRequestLog()

            await Self.serveModel(log: log)
            let file = try await client.downloadFile(at: "config.json", from: "user/model")
            #expect(try Data(contentsOf: file) == Self.expectedBody(for: host))
            #expect(log.urls.contains { $0.host == "mirror.example.com" })

            // The legacy entry stays in place for the default endpoint.
            let legacyFile = HubCache(cacheDirectory: cacheDirectory).cachedFilePath(
                repo: "user/model",
                kind: .model,
                revision: "main",
                filename: "config.json"
            )
            #expect(try legacyFile.map { try Data(contentsOf: $0) } == legacyBody)
        }
    }
#endif  // swift(>=6.1) && !os(Linux)
