import Crypto
import Foundation

#if canImport(UniformTypeIdentifiers)
    import UniformTypeIdentifiers
#endif

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

#if HUGGINGFACE_ENABLE_XET
    import Xet
#endif

private let xetMinimumFileSizeBytes = 16 * 1024 * 1024  // 16MiB
private let snapshotUnknownFileWeight: Int64 = 1

/// Per-file progress for a snapshot download, delivered alongside the
/// aggregate `Progress`. The downloader already tracks a child `Progress` per
/// file to weight the aggregate; this exposes it so a caller can render one row
/// per file instead of a single aggregate bar.
///
/// Sampled by the same 100 ms task that drives `progressHandler`, plus a final
/// emission once the download succeeds. A snapshot served entirely from cache
/// emits one complete set of rows and nothing else; a download that throws or
/// is cancelled emits no terminal set, matching `progressHandler`.
///
/// Opt-in: only the `downloadSnapshot` overloads that take a
/// `fileProgressHandler` report it.
public struct SnapshotFileProgress: Sendable {
    /// Repo-relative file path (e.g. `model-00001-of-00006.safetensors`).
    public let path: String
    /// Size in bytes as declared by the repo's tree listing, or `nil` when the
    /// listing does not declare one. Rows for a snapshot served from cache are
    /// also `nil` when no snapshot metadata was saved for its commit; only a
    /// download requested by commit hash saves it, not one by branch or tag.
    ///
    /// This is the tree entry's own value, not a running count: it is stable
    /// for the whole download and is the figure to render a row's total from.
    /// The per-file byte counters the transports maintain internally are not
    /// published, because they are not uniformly bytes — Xet reports a file as
    /// `100/100` on completion regardless of its size.
    public let sizeBytes: Int64?
    /// Fraction of this file transferred, in `0.0...1.0`.
    ///
    /// Read from the file's `Progress` in one access, so it is never a torn
    /// pair of counters. Transports differ in how often they revise it: an LFS
    /// download advances it per delegate callback, while a Xet download reports
    /// nothing until the file completes.
    public let fractionCompleted: Double
}

private func snapshotFileProgress(
    _ rows: [(path: String, size: Int64?, progress: SnapshotProgressBox)]
) -> [SnapshotFileProgress] {
    rows.map { row in
        SnapshotFileProgress(
            path: row.path,
            sizeBytes: row.size,
            fractionCompleted: row.progress.value.fractionCompleted
        )
    }
}

/// Complete rows synthesized for a snapshot that was served from cache without
/// downloading anything, so a caller that renders rows sees the same terminal
/// state it would get from a real download.
///
/// `root` must be the cache snapshot directory: a caller-supplied destination
/// isn't cleared before the copy and may hold unrelated files.
private func cachedSnapshotFileProgress(
    at root: URL,
    matching globs: [String],
    sizesByPath: [String: Int64]
) -> [SnapshotFileProgress] {
    let base = root.standardizedFileURL
    guard
        let enumerator = FileManager.default.enumerator(
            at: base,
            includingPropertiesForKeys: [.isDirectoryKey]
        )
    else { return [] }
    let prefix = base.path.hasSuffix("/") ? base.path : base.path + "/"
    return enumerator.compactMap { element in
        guard let url = element as? URL else { return nil }
        // Cache snapshots are trees of symlinks into the blob store, so resolve
        // before asking whether this is a file.
        let target = url.resolvingSymlinksInPath()
        var isDirectory: ObjCBool = false
        guard
            FileManager.default.fileExists(atPath: target.path, isDirectory: &isDirectory),
            !isDirectory.boolValue
        else { return nil }
        let fullPath = url.standardizedFileURL.path
        let path =
            fullPath.hasPrefix(prefix)
            ? String(fullPath.dropFirst(prefix.count))
            : url.lastPathComponent
        guard globs.isEmpty || globs.contains(where: { fnmatch($0, path, 0) == 0 }) else {
            return nil
        }
        return SnapshotFileProgress(
            path: path,
            sizeBytes: sizesByPath[path],
            fractionCompleted: 1.0
        )
    }
}

/// Declared file sizes from a cached snapshot's tree-listing metadata, keyed
/// by repo-relative path; empty when there is no metadata or an entry has no
/// declared size.
private func snapshotSizesByPath(_ metadata: CachedSnapshotMetadata?) -> [String: Int64] {
    guard let metadata else { return [:] }
    return metadata.entries.reduce(into: [:]) { partial, entry in
        if let size = entry.size {
            partial[entry.path] = Int64(size)
        }
    }
}

private final class SnapshotProgressBox: @unchecked Sendable {
    let value: Progress

    init(_ value: Progress) {
        self.value = value
    }
}

private struct SnapshotDownloadWorkItem: Sendable {
    let entry: Git.TreeEntry
    let transport: FileDownloadTransport
    let weight: Int64
    let destination: URL?
    let progress: SnapshotProgressBox
}

/// Controls which transport is used for file downloads.
public enum FileDownloadTransport: Hashable, CaseIterable, Sendable {
    /// Automatically select the best transport (Xet for large files, LFS otherwise).
    case automatic

    /// Force classic LFS download.
    case lfs

    /// Force Xet download (requires Xet support).
    case xet

    var shouldAttemptXet: Bool {
        switch self {
        case .automatic, .xet:
            return true
        case .lfs:
            return false
        }
    }

    func shouldUseXet(fileSizeBytes: Int?, minimumFileSizeBytes: Int?) -> Bool {
        switch self {
        case .xet:
            return true
        case .lfs:
            return false
        case .automatic:
            guard let minimumFileSizeBytes, let fileSizeBytes else {
                return true
            }
            return fileSizeBytes >= minimumFileSizeBytes
        }
    }
}

/// Controls which endpoint is used for file downloads.
public enum FileDownloadEndpoint: String, Hashable, CaseIterable, Sendable {
    /// Resolve endpoint (default behavior).
    case resolve

    /// Raw endpoint (bypass resolve redirects).
    case raw
}

// MARK: - Upload Operations

/// Response from the upload endpoint.
private struct UploadResponse: Codable {
    /// The path to the uploaded file.
    let path: String

    /// The commit hash of the uploaded file.
    let commit: String?
}

public extension HubClient {
    /// Upload a single file to a repository
    /// - Parameters:
    ///   - filePath: Local file path to upload
    ///   - repoPath: Destination path in repository
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository (model, dataset, or space)
    ///   - branch: Target branch (default: "main")
    ///   - message: Commit message
    /// - Returns: Tuple of (path, commit) where commit may be nil
    func uploadFile(
        _ filePath: String,
        to repoPath: String,
        in repo: Repo.ID,
        kind: Repo.Kind = .model,
        branch: String = "main",
        message: String? = nil
    ) async throws -> (path: String, commit: String?) {
        let fileURL = URL(fileURLWithPath: filePath)
        return try await uploadFile(fileURL, to: repoPath, in: repo, kind: kind, branch: branch, message: message)
    }

    /// Upload a single file to a repository
    /// - Parameters:
    ///   - fileURL: Local file URL to upload
    ///   - path: Destination path in repository
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository (model, dataset, or space)
    ///   - branch: Target branch (default: "main")
    ///   - message: Commit message
    /// - Returns: Tuple of (path, commit) where commit may be nil
    func uploadFile(
        _ fileURL: URL,
        to repoPath: String,
        in repo: Repo.ID,
        kind: Repo.Kind = .model,
        branch: String = "main",
        message: String? = nil
    ) async throws -> (path: String, commit: String?) {
        let url = httpClient.host
            .appending(path: "api")
            .appending(path: kind.pluralized)
            .appending(path: repo.namespace)
            .appending(path: repo.name)
            .appending(path: "upload")
            .appending(component: branch)
        var request = try await httpClient.createRequest(.post, url: url)

        let boundary = "----hf-\(UUID().uuidString)"
        request.setValue(
            "multipart/form-data; boundary=\(boundary)",
            forHTTPHeaderField: "Content-Type"
        )

        // Determine file size for streaming decision
        let fileSize = try fileURL.resourceValues(forKeys: [.fileSizeKey]).fileSize ?? 0
        let threshold = 10 * 1024 * 1024  // 10MB
        let shouldStream = fileSize >= threshold

        let mimeType = fileURL.mimeType

        if shouldStream {
            // Large file: stream from disk using URLSession.uploadTask
            request.setValue("100-continue", forHTTPHeaderField: "Expect")
            let tempFile = try MultipartBuilder(boundary: boundary)
                .addText(name: "path", value: repoPath)
                .addOptionalText(name: "message", value: message)
                .addFileStreamed(name: "file", fileURL: fileURL, mimeType: mimeType)
                .buildToTempFile()
            defer { try? FileManager.default.removeItem(at: tempFile) }

            let (data, response) = try await session.upload(for: request, fromFile: tempFile)
            _ = try httpClient.validateResponse(response, data: data)

            if data.isEmpty {
                return (path: repoPath, commit: nil)
            }

            let result = try JSONDecoder().decode(UploadResponse.self, from: data)
            return (path: result.path, commit: result.commit)
        } else {
            // Small file: build in memory
            let body = try MultipartBuilder(boundary: boundary)
                .addText(name: "path", value: repoPath)
                .addOptionalText(name: "message", value: message)
                .addFile(name: "file", fileURL: fileURL, mimeType: mimeType)
                .buildInMemory()

            let (data, response) = try await session.upload(for: request, from: body)
            _ = try httpClient.validateResponse(response, data: data)

            if data.isEmpty {
                return (path: repoPath, commit: nil)
            }

            let result = try JSONDecoder().decode(UploadResponse.self, from: data)
            return (path: result.path, commit: result.commit)
        }
    }

    /// Upload multiple files to a repository
    /// - Parameters:
    ///   - batch: Batch of files to upload (path: URL dictionary)
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - branch: Target branch
    ///   - message: Commit message
    ///   - maxConcurrent: Maximum concurrent uploads
    /// - Returns: Array of (path, commit) tuples
    func uploadFiles(
        _ batch: FileBatch,
        to repo: Repo.ID,
        kind: Repo.Kind = .model,
        branch: String = "main",
        message: String,
        maxConcurrent: Int = 3
    ) async throws -> [(path: String, commit: String?)] {
        let maxConcurrent = max(1, maxConcurrent)
        let entries = Array(batch)

        return try await withThrowingTaskGroup(
            of: (Int, (path: String, commit: String?)).self
        ) { group in
            var results: [(path: String, commit: String?)?] = Array(
                repeating: nil,
                count: entries.count
            )
            var activeCount = 0

            for (index, (path, entry)) in entries.enumerated() {
                // Limit concurrency
                while activeCount >= maxConcurrent {
                    if let (idx, result) = try await group.next() {
                        results[idx] = result
                        activeCount -= 1
                    }
                }

                group.addTask {
                    let result = try await self.uploadFile(
                        entry.url,
                        to: path,
                        in: repo,
                        kind: kind,
                        branch: branch,
                        message: message
                    )
                    return (index, result)
                }
                activeCount += 1
            }

            // Collect remaining results
            for try await (index, result) in group {
                results[index] = result
            }

            return results.compactMap { $0 }
        }
    }
}

// MARK: - Download Operations

/// Metadata associated with a Hub file response.
struct FileMetadata: Sendable {
    /// The repository commit hash from the `X-Repo-Commit` header.
    let commitHash: String?

    /// The raw ETag value from `X-Linked-Etag` or `ETag`, when available.
    let etag: String?

    /// The normalized ETag used for cache storage.
    let normalizedEtag: String?

    /// Expected file size, before a redirect or a ranged response.
    let size: Int64?
    let url: URL?
    let usesLinkedEtag: Bool

    /// Creates file metadata from an HTTP response.
    ///
    /// - Parameter response: The response to parse.
    /// - Returns: `nil` when the response is not an HTTP response.
    init?(response: URLResponse) {
        guard let httpResponse = response as? HTTPURLResponse else {
            return nil
        }

        let linkedEtag = httpResponse.value(forHTTPHeaderField: "X-Linked-Etag")
        let etag = linkedEtag ?? httpResponse.value(forHTTPHeaderField: "ETag")
        let commitHash = httpResponse.value(forHTTPHeaderField: "X-Repo-Commit")
        self.commitHash = commitHash
        self.etag = etag
        normalizedEtag = etag.map(Self.normalizeEtag)
        let sizeHeader =
            httpResponse.value(forHTTPHeaderField: "X-Linked-Size")
            ?? ((200 ..< 300).contains(httpResponse.statusCode)
                ? httpResponse.value(forHTTPHeaderField: "Content-Length") : nil)
        size = sizeHeader.flatMap(Int64.init).flatMap { $0 >= 0 ? $0 : nil }
        url = response.url
        usesLinkedEtag = linkedEtag != nil
    }

    /// CDN ETags can use a different identity scheme from Hub blob ETags.
    func matches(_ response: HTTPURLResponse) -> Bool {
        guard let other = FileMetadata(response: response) else { return true }
        if let commitHash, let otherCommit = other.commitHash, commitHash != otherCommit {
            return false
        }
        let sameOrigin =
            url?.scheme == response.url?.scheme
            && url?.host == response.url?.host && url?.port == response.url?.port
        if let normalizedEtag, let otherEtag = other.normalizedEtag,
            other.usesLinkedEtag || (sameOrigin && !usesLinkedEtag)
        {
            return normalizedEtag == otherEtag
        }
        return true
    }

    /// Resuming needs a pinned commit, a comparable response identity, or If-Range.
    func allowsResume(from response: HTTPURLResponse) -> Bool {
        if commitHash != nil { return true }
        guard let other = FileMetadata(response: response) else { return false }
        if other.usesLinkedEtag, let normalizedEtag, other.normalizedEtag == normalizedEtag {
            return true
        }
        return !usesLinkedEtag && etag?.hasPrefix("W/") == false
            && url?.scheme == response.url?.scheme
            && url?.host == response.url?.host && url?.port == response.url?.port
    }

    private static func normalizeEtag(_ etag: String) -> String {
        var normalized = etag

        // Remove weak validator prefix
        if normalized.hasPrefix("W/") {
            normalized = String(normalized.dropFirst(2))
        }

        // Remove surrounding quotes
        if normalized.hasPrefix("\""), normalized.hasSuffix("\"") {
            normalized = String(normalized.dropFirst().dropLast())
        }

        return normalized
    }
}

/// Metadata about a cached snapshot of a repository.
private struct CachedSnapshotMetadata: Codable, Sendable {
    /// The entries in the snapshot.
    let entries: [Git.TreeEntry]
}

public extension HubClient {
    /// Download file data using URLSession.dataTask
    /// - Parameters:
    ///   - repoPath: Path to file in repository
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision (branch, tag, or commit)
    ///   - endpoint: Select resolve or raw endpoint
    ///   - cachePolicy: Cache policy for the request.
    ///     The session's URL cache stores no request that has a token,
    ///     so such a request always loads from the server.
    ///     The exception is `returnCacheDataDontLoad` on Apple platforms:
    ///     a client with a token gets a response only if the cache has one
    ///     that was stored without a token or by an earlier version of this package.
    ///     Otherwise, the request fails.
    /// - Returns: File data
    func downloadContentsOfFile(
        at repoPath: String,
        from repo: Repo.ID,
        kind: Repo.Kind = .model,
        revision: String = "main",
        endpoint: FileDownloadEndpoint = .resolve,
        transport: FileDownloadTransport = .automatic,
        cachePolicy: URLRequest.CachePolicy = .useProtocolCachePolicy
    ) async throws -> Data {
        // Check cache first
        if let cache = cache,
            let cachedPath = cache.cachedFilePath(
                repo: repo,
                kind: kind,
                revision: revision,
                filename: repoPath
            )
        {
            return try Data(contentsOf: cachedPath)
        }

        #if !HUGGINGFACE_ENABLE_XET
            if transport == .xet {
                throw HTTPClientError.requestError(
                    "Xet transport requires enabling the Xet package trait"
                )
            }
        #endif

        #if HUGGINGFACE_ENABLE_XET
            if endpoint == .resolve, transport.shouldAttemptXet {
                do {
                    if let data = try await downloadDataWithXet(
                        repoPath: repoPath,
                        repo: repo,
                        kind: kind,
                        revision: revision,
                        transport: transport
                    ) {
                        return data
                    }
                } catch {
                    if transport == .xet {
                        throw error
                    }
                }
            }
        #endif

        // Fallback to existing LFS download method
        let url = repositoryURL(repo, kind: kind)
            .appending(path: endpoint.rawValue)
            .appending(component: revision)
            .appending(path: repoPath)

        // HEAD preflight to capture Hub metadata before potential cross-host CDN redirect.
        // Only needed when caching is enabled, and failures should not block the download.
        let preflightMetadata: FileMetadata? =
            if cache != nil {
                try? await fetchFileMetadata(url: url)
            } else {
                nil
            }

        // GET request for the actual file bytes
        let request = try await httpClient.createRequest(.get, url: url, cachePolicy: cachePolicy)
        let (data, response) = try await session.data(for: request)
        _ = try httpClient.validateResponse(response, data: data)

        // Store in cache if we have etag and commit info,
        // using the fallback metadata from the GET response object (no extra request)
        let responseMetadata = FileMetadata(response: response)
        if let cache = cache,
            let etag = preflightMetadata?.normalizedEtag ?? responseMetadata?.normalizedEtag,
            let commitHash = preflightMetadata?.commitHash ?? responseMetadata?.commitHash
        {
            try? await cache.storeData(
                data,
                repo: repo,
                kind: kind,
                revision: commitHash,
                filename: repoPath,
                etag: etag,
                ref: revision != commitHash ? revision : nil
            )
        }

        return data
    }

    /// Download file to a destination URL using URLSession.downloadTask
    ///
    /// On Apple platforms, HTTP downloads report received bytes, including bytes
    /// retained for a resumed transfer when the server honors the range request.
    /// Successful transfers set both progress counts to the file size,
    /// even when the response has no content length.
    /// Cache hits also report the file size.
    /// Empty files use one completed unit so their progress can finish.
    /// Use a separate progress object for each concurrent download.
    ///
    /// - Parameters:
    ///   - repoPath: Path to file in repository
    ///   - repo: Repository identifier
    ///   - destination: Optional destination URL for downloaded file
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    ///   - endpoint: Select resolve or raw endpoint
    ///   - cachePolicy: Cache policy for the request.
    ///     The session's URL cache stores no request that has a token,
    ///     so such a request always loads from the server.
    ///     The exception is `returnCacheDataDontLoad` on Apple platforms:
    ///     a client with a token gets a response only if the cache has one
    ///     that was stored without a token or by an earlier version of this package.
    ///     Otherwise, the request fails.
    ///   - progress: Optional progress object that tracks output bytes.
    ///     Xet counts reconstructed bytes written to the file.
    ///     A successful empty Xet download uses one completed unit.
    ///     Intermediate updates occur at most once per 100 milliseconds,
    ///     except for the first update.
    ///     Completion follows successful download and cleanup.
    ///     A failed or canceled Xet attempt does not report completion.
    ///   - localFilesOnly: When `true`, resolve only from local cache and throw if missing.
    /// - Returns: Cached file path, or destination path when provided.
    func downloadFile(
        at repoPath: String,
        from repo: Repo.ID,
        to destination: URL? = nil,
        kind: Repo.Kind = .model,
        revision: String = "main",
        endpoint: FileDownloadEndpoint = .resolve,
        cachePolicy: URLRequest.CachePolicy = .useProtocolCachePolicy,
        progress: Progress? = nil,
        transport: FileDownloadTransport = .automatic,
        localFilesOnly: Bool = false
    ) async throws -> URL {
        // Fast path for exact cached revision + file mapping
        if let cache = cache,
            let cachedPath = cache.cachedFilePath(
                repo: repo,
                kind: kind,
                revision: revision,
                filename: repoPath
            )
        {
            return try copyFileToDestinationIfNeeded(cachedPath, destination: destination, progress: progress)
        }

        // Local-only mode cannot proceed without a cache hit
        if localFilesOnly {
            throw HubCacheError.cachedPathResolutionFailed(repoPath)
        }

        #if !HUGGINGFACE_ENABLE_XET
            if transport == .xet {
                throw HTTPClientError.requestError(
                    "Xet transport requires enabling the Xet package trait"
                )
            }
        #endif

        // Try Xet transport first when requested and destination is explicit
        #if HUGGINGFACE_ENABLE_XET
            if endpoint == .resolve, transport.shouldAttemptXet, let xetDestination = destination {
                do {
                    if let downloaded = try await downloadFileWithXet(
                        repoPath: repoPath,
                        repo: repo,
                        kind: kind,
                        revision: revision,
                        destination: xetDestination,
                        progress: progress,
                        transport: transport
                    ) {
                        return downloaded
                    }
                } catch {
                    try Task.checkCancellation()
                    if error is CancellationError { throw error }
                    if transport == .xet {
                        throw error
                    }
                }
            }
        #endif

        // Build URL and gather optional preflight metadata for cache-aware flows
        let url = repositoryURL(repo, kind: kind)
            .appending(path: endpoint.rawValue)
            .appending(component: revision)
            .appending(path: repoPath)

        // HEAD preflight: capture Hub metadata before potential cross-host CDN redirect.
        // Only needed when caching is enabled, and failures should not block the download.
        let preflightMetadata: FileMetadata? =
            if cache != nil {
                try? await fetchFileMetadata(url: url)
            } else {
                nil
            }

        // Pin mutable revisions to the commit observed by the preflight.
        let downloadURL =
            preflightMetadata?.commitHash.map {
                repositoryURL(repo, kind: kind)
                    .appending(path: endpoint.rawValue)
                    .appending(component: $0)
                    .appending(path: repoPath)
            } ?? url
        var baseRequest = try await httpClient.createRequest(.get, url: downloadURL, cachePolicy: cachePolicy)
        baseRequest.setValue("identity", forHTTPHeaderField: "Accept-Encoding")

        // ETag-aware cache flow guarded by a file lock to serialize blob writes
        if let cache, let etag = preflightMetadata?.normalizedEtag {
            let blobPath = try cache.blobPath(repo: repo, kind: kind, etag: etag)
            let incompleteBlobPath = try cache.incompleteBlobPath(repo: repo, kind: kind, etag: etag)
            let lock = FileLock(path: cache.lockPath(for: blobPath), maxRetries: nil)
            return try await lock.withLock {
                // Re-check repo-path mapping after lock acquisition
                if let cachedPath = cache.cachedFilePath(
                    repo: repo,
                    kind: kind,
                    revision: revision,
                    filename: repoPath
                ) {
                    return try copyFileToDestinationIfNeeded(
                        cachedPath,
                        destination: destination,
                        progress: progress
                    )
                }

                // Blob exists but repo-path mapping may be missing
                if FileManager.default.fileExists(atPath: blobPath.path) {
                    let commitHash =
                        preflightMetadata?.commitHash
                        ?? (isCommitHash(revision)
                            ? revision
                            : cache.resolveRevision(repo: repo, kind: kind, ref: revision))
                    if let commitHash {
                        // Ensure every repo path gets a snapshot entry, even when the blob already exists.
                        // Multiple files can legitimately share an ETag/blob.
                        try? await cache.storeFile(
                            at: blobPath,
                            repo: repo,
                            kind: kind,
                            revision: commitHash,
                            filename: repoPath,
                            etag: etag,
                            ref: revision != commitHash ? revision : nil
                        )
                        if let cachedPath = cache.cachedFilePath(
                            repo: repo,
                            kind: kind,
                            revision: commitHash,
                            filename: repoPath
                        ) {
                            return try copyFileToDestinationIfNeeded(
                                cachedPath,
                                destination: destination,
                                progress: progress
                            )
                        }
                    }
                    if destination == nil {
                        throw HubCacheError.cachedPathResolutionFailed(repoPath)
                    }
                    return try copyFileToDestinationIfNeeded(
                        blobPath,
                        destination: destination,
                        progress: progress
                    )
                }

                // Download or resume into incomplete blob until success.
                var didRestart = false
                while true {
                    var request = baseRequest
                    let resumeOffset = fileSizeIfExists(at: incompleteBlobPath)
                    if resumeOffset > 0 {
                        request.setValue("bytes=\(resumeOffset)-", forHTTPHeaderField: "Range")
                        // A linked Hub ETag is not necessarily a CDN HTTP validator.
                        if let metadata = preflightMetadata, !metadata.usesLinkedEtag,
                            let etag = metadata.etag, !etag.hasPrefix("W/")
                        {
                            let validator = etag.hasPrefix("\"") ? etag : "\"\(etag)\""
                            request.setValue(validator, forHTTPHeaderField: "If-Range")
                        }
                    }

                    // Stream into the incomplete blob as bytes arrive, so a
                    // cancellation or a killed process leaves a resumable file.
                    let response: URLResponse
                    let errorData: Data?
                    do {
                        (response, errorData) = try await session.hfStreamingDownload(
                            for: request,
                            progress: progress,
                            resumeOffset: resumeOffset,
                            targetURL: incompleteBlobPath,
                            keepPartialFile: true,
                            metadata: preflightMetadata
                        )
                    } catch {
                        if let validationError = error as? StreamingDownloadError {
                            if FileManager.default.fileExists(atPath: incompleteBlobPath.path) {
                                try FileManager.default.removeItem(at: incompleteBlobPath)
                            }
                            if resumeOffset > 0, !didRestart, validationError != .sizeMismatch {
                                didRestart = true
                                progress?.completedUnitCount = 0
                                continue
                            }
                        }
                        if error is CancellationError {
                            throw error
                        }
                        // URLError.cancelled is how URLSession reports cancellation.
                        if let urlError = error as? URLError, urlError.code == .cancelled {
                            throw CancellationError()
                        }
                        if let fallback = cache.cachedFilePath(
                            repo: repo,
                            kind: kind,
                            revision: revision,
                            filename: repoPath
                        ) {
                            return try copyFileToDestinationIfNeeded(
                                fallback,
                                destination: destination,
                                progress: progress
                            )
                        }
                        throw error
                    }

                    // Validate response and normalize resume edge cases
                    guard let httpResponse = response as? HTTPURLResponse else {
                        throw HTTPClientError.unexpectedError("Invalid response from server: \(response)")
                    }
                    if httpResponse.statusCode == 416, resumeOffset > 0, !didRestart {
                        try FileManager.default.removeItem(at: incompleteBlobPath)
                        didRestart = true
                        if let progress {
                            progress.completedUnitCount = 0
                        }
                        continue
                    }
                    if !(200 ..< 300).contains(httpResponse.statusCode) {
                        _ = try httpClient.validateResponse(response, data: errorData)
                        throw HTTPClientError.responseError(response: httpResponse, detail: "Invalid response")
                    }

                    // Check the on-disk size before publishing the validated response.
                    let expectedSize =
                        preflightMetadata?.size
                        ?? DownloadContentRange(httpResponse.value(forHTTPHeaderField: "Content-Range"))?.total
                        ?? FileMetadata(response: response)?.size
                    if let expectedSize,
                        fileSizeIfExists(at: incompleteBlobPath) != expectedSize
                    {
                        try? FileManager.default.removeItem(at: incompleteBlobPath)
                        throw StreamingDownloadError.sizeMismatch
                    }
                    var completedURL = incompleteBlobPath
                    let responseMetadata = FileMetadata(response: response)
                    // Without a pinned commit, require a matching response ETag
                    // before associating these bytes with the preflight blob.
                    if let commitHash = preflightMetadata?.commitHash ?? responseMetadata?.commitHash,
                        preflightMetadata?.commitHash != nil || responseMetadata?.normalizedEtag == etag
                    {
                        let blobsDirectory = cache.blobsDirectory(repo: repo, kind: kind)
                        try FileManager.default.createDirectory(
                            at: blobsDirectory,
                            withIntermediateDirectories: true
                        )
                        if FileManager.default.fileExists(atPath: blobPath.path) {
                            _ = try FileManager.default.replaceItemAt(blobPath, withItemAt: incompleteBlobPath)
                        } else {
                            try FileManager.default.moveItem(at: incompleteBlobPath, to: blobPath)
                        }
                        completedURL = blobPath
                        try? await cache.storeFile(
                            at: blobPath,
                            repo: repo,
                            kind: kind,
                            revision: commitHash,
                            filename: repoPath,
                            etag: etag,
                            ref: revision != commitHash ? revision : nil
                        )
                        if let cachedPath = cache.cachedFilePath(
                            repo: repo,
                            kind: kind,
                            revision: commitHash,
                            filename: repoPath
                        ) {
                            return try copyFileToDestinationIfNeeded(
                                cachedPath,
                                destination: destination,
                                progress: progress
                            )
                        }
                    }

                    // Last-resort path when cache mapping cannot be resolved
                    guard let destination else {
                        throw HubCacheError.cachedPathResolutionFailed(repoPath)
                    }
                    // The cache owns the blob, so copy it instead of moving it.
                    if completedURL == blobPath {
                        return try copyFileToDestinationIfNeeded(
                            blobPath,
                            destination: destination,
                            progress: progress
                        )
                    }
                    try FileManager.default.createDirectory(
                        at: destination.deletingLastPathComponent(),
                        withIntermediateDirectories: true
                    )
                    try? FileManager.default.removeItem(at: destination)
                    try FileManager.default.moveItem(at: completedURL, to: destination)

                    return destination
                }
            }
        }

        // Generic non-ETag fallback path. Without an etag there is no
        // resumable identity, so stream into an owned temp file and remove
        // it on cancellation or error instead of leaking it.
        let tempURL = Self.downloadTemporaryDirectory
            .appendingPathComponent("hf-download-\(UUID().uuidString).tmp")
        defer { try? FileManager.default.removeItem(at: tempURL) }
        let response: URLResponse
        let errorData: Data?
        do {
            (response, errorData) = try await session.hfStreamingDownload(
                for: baseRequest,
                progress: progress,
                resumeOffset: 0,
                targetURL: tempURL,
                keepPartialFile: false,
                metadata: preflightMetadata
            )
        } catch {
            if error is CancellationError {
                throw error
            }
            if let urlError = error as? URLError, urlError.code == .cancelled {
                throw CancellationError()
            }
            if let cache = cache,
                let fallback = cache.cachedFilePath(
                    repo: repo,
                    kind: kind,
                    revision: revision,
                    filename: repoPath
                )
            {
                return try copyFileToDestinationIfNeeded(fallback, destination: destination, progress: progress)
            }
            throw error
        }
        guard let httpResponse = response as? HTTPURLResponse else {
            throw HTTPClientError.unexpectedError("Invalid response from server: \(response)")
        }
        if !(200 ..< 300).contains(httpResponse.statusCode) {
            _ = try httpClient.validateResponse(response, data: errorData)
            throw HTTPClientError.responseError(response: httpResponse, detail: "Invalid response")
        }

        // Best-effort cache write from response metadata
        // Store in cache before moving to destination
        // This fallback parses metadata from the existing GET response object (no extra request).
        let responseMetadata = FileMetadata(response: response)
        if let cache = cache,
            let etag = preflightMetadata?.normalizedEtag ?? responseMetadata?.normalizedEtag,
            let commitHash = preflightMetadata?.commitHash ?? responseMetadata?.commitHash
        {
            try? await cache.storeFile(
                at: tempURL,
                repo: repo,
                kind: kind,
                revision: commitHash,
                filename: repoPath,
                etag: etag,
                ref: revision != commitHash ? revision : nil
            )
            if let cachedPath = cache.cachedFilePath(
                repo: repo,
                kind: kind,
                revision: commitHash,
                filename: repoPath
            ) {
                return try copyFileToDestinationIfNeeded(
                    cachedPath,
                    destination: destination,
                    progress: progress
                )
            }
        }

        // Final move to explicit destination when cache lookup still misses
        guard let destination else {
            throw HubCacheError.cachedPathResolutionFailed(repoPath)
        }
        // Create parent directory if needed
        try FileManager.default.createDirectory(
            at: destination.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )

        // Move from temporary location to final destination
        try? FileManager.default.removeItem(at: destination)
        try FileManager.default.moveItem(at: tempURL, to: destination)

        return destination
    }

    /// Download file to a destination URL using a tree entry (uses file size for transport selection).
    /// - Parameters:
    ///   - entry: File entry from the repository tree
    ///   - repo: Repository identifier
    ///   - destination: Optional destination URL for downloaded file
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    ///   - endpoint: Select resolve or raw endpoint
    ///   - cachePolicy: Cache policy for the request.
    ///     The session's URL cache stores no request that has a token,
    ///     so such a request always loads from the server.
    ///     The exception is `returnCacheDataDontLoad` on Apple platforms:
    ///     a client with a token gets a response only if the cache has one
    ///     that was stored without a token or by an earlier version of this package.
    ///     Otherwise, the request fails.
    ///   - progress: Optional Progress object to track download progress
    ///   - transport: Download transport selection
    /// - Returns: Cached file path, or destination path when provided.
    func downloadFile(
        _ entry: Git.TreeEntry,
        from repo: Repo.ID,
        to destination: URL? = nil,
        kind: Repo.Kind = .model,
        revision: String = "main",
        endpoint: FileDownloadEndpoint = .resolve,
        cachePolicy: URLRequest.CachePolicy = .useProtocolCachePolicy,
        progress: Progress? = nil,
        transport: FileDownloadTransport = .automatic,
        localFilesOnly: Bool = false
    ) async throws -> URL {
        if transport == .automatic,
            let fileSizeBytes = entry.size,
            fileSizeBytes < xetMinimumFileSizeBytes
        {
            return try await downloadFile(
                at: entry.path,
                from: repo,
                to: destination,
                kind: kind,
                revision: revision,
                endpoint: endpoint,
                cachePolicy: cachePolicy,
                progress: progress,
                transport: .lfs,
                localFilesOnly: localFilesOnly
            )
        }

        return try await downloadFile(
            at: entry.path,
            from: repo,
            to: destination,
            kind: kind,
            revision: revision,
            endpoint: endpoint,
            cachePolicy: cachePolicy,
            progress: progress,
            transport: transport,
            localFilesOnly: localFilesOnly
        )
    }

    #if !canImport(FoundationNetworking)
        /// Download file with resume capability
        ///
        /// - Note: This method is only available on Apple platforms.
        ///   On Linux, resume functionality is not supported.
        ///
        /// - Parameters:
        ///   - resumeData: Resume data from a previous download attempt
        ///   - destination: Destination URL for downloaded file
        ///   - progress: Optional Progress object to track download progress
        /// - Returns: Final destination URL
        func resumeDownloadFile(
            resumeData: Data,
            to destination: URL,
            progress: Progress? = nil
        ) async throws -> URL {
            let (tempURL, response) = try await session.hfAsyncDownload(
                resumeFrom: resumeData,
                progress: progress
            )
            _ = try httpClient.validateResponse(response, data: nil)

            // Move from temporary location to final destination
            try? FileManager.default.removeItem(at: destination)
            try FileManager.default.moveItem(at: tempURL, to: destination)

            return destination
        }
    #endif

    /// Download file to a destination URL (convenience method without progress tracking)
    /// - Parameters:
    ///   - repoPath: Path to file in repository
    ///   - repo: Repository identifier
    ///   - destination: Destination URL for downloaded file
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    ///   - endpoint: Select resolve or raw endpoint
    ///   - cachePolicy: Cache policy for the request.
    ///     The session's URL cache stores no request that has a token,
    ///     so such a request always loads from the server.
    ///     The exception is `returnCacheDataDontLoad` on Apple platforms:
    ///     a client with a token gets a response only if the cache has one
    ///     that was stored without a token or by an earlier version of this package.
    ///     Otherwise, the request fails.
    /// - Returns: Final destination URL
    func downloadContentsOfFile(
        at repoPath: String,
        from repo: Repo.ID,
        to destination: URL? = nil,
        kind: Repo.Kind = .model,
        revision: String = "main",
        endpoint: FileDownloadEndpoint = .resolve,
        cachePolicy: URLRequest.CachePolicy = .useProtocolCachePolicy,
        transport: FileDownloadTransport = .automatic,
        localFilesOnly: Bool = false
    ) async throws -> URL {
        return try await downloadFile(
            at: repoPath,
            from: repo,
            to: destination,
            kind: kind,
            revision: revision,
            endpoint: endpoint,
            cachePolicy: cachePolicy,
            progress: nil,
            transport: transport,
            localFilesOnly: localFilesOnly
        )
    }
}

extension HubClient {
    // Task-local storage lets tests inspect only the files owned by their operation.
    @TaskLocal static var downloadTemporaryDirectory = FileManager.default.temporaryDirectory
}

// MARK: - Streaming Download

enum StreamingDownloadError: Error {
    case invalidRange
    case identityMismatch
    case sizeMismatch
}

/// A single, complete byte range with a known total size.
private struct DownloadContentRange {
    let start: Int64
    let end: Int64
    let total: Int64

    init?(_ value: String?) {
        guard let value, value.hasPrefix("bytes ") else { return nil }
        let parts = value.dropFirst(6).split(separator: "/", omittingEmptySubsequences: false)
        guard parts.count == 2, let total = Int64(parts[1]) else { return nil }
        let bounds = parts[0].split(separator: "-", omittingEmptySubsequences: false)
        guard bounds.count == 2, let start = Int64(bounds[0]), let end = Int64(bounds[1]),
            start >= 0, end >= start, total > end
        else { return nil }
        self.start = start
        self.end = end
        self.total = total
    }
}

private final class DataTaskBox: @unchecked Sendable {
    private let lock = NSLock()
    private var task: URLSessionDataTask?
    private var isCancelled = false

    func start(_ task: URLSessionDataTask) {
        lock.lock()
        self.task = task
        let cancelled = isCancelled
        lock.unlock()
        if cancelled {
            task.cancel()
        } else {
            task.resume()
        }
    }

    func cancel() {
        lock.lock()
        isCancelled = true
        let task = task
        lock.unlock()
        task?.cancel()
    }
}

/// Streams a response body into a file as bytes arrive.
///
/// Bytes for a successful (2xx) response are written synchronously in the
/// data delegate callback, so the file on disk always holds every byte the
/// session has delivered. A process kill therefore leaves a resumable
/// partial file, and cancellation leaves the same partial file behind.
/// Successful responses are appended only when HTTP 206 identifies the requested
/// offset and passes the metadata checks. HTTP 200 truncates the file and restarts.
private final class StreamingDownloadDelegate: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    // Mutable state is confined to the session's serial delegate queue.
    private let progress: Progress
    private let resumeOffset: Int64
    private let targetURL: URL
    private let keepPartialFile: Bool
    private let metadata: FileMetadata?
    private var expectedSize: Int64?
    private var expectedBodySize: Int64?
    private let continuation: CheckedContinuation<(URLResponse, Data?), Error>
    fileprivate weak var session: URLSession?
    private var hasResumed = false
    private var response: URLResponse?
    private var fileHandle: FileHandle?
    private var errorData = Data()
    private var writeError: Error?
    private var effectiveOffset: Int64 = 0
    private var bytesWritten: Int64 = 0
    private var isSuccessfulResponse = false

    init(
        progress: Progress,
        resumeOffset: Int64,
        targetURL: URL,
        keepPartialFile: Bool,
        metadata: FileMetadata?,
        continuation: CheckedContinuation<(URLResponse, Data?), Error>
    ) {
        self.progress = progress
        self.resumeOffset = resumeOffset
        self.targetURL = targetURL
        self.keepPartialFile = keepPartialFile
        self.metadata = metadata
        self.expectedSize = metadata?.size
        self.continuation = continuation
    }

    func urlSession(
        _: URLSession,
        task _: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping (URLRequest?) -> Void
    ) {
        guard metadata?.matches(response) != false else {
            writeError = StreamingDownloadError.identityMismatch
            completionHandler(nil)
            return
        }
        var request = request
        if response.url?.scheme != request.url?.scheme
            || response.url?.host != request.url?.host || response.url?.port != request.url?.port
        {
            request.setValue(nil, forHTTPHeaderField: "If-Range")
        }
        completionHandler(request)
    }

    func urlSession(
        _: URLSession,
        dataTask _: URLSessionDataTask,
        didReceive response: URLResponse,
        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void
    ) {
        self.response = response
        guard let httpResponse = response as? HTTPURLResponse,
            (200 ..< 300).contains(httpResponse.statusCode)
        else {
            completionHandler(.allow)
            return
        }
        isSuccessfulResponse = true
        do {
            guard metadata?.matches(httpResponse) != false else {
                throw StreamingDownloadError.identityMismatch
            }
            if httpResponse.statusCode == 206 {
                if resumeOffset > 0, metadata?.allowsResume(from: httpResponse) == false {
                    throw StreamingDownloadError.identityMismatch
                }
                guard let range = DownloadContentRange(httpResponse.value(forHTTPHeaderField: "Content-Range")),
                    range.start == resumeOffset
                else { throw StreamingDownloadError.invalidRange }
                if let expectedSize, expectedSize != range.total {
                    throw StreamingDownloadError.sizeMismatch
                }
                expectedSize = range.total
                expectedBodySize = range.end - range.start + 1
            } else {
                expectedBodySize = response.expectedContentLength >= 0 ? response.expectedContentLength : nil
                if expectedSize == nil { expectedSize = expectedBodySize }
            }
            try FileManager.default.createDirectory(
                at: targetURL.deletingLastPathComponent(),
                withIntermediateDirectories: true
            )
            let appending = resumeOffset > 0 && httpResponse.statusCode == 206
            if appending {
                if !FileManager.default.fileExists(atPath: targetURL.path) {
                    FileManager.default.createFile(atPath: targetURL.path, contents: nil)
                }
                let handle = try FileHandle(forWritingTo: targetURL)
                _ = try handle.seekToEnd()
                fileHandle = handle
                effectiveOffset = resumeOffset
            } else {
                FileManager.default.createFile(atPath: targetURL.path, contents: nil)
                fileHandle = try FileHandle(forWritingTo: targetURL)
                effectiveOffset = 0
            }
            if let expectedSize {
                progress.totalUnitCount = expectedSize
            }
            progress.completedUnitCount = effectiveOffset
        } catch {
            writeError = error
            completionHandler(.cancel)
            return
        }
        completionHandler(.allow)
    }

    func urlSession(_: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        guard isSuccessfulResponse else {
            errorData.append(data)
            return
        }
        guard let fileHandle else { return }
        do {
            try fileHandle.write(contentsOf: data)
        } catch {
            writeError = error
            dataTask.cancel()
            return
        }
        bytesWritten += Int64(data.count)
        if progress.totalUnitCount <= 0, let response, response.expectedContentLength > 0 {
            progress.totalUnitCount = response.expectedContentLength + effectiveOffset
        }
        progress.completedUnitCount = effectiveOffset + bytesWritten
    }

    func urlSession(_: URLSession, task _: URLSessionTask, didCompleteWithError error: Error?) {
        guard !hasResumed else { return }
        hasResumed = true
        try? fileHandle?.close()
        fileHandle = nil
        session?.invalidateAndCancel()
        if let writeError {
            if !keepPartialFile {
                try? FileManager.default.removeItem(at: targetURL)
            }
            continuation.resume(throwing: writeError)
            return
        }
        if let error {
            if !keepPartialFile {
                try? FileManager.default.removeItem(at: targetURL)
            }
            continuation.resume(throwing: error)
            return
        }
        guard let response else {
            if !keepPartialFile {
                try? FileManager.default.removeItem(at: targetURL)
            }
            continuation.resume(throwing: URLError(.badServerResponse))
            return
        }
        if isSuccessfulResponse {
            if (expectedBodySize != nil && expectedBodySize != bytesWritten)
                || (expectedSize != nil && expectedSize != effectiveOffset + bytesWritten)
            {
                try? FileManager.default.removeItem(at: targetURL)
                continuation.resume(throwing: StreamingDownloadError.sizeMismatch)
                return
            }
            progress.totalUnitCount = max(effectiveOffset + bytesWritten, 1)
            progress.completedUnitCount = progress.totalUnitCount
            continuation.resume(returning: (response, nil))
        } else {
            continuation.resume(returning: (response, errorData))
        }
    }
}

extension URLSession {
    /// Downloads `request`, streaming the body into `targetURL` as bytes arrive.
    ///
    /// - Parameters:
    ///   - targetURL: File that receives a successful response body.
    ///   - keepPartialFile: When `true`, bytes written before an error or
    ///     cancellation stay in `targetURL` for a later ranged resume.
    ///     When `false`, `targetURL` is removed on error or cancellation.
    /// - Returns: The response and, for a non-2xx response, its body data.
    func hfStreamingDownload(
        for request: URLRequest,
        progress: Progress? = nil,
        resumeOffset: Int64 = 0,
        targetURL: URL,
        keepPartialFile: Bool,
        metadata: FileMetadata? = nil
    ) async throws -> (URLResponse, Data?) {
        let box = DataTaskBox()
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                let delegate = StreamingDownloadDelegate(
                    progress: progress ?? Progress(totalUnitCount: 0),
                    resumeOffset: resumeOffset,
                    targetURL: targetURL,
                    keepPartialFile: keepPartialFile,
                    metadata: metadata,
                    continuation: continuation
                )
                let session = URLSession(
                    configuration: configuration,
                    delegate: delegate,
                    delegateQueue: nil
                )
                delegate.session = session
                let task = session.dataTask(with: request)
                box.start(task)
            }
        } onCancel: {
            box.cancel()
        }
    }
}

// MARK: - Progress Delegate

#if !canImport(FoundationNetworking)
    private final class DownloadTaskBox: @unchecked Sendable {
        private let lock = NSLock()
        private var task: URLSessionDownloadTask?
        private var isCancelled = false

        func start(_ task: URLSessionDownloadTask) {
            lock.lock()
            self.task = task
            let isCancelled = isCancelled
            lock.unlock()
            if isCancelled {
                task.cancel()
            } else {
                task.resume()
            }
        }

        func cancel() {
            lock.lock()
            isCancelled = true
            let task = task
            lock.unlock()
            task?.cancel()
        }
    }

    extension URLSession {
        func hfAsyncDownload(
            for request: URLRequest,
            progress: Progress? = nil,
            resumeOffset: Int64 = 0
        ) async throws -> (URL, URLResponse) {
            let box = DownloadTaskBox()
            return try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { continuation in
                    let delegate = DownloadProgressDelegate(
                        progress: progress ?? Progress(totalUnitCount: 0),
                        resumeOffset: resumeOffset,
                        continuation: continuation
                    )
                    // A session-level delegate reports intermediate bytes on SDKs
                    // where download(for:delegate:) omits download progress callbacks.
                    let session = URLSession(
                        configuration: configuration,
                        delegate: delegate,
                        delegateQueue: nil
                    )
                    delegate.session = session
                    let task = session.downloadTask(with: request)
                    box.start(task)
                }
            } onCancel: {
                box.cancel()
            }
        }

        func hfAsyncDownload(
            resumeFrom resumeData: Data,
            progress: Progress? = nil
        ) async throws -> (URL, URLResponse) {
            let box = DownloadTaskBox()
            return try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { continuation in
                    let delegate = DownloadProgressDelegate(
                        progress: progress ?? Progress(totalUnitCount: 0),
                        appliesResumeOffsetToAllResponses: true,
                        continuation: continuation
                    )
                    // The resume data has the original request with its token,
                    // which a URL cache would store together with a permanent redirect.
                    let configuration = self.configuration
                    configuration.urlCache = nil
                    let session = URLSession(
                        configuration: configuration,
                        delegate: delegate,
                        delegateQueue: nil
                    )
                    delegate.session = session
                    let task = session.downloadTask(withResumeData: resumeData)
                    box.start(task)
                }
            } onCancel: {
                box.cancel()
            }
        }
    }

    private final class DownloadProgressDelegate: NSObject, URLSessionDownloadDelegate, @unchecked Sendable {
        // Mutable state is confined to the session's serial delegate queue.
        private let progress: Progress
        private let appliesResumeOffsetToAllResponses: Bool
        private let continuation: CheckedContinuation<(URL, URLResponse), Error>?
        fileprivate weak var session: URLSession?
        private var currentResumeOffset: Int64
        private var hasResumed = false

        init(
            progress: Progress,
            resumeOffset: Int64 = 0,
            appliesResumeOffsetToAllResponses: Bool = false,
            continuation: CheckedContinuation<(URL, URLResponse), Error>? = nil
        ) {
            self.progress = progress
            self.currentResumeOffset = resumeOffset
            self.appliesResumeOffsetToAllResponses = appliesResumeOffsetToAllResponses
            self.continuation = continuation
        }

        func urlSession(
            _: URLSession,
            downloadTask: URLSessionDownloadTask,
            didWriteData _: Int64,
            totalBytesWritten: Int64,
            totalBytesExpectedToWrite: Int64
        ) {
            guard !hasResumed,
                let response = downloadTask.response as? HTTPURLResponse,
                (200 ..< 300).contains(response.statusCode)
            else { return }
            let appliesOffset =
                currentResumeOffset > 0
                && (response.statusCode == 206 || appliesResumeOffsetToAllResponses)
            let appliedOffset = appliesOffset ? currentResumeOffset : 0
            if totalBytesExpectedToWrite > 0 {
                progress.totalUnitCount = totalBytesExpectedToWrite + appliedOffset
            }
            progress.completedUnitCount = totalBytesWritten + appliedOffset
        }

        func urlSession(
            _: URLSession,
            downloadTask _: URLSessionDownloadTask,
            didResumeAtOffset fileOffset: Int64,
            expectedTotalBytes: Int64
        ) {
            guard !hasResumed else { return }
            currentResumeOffset = fileOffset
            progress.completedUnitCount = fileOffset
            if expectedTotalBytes > 0 {
                progress.totalUnitCount = expectedTotalBytes
            }
        }

        func urlSession(
            _: URLSession,
            downloadTask: URLSessionDownloadTask,
            didFinishDownloadingTo location: URL
        ) {
            guard let continuation, !hasResumed else { return }
            hasResumed = true

            guard let response = downloadTask.response else {
                session?.invalidateAndCancel()
                continuation.resume(throwing: URLError(.badServerResponse))
                return
            }

            // Use a recognizable name so stray files are easy to attribute (see #52).
            let persistedURL = FileManager.default.temporaryDirectory
                .appendingPathComponent("hf-download-\(UUID().uuidString).tmp")
            do {
                try? FileManager.default.removeItem(at: persistedURL)
                try FileManager.default.moveItem(at: location, to: persistedURL)
                if let response = response as? HTTPURLResponse,
                    (200 ..< 300).contains(response.statusCode)
                {
                    let attributes = try FileManager.default.attributesOfItem(atPath: persistedURL.path)
                    let size = (attributes[.size] as? NSNumber)?.int64Value ?? 0
                    // Native resume data already produces a complete file.
                    // An explicit Range request produces only the remaining bytes.
                    let offset =
                        response.statusCode == 206 && !appliesResumeOffsetToAllResponses
                        ? currentResumeOffset : 0
                    // Foundation treats 0/0 as unfinished, including for child progress.
                    progress.totalUnitCount = max(size + offset, 1)
                    progress.completedUnitCount = progress.totalUnitCount
                }
                session?.finishTasksAndInvalidate()
                continuation.resume(returning: (persistedURL, response))
            } catch {
                try? FileManager.default.removeItem(at: persistedURL)
                session?.invalidateAndCancel()
                continuation.resume(throwing: error)
            }
        }

        func urlSession(_: URLSession, task _: URLSessionTask, didCompleteWithError error: Error?) {
            guard let continuation, !hasResumed else { return }
            hasResumed = true
            session?.invalidateAndCancel()
            continuation.resume(throwing: error ?? URLError(.badServerResponse))
        }
    }
#endif

// MARK: - Delete Operations

public extension HubClient {
    /// Delete a file from a repository
    /// - Parameters:
    ///   - repoPath: Path to file to delete
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - branch: Target branch
    ///   - message: Commit message
    func deleteFile(
        at repoPath: String,
        from repo: Repo.ID,
        kind: Repo.Kind = .model,
        branch: String = "main",
        message: String
    ) async throws {
        try await deleteFiles(at: [repoPath], from: repo, kind: kind, branch: branch, message: message)
    }

    /// Delete multiple files from a repository
    /// - Parameters:
    ///   - paths: Paths to files to delete
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - branch: Target branch
    ///   - message: Commit message
    func deleteFiles(
        at repoPaths: [String],
        from repo: Repo.ID,
        kind: Repo.Kind = .model,
        branch: String = "main",
        message: String
    ) async throws {
        let url = httpClient.host
            .appending(path: "api")
            .appending(path: kind.pluralized)
            .appending(path: repo.namespace)
            .appending(path: repo.name)
            .appending(path: "commit")
            .appending(component: branch)
        let operations = repoPaths.map { path in
            Value.object(["op": .string("delete"), "path": .string(path)])
        }
        let params: [String: Value] = [
            "title": .string(message),
            "operations": .array(operations),
        ]

        let _: Bool = try await httpClient.fetch(.post, url: url, params: params)
    }
}

// MARK: - Query Operations

public extension HubClient {
    /// Check if a file exists in a repository
    /// - Parameters:
    ///   - repoPath: Path to file
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    /// - Returns: True if file exists
    func fileExists(
        at repoPath: String,
        in repo: Repo.ID,
        kind: Repo.Kind = .model,
        revision: String = "main"
    ) async -> Bool {
        do {
            let info = try await getFile(at: repoPath, in: repo, kind: kind, revision: revision)
            return info.exists
        } catch {
            return false
        }
    }

    /// List files in a repository
    /// - Parameters:
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    ///   - recursive: List files recursively
    /// - Returns: The first page of tree entries.
    ///   Use ``listAllTree(in:kind:revision:path:recursive:)`` for the complete listing.
    func listFiles(
        in repo: Repo.ID,
        kind: Repo.Kind = .model,
        revision: String = "main",
        recursive: Bool = true
    ) async throws -> [Git.TreeEntry] {
        let url = httpClient.host
            .appending(path: "api")
            .appending(path: kind.pluralized)
            .appending(path: repo.namespace)
            .appending(path: repo.name)
            .appending(path: "tree")
            .appending(component: revision)
        let params: [String: Value]? = recursive ? ["recursive": .bool(true)] : nil

        return try await httpClient.fetch(.get, url: url, params: params)
    }

    /// Get file information
    /// - Parameters:
    ///   - repoPath: Path to file
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    /// - Returns: File information
    func getFile(
        at repoPath: String,
        in repo: Repo.ID,
        kind: Repo.Kind = .model,
        revision: String = "main"
    ) async throws -> File {
        let url = repositoryURL(repo, kind: kind)
            .appending(path: "resolve")
            .appending(component: revision)
            .appending(path: repoPath)
        var request = try await httpClient.createRequest(.head, url: url)
        request.setValue("bytes=0-0", forHTTPHeaderField: "Range")

        do {
            // Keep Hub metadata from the resolve response.
            // Following a CDN redirect loses X-Repo-Commit and X-Linked-Size,
            // and a ranged CDN response reports Content-Length 1.
            // This doesn't use data(for:delegate:): a refused redirect after
            // another redirect can complete with neither a response nor an error.
            let (_, response) = try await metadataSession.metadataResponse(for: request)
            guard let httpResponse = response as? HTTPURLResponse else {
                return File(exists: false)
            }

            let metadata = FileMetadata(response: response)
            guard responseDescribesExistingFile(httpResponse, metadata: metadata) else {
                return File(exists: false)
            }

            return File(
                exists: true,
                size: fileSize(from: httpResponse, metadata: metadata),
                etag: metadata?.etag,
                revision: metadata?.commitHash,
                isLFS: fileIsLFS(httpResponse, etag: metadata?.etag)
            )
        } catch {
            return File(exists: false)
        }
    }
}

// MARK: - Snapshot Download

public extension HubClient {
    /// Download a repository snapshot to a destination directory.
    ///
    /// With caching enabled, this method copies the cached snapshot to `destination`.
    /// With caching disabled, it downloads matching files directly to `destination`.
    ///
    /// - Parameters:
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - destination: Local destination directory
    ///   - revision: Git revision (branch, tag, or commit)
    ///   - matching: Glob patterns to filter files (empty array downloads all files)
    ///   - localFilesOnly: When `true`, resolve only from local cache and throw if missing.
    ///   - progressHandler: Optional closure called with progress updates.
    ///     Updates are delivered on the main actor.
    /// - Returns: URL to `destination`.
    func downloadSnapshot(
        of repo: Repo.ID,
        kind: Repo.Kind = .model,
        to destination: URL,
        revision: String = "main",
        matching globs: [String] = [],
        localFilesOnly: Bool = false,
        maxConcurrentDownloads: Int = 8,
        progressHandler: (@MainActor @Sendable (Progress) -> Void)? = nil
    ) async throws -> URL {
        try await downloadSnapshot(
            of: repo,
            kind: kind,
            to: destination,
            revision: revision,
            matching: globs,
            returnCachePath: false,
            localFilesOnly: localFilesOnly,
            maxConcurrentDownloads: maxConcurrentDownloads,
            progressHandler: progressHandler,
            fileProgressHandler: nil
        )
    }

    /// Download a repository snapshot to a destination directory, reporting progress for each file.
    ///
    /// This is a separate overload, rather than a defaulted parameter on the
    /// method above, so that an unlabeled trailing closure in an existing call
    /// still binds to `progressHandler` in Swift 5 language mode.
    ///
    /// With caching enabled, this method copies the cached snapshot to `destination`.
    /// With caching disabled, it downloads matching files directly to `destination`.
    ///
    /// - Parameters:
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - destination: Local destination directory
    ///   - revision: Git revision (branch, tag, or commit)
    ///   - matching: Glob patterns to filter files (empty array downloads all files)
    ///   - localFilesOnly: When `true`, resolve only from local cache and throw if missing.
    ///   - progressHandler: Optional closure called with progress updates.
    ///     Updates are delivered on the main actor.
    ///   - fileProgressHandler: Closure called with one
    ///     ``SnapshotFileProgress`` per file, sampled on the same schedule as
    ///     `progressHandler`. Delivered on the main actor. A snapshot served
    ///     from cache emits a single complete set of rows.
    /// - Returns: URL to `destination`.
    func downloadSnapshot(
        of repo: Repo.ID,
        kind: Repo.Kind = .model,
        to destination: URL,
        revision: String = "main",
        matching globs: [String] = [],
        localFilesOnly: Bool = false,
        maxConcurrentDownloads: Int = 8,
        progressHandler: (@MainActor @Sendable (Progress) -> Void)? = nil,
        fileProgressHandler: (@MainActor @Sendable ([SnapshotFileProgress]) -> Void)?
    ) async throws -> URL {
        try await downloadSnapshot(
            of: repo,
            kind: kind,
            to: destination,
            revision: revision,
            matching: globs,
            returnCachePath: false,
            localFilesOnly: localFilesOnly,
            maxConcurrentDownloads: maxConcurrentDownloads,
            progressHandler: progressHandler,
            fileProgressHandler: fileProgressHandler
        )
    }

    /// Download a repository snapshot.
    ///
    /// This method downloads all files from a repository to the cache by default.
    /// Files are automatically cached in the Python-compatible cache directory,
    /// allowing cache reuse between Swift and Python Hugging Face clients.
    ///
    /// - Parameters:
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision (branch, tag, or commit)
    ///   - matching: Glob patterns to filter files (empty array downloads all files)
    ///   - localFilesOnly: When `true`, resolve only from local cache and throw if missing.
    ///   - maxConcurrentDownloads: Maximum number of concurrent downloads for LFS files.
    ///                             This value is ignored for non-LFS files.
    ///                             The default value is 8. Values less than 1 are treated as 1.
    ///   - progressHandler: Optional closure called with progress updates.
    ///     Updates are delivered on the main actor.
    /// - Returns: URL to the cache snapshot directory.
    func downloadSnapshot(
        of repo: Repo.ID,
        kind: Repo.Kind = .model,
        revision: String = "main",
        matching globs: [String] = [],
        localFilesOnly: Bool = false,
        maxConcurrentDownloads: Int = 8,
        progressHandler: (@MainActor @Sendable (Progress) -> Void)? = nil
    ) async throws -> URL {
        try await downloadSnapshot(
            of: repo,
            kind: kind,
            to: nil,
            revision: revision,
            matching: globs,
            returnCachePath: true,
            localFilesOnly: localFilesOnly,
            maxConcurrentDownloads: maxConcurrentDownloads,
            progressHandler: progressHandler,
            fileProgressHandler: nil
        )
    }

    /// Download a repository snapshot, reporting progress for each file.
    ///
    /// This is a separate overload, rather than a defaulted parameter on the
    /// method above, so that an unlabeled trailing closure in an existing call
    /// still binds to `progressHandler` in Swift 5 language mode.
    ///
    /// This method downloads all files from a repository to the cache by default.
    /// Files are automatically cached in the Python-compatible cache directory,
    /// allowing cache reuse between Swift and Python Hugging Face clients.
    ///
    /// - Parameters:
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision (branch, tag, or commit)
    ///   - matching: Glob patterns to filter files (empty array downloads all files)
    ///   - localFilesOnly: When `true`, resolve only from local cache and throw if missing.
    ///   - maxConcurrentDownloads: Maximum number of concurrent downloads for LFS files.
    ///                             This value is ignored for non-LFS files.
    ///                             The default value is 8. Values less than 1 are treated as 1.
    ///   - progressHandler: Optional closure called with progress updates.
    ///     Updates are delivered on the main actor.
    ///   - fileProgressHandler: Closure called with one
    ///     ``SnapshotFileProgress`` per file, sampled on the same schedule as
    ///     `progressHandler`. Delivered on the main actor. A snapshot served
    ///     from cache emits a single complete set of rows.
    /// - Returns: URL to the cache snapshot directory.
    func downloadSnapshot(
        of repo: Repo.ID,
        kind: Repo.Kind = .model,
        revision: String = "main",
        matching globs: [String] = [],
        localFilesOnly: Bool = false,
        maxConcurrentDownloads: Int = 8,
        progressHandler: (@MainActor @Sendable (Progress) -> Void)? = nil,
        fileProgressHandler: (@MainActor @Sendable ([SnapshotFileProgress]) -> Void)?
    ) async throws -> URL {
        try await downloadSnapshot(
            of: repo,
            kind: kind,
            to: nil,
            revision: revision,
            matching: globs,
            returnCachePath: true,
            localFilesOnly: localFilesOnly,
            maxConcurrentDownloads: maxConcurrentDownloads,
            progressHandler: progressHandler,
            fileProgressHandler: fileProgressHandler
        )
    }

    private func downloadSnapshot(
        of repo: Repo.ID,
        kind: Repo.Kind = .model,
        to destination: URL?,
        revision: String,
        matching globs: [String],
        returnCachePath: Bool,
        localFilesOnly: Bool,
        maxConcurrentDownloads: Int,
        progressHandler: (@MainActor @Sendable (Progress) -> Void)?,
        fileProgressHandler: (@MainActor @Sendable ([SnapshotFileProgress]) -> Void)?
    ) async throws -> URL {
        let maxConcurrentDownloads = max(1, maxConcurrentDownloads)
        guard cache != nil || destination != nil else {
            throw HubCacheError.snapshotRequiresCacheOrDestination(repo.description)
        }
        if returnCachePath, cache == nil {
            throw HubCacheError.snapshotRequiresCacheOrDestination(repo.description)
        }
        let effectiveDestination: URL? = returnCachePath ? nil : destination

        if let fastPath = cachedSnapshotPath(
            repo: repo,
            kind: kind,
            revision: revision,
            matching: globs
        ) {
            let progress = Progress(totalUnitCount: 1)
            progress.completedUnitCount = 1
            if let progressHandler {
                await progressHandler(progress)
            }
            let resolved = try copySnapshotToLocalDirectoryIfNeeded(
                from: fastPath,
                destination: effectiveDestination,
                returnCachePath: returnCachePath
            )
            if let fileProgressHandler {
                let sizesByPath = snapshotSizesByPath(cachedSnapshotMetadata(at: fastPath, repo: repo, kind: kind))
                await fileProgressHandler(
                    cachedSnapshotFileProgress(at: fastPath, matching: globs, sizesByPath: sizesByPath)
                )
            }
            return resolved
        }

        if localFilesOnly {
            guard
                let cachedPath = cachedSnapshotPathForLocalFilesOnly(
                    repo: repo,
                    kind: kind,
                    revision: revision,
                    matching: globs
                )
            else {
                throw HubCacheError.cachedPathResolutionFailed(repo.description)
            }
            let resolved = try copySnapshotToLocalDirectoryIfNeeded(
                from: cachedPath,
                destination: effectiveDestination,
                returnCachePath: returnCachePath
            )
            if let fileProgressHandler {
                let sizesByPath = snapshotSizesByPath(cachedSnapshotMetadata(at: cachedPath, repo: repo, kind: kind))
                await fileProgressHandler(
                    cachedSnapshotFileProgress(at: cachedPath, matching: globs, sizesByPath: sizesByPath)
                )
            }
            return resolved
        }

        // listFiles returns only the first page of the tree; collect every page.
        let pages: Pages<Git.TreeEntry>
        do {
            pages = try await listAllTree(in: repo, kind: kind, revision: revision, recursive: true)
        } catch {
            // Only a failure of the first page falls back to the cache.
            // A later page failure propagates,
            // so a partial cached snapshot is not returned as complete.
            if let cachedPath = cachedSnapshotPathForLocalFilesOnly(
                repo: repo,
                kind: kind,
                revision: revision,
                matching: globs
            ) {
                let resolved = try copySnapshotToLocalDirectoryIfNeeded(
                    from: cachedPath,
                    destination: effectiveDestination,
                    returnCachePath: returnCachePath
                )
                if let fileProgressHandler {
                    let sizesByPath = snapshotSizesByPath(
                        cachedSnapshotMetadata(at: cachedPath, repo: repo, kind: kind)
                    )
                    await fileProgressHandler(
                        cachedSnapshotFileProgress(at: cachedPath, matching: globs, sizesByPath: sizesByPath)
                    )
                }
                return resolved
            }
            throw error
        }
        var allEntries: [Git.TreeEntry] = []
        for try await page in pages {
            allEntries.append(contentsOf: page.items)
        }
        let entries =
            allEntries
            .filter { entry in
                guard !globs.isEmpty else { return true }
                return globs.contains { glob in
                    fnmatch(glob, entry.path, 0) == 0
                }
            }

        let totalWeight = entries.reduce(Int64(0)) { partial, entry in
            partial + snapshotWeight(for: entry)
        }
        let progress = Progress(totalUnitCount: max(totalWeight, 1))
        if let progressHandler {
            await progressHandler(progress)
        }

        if let cache, isCommitHash(revision) {
            try? saveCachedSnapshotMetadata(
                CachedSnapshotMetadata(entries: allEntries),
                cache: cache,
                repo: repo,
                kind: kind,
                commitHash: revision
            )
        }

        let workItems = try entries.map { entry in
            try validateSnapshotEntryPath(entry.path)
            let weight = snapshotWeight(for: entry)
            let fileProgress = Progress(totalUnitCount: weight, parent: progress, pendingUnitCount: weight)
            return SnapshotDownloadWorkItem(
                entry: entry,
                transport: snapshotTransport(for: entry),
                weight: weight,
                destination: effectiveDestination?.appendingPathComponent(entry.path),
                progress: SnapshotProgressBox(fileProgress)
            )
        }
        let lfsEntries =
            workItems
            .filter { $0.transport == .lfs }
            .sorted {
                if $0.weight == $1.weight {
                    return $0.entry.path < $1.entry.path
                }
                return $0.weight > $1.weight
            }
        let xetEntries = workItems.filter { $0.transport != .lfs }

        // Per-file rows (path + child Progress) for the optional per-file
        // handler; sampled by the same 100 ms task as the aggregate.
        let fileRows: [(path: String, size: Int64?, progress: SnapshotProgressBox)] =
            fileProgressHandler == nil
            ? []
            : workItems
                .filter { $0.entry.type == .file }
                .map { ($0.entry.path, $0.entry.size.map(Int64.init), $0.progress) }
        let samplingTask = makeSnapshotProgressSamplingTask(
            progress: progress,
            progressHandler: progressHandler,
            fileRows: fileRows,
            fileProgressHandler: fileProgressHandler
        )

        do {
            try await downloadSnapshotWorkItemsConcurrently(
                lfsEntries,
                maxConcurrent: maxConcurrentDownloads,
                repo: repo,
                kind: kind,
                revision: revision,
                localFilesOnly: localFilesOnly
            )
            for workItem in xetEntries {
                try await downloadSnapshotWorkItem(
                    workItem,
                    repo: repo,
                    kind: kind,
                    revision: revision,
                    localFilesOnly: localFilesOnly
                )
            }
        } catch {
            samplingTask?.cancel()
            if let samplingTask {
                _ = await samplingTask.result
            }
            throw error
        }

        samplingTask?.cancel()
        if let samplingTask {
            _ = await samplingTask.result
        }

        if workItems.isEmpty, cache == nil, let effectiveDestination {
            try FileManager.default.createDirectory(at: effectiveDestination, withIntermediateDirectories: true)
            progress.completedUnitCount = progress.totalUnitCount
        }
        if let progressHandler {
            await progressHandler(progress)
        }

        let resolved: URL
        if let cache {
            let resolvedCommitHash =
                isCommitHash(revision)
                ? revision
                : cache.resolveRevision(repo: repo, kind: kind, ref: revision) ?? revision
            let snapshotPath = cache.snapshotsDirectory(repo: repo, kind: kind)
                .appendingPathComponent(resolvedCommitHash)
            resolved = try copySnapshotToLocalDirectoryIfNeeded(
                from: snapshotPath,
                destination: effectiveDestination,
                returnCachePath: returnCachePath
            )
        } else if let effectiveDestination {
            resolved = effectiveDestination
        } else {
            throw HubCacheError.snapshotRequiresCacheOrDestination(repo.description)
        }
        // Emitted after the sampler is cancelled and the final copy succeeds:
        // the last 100 ms sample can land before the final bytes, and a copy
        // that throws must leave the terminal per-file state unobserved, same
        // as a download that throws.
        if let fileProgressHandler {
            await fileProgressHandler(snapshotFileProgress(fileRows))
        }
        return resolved
    }
}

// MARK: - Xet Operations

/// Metadata associated with a Xet-enabled Hub file response.
struct XetFileMetadata: Sendable {
    /// The content-addressed Xet object ID from `X-Xet-Hash`.
    let fileID: String

    /// The linked file size in bytes, when available.
    let fileSizeBytes: Int?

    /// Creates Xet metadata from an HTTP response.
    ///
    /// - Parameter response: The response to parse.
    /// - Returns: `nil` when the response does not include a valid Xet file ID.
    init?(response: URLResponse) {
        guard let httpResponse = response as? HTTPURLResponse else {
            return nil
        }

        let rawFileID = httpResponse.value(forHTTPHeaderField: "X-Xet-Hash")?
            .trimmingCharacters(in: .whitespacesAndNewlines)
        guard let fileID = rawFileID, !fileID.isEmpty else {
            return nil
        }
        guard fileID.count == 64, fileID.allSatisfy(\.isHexDigit) else {
            return nil
        }

        let rawSize =
            httpResponse.value(forHTTPHeaderField: "X-Linked-Size")
            ?? ((200 ... 299).contains(httpResponse.statusCode)
                ? httpResponse.value(forHTTPHeaderField: "Content-Length")
                : nil)

        self.fileID = fileID
        fileSizeBytes = rawSize.flatMap(Int.init)
    }
}

private extension HubClient {
    func repositoryURL(_ repo: Repo.ID, kind: Repo.Kind) -> URL {
        let base = kind == .model ? httpClient.host : httpClient.host.appending(path: kind.pluralized)
        return base.appending(path: repo.namespace).appending(path: repo.name)
    }

    func snapshotWeight(for entry: Git.TreeEntry) -> Int64 {
        guard let size = entry.size else {
            return snapshotUnknownFileWeight
        }
        return max(Int64(size), 1)
    }

    func snapshotTransport(for entry: Git.TreeEntry) -> FileDownloadTransport {
        #if HUGGINGFACE_ENABLE_XET
            let useXet = FileDownloadTransport.automatic.shouldUseXet(
                fileSizeBytes: entry.size,
                minimumFileSizeBytes: xetMinimumFileSizeBytes
            )
            return useXet ? .automatic : .lfs
        #else
            return .lfs
        #endif
    }

    func makeSnapshotProgressSamplingTask(
        progress: Progress,
        progressHandler: (@MainActor @Sendable (Progress) -> Void)?,
        fileRows: [(path: String, size: Int64?, progress: SnapshotProgressBox)],
        fileProgressHandler: (@MainActor @Sendable ([SnapshotFileProgress]) -> Void)?
    ) -> Task<Void, Never>? {
        guard progressHandler != nil || fileProgressHandler != nil else {
            return nil
        }
        let boxedProgress = SnapshotProgressBox(progress)
        return Task(priority: Task.currentPriority) {
            while !Task.isCancelled {
                // Sampled before the aggregate handler is awaited: the two
                // describe the same tick, so a slow aggregate handler must not
                // age the file rows it is delivered beside.
                let files = fileProgressHandler == nil ? [] : snapshotFileProgress(fileRows)
                if let progressHandler {
                    await progressHandler(boxedProgress.value)
                }
                if let fileProgressHandler, files.contains(where: { $0.fractionCompleted < 1.0 }) {
                    await fileProgressHandler(files)
                }
                try? await Task.sleep(for: .milliseconds(100))
            }
        }
    }

    func downloadSnapshotWorkItem(
        _ workItem: SnapshotDownloadWorkItem,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        localFilesOnly: Bool
    ) async throws {
        _ = try await downloadFile(
            workItem.entry,
            from: repo,
            to: workItem.destination,
            kind: kind,
            revision: revision,
            progress: workItem.progress.value,
            transport: workItem.transport,
            localFilesOnly: localFilesOnly
        )
        workItem.progress.value.completedUnitCount = workItem.progress.value.totalUnitCount
    }

    func downloadSnapshotWorkItemsConcurrently(
        _ workItems: [SnapshotDownloadWorkItem],
        maxConcurrent: Int,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        localFilesOnly: Bool
    ) async throws {
        guard !workItems.isEmpty else {
            return
        }

        try await withThrowingTaskGroup(of: Void.self) { group in
            var activeCount = 0
            for workItem in workItems {
                while activeCount >= maxConcurrent {
                    if try await group.next() != nil {
                        activeCount -= 1
                    }
                }

                group.addTask {
                    try await self.downloadSnapshotWorkItem(
                        workItem,
                        repo: repo,
                        kind: kind,
                        revision: revision,
                        localFilesOnly: localFilesOnly
                    )
                }
                activeCount += 1
            }

            for try await _ in group {}
        }
    }

    /// Generates the path to a cached snapshot.
    func cachedSnapshotPath(
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        matching globs: [String]
    ) -> URL? {
        guard let cache,
            isCommitHash(revision),
            let metadata = loadCachedSnapshotMetadata(
                cache: cache,
                repo: repo,
                kind: kind,
                commitHash: revision
            )
        else {
            return nil
        }

        let snapshotPath = cache.snapshotsDirectory(repo: repo, kind: kind).appendingPathComponent(revision)
        let requiredEntries = metadata.entries.filter { entry in
            guard !globs.isEmpty else { return true }
            return globs.contains { glob in
                fnmatch(glob, entry.path, 0) == 0
            }
        }

        let isComplete = requiredEntries.allSatisfy { entry in
            FileManager.default.fileExists(
                atPath: snapshotPath.appendingPathComponent(entry.path).path
            )
        }
        return isComplete ? snapshotPath : nil
    }

    /// Cached snapshot metadata for the commit backing `snapshotPath`
    /// (`.../snapshots/<commitHash>`), or `nil` when there is no cache, the
    /// directory name isn't a commit hash, or nothing was ever saved for it.
    func cachedSnapshotMetadata(at snapshotPath: URL, repo: Repo.ID, kind: Repo.Kind) -> CachedSnapshotMetadata? {
        guard let cache else { return nil }
        let commitHash = snapshotPath.lastPathComponent
        guard isCommitHash(commitHash) else { return nil }
        return loadCachedSnapshotMetadata(cache: cache, repo: repo, kind: kind, commitHash: commitHash)
    }

    /// Generates the URL for cached snapshot metadata.
    func cachedSnapshotMetadataURL(
        cache: HubCache,
        repo: Repo.ID,
        kind: Repo.Kind,
        commitHash: String
    ) -> URL {
        cache.metadataDirectory(repo: repo, kind: kind)
            .appendingPathComponent("\(commitHash).json")
    }

    /// Saves cached snapshot metadata to a file.
    func saveCachedSnapshotMetadata(
        _ metadata: CachedSnapshotMetadata,
        cache: HubCache,
        repo: Repo.ID,
        kind: Repo.Kind,
        commitHash: String
    ) throws {
        let url = cachedSnapshotMetadataURL(cache: cache, repo: repo, kind: kind, commitHash: commitHash)
        let data = try JSONEncoder().encode(metadata)
        try FileManager.default.createDirectory(
            at: url.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try data.write(to: url, options: .atomic)
    }

    /// Loads cached snapshot metadata from a file.
    func loadCachedSnapshotMetadata(
        cache: HubCache,
        repo: Repo.ID,
        kind: Repo.Kind,
        commitHash: String
    ) -> CachedSnapshotMetadata? {
        let url = cachedSnapshotMetadataURL(cache: cache, repo: repo, kind: kind, commitHash: commitHash)
        guard let data = try? Data(contentsOf: url) else {
            return nil
        }
        return try? JSONDecoder().decode(CachedSnapshotMetadata.self, from: data)
    }

    /// Copies a file to a local destination path if needed.
    func copyFileToDestinationIfNeeded(
        _ source: URL,
        destination: URL?,
        progress: Progress? = nil
    ) throws -> URL {
        // Publish completion only after a requested destination copy succeeds.
        var succeeded = false
        defer {
            if succeeded, let progress {
                let size = fileSizeIfExists(at: source.resolvingSymlinksInPath())
                // An empty file must still complete its parent's pending units.
                progress.totalUnitCount = max(size, 1)
                progress.completedUnitCount = progress.totalUnitCount
            }
        }
        guard let destination else {
            succeeded = true
            return source
        }
        let fileManager = FileManager.default
        if destination.hasDirectoryPath {
            throw HubCacheError.invalidFileDestination(destination.path)
        }
        var isDirectory: ObjCBool = false
        if fileManager.fileExists(atPath: destination.path, isDirectory: &isDirectory), isDirectory.boolValue {
            throw HubCacheError.invalidFileDestination(destination.path)
        }
        let resolvedSource = source.resolvingSymlinksInPath().standardizedFileURL
        let resolvedDestination = destination.resolvingSymlinksInPath().standardizedFileURL
        if resolvedSource == resolvedDestination {
            succeeded = true
            return destination
        }
        try fileManager.createDirectory(
            at: destination.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try? fileManager.removeItem(at: destination)
        try fileManager.copyItem(at: resolvedSource, to: destination)
        succeeded = true
        return destination
    }

    /// Copies a snapshot to a local directory if needed.
    func copySnapshotToLocalDirectoryIfNeeded(
        from snapshotPath: URL,
        destination: URL?,
        returnCachePath: Bool = false
    ) throws -> URL {
        if returnCachePath {
            return snapshotPath
        }
        guard let destination else {
            return snapshotPath
        }
        let fileManager = FileManager.default
        try fileManager.createDirectory(at: destination, withIntermediateDirectories: true)
        guard
            let enumerator = fileManager.enumerator(
                at: snapshotPath,
                includingPropertiesForKeys: [.isRegularFileKey, .isSymbolicLinkKey],
                options: [.skipsHiddenFiles]
            )
        else {
            return destination
        }
        while let fileURL = enumerator.nextObject() as? URL {
            let values = try fileURL.resourceValues(forKeys: [.isRegularFileKey, .isSymbolicLinkKey])
            guard values.isRegularFile == true || values.isSymbolicLink == true else {
                continue
            }
            let relativePath = relativePath(from: fileURL, baseDirectory: snapshotPath)
            let target = destination.appendingPathComponent(relativePath)
            try fileManager.createDirectory(
                at: target.deletingLastPathComponent(),
                withIntermediateDirectories: true
            )
            try? fileManager.removeItem(at: target)
            let resolvedSource = fileURL.resolvingSymlinksInPath()
            try fileManager.copyItem(at: resolvedSource, to: target)
        }
        return destination
    }

    /// Returns an existing snapshot path from cache for local-only operations.
    func cachedSnapshotPathForLocalFilesOnly(
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        matching globs: [String]
    ) -> URL? {
        if let completeSnapshot = cachedSnapshotPath(
            repo: repo,
            kind: kind,
            revision: revision,
            matching: globs
        ) {
            return completeSnapshot
        }
        guard let cache else {
            return nil
        }
        let resolvedCommitHash =
            isCommitHash(revision)
            ? revision
            : cache.resolveRevision(repo: repo, kind: kind, ref: revision) ?? revision
        guard let snapshotPath = try? cache.snapshotPath(repo: repo, kind: kind, commitHash: resolvedCommitHash) else {
            return nil
        }
        guard FileManager.default.fileExists(atPath: snapshotPath.path) else {
            return nil
        }
        guard !globs.isEmpty else {
            return snapshotPath
        }
        guard
            let enumerator = FileManager.default.enumerator(
                at: snapshotPath,
                includingPropertiesForKeys: [.isRegularFileKey, .isSymbolicLinkKey],
                options: [.skipsHiddenFiles]
            )
        else {
            return nil
        }
        while let fileURL = enumerator.nextObject() as? URL {
            let values = try? fileURL.resourceValues(forKeys: [.isRegularFileKey, .isSymbolicLinkKey])
            guard values?.isRegularFile == true || values?.isSymbolicLink == true else {
                continue
            }
            let relativePath = relativePath(from: fileURL, baseDirectory: snapshotPath)
            let hasMatch = globs.contains { glob in
                fnmatch(glob, relativePath, 0) == 0
            }
            if hasMatch {
                return snapshotPath
            }
        }
        return nil
    }

    /// Returns file size if the file exists, otherwise `0`.
    func fileSizeIfExists(at url: URL) -> Int64 {
        guard FileManager.default.fileExists(atPath: url.path) else {
            return 0
        }
        let attributes = try? FileManager.default.attributesOfItem(atPath: url.path)
        return (attributes?[.size] as? NSNumber)?.int64Value ?? 0
    }

    /// Returns a path relative to the provided base directory.
    func relativePath(from url: URL, baseDirectory: URL) -> String {
        func normalizedPath(_ path: String) -> String {
            // macOS temp directories can be represented as either /var/... or /private/var/...
            if path.hasPrefix("/private/var/") {
                return String(path.dropFirst("/private".count))
            }
            return path
        }

        let filePath = normalizedPath(url.path)
        let basePath = normalizedPath(baseDirectory.path)
        let basePathWithSlash = basePath.hasSuffix("/") ? basePath : basePath + "/"
        if filePath.hasPrefix(basePathWithSlash) {
            return String(filePath.dropFirst(basePathWithSlash.count))
        }
        return url.lastPathComponent
    }

    /// Downloads file data using Xet's content-addressable storage system.
    func downloadDataWithXet(
        repoPath: String,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        transport: FileDownloadTransport
    ) async throws -> Data? {
        #if HUGGINGFACE_ENABLE_XET
            guard
                let fileID = try await fetchXetFileID(
                    repoPath: repoPath,
                    repo: repo,
                    kind: kind,
                    revision: revision,
                    transport: transport
                )
            else {
                return nil
            }

            return try await Xet.withDownloader(
                refreshURL: xetRefreshURL(for: repo, kind: kind, revision: revision),
                hubToken: try? await httpClient.tokenProvider.getToken()
            ) { downloader in
                try await downloader.data(for: fileID)
            }
        #else
            _ = transport
            return nil
        #endif
    }

    /// Downloads a file using Xet's content-addressable storage system.
    @discardableResult
    func downloadFileWithXet(
        repoPath: String,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        destination: URL,
        progress: Progress?,
        transport: FileDownloadTransport
    ) async throws -> URL? {
        #if HUGGINGFACE_ENABLE_XET
            guard
                let fileID = try await fetchXetFileID(
                    repoPath: repoPath,
                    repo: repo,
                    kind: kind,
                    revision: revision,
                    transport: transport
                )
            else {
                return nil
            }

            try await XetDownloadProgress.track(progress) { report in
                try await Xet.withDownloader(
                    refreshURL: xetRefreshURL(for: repo, kind: kind, revision: revision),
                    hubToken: try? await httpClient.tokenProvider.getToken()
                ) { downloader in
                    try await downloader.download(fileID, to: destination, progress: report)
                }
            }

            return destination
        #else
            _ = transport
            return nil
        #endif
    }

    /// Fetch the Xet file ID for a given repository, path, and revision.
    /// - Parameters:
    ///   - repoPath: Path to file
    ///   - repo: Repository identifier
    ///   - kind: Kind of repository
    ///   - revision: Git revision
    ///   - transport: Transport to use
    /// - Returns: Xet file ID
    /// - Throws: Error if the file ID cannot be fetched
    func fetchXetFileID(
        repoPath: String,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        transport: FileDownloadTransport
    ) async throws -> String? {
        let url = repositoryURL(repo, kind: kind)
            .appending(path: "resolve")
            .appending(component: revision)
            .appending(path: repoPath)
        let request = try await httpClient.createRequest(
            .head,
            url: url,
            cachePolicy: .reloadIgnoringLocalCacheData
        )

        #if canImport(FoundationNetworking)
            let (_, response) = try await metadataSession.data(for: request)
        #else
            let (_, response) = try await session.data(for: request, delegate: SameHostRedirectDelegate.shared)
        #endif
        guard let metadata = XetFileMetadata(response: response) else {
            return nil
        }

        if !transport.shouldUseXet(
            fileSizeBytes: metadata.fileSizeBytes,
            minimumFileSizeBytes: xetMinimumFileSizeBytes
        ) {
            return nil
        }

        return metadata.fileID
    }

    /// Generate the Xet refresh URL for a given repository, kind, and revision.
    func xetRefreshURL(for repo: Repo.ID, kind: Repo.Kind, revision: String) -> URL {
        httpClient.host
            .appending(path: "api/\(kind.pluralized)/\(repo)/xet-read-token")
            .appending(component: revision)
    }

    /// Fetch metadata without following cross-host redirects.
    ///
    /// This captures `X-Linked-Etag` and `X-Repo-Commit` before a potential CDN redirect.
    func fetchFileMetadata(url: URL) async throws -> FileMetadata? {
        let request = try await httpClient.createRequest(.head, url: url)
        #if canImport(FoundationNetworking)
            let (_, response) = try await metadataSession.data(for: request)
        #else
            let (_, response) = try await session.data(for: request, delegate: SameHostRedirectDelegate.shared)
        #endif
        guard let httpResponse = response as? HTTPURLResponse,
            (200 ..< 400).contains(httpResponse.statusCode)
        else { return nil }
        return FileMetadata(response: response)
    }

    /// Validates a snapshot entry path before writing to local disk.
    func validateSnapshotEntryPath(_ path: String) throws {
        guard !path.trimmingCharacters(in: .whitespaces).isEmpty else {
            throw HubCacheError.invalidPathComponent(path)
        }
        if path.contains("\0") || path.contains("\\") || path.hasPrefix("/") {
            throw HubCacheError.invalidPathComponent(path)
        }
        let components = path.split(separator: "/", omittingEmptySubsequences: false)
        guard components.allSatisfy({ !$0.isEmpty && $0 != ".." }) else {
            throw HubCacheError.invalidPathComponent(path)
        }
    }
}

// MARK: - Same-Host Redirect Delegate

/// Follows same-host redirects while blocking cross-host redirects.
final class SameHostRedirectDelegate: NSObject, URLSessionTaskDelegate, @unchecked Sendable {
    static let shared = SameHostRedirectDelegate()

    private override init() {
        super.init()
    }

    func urlSession(
        _: URLSession,
        task: URLSessionTask,
        willPerformHTTPRedirection _: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping (URLRequest?) -> Void
    ) {
        guard let originalHost = task.originalRequest?.url?.host,
            let newHost = request.url?.host
        else {
            completionHandler(nil)
            return
        }
        completionHandler(originalHost == newHost ? request : nil)
    }
}

extension URLSession {
    /// Fetches a metadata response, and follows a redirect only to the same scheme, host, and port.
    ///
    /// This method doesn't use `data(for:)`.
    /// When a refused redirect comes after another redirect,
    /// `URLSession` sometimes completes the task with neither a response nor an error,
    /// and `data(for:)` stops the process.
    func metadataResponse(for request: URLRequest) async throws -> (Data, URLResponse) {
        let (results, continuation) = AsyncThrowingStream.makeStream(of: (Data, URLResponse).self)
        let task = dataTask(with: request) { data, response, error in
            if let error { return continuation.finish(throwing: error) }
            guard let response else {
                return continuation.finish(throwing: URLError(.badServerResponse))
            }
            continuation.yield((data ?? Data(), response))
            continuation.finish()
        }
        // The session's delegate can start or cancel a task when the session creates it.
        // `URLSession` raises an exception when a task that has started gets a delegate.
        switch task.state {
        case .suspended:
            task.delegate = HubMetadataRedirectDelegate()
        case .running:
            task.cancel()
            throw HTTPClientError.requestError("The session's delegate must not start a metadata request")
        default:
            break
        }
        return try await withTaskCancellationHandler {
            task.resume()
            for try await result in results { return result }
            // Only the cancellation of the Swift task ends the stream with neither data nor an error.
            throw URLError(.cancelled)
        } onCancel: {
            task.cancel()
        }
    }
}

/// Refuses each redirect to another origin than that of the task's first request.
///
/// `URLSession` sends a task's delegate only the messages that it implements,
/// and sends the others to the session's delegate.
private final class HubMetadataRedirectDelegate: NSObject, URLSessionTaskDelegate {
    /// Lets the session's delegate decide about a redirect to the same origin, if it implements this method.
    func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping @Sendable (URLRequest?) -> Void
    ) {
        let original = task.originalRequest?.url
        let finish: @Sendable (URLRequest?) -> Void = { request in
            if let request, !Self.isAllowed(request, from: original) {
                completionHandler(nil)
            } else {
                completionHandler(request)
            }
        }
        guard Self.isAllowed(request, from: original) else { return finish(request) }

        #if canImport(FoundationNetworking)
            guard let delegate = session.delegate as? any URLSessionTaskDelegate else { return finish(request) }
            delegate.urlSession(
                session,
                task: task,
                willPerformHTTPRedirection: response,
                newRequest: request,
                completionHandler: finish
            )
        #else
            // `URLSession` asks every delegate that responds to this message, whatever its class declares,
            // so this checks for the method and not for a conformance, which `as?` needs.
            let method = #selector(
                URLSessionTaskDelegate.urlSession(_:task:willPerformHTTPRedirection:newRequest:completionHandler:)
            )
            guard let delegate = session.delegate, delegate.responds(to: method) else { return finish(request) }
            unsafeBitCast(delegate, to: (any URLSessionTaskDelegate).self).urlSession?(
                session,
                task: task,
                willPerformHTTPRedirection: response,
                newRequest: request,
                completionHandler: finish
            )
        #endif
    }

    private static func isAllowed(_ request: URLRequest, from original: URL?) -> Bool {
        guard let original, let target = request.url else { return false }
        return haveSameOrigin(original, target)
    }
}

// MARK: -

private extension FileManager {
    /// Read metadata about a file in the local directory.
    func readDownloadMetadata(at metadataPath: URL) -> LocalDownloadFileMetadata? {
        guard fileExists(atPath: metadataPath.path) else {
            return nil
        }

        do {
            let contents = try String(contentsOf: metadataPath, encoding: .utf8)
            let lines = contents.components(separatedBy: .newlines)

            guard lines.count >= 3 else {
                try? removeItem(at: metadataPath)
                return nil
            }

            let commitHash = lines[0].trimmingCharacters(in: .whitespacesAndNewlines)
            let etag = lines[1].trimmingCharacters(in: .whitespacesAndNewlines)

            guard let timestamp = Double(lines[2].trimmingCharacters(in: .whitespacesAndNewlines))
            else {
                try? removeItem(at: metadataPath)
                return nil
            }

            let timestampDate = Date(timeIntervalSince1970: timestamp)
            let filename = metadataPath.lastPathComponent.replacingOccurrences(
                of: ".metadata",
                with: ""
            )

            return LocalDownloadFileMetadata(
                commitHash: commitHash,
                etag: etag,
                filename: filename,
                timestamp: timestampDate
            )
        } catch {
            try? removeItem(at: metadataPath)
            return nil
        }
    }

    /// Write metadata about a downloaded file.
    func writeDownloadMetadata(commitHash: String, etag: String, to metadataPath: URL) throws {
        let metadataContent = "\(commitHash)\n\(etag)\n\(Date().timeIntervalSince1970)\n"
        try createDirectory(
            at: metadataPath.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )
        try metadataContent.write(to: metadataPath, atomically: true, encoding: .utf8)
    }

    /// Compute SHA256 hash of a file.
    func computeFileHash(at url: URL) throws -> String {
        guard let fileHandle = try? FileHandle(forReadingFrom: url) else {
            throw HTTPClientError.unexpectedError("Unable to open file: \(url.path)")
        }

        defer {
            try? fileHandle.close()
        }

        var hasher = SHA256()
        let chunkSize = 1024 * 1024

        #if canImport(Darwin)
            while autoreleasepool(invoking: {
                guard let nextChunk = try? fileHandle.read(upToCount: chunkSize),
                    !nextChunk.isEmpty
                else {
                    return false
                }

                hasher.update(data: nextChunk)
                return true
            }) {}
        #else
            while true {
                guard let nextChunk = try? fileHandle.read(upToCount: chunkSize),
                    !nextChunk.isEmpty
                else {
                    break
                }

                hasher.update(data: nextChunk)
            }
        #endif

        let digest = hasher.finalize()
        return digest.map { String(format: "%02x", $0) }.joined()
    }
}

// MARK: -

private extension URL {
    var mimeType: String? {
        #if canImport(UniformTypeIdentifiers)
            guard let uti = UTType(filenameExtension: pathExtension) else {
                return nil
            }
            return uti.preferredMIMEType
        #else
            // Fallback MIME type lookup for Linux
            let ext = pathExtension.lowercased()
            switch ext {
            // MARK: - JSON
            case "json":
                return "application/json"
            // MARK: - Text
            case "txt":
                return "text/plain"
            case "md":
                return "text/markdown"
            case "csv":
                return "text/csv"
            case "tsv":
                return "text/tab-separated-values"
            // MARK: - HTML and Markup
            case "html", "htm":
                return "text/html"
            case "xml":
                return "application/xml"
            case "svg":
                return "image/svg+xml"
            case "yaml", "yml":
                return "application/x-yaml"
            case "toml":
                return "application/toml"
            // MARK: - Code
            case "js":
                return "application/javascript"
            case "py":
                return "text/x-python"
            case "swift":
                return "text/x-swift"
            case "css":
                return "text/css"
            case "ipynb":
                return "application/x-ipynb+json"
            // MARK: - Archives and Compressed
            case "zip":
                return "application/zip"
            case "gz", "gzip":
                return "application/gzip"
            case "tar":
                return "application/x-tar"
            case "bz2":
                return "application/x-bzip2"
            case "7z":
                return "application/x-7z-compressed"
            // MARK: - PDF and Documents
            case "pdf":
                return "application/pdf"
            // MARK: - Images
            case "png":
                return "image/png"
            case "jpg", "jpeg":
                return "image/jpeg"
            case "gif":
                return "image/gif"
            case "webp":
                return "image/webp"
            case "bmp":
                return "image/bmp"
            case "tiff", "tif":
                return "image/tiff"
            // MARK: - Audio
            case "m4a":
                return "audio/mp4"
            case "mp3":
                return "audio/mpeg"
            case "wav":
                return "audio/wav"
            case "flac":
                return "audio/flac"
            case "ogg":
                return "audio/ogg"
            // MARK: - Video
            case "mp4":
                return "video/mp4"
            case "webm":
                return "video/webm"
            // MARK: - ML/Model/Raw Data
            case "bin", "safetensors", "gguf", "ggml":
                return "application/octet-stream"
            case "pt", "pth":
                return "application/octet-stream"
            case "onnx":
                return "application/octet-stream"
            case "ckpt":
                return "application/octet-stream"
            case "npz":
                return "application/octet-stream"
            // MARK: - Default
            default:
                return "application/octet-stream"
            }
        #endif
    }
}

// MARK: -

private func isCommitHash(_ revision: String) -> Bool {
    revision.count == 40 && revision.allSatisfy(\.isHexDigit)
}

/// A resolve response describes an existing file when it succeeds,
/// or when a redirect still carries Hub file metadata.
/// An ETag alone is not enough: a login page can send one too.
private func responseDescribesExistingFile(
    _ response: HTTPURLResponse,
    metadata: FileMetadata?
) -> Bool {
    if (200 ..< 300).contains(response.statusCode) {
        return true
    }
    guard (300 ..< 400).contains(response.statusCode) else {
        return false
    }
    return metadata?.commitHash != nil
        || response.value(forHTTPHeaderField: "X-Linked-Size") != nil
}

/// Prefer the Hub linked size, then the Content-Range total.
/// A 206 response's Content-Length is the range length, not the file size.
private func fileSize(from response: HTTPURLResponse, metadata: FileMetadata?) -> Int64? {
    if let linkedSize = response.value(forHTTPHeaderField: "X-Linked-Size").flatMap(Int64.init),
        linkedSize >= 0
    {
        return linkedSize
    }
    if let total = DownloadContentRange(response.value(forHTTPHeaderField: "Content-Range"))?.total {
        return total
    }
    return metadata?.size
}

/// The Hub now sends X-Linked-Size for regular files too.
/// LFS files use a SHA-256 ETag, an Xet hash, or a legacy LFS link relation.
private func fileIsLFS(_ response: HTTPURLResponse, etag: String?) -> Bool {
    if let hash = response.value(forHTTPHeaderField: "X-Xet-Hash")?
        .trimmingCharacters(in: .whitespacesAndNewlines),
        !hash.isEmpty
    {
        return true
    }
    if let link = response.value(forHTTPHeaderField: "Link"),
        link.contains("rel=\"lfs\"") || link.contains("rel='lfs'")
    {
        return true
    }
    guard let etag else { return false }
    let normalized = etag.trimmingCharacters(in: CharacterSet(charactersIn: "\""))
    return normalized.count == 64 && normalized.allSatisfy(\.isHexDigit)
}
