import Crypto
import Foundation

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

/// A cache manager for Hugging Face Hub files.
///
/// `HubCache` implements a Python-compatible cache structure
/// that allows sharing cached files between Swift and Python Hugging Face clients.
/// The cache uses content-addressed storage with symlinks
/// to efficiently store and share files across multiple revisions.
///
/// ## Cache Structure
///
/// The cache follows the Python `huggingface_hub` layout:
///
/// ```
/// ~/.cache/huggingface/hub/
/// ├── models--<namespace>--<repo>/
/// │   ├── blobs/
/// │   │   └── <etag>           # actual file content
/// │   ├── refs/
/// │   │   └── main             # contains commit hash
/// │   └── snapshots/
/// │       └── <commit_hash>/
/// │           └── <filename>   # symlink → ../../blobs/<etag>
/// ```
///
/// ## Endpoints
///
/// Each cache belongs to one Hub endpoint, set by `endpoint`.
/// Entries for the default `https://huggingface.co` endpoint use the layout above,
/// directly in `cacheDirectory`, so the cache stays compatible with Python clients.
/// Entries for any other endpoint go in their own directory:
///
/// ```
/// ~/.cache/huggingface/hub/
/// └── .endpoints/
///     └── <sha256 of the normalized endpoint URL>/
///         └── models--<namespace>--<repo>/
/// ```
///
/// The normalized URL contains the scheme, host, port, and base path of the endpoint.
/// It does not contain credentials, a query, or a fragment.
/// So two endpoints that differ only in host, port, or base path
/// never read each other's files.
/// A cache for a custom endpoint does not read entries in the shared layout,
/// because those entries do not record which endpoint they came from.
///
/// ``HubClient`` scopes its cache to its own host,
/// so you usually don't set the endpoint yourself.
///
/// ## Cache Location
///
/// The cache location is determined by `CacheLocationProvider`, which by default
/// checks in the following order:
/// 1. `HF_HUB_CACHE` environment variable
/// 2. `HF_HOME` environment variable + `/hub`
/// 3. `~/.cache/huggingface/hub` (non-sandboxed macOS) or
///    `Library/Caches/huggingface/hub` (sandboxed Apple apps and other platforms)
///
/// ## Usage
///
/// ```swift
/// // Use default cache (auto-detected location)
/// let cache = HubCache.default
///
/// // Use a custom cache location
/// let customCache = HubCache(location: .fixed(directory: myCustomURL))
///
/// // Or with a path string
/// let pathCache = HubCache(location: .init(path: "~/my-hf-cache"))
///
/// // Check if a file is cached
/// if let cachedPath = cache.cachedFilePath(
///     repo: "openai-community/gpt2",
///     kind: .model,
///     revision: "main",
///     filename: "config.json"
/// ) {
///     let data = try Data(contentsOf: cachedPath)
/// }
///
/// // Store a file in cache
/// try cache.storeFile(
///     at: downloadedFileURL,
///     repo: "openai-community/gpt2",
///     kind: .model,
///     revision: "abc123...",
///     filename: "config.json",
///     etag: "abc123def456"
/// )
/// ```
public struct HubCache: Sendable {
    /// The default cache instance using auto-detected cache directory.
    public static let `default` = HubCache()

    /// The root directory of the cache.
    public let cacheDirectory: URL

    /// The location provider used to determine the cache directory.
    public let locationProvider: CacheLocationProvider

    /// The Hub endpoint whose entries this cache reads and writes.
    public let endpoint: URL

    /// The directory that contains the repository directories for `endpoint`.
    ///
    /// For the default Hub endpoint, this is `cacheDirectory`.
    /// For other endpoints, it is a directory under `cacheDirectory/.endpoints`.
    public let endpointDirectory: URL

    /// Creates a cache manager with the specified location provider.
    ///
    /// - Parameters:
    ///   - location: The location provider for determining the cache directory.
    ///     Defaults to `.environment` for auto-detection from environment variables.
    ///   - endpoint: The Hub endpoint whose entries the cache reads and writes.
    ///     Defaults to ``HubClient/defaultHost``.
    public init(
        location: CacheLocationProvider = .environment,
        endpoint: URL = HubClient.defaultHost
    ) {
        self.init(
            locationProvider: location,
            cacheDirectory: location.resolve() ?? Self.fallbackDirectory,
            endpoint: endpoint
        )
    }

    /// Creates a cache manager with the specified cache directory.
    ///
    /// - Parameters:
    ///   - cacheDirectory: The root directory for the cache.
    ///   - endpoint: The Hub endpoint whose entries the cache reads and writes.
    ///     Defaults to ``HubClient/defaultHost``.
    public init(cacheDirectory: URL, endpoint: URL = HubClient.defaultHost) {
        self.init(
            locationProvider: .fixed(directory: cacheDirectory),
            cacheDirectory: cacheDirectory,
            endpoint: endpoint
        )
    }

    private init(locationProvider: CacheLocationProvider, cacheDirectory: URL, endpoint: URL) {
        self.locationProvider = locationProvider
        self.cacheDirectory = cacheDirectory
        self.endpoint = endpoint
        if let identifier = Self.endpointIdentifier(for: endpoint) {
            self.endpointDirectory =
                cacheDirectory
                .appendingPathComponent(".endpoints")
                .appendingPathComponent(identifier)
        } else {
            self.endpointDirectory = cacheDirectory
        }
    }

    /// Returns a cache with the same directory that reads and writes entries for `endpoint`.
    func scoped(to endpoint: URL) -> HubCache {
        HubCache(locationProvider: locationProvider, cacheDirectory: cacheDirectory, endpoint: endpoint)
    }

    /// Returns the endpoint's URL with only its scheme, host, port, and base path.
    ///
    /// The scheme and host are lowercase, a default port is omitted,
    /// and trailing slashes are removed from the path.
    /// Credentials, the query, and the fragment are removed.
    static func normalizedEndpoint(_ endpoint: URL) -> String {
        let components = URLComponents(url: endpoint, resolvingAgainstBaseURL: true)
        let scheme = (components?.scheme ?? "").lowercased()
        var host = (components?.percentEncodedHost ?? "").lowercased()
        if host.contains(":") && !host.hasPrefix("[") {
            host = "[\(host)]"
        }
        var port = ""
        if let value = components?.port, value != Self.defaultPort(forScheme: scheme) {
            port = ":\(value)"
        }
        var path = components?.percentEncodedPath ?? ""
        while path.hasSuffix("/") {
            path.removeLast()
        }
        return "\(scheme)://\(host)\(port)\(path)"
    }

    /// Returns the name of the directory for the endpoint's entries,
    /// or `nil` for the default Hub endpoint, whose entries use the shared layout.
    static func endpointIdentifier(for endpoint: URL) -> String? {
        let normalized = normalizedEndpoint(endpoint)
        guard normalized != normalizedEndpoint(HubClient.defaultHost) else {
            return nil
        }
        return SHA256.hash(data: Data(normalized.utf8))
            .map { String(format: "%02x", $0) }
            .joined()
    }

    private static func defaultPort(forScheme scheme: String) -> Int? {
        switch scheme {
        case "https": 443
        case "http": 80
        default: nil
        }
    }

    /// The fallback cache directory when resolution fails.
    private static var fallbackDirectory: URL {
        CacheLocationProvider.defaultCacheDirectory()
    }

    // MARK: - Repository Path

    /// Returns the cache directory for a specific repository.
    ///
    /// The directory name follows the Python format: `<kind>--<namespace>--<repo>`
    /// For example: `models--openai-community--gpt2`
    /// The directory is in `endpointDirectory`.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier (e.g., "openai-community/gpt2").
    ///   - kind: The kind of repository.
    /// - Returns: The URL to the repository's cache directory.
    public func repoDirectory(repo: Repo.ID, kind: Repo.Kind) -> URL {
        let repoName = repo.description.replacingOccurrences(of: "/", with: "--")
        let dirName = "\(kind.pluralized)--\(repoName)"
        return endpointDirectory.appendingPathComponent(dirName)
    }

    /// Returns the blobs directory for a repository.
    public func blobsDirectory(repo: Repo.ID, kind: Repo.Kind) -> URL {
        repoDirectory(repo: repo, kind: kind).appendingPathComponent("blobs")
    }

    /// Returns the metadata directory for a repository.
    ///
    /// Metadata files are stored outside snapshot directories so snapshots only
    /// contain repository files.
    public func metadataDirectory(repo: Repo.ID, kind: Repo.Kind) -> URL {
        let repoName = repo.description.replacingOccurrences(of: "/", with: "--")
        let dirName = "\(kind.pluralized)--\(repoName)"
        return
            endpointDirectory
            .appendingPathComponent(".metadata")
            .appendingPathComponent(dirName)
    }

    /// Returns the refs directory for a repository.
    public func refsDirectory(repo: Repo.ID, kind: Repo.Kind) -> URL {
        repoDirectory(repo: repo, kind: kind).appendingPathComponent("refs")
    }

    /// Returns the snapshots directory for a repository.
    public func snapshotsDirectory(repo: Repo.ID, kind: Repo.Kind) -> URL {
        repoDirectory(repo: repo, kind: kind).appendingPathComponent("snapshots")
    }

    /// Returns the lock-file base path in the `.locks` hierarchy for a cache path.
    ///
    /// For paths within `cacheDirectory`, this mirrors the relative layout under
    /// `<cacheDirectory>/.locks/...`.
    /// For paths outside the cache directory, the original path is returned.
    public func lockPath(for path: URL) -> URL {
        let cachePath = cacheDirectory.standardizedFileURL.path
        let targetPath = path.standardizedFileURL.path
        let cachePrefix = cachePath.hasSuffix("/") ? cachePath : cachePath + "/"
        guard targetPath.hasPrefix(cachePrefix) else {
            return path
        }

        let relativePath = String(targetPath.dropFirst(cachePrefix.count))
        return
            cacheDirectory
            .appendingPathComponent(".locks")
            .appendingPathComponent(relativePath)
    }

    // MARK: - Revision Resolution

    /// Resolves a reference (branch/tag) to its commit hash.
    ///
    /// Reads the refs file to get the commit hash for a given reference.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - ref: The reference name (e.g., "main").
    /// - Returns: The commit hash if found, `nil` otherwise.
    public func resolveRevision(repo: Repo.ID, kind: Repo.Kind, ref: String) -> String? {
        let refsDirectory = refsDirectory(repo: repo, kind: kind)
        // Refs may be nested (e.g. "refs/pr/5"), but must stay within the refs directory.
        guard (try? validateFilename(ref, withinDirectory: refsDirectory)) != nil else {
            return nil
        }
        let refFile = refsDirectory.appendingPathComponent(ref)
        guard let contents = try? String(contentsOf: refFile, encoding: .utf8) else {
            return nil
        }
        return contents.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    /// Updates the reference file with a new commit hash.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - ref: The reference name (e.g., "main", "refs/pr/5").
    ///   - commit: The commit hash to store.
    public func updateRef(repo: Repo.ID, kind: Repo.Kind, ref: String, commit: String) throws {
        let refsDir = refsDirectory(repo: repo, kind: kind)
        let refFile = refsDir.appendingPathComponent(ref)

        // Create parent directories for nested refs (e.g., "refs/pr/5")
        try FileManager.default.createDirectory(
            at: refFile.deletingLastPathComponent(),
            withIntermediateDirectories: true
        )

        try commit.write(to: refFile, atomically: true, encoding: .utf8)
    }

    // MARK: - Cache Lookup

    /// Returns the path to a cached file if it exists.
    ///
    /// This method checks if a file is cached for the given repository and revision.
    /// It first resolves the revision (if it's a branch name) to a commit hash,
    /// then looks for the file in the snapshots directory.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - revision: The revision (commit hash or branch name).
    ///   - filename: The filename within the repository.
    /// - Returns: The URL to the cached file if found, `nil` otherwise.
    public func cachedFilePath(
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        filename: String
    ) -> URL? {
        // Try to resolve the revision if it looks like a branch name
        let commitHash: String
        if isCommitHash(revision) {
            commitHash = revision
        } else if let resolved = resolveRevision(repo: repo, kind: kind, ref: revision) {
            commitHash = resolved
        } else {
            // Can't resolve revision, not cached
            return nil
        }

        let snapshotsDirectory = snapshotsDirectory(repo: repo, kind: kind)
        // Reject filenames that would escape the cache directory (e.g. "../../secret").
        guard (try? validateFilename(filename, withinDirectory: snapshotsDirectory)) != nil else {
            return nil
        }

        let snapshotFile =
            snapshotsDirectory
            .appendingPathComponent(commitHash)
            .appendingPathComponent(filename)

        // Check if the snapshot file exists (could be symlink or regular file)
        if FileManager.default.fileExists(atPath: snapshotFile.path) {
            return snapshotFile
        }

        return nil
    }

    /// Returns the path to a cached blob by its etag.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - etag: The normalized etag of the blob.
    /// - Returns: The URL to the blob if it exists, `nil` otherwise.
    public func cachedBlobPath(repo: Repo.ID, kind: Repo.Kind, etag: String) -> URL? {
        let normalizedEtag = normalizeEtag(etag)
        let blobPath = blobsDirectory(repo: repo, kind: kind)
            .appendingPathComponent(normalizedEtag)

        if FileManager.default.fileExists(atPath: blobPath.path) {
            return blobPath
        }

        return nil
    }

    /// Returns a validated blob path for an etag.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - etag: The etag used for content addressing.
    /// - Returns: The URL to the blob path.
    /// - Throws: `HubCacheError.invalidPathComponent` when etag is unsafe.
    public func blobPath(repo: Repo.ID, kind: Repo.Kind, etag: String) throws -> URL {
        let normalizedEtag = normalizeEtag(etag)
        try validatePathComponent(normalizedEtag)
        return blobsDirectory(repo: repo, kind: kind)
            .appendingPathComponent(normalizedEtag)
    }

    /// Returns a validated path for an incomplete blob download.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - etag: The etag used for content addressing.
    /// - Returns: The URL to the incomplete blob path (`<etag>.incomplete`).
    /// - Throws: `HubCacheError.invalidPathComponent` when etag is unsafe.
    public func incompleteBlobPath(repo: Repo.ID, kind: Repo.Kind, etag: String) throws -> URL {
        let normalizedEtag = normalizeEtag(etag)
        try validatePathComponent(normalizedEtag)
        return blobsDirectory(repo: repo, kind: kind)
            .appendingPathComponent("\(normalizedEtag).incomplete")
    }

    /// Returns a validated snapshot directory path for a commit hash.
    ///
    /// - Parameters:
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - commitHash: The commit hash directory name under snapshots.
    /// - Returns: The URL to the snapshot directory for that commit.
    /// - Throws: `HubCacheError.invalidPathComponent` when commit hash is unsafe.
    public func snapshotPath(repo: Repo.ID, kind: Repo.Kind, commitHash: String) throws -> URL {
        try validatePathComponent(commitHash)
        return snapshotsDirectory(repo: repo, kind: kind)
            .appendingPathComponent(commitHash)
    }

    // MARK: - File Storage

    /// Stores a file in the cache.
    ///
    /// This method:
    /// 1. Copies the file to the blobs directory (content-addressed by etag)
    /// 2. Creates a symlink in the snapshots directory pointing to the blob
    /// 3. Updates the refs file if the revision is a branch name
    ///
    /// On platforms that don't support symlinks (like some Windows configurations),
    /// the file is copied directly to the snapshots directory instead.
    ///
    /// File locking is used to coordinate concurrent access to blob files,
    /// preventing race conditions when multiple processes download the same file.
    ///
    /// - Parameters:
    ///   - sourceURL: The URL of the file to store.
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - revision: The commit hash for this file.
    ///   - filename: The filename within the repository.
    ///   - etag: The etag of the file (used for content addressing).
    ///   - ref: Optional reference name to update (e.g., "main").
    public func storeFile(
        at sourceURL: URL,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        filename: String,
        etag: String,
        ref: String? = nil
    ) async throws {
        let normalizedEtag = normalizeEtag(etag)

        // Validate path components to prevent path traversal attacks
        try validatePathComponent(normalizedEtag)
        try validatePathComponent(revision)

        // Create directories
        let blobsDir = blobsDirectory(repo: repo, kind: kind)
        let snapshotsDir = snapshotsDirectory(repo: repo, kind: kind)
            .appendingPathComponent(revision)

        // Validate filename before creating directories or writing files
        try validateFilename(filename, withinDirectory: snapshotsDir)

        try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
        try FileManager.default.createDirectory(at: snapshotsDir, withIntermediateDirectories: true)

        // Store blob (content-addressed) with file locking
        let blobPath = blobsDir.appendingPathComponent(normalizedEtag)
        let lock = FileLock(path: lockPath(for: blobPath))

        try await lock.withLock {
            if !FileManager.default.fileExists(atPath: blobPath.path) {
                try FileManager.default.copyItem(at: sourceURL, to: blobPath)
            }
        }

        // Create snapshot entry (symlink or copy)
        let snapshotPath = snapshotsDir.appendingPathComponent(filename)

        // Create parent directories for nested filenames
        let snapshotParent = snapshotPath.deletingLastPathComponent()
        if snapshotParent != snapshotsDir {
            try FileManager.default.createDirectory(
                at: snapshotParent,
                withIntermediateDirectories: true
            )
        }

        // Remove existing snapshot entry if present
        try? FileManager.default.removeItem(at: snapshotPath)

        // Try to create symlink, fall back to copy
        let relativeBlobPath = relativePathToBlob(filename: filename, blobName: normalizedEtag)
        if !createSymlink(at: snapshotPath, pointingTo: relativeBlobPath) {
            // Symlinks not supported, copy the file instead
            try FileManager.default.copyItem(at: blobPath, to: snapshotPath)
        }

        // Update ref if provided
        if let ref = ref {
            try updateRef(repo: repo, kind: kind, ref: ref, commit: revision)
        }
    }

    /// Stores data directly in the cache.
    ///
    /// File locking is used to coordinate concurrent access to blob files,
    /// preventing race conditions when multiple processes download the same file.
    ///
    /// - Parameters:
    ///   - data: The data to store.
    ///   - repo: The repository identifier.
    ///   - kind: The kind of repository.
    ///   - revision: The commit hash for this file.
    ///   - filename: The filename within the repository.
    ///   - etag: The etag of the file.
    ///   - ref: Optional reference name to update.
    public func storeData(
        _ data: Data,
        repo: Repo.ID,
        kind: Repo.Kind,
        revision: String,
        filename: String,
        etag: String,
        ref: String? = nil
    ) async throws {
        let normalizedEtag = normalizeEtag(etag)

        // Validate path components to prevent path traversal attacks
        try validatePathComponent(normalizedEtag)
        try validatePathComponent(revision)

        // Create directories
        let blobsDir = blobsDirectory(repo: repo, kind: kind)
        let snapshotsDir = snapshotsDirectory(repo: repo, kind: kind)
            .appendingPathComponent(revision)

        // Validate filename before creating directories or writing files
        try validateFilename(filename, withinDirectory: snapshotsDir)

        try FileManager.default.createDirectory(at: blobsDir, withIntermediateDirectories: true)
        try FileManager.default.createDirectory(at: snapshotsDir, withIntermediateDirectories: true)

        // Store blob with file locking
        let blobPath = blobsDir.appendingPathComponent(normalizedEtag)
        let lock = FileLock(path: lockPath(for: blobPath))

        try await lock.withLock {
            if !FileManager.default.fileExists(atPath: blobPath.path) {
                try data.write(to: blobPath, options: .atomic)
            }
        }

        // Create snapshot entry
        let snapshotPath = snapshotsDir.appendingPathComponent(filename)

        // Create parent directories for nested filenames
        let snapshotParent = snapshotPath.deletingLastPathComponent()
        if snapshotParent != snapshotsDir {
            try FileManager.default.createDirectory(
                at: snapshotParent,
                withIntermediateDirectories: true
            )
        }

        // Remove existing snapshot entry if present
        try? FileManager.default.removeItem(at: snapshotPath)

        // Try to create symlink, fall back to copy
        let relativeBlobPath = relativePathToBlob(filename: filename, blobName: normalizedEtag)
        if !createSymlink(at: snapshotPath, pointingTo: relativeBlobPath) {
            try data.write(to: snapshotPath, options: .atomic)
        }

        // Update ref if provided
        if let ref = ref {
            try updateRef(repo: repo, kind: kind, ref: ref, commit: revision)
        }
    }

    // MARK: -

    /// Normalizes an etag by removing quotes and the "W/" prefix.
    ///
    /// Python's huggingface_hub strips these when using etags as blob names.
    ///
    /// - Parameter etag: The raw etag from the HTTP response.
    /// - Returns: The normalized etag suitable for use as a filename.
    public func normalizeEtag(_ etag: String) -> String {
        var normalized = etag

        // Remove weak validator prefix
        if normalized.hasPrefix("W/") {
            normalized = String(normalized.dropFirst(2))
        }

        // Remove surrounding quotes
        normalized = normalized.trimmingCharacters(in: CharacterSet(charactersIn: "\""))

        return normalized
    }

    /// Checks if a string looks like a commit hash (40 hex characters).
    private func isCommitHash(_ string: String) -> Bool {
        guard string.count == 40 else { return false }
        return string.allSatisfy { $0.isHexDigit }
    }

    /// Validates that a path component is safe and does not allow path traversal.
    ///
    /// This prevents attacks where malicious servers could send crafted ETag,
    /// revision, or filename values to write files outside the cache directory.
    ///
    /// - Parameters:
    ///   - value: The path value to validate.
    ///   - allowSlashes: Whether to allow forward slashes (for nested filenames).
    ///   - baseDirectory: If provided, validates the resolved path stays within this directory.
    /// - Throws: `HubCacheError.invalidPathComponent` if the value is unsafe.
    private func validatePathValue(
        _ value: String,
        allowSlashes: Bool = false,
        withinDirectory baseDirectory: URL? = nil
    ) throws {
        guard !value.trimmingCharacters(in: .whitespaces).isEmpty else {
            throw HubCacheError.invalidPathComponent(value)
        }

        if value.contains("\0") {
            throw HubCacheError.invalidPathComponent(value)
        }

        if value.contains("\\") {
            throw HubCacheError.invalidPathComponent(value)
        }

        if allowSlashes {
            if value.hasPrefix("/") {
                throw HubCacheError.invalidPathComponent(value)
            }
            let components = value.split(separator: "/", omittingEmptySubsequences: false)
            for component in components {
                if component == ".." || component.isEmpty {
                    throw HubCacheError.invalidPathComponent(value)
                }
            }
        } else {
            if value.contains("..") || value.contains("/") {
                throw HubCacheError.invalidPathComponent(value)
            }
        }

        if let baseDirectory = baseDirectory {
            let resolvedPath = baseDirectory.appendingPathComponent(value).standardized
            let basePath = baseDirectory.standardized.path
            guard resolvedPath.path.hasPrefix(basePath + "/") || resolvedPath.path == basePath else {
                throw HubCacheError.invalidPathComponent(value)
            }
        }
    }

    /// Validates that a path component (etag, revision) is safe.
    private func validatePathComponent(_ component: String) throws {
        try validatePathValue(component, allowSlashes: false)
    }

    /// Validates that a filename path is safe and remains within the base directory.
    private func validateFilename(_ filename: String, withinDirectory baseDirectory: URL) throws {
        try validatePathValue(filename, allowSlashes: true, withinDirectory: baseDirectory)
    }

    /// Calculates the relative path from a snapshot file to its blob.
    ///
    /// The path needs to go up to the repo directory, then into blobs.
    /// For a file at `snapshots/<commit>/<filename>`, the path is `../../blobs/<etag>`.
    /// For nested files like `snapshots/<commit>/path/to/file`, we need more `..`.
    ///
    /// The depth comes from `filename`, not from the last `snapshots` component of the
    /// full path: a repo path can contain a `snapshots` directory of its own, as in
    /// `models--org--name/snapshots/<hash>/config.json`.
    private func relativePathToBlob(filename: String, blobName: String) -> String {
        // Split on the slash byte, not on `Character`s:
        // a slash followed by a combining mark, as in "dir/\u{0301}file",
        // forms one `Character` and would hide a directory level.
        // Validation rejects empty and ".." components; "." does not change the depth.
        let slash = UInt8(ascii: "/")
        let dot = Array(".".utf8)
        let directories =
            filename.utf8.split(separator: slash).filter { !$0.elementsEqual(dot) }.count - 1
        let upPath = String(repeating: "../", count: directories + 2)
        return "\(upPath)blobs/\(blobName)"
    }

    /// Attempts to create a symbolic link.
    ///
    /// - Parameters:
    ///   - path: The path where the symlink should be created.
    ///   - destination: The destination path the symlink points to.
    /// - Returns: `true` if the symlink was created successfully, `false` otherwise.
    private func createSymlink(at path: URL, pointingTo destination: String) -> Bool {
        do {
            try FileManager.default.createSymbolicLink(
                atPath: path.path,
                withDestinationPath: destination
            )
            return true
        } catch {
            // Symlinks not supported on this platform/configuration
            return false
        }
    }
}

/// Errors that can occur during cache operations.
public enum HubCacheError: Error, LocalizedError {
    /// A path component contains unsafe characters that could enable path traversal attacks.
    case invalidPathComponent(String)
    /// A file destination is invalid for a single-file download operation.
    case invalidFileDestination(String)
    /// A file was cached successfully, but its snapshot path could not be resolved.
    case cachedPathResolutionFailed(String)
    /// Snapshot download needs either a cache directory or an explicit destination.
    case snapshotRequiresCacheOrDestination(String)

    public var errorDescription: String? {
        switch self {
        case .invalidPathComponent(let component):
            return
                "Invalid path component '\(component)': contains path traversal characters or is empty"
        case .invalidFileDestination(let path):
            return "Invalid file destination '\(path)': expected a file path, not a directory"
        case .cachedPathResolutionFailed(let path):
            return "Unable to resolve cached file path for '\(path)'"
        case .snapshotRequiresCacheOrDestination(let repo):
            return
                "Downloading snapshot for '\(repo)' requires either a configured cache or a destination"
        }
    }
}
