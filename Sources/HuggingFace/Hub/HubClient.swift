import Foundation

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

/// A Hugging Face Hub API client.
///
/// This client provides methods to interact with the Hugging Face Hub API,
/// allowing you to list and retrieve information about models, datasets, and spaces,
/// as well as manage repositories.
///
/// ## Endpoint
///
/// By default, the client connects to `https://huggingface.co`.
/// You can customize the endpoint by passing a `host` parameter,
/// or by setting the `HF_ENDPOINT` environment variable.
///
/// ## Authentication
///
/// Authentication tokens are auto-detected from standard locations (in order of priority):
///
/// 1. `HF_TOKEN` environment variable
/// 2. `HUGGING_FACE_HUB_TOKEN` environment variable
/// 3. `HF_TOKEN_PATH` environment variable (path to token file)
/// 4. `$HF_HOME/token` file
/// 5. `~/.cache/huggingface/token` (standard HF CLI location)
/// 6. `~/.huggingface/token` (fallback location)
///
/// You can also provide an explicit token via the `bearerToken` parameter,
/// or use a custom ``TokenProvider`` for more advanced authentication flows.
///
/// ## Caching
///
/// Downloaded files are cached using a Python-compatible cache structure,
/// allowing seamless cache reuse between Swift and Python Hugging Face clients.
/// The cache location is auto-detected from (in order of priority):
///
/// 1. `HF_HUB_CACHE` environment variable
/// 2. `HF_HOME` environment variable + `/hub`
/// 3. `~/.cache/huggingface/hub` (non-sandboxed macOS) or
///    `Library/Caches/huggingface/hub` (sandboxed Apple apps and other platforms)
///
/// In sandboxed apps, the default cache is app-scoped. To use a shared
/// location, set `HF_HUB_CACHE` / `HF_HOME` or pass an explicit `HubCache`.
///
/// To disable caching, pass `cache: nil` when initializing the client.
///
/// This cache is separate from the URL cache of the client's `URLSession`.
/// The requests that the client sends through that session
/// keep the token and everything that they upload out of the URL cache,
/// so that cache never has the response to a request with a token.
///
/// - SeeAlso: ``HubCache`` for direct cache management.
/// - SeeAlso: [Hub API Documentation](https://huggingface.co/docs/hub/api)
public final class HubClient: Sendable {
    /// The default host URL for the Hugging Face Hub API.
    public static let defaultHost = URL(string: "https://huggingface.co")!

    /// A default client instance with auto-detected configuration.
    ///
    /// This client uses environment-based detection for
    /// the endpoint, authentication token, and cache location.
    /// See the ``HubClient`` class documentation for details on the detection order.
    public static let `default` = HubClient()

    /// The underlying HTTP client.
    let httpClient: HTTPClient

    /// Session used to fetch file metadata before cross-host redirects.
    ///
    /// On Darwin, metadata preflight uses per-task delegates on `session` directly.
    /// On FoundationNetworking, this dedicated session is configured with
    /// `SameHostRedirectDelegate` to preserve cross-host redirect blocking.
    let metadataSession: URLSession

    /// The cache for downloaded files, or `nil` if caching is disabled.
    ///
    /// When set, downloaded files are stored in a Python-compatible cache structure,
    /// allowing cache reuse between Swift and Python Hugging Face clients.
    public let cache: HubCache?

    /// The host URL for requests made by the client.
    public var host: URL {
        httpClient.host
    }

    /// The value for the `User-Agent` header sent in requests, if any.
    public var userAgent: String? {
        httpClient.userAgent
    }

    /// The underlying client session.
    var session: URLSession {
        httpClient.session
    }

    /// The Bearer token for authentication, if any.
    public var bearerToken: String? {
        get async {
            try? await httpClient.tokenProvider.getToken()
        }
    }

    /// Creates a client with auto-detected configuration.
    ///
    /// This initializer uses environment-based detection for the endpoint and authentication token.
    /// See the class documentation for details on the detection order.
    ///
    /// - Parameters:
    ///   - session: The URL session for network requests.
    ///     Put a token in the token provider and not in the session's additional headers,
    ///     because a redirect can take these headers to another server.
    ///   - userAgent: The value for the `User-Agent` header, if any.
    ///   - cache: The cache for downloaded files. Pass `nil` to disable caching.
    public convenience init(
        session: URLSession = URLSession(configuration: .default),
        userAgent: String? = nil,
        cache: HubCache? = .default
    ) {
        self.init(
            session: session,
            host: Self.detectHost(),
            userAgent: userAgent,
            tokenProvider: .environment,
            cache: cache
        )
    }

    /// Creates a client with the specified session, host, user agent, and authentication token.
    ///
    /// - Parameters:
    ///   - session: The underlying client session. Defaults to `URLSession(configuration: .default)`.
    ///     Put a token in the token provider and not in the session's additional headers,
    ///     because a redirect can take these headers to another server.
    ///   - host: The host URL to use for requests.
    ///   - userAgent: The value for the `User-Agent` header sent in requests, if any. Defaults to `nil`.
    ///   - bearerToken: The Bearer token for authentication, if any. Defaults to `nil`.
    ///   - cache: The cache for downloaded files. Defaults to `HubCache.default`.
    ///            Pass `nil` to disable caching.
    public convenience init(
        session: URLSession = URLSession(configuration: .default),
        host: URL,
        userAgent: String? = nil,
        bearerToken: String? = nil,
        cache: HubCache? = .default
    ) {
        self.init(
            session: session,
            host: host,
            userAgent: userAgent,
            tokenProvider: bearerToken.map { .fixed(token: $0) } ?? .none,
            cache: cache
        )
    }

    /// Creates a client with the specified session, host, user agent, and token provider.
    ///
    /// - Parameters:
    ///   - session: The underlying client session. Defaults to `URLSession(configuration: .default)`.
    ///     Put a token in the token provider and not in the session's additional headers,
    ///     because a redirect can take these headers to another server.
    ///   - host: The host URL to use for requests.
    ///   - userAgent: The value for the `User-Agent` header sent in requests, if any. Defaults to `nil`.
    ///   - tokenProvider: The token provider for authentication.
    ///   - cache: The cache for downloaded files. Defaults to `HubCache.default`.
    ///            Pass `nil` to disable caching.
    ///
    /// - Note: `HubClient` doesn't support background sessions.
    ///   If `session` has a background configuration,
    ///   the client prints a warning and uses a regular session
    ///   with the same settings instead.
    public convenience init(
        session: URLSession = URLSession(configuration: .default),
        host: URL,
        userAgent: String? = nil,
        tokenProvider: TokenProvider,
        cache: HubCache? = .default
    ) {
        self.init(
            session: session,
            host: host,
            userAgent: userAgent,
            tokenProvider: tokenProvider,
            cache: cache,
            warn: { print($0) }
        )
    }

    /// Creates a client, reporting configuration problems to `warn`.
    init(
        session: URLSession,
        host: URL,
        userAgent: String?,
        tokenProvider: TokenProvider,
        cache: HubCache?,
        warn: (String) -> Void
    ) {
        let original = session
        let session = Self.foregroundSession(for: session, warn: warn)
        // A replacement session belongs to the HTTP client, which streams keep alive,
        // so the HTTP client invalidates it once nothing uses it, releasing its delegate.
        self.httpClient = HTTPClient(
            host: host,
            userAgent: userAgent,
            tokenProvider: tokenProvider,
            session: session,
            invalidatesSession: session !== original
        )
        #if canImport(FoundationNetworking)
            self.metadataSession = URLSession(
                configuration: session.configuration,
                delegate: SameHostRedirectDelegate.shared,
                delegateQueue: nil
            )
        #else
            self.metadataSession = session
        #endif
        self.cache = cache
    }

    // MARK: - Session

    /// Returns a session that the client can use for all of its requests.
    ///
    /// Background sessions don't support completion handlers or task delegates,
    /// and a second session with the same background identifier never delivers results.
    /// For a background session, this method calls `warn` and returns a new session
    /// with a default configuration that copies the background configuration's settings.
    /// Otherwise, it returns `session` unchanged.
    static func foregroundSession(for session: URLSession, warn: (String) -> Void) -> URLSession {
        #if canImport(FoundationNetworking)
            return session
        #else
            guard session.configuration.isBackground else {
                return session
            }
            warn(
                "Warning: HubClient does not support background URL sessions. "
                    + "Using a regular session with the same configuration instead."
            )
            return URLSession(
                configuration: session.configuration.foregroundCopy(),
                delegate: session.delegate,
                delegateQueue: session.delegateQueue
            )
        #endif
    }

    // MARK: - Auto-detection

    /// Detects the Hugging Face Hub endpoint from environment variables.
    ///
    /// Checks the `HF_ENDPOINT` environment variable, defaulting to https://huggingface.co.
    ///
    /// - Returns: The detected or default endpoint URL.
    private static func detectHost() -> URL {
        if let endpoint = ProcessInfo.processInfo.environment["HF_ENDPOINT"],
            let url = URL(string: endpoint)
        {
            return url
        }
        return defaultHost
    }
}
