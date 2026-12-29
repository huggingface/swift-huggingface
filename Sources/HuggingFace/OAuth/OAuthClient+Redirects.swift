import Foundation

#if canImport(FoundationNetworking)
    import FoundationNetworking
#endif

extension URLSession {
    /// Sends a token request, and follows a redirect only to the same scheme, host, and port.
    ///
    /// A 307 or 308 redirect repeats the request's body,
    /// which has an authorization code and its verifier, or a refresh token.
    ///
    /// This method doesn't use `data(for:)`.
    /// When a refused redirect comes after another redirect,
    /// `URLSession` sometimes completes the task with neither a response nor an error,
    /// and `data(for:)` stops the process.
    ///
    /// - Returns: The body of a successful response.
    /// - Throws: `OAuthError.invalidConfiguration` for a redirect to another origin,
    ///   or `OAuthError.tokenExchangeFailed` without a successful response.
    func tokenResponse(for request: URLRequest) async throws -> Data {
        let (results, continuation) = AsyncThrowingStream.makeStream(of: Data.self)
        let task = dataTask(with: request) { data, response, error in
            if let error { return continuation.finish(throwing: error) }
            guard let data, let response = response as? HTTPURLResponse,
                (200 ... 299).contains(response.statusCode)
            else {
                return continuation.finish(throwing: OAuthError.tokenExchangeFailed)
            }
            continuation.yield(data)
            continuation.finish()
        }
        // The session's delegate can start or cancel a task when the session creates it.
        // `URLSession` raises an exception when a task that has started gets a delegate.
        switch task.state {
        case .suspended:
            task.delegate = SameOriginRedirectDelegate { continuation.finish(throwing: $0) }
        case .running:
            task.cancel()
            throw OAuthError.invalidConfiguration("The session's delegate must not start a token request")
        default:
            break
        }
        return try await withTaskCancellationHandler {
            task.resume()
            for try await data in results { return data }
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
private final class SameOriginRedirectDelegate: NSObject, URLSessionTaskDelegate {
    /// Receives the error for a redirect to another origin.
    private let onRefusal: @Sendable (OAuthError) -> Void

    init(onRefusal: @escaping @Sendable (OAuthError) -> Void) {
        self.onRefusal = onRefusal
    }

    /// Lets the session's delegate decide about a redirect to the same origin, if it implements this method.
    func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping @Sendable (URLRequest?) -> Void
    ) {
        let original = task.originalRequest?.url
        let finish: @Sendable (URLRequest?) -> Void = { [onRefusal] request in
            if let request, !Self.isAllowed(request, from: original) {
                onRefusal(Self.error(from: original, to: request.url))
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

    /// Returns an error that names both origins, without the paths and queries, which can have secrets.
    private static func error(from original: URL?, to target: URL?) -> OAuthError {
        func origin(_ url: URL?) -> String {
            guard let url, var components = URLComponents(url: url, resolvingAgainstBaseURL: true) else { return "" }
            components.user = nil
            components.password = nil
            components.path = ""
            components.query = nil
            components.fragment = nil
            return components.string ?? ""
        }
        return .invalidConfiguration(
            "The token request to \(origin(original)) was redirected to \(origin(target)), "
                + "which is another origin, so the client didn't send it there"
        )
    }
}

/// Returns whether two URLs have the same scheme, host, and port,
/// counting a missing port as the scheme's default port.
func haveSameOrigin(_ first: URL, _ second: URL) -> Bool {
    func origin(_ url: URL) -> (scheme: String?, host: String?, port: Int?) {
        let scheme = url.scheme?.lowercased()
        let defaultPort: Int? =
            switch scheme {
            case "http": 80
            case "https": 443
            default: nil
            }
        return (scheme, url.host?.lowercased(), url.port ?? defaultPort)
    }
    let a = origin(first)
    let b = origin(second)
    return a.scheme != nil && a.host != nil && a == b
}
