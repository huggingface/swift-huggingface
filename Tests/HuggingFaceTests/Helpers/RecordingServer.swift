import Foundation

#if canImport(Glibc)
    import Glibc
#elseif canImport(Darwin)
    import Darwin
#endif

/// Records the requests that it receives on loopback, on Apple platforms and on Linux.
final class RecordingServer: @unchecked Sendable {
    struct Request: Sendable {
        var method: String
        var path: String
        /// The header fields, with their names in lowercase.
        var headers: [String: String]
        var body: String
    }

    struct Response: Sendable {
        var status = 200
        var headers: [String: String] = [:]
        var body = ""

        static func redirect(_ status: Int, to location: String) -> Response {
            Response(status: status, headers: ["Location": location])
        }
    }

    let port: UInt16
    private let listener: Int32
    private let handler: @Sendable (Request) -> Response
    private let lock = NSLock()
    private var received: [Request] = []
    private var isStopped = false

    init(handler: @escaping @Sendable (Request) -> Response) throws {
        let listener = Self.makeSocket()
        var address = Self.address(port: 0)
        var length = socklen_t(MemoryLayout<sockaddr_in>.size)
        let result = withUnsafeMutablePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { address in
                guard bind(listener, address, length) == 0, listen(listener, 64) == 0 else { return Int32(-1) }
                return getsockname(listener, address, &length)
            }
        }
        guard result == 0 else {
            close(listener)
            throw POSIXError(.EADDRNOTAVAIL)
        }
        self.port = UInt16(bigEndian: address.sin_port)
        self.listener = listener
        self.handler = handler
        Thread { [self] in serve() }.start()
    }

    var url: URL { URL(string: "http://127.0.0.1:\(port)")! }

    /// The requests so far, in order.
    var requests: [Request] { lock.withLock { received } }

    func stop() {
        lock.withLock { isStopped = true }
        // A connection ends the call to `accept` that the server's thread waits in.
        let connection = Self.makeSocket()
        var address = Self.address(port: port)
        _ = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                connect(connection, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        close(connection)
    }

    private static func makeSocket() -> Int32 {
        #if canImport(Glibc)
            socket(AF_INET, Int32(SOCK_STREAM.rawValue), 0)
        #else
            socket(AF_INET, SOCK_STREAM, 0)
        #endif
    }

    private static func address(port: UInt16) -> sockaddr_in {
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        address.sin_port = port.bigEndian
        return address
    }

    private func serve() {
        defer { close(listener) }
        while true {
            let connection = accept(listener, nil, nil)
            guard connection >= 0 else { return }
            defer { close(connection) }
            guard !lock.withLock({ isStopped }) else { return }
            guard let request = readRequest(from: connection) else { continue }
            lock.withLock { received.append(request) }
            let response = handler(request)
            var headers = response.headers
            headers["Connection"] = "close"
            headers["Content-Length"] = "\(response.body.utf8.count)"
            let text =
                "HTTP/1.1 \(response.status) Response\r\n"
                + headers.map { "\($0.key): \($0.value)\r\n" }.joined() + "\r\n" + response.body
            _ = Array(text.utf8).withUnsafeBytes { send(connection, $0.baseAddress, $0.count, 0) }
        }
    }

    /// Reads a request with its body, or returns `nil` for a connection that doesn't send one.
    private func readRequest(from connection: Int32) -> Request? {
        var data = Data()
        var buffer = [UInt8](repeating: 0, count: 16 * 1024)
        func readMore() -> Bool {
            // The first bytes of a TLS connection aren't a request.
            guard data.first != 0x16 else { return false }
            let count = recv(connection, &buffer, buffer.count, 0)
            guard count > 0 else { return false }
            data.append(contentsOf: buffer[..<count])
            return true
        }

        let separator = Data("\r\n\r\n".utf8)
        while data.range(of: separator) == nil {
            guard readMore() else { return nil }
        }
        guard let end = data.range(of: separator) else { return nil }
        let lines = String(decoding: data[..<end.lowerBound], as: UTF8.self).components(separatedBy: "\r\n")
        let requestLine = lines[0].split(separator: " ")
        guard requestLine.count == 3 else { return nil }
        var headers: [String: String] = [:]
        for line in lines.dropFirst() {
            guard let colon = line.firstIndex(of: ":") else { continue }
            headers[line[..<colon].lowercased()] =
                line[line.index(after: colon)...].trimmingCharacters(in: .whitespaces)
        }
        let length = headers["content-length"].flatMap(Int.init) ?? 0
        while data.count - end.upperBound < length, readMore() {}
        return Request(
            method: String(requestLine[0]),
            path: String(requestLine[1]),
            headers: headers,
            body: String(decoding: data[end.upperBound...], as: UTF8.self)
        )
    }
}
