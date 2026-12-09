//
//  HTTPServer.swift
//  FlyingFox
//
//  Created by Simon Whitty on 13/02/2022.
//  Copyright © 2022 Simon Whitty. All rights reserved.
//
//  Distributed under the permissive MIT license
//  Get the latest version from here:
//
//  https://github.com/swhitty/FlyingFox
//
//  Permission is hereby granted, free of charge, to any person obtaining a copy
//  of this software and associated documentation files (the "Software"), to deal
//  in the Software without restriction, including without limitation the rights
//  to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//  copies of the Software, and to permit persons to whom the Software is
//  furnished to do so, subject to the following conditions:
//
//  The above copyright notice and this permission notice shall be included in all
//  copies or substantial portions of the Software.
//
//  THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//  IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//  FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//  AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//  LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//  OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
//  SOFTWARE.
//

import FlyingSocks
import Foundation
#if canImport(WinSDK)
import WinSDK.WinSock2
#endif

public final actor HTTPServer {

    private let config: Configuration
    /// Accepted connections share the listening address's family, so this is fixed for the server's lifetime.
    private let isTCP: Bool
    private var handlers: RoutedHTTPHandler

    init(config: Configuration, handler: RoutedHTTPHandler) {
        self.config = config
        self.isTCP = config.address.isIP
        self.handlers = Self.makeRootHandler(to: handler)
    }

    public init(config: Configuration, handler: (any HTTPHandler)? = nil) {
        self.init(config: config, handler: HTTPServer.makeRootHandler(to: handler))
    }

    public init(address: some SocketAddress,
                timeout: TimeInterval = 15,
                pool: some AsyncSocketPool = defaultPool(),
                logger: any Logging = defaultLogger(),
                handler: (any HTTPHandler)? = nil) {
        self.config = Configuration(
            address: address,
            timeout: timeout,
            pool: pool,
            logger: logger
        )
        self.isTCP = address.isIP
        self.handlers = Self.makeRootHandler(to: handler)
    }

    public var listeningAddress: Socket.Address? {
        try? state?.socket.socket.sockname()
    }

    public func appendRoute(_ route: HTTPRoute, to handler: some HTTPHandler) {
        handlers.appendRoute(route, to: handler)
    }

    public func appendRoute(_ route: HTTPRoute, handler: @Sendable @escaping (HTTPRequest) async throws -> HTTPResponse) {
        handlers.appendRoute(route, handler: handler)
    }

    public func appendRoute<each P: HTTPRouteParameterValue>(
        _ route: HTTPRoute,
        handler: @Sendable @escaping (HTTPRequest, repeat each P) async throws -> HTTPResponse
    ) {
        handlers.appendRoute(route, handler: handler)
    }

    public func appendRoute<each P: HTTPRouteParameterValue>(
        _ route: HTTPRoute,
        handler: @Sendable @escaping (repeat each P) async throws -> HTTPResponse
    ) {
        handlers.appendRoute(route, handler: handler)
    }

    public func run() async throws {
        guard state == nil else {
            logger.logCritical("server error: already started")
            throw SocketError.unsupportedAddress
        }
        startFailure = nil
        // A previous run that ended in shutdown leaves the group marked as shutting down;
        // reset it so the new run accepts and tracks connections again.
        await connectionGroup.reset()
        var runTask: Task<Void, any Error>?
        // stop() clears the state, after which run() may already have been called again
        defer { if state?.task == runTask { state = nil } }
        do {
            let socket = try await prepareListeningSocket()
            let task = Task { try await start(on: socket, pool: config.pool) }
            state = (socket: socket, task: task)
            runTask = task
            try await task.getValue(cancelling: .whenParentIsCancelled)
        } catch where runTask != nil && state?.task != runTask {
            // stop() was called. Closing the listening socket can reach the listener before it
            // suspends on accept(), failing with EBADF instead, and stop(timeout: 0) cancels the
            // task, but either way the server was disconnected.
            throw SocketError.disconnected
        } catch {
            if !Task.isCancelled {
                logger.logCritical("server error: \(error.localizedDescription)")
            }
            if let state = self.state {
                try? await state.socket.close()
            }
            throw error
        }
    }

    @available(*, deprecated, renamed: "run")
    public func start() async throws {
        try await run()
    }

    func prepareListeningSocket() async throws -> AsyncSocket {
        do {
            // Prepare the pool last: only run() releases a prepared pool's
            // event queue, which any earlier failure would otherwise leave open.
            let socket = try makeSocketAndListen()
            do {
                let asyncSocket = try AsyncSocket(socket: socket, pool: config.pool)
                try await config.pool.prepare()
                return asyncSocket
            } catch {
                try? socket.close()
                throw error
            }
        } catch {
            logger.logCritical("server error: \(error.localizedDescription)")
            failWaitingContinuations(with: error)
            throw error
        }
    }

    var waiting = [Continuation.ID: Continuation]()
    /// Error thrown by the most recent `run()` that failed before the server started listening.
    var startFailure: (any Error)?
    private(set) var state: (socket: AsyncSocket, task: Task<Void, any Error>)? {
        didSet { isListeningDidUpdate(from: oldValue != nil ) }
    }

    private var logger: any Logging { config.logger }

    /// Gracefully stops the server.
    ///
    /// The listening socket is closed first, so new connections are refused immediately, then
    /// existing connections converge: idle keep-alive connections are closed at once while
    /// requests already in flight — including streamed responses — run to completion. The call
    /// returns as soon as every connection has closed, or once `timeout` seconds have elapsed,
    /// in which case the remaining connections are force-cancelled. Repeated calls are safe and
    /// idempotent: they await the same shutdown.
    /// - Parameter timeout: Seconds to allow in-flight requests to finish before the remaining
    ///   connections are force-cancelled. `0` force-cancels every connection immediately.
    public func stop(timeout: TimeInterval = 0) async {
        guard let (socket, task) = state else { return }
        state = nil
        // Closing the listening socket wakes the suspended accept() and rejects any connection
        // attempted from now on rather than letting it hang in the backlog.
        try? await socket.close()
        // Converge all tracked connections: idle ones now, in-flight ones at the deadline.
        let remaining = await connectionGroup.shutdown(timeout: timeout)
        if !remaining.isEmpty {
            logger.logWarning("server stop timed out after \(timeout)s, force-cancelling \(remaining.count) connection(s)")
        }
        // The connection tasks ending unwinds the accept task group; the pool task it ran
        // alongside is torn down by the group's cancellation rather than returning on its own,
        // so drive the server task's completion with a short grace window. All connections have
        // already converged, so in the common case this returns well inside the window.
        let teardownGrace = remaining.isEmpty ? 0.25 : Swift.max(timeout, 1.0)
        try? await task.getValue(cancelling: .afterTimeout(seconds: teardownGrace))
    }

    func makeSocketAndListen() throws -> Socket {
        let socket = try Socket(domain: Int32(type(of: config.address).family))
        do {
            #if canImport(WinSDK)
            if config.address.family != AF_UNIX {
                try socket.setValue(true, for: .exclusiveLocalAddressReuse)
            }
            #else
            try socket.setValue(true, for: .localAddressReuse)
            #endif

            #if canImport(Darwin)
            try socket.setValue(true, for: .noSIGPIPE)
            #endif
            try config.configureListeningSocket?(socket)
            try socket.bind(to: config.address)
            try socket.listen()
        } catch {
            try? socket.close()
            throw error
        }
        logger.logListening(on: socket)
        return socket
    }

    func start(on socket: AsyncSocket, pool: some AsyncSocketPool) async throws {
        do {
            try await withThrowingTaskGroup(of: Void.self) { group in
                group.addTask {
                    try await pool.run()
                }
                group.addTask {
                    try await self.listenForConnections(on: socket)
                }
                try await group.next()
            }
        } catch where Task.isCancelled {
            // whichever child ends first decides the error, and a pool or socket stopped by the
            // cancellation can fail with its own error rather than CancellationError
            throw CancellationError()
        }
    }

    @TaskLocal static var preferConnectionsDiscarding = true

    private func listenForConnections(on socket: AsyncSocket) async throws {
        if #available(macOS 14.0, iOS 17.0, tvOS 17.0, watchOS 10.0, *), Self.preferConnectionsDiscarding {
            try await listenForConnectionsDiscarding(on: socket)
        } else {
            try await listenForConnectionsFallback(on: socket)
        }
    }

    @available(macOS 14.0, iOS 17.0, tvOS 17.0, watchOS 10.0, *)
    private func listenForConnectionsDiscarding(on socket: AsyncSocket) async throws {
        try await withThrowingDiscardingTaskGroup { group in
            for try await socket in socket.sockets {
                group.addTask {
                    await self.handleConnection(self.makeConnection(socket: socket))
                }
            }
        }
        throw SocketError.disconnected
    }

    @available(macOS, deprecated: 14.0, renamed: "listenForConnectionsDiscarding(on:)")
    @available(iOS, deprecated: 17.0, renamed: "listenForConnectionsDiscarding(on:)")
    @available(tvOS, deprecated: 17.0, renamed: "listenForConnectionsDiscarding(on:)")
    private func listenForConnectionsFallback(on socket: AsyncSocket) async throws {
        try await withThrowingTaskGroup(of: Void.self) { group in
            for try await socket in socket.sockets {
                group.addTask {
                    await self.handleConnection(self.makeConnection(socket: socket))
                }
            }
        }
        throw SocketError.disconnected
    }

    private func makeConnection(socket: AsyncSocket) -> HTTPConnection {
        configureAcceptedSocket(socket.socket)
        return HTTPConnection(
            socket: socket,
            decoder: HTTPDecoder(sharedRequestBufferSize: config.sharedRequestBufferSize, sharedRequestReplaySize: config.sharedRequestReplaySize),
            logger: config.logger,
            webSocketMaxFrameSize: config.webSocketMaxFrameSize
        )
    }

    /// Applies options to the socket of each accepted connection.
    private func configureAcceptedSocket(_ socket: Socket) {
        if isTCP {
            // A response or WebSocket frame written in more than one piece would otherwise wait
            // for the client's delayed ACK (Nagle's algorithm), commonly 40 ms.
            do {
                try socket.setValue(true, for: .tcpNoDelay)
            } catch {
                logger.logWarning("failed to set TCP_NODELAY: \(error)")
            }
        }
    }

    private let connectionGroup = HTTPConnectionGroup()

    /// Connections currently open, keyed by socket. Exposed as an async snapshot for diagnostics
    /// and tests; the authoritative tracking lives in `connectionGroup`.
    var connections: Set<HTTPConnection> {
        get async { Set(await connectionGroup.allConnections) }
    }

    private func handleConnection(_ connection: HTTPConnection) async {
        logger.logOpenConnection(connection)
        await connectionGroup.add(connection)
        do {
            for try await request in connection.requests {
                logger.logRequest(request, on: connection)
                await connectionGroup.setPhase(.handling, for: connection)
                try await handleRequest(request, on: connection)
                await connectionGroup.setPhase(.idle, for: connection)
            }
        } catch {
            // TODO: send `400 Bad Request` on `HTTPDecoder.Error` before closing.
            // Closing without a response is RFC 9112 §6.3 #5-compliant for unrecoverable
            // framing errors, but a 400 response would be more informative.
            logger.logError(error, on: connection)
        }
        await connectionGroup.remove(connection)
        try? await connection.close()
        logger.logCloseConnection(connection)
    }

    /// Runs one request's handler and streams its response in a cancellable task, so a forced
    /// shutdown can interrupt in-flight work. A request cancelled by the shutdown deadline gets
    /// a 5xx response unless its response head was already written, in which case the socket is
    /// closed so the client does not wait indefinitely.
    private func handleRequest(_ request: HTTPRequest, on connection: HTTPConnection) async throws {
        let handling = Task {
            do {
                let response = await handleRequest(request)
                try await request.bodySequence.flushIfNeeded()
                try await connection.sendResponse(response)
            } catch is CancellationError {
                await self.respondToForcedCancellation(on: connection)
            } catch {
                logger.logError(error, on: connection)
            }
        }
        await connection.setHandlingTask(handling)
        _ = await handling.result
        await connection.setHandlingTask(nil)
    }

    private func respondToForcedCancellation(on connection: HTTPConnection) async {
        // RFC 9112 §9.6: once the response head has been sent the framing is committed, so a
        // truncated body is signalled by closing the connection rather than a second response.
        guard await !connection.hasResponseBegun else { return }
        // The handling task is cancelled, which would also cancel a socket write if it ran
        // inline. Send the 5xx from a fresh task so the client gets a response instead of a
        // silent reset and an indefinite wait.
        var headers = HTTPHeaders()
        headers[.connection] = "close"
        let response = HTTPResponse(statusCode: .serviceUnavailable, headers: headers)
        await Task { try? await connection.sendResponse(response) }.value
    }

    func handleRequest(_ request: HTTPRequest) async -> HTTPResponse {
        var response = await handleRequest(request, timeout: config.timeout)
        // Echo the request's Connection header on keep-alive responses, but only
        // if the handler did not set its own (e.g. WebSocket upgrade → "upgrade").
        if request.shouldKeepAlive, response.headers[.connection] == nil {
            response.headers[.connection] = request.headers[.connection]
        }
        return response
    }

    func handleRequest(_ request: HTTPRequest, timeout: TimeInterval) async -> HTTPResponse {
        do {
            // a handler still running at the deadline is cancelled; its error becomes a 500
            return try await withDeadline(in: timeout) { [handlers] in
                try await handlers.handleRequest(request)
            }
        } catch is HTTPUnhandledError {
            logger.logError("unhandled request")
            return HTTPResponse(statusCode: .notFound)
        }
        catch {
            logger.logError("handler error: \(error.localizedDescription)")
            return HTTPResponse(statusCode: .internalServerError)
        }
    }

    private static func makeRootHandler(to handler: (any HTTPHandler)?) -> RoutedHTTPHandler {
        var root = RoutedHTTPHandler()
        if let handler = handler {
            root.appendRoute("*", to: handler)
        }
        return root
    }

    private static func makeRootHandler(to closure: @Sendable @escaping (HTTPRequest) async throws -> HTTPResponse) -> RoutedHTTPHandler {
        var root = RoutedHTTPHandler()
        root.appendRoute("*", to: ClosureHTTPHandler(closure))
        return root
    }

    public static func defaultPool(logger: some Logging = .disabled) -> some AsyncSocketPool {
#if canImport(Darwin)
        return .kQueue(logger: logger)
#elseif canImport(CSystemLinux)
        return .ePoll(logger: logger)
#else
        return .poll(logger: logger)
#endif
    }
}

public extension HTTPServer {

    init(port: UInt16,
         timeout: TimeInterval = 15,
         logger: any Logging = defaultLogger(),
         handler: (any HTTPHandler)? = nil) {
        let config = Configuration(
            port: port,
            timeout: timeout,
            logger: logger
        )
        self.init(config: config, handler: handler)
    }

    init(port: UInt16,
         timeout: TimeInterval = 15,
         logger: any Logging = defaultLogger(),
         handler: @Sendable @escaping (HTTPRequest) async throws -> HTTPResponse) {
        let config = Configuration(
            port: port,
            timeout: timeout,
            logger: logger
        )
        self.init(config: config, handler: Self.makeRootHandler(to: handler))
    }
}

public extension HTTPServer {

    func appendRoute(
        _ path: String,
        for methods: some Sequence<HTTPMethod>,
        to handler: some HTTPHandler
    ) {
        let route = HTTPRoute(methods: methods, path: path)
        handlers.appendRoute(route, to: handler)
    }

    func appendRoute(
        _ path: String,
        for methods: some Sequence<HTTPMethod>,
        handler: @Sendable @escaping (HTTPRequest) async throws -> HTTPResponse
    ) {
        let route = HTTPRoute(methods: methods, path: path)
        handlers.appendRoute(route, handler: handler)
    }
}

extension Logging {

    func logOpenConnection(_ connection: HTTPConnection) {
        logInfo("\(connection.identifier) open connection")
    }

    func logCloseConnection(_ connection: HTTPConnection) {
        logInfo("\(connection.identifier) close connection")
    }

    func logSwitchProtocol(_ connection: HTTPConnection, to protocol: String) {
        logInfo("\(connection.identifier) switching protocol to \(`protocol`)")
    }

    func logRequest(_ request: HTTPRequest, on connection: HTTPConnection) {
        let suffix = request.headers[.range] != nil ? " <ranged>" : ""
        logInfo("\(connection.identifier) request: \(request.method.rawValue) \(request.path)\(suffix)")
    }

    func logError(_ error: any Error, on connection: HTTPConnection) {
        logError("\(connection.identifier) error: \(error.localizedDescription)")
    }

    func logListening(on socket: Socket) {
        logInfo(Self.makeListening(on: try? socket.sockname()))
    }

    static func makeListening(on addr: Socket.Address?) -> String {
        var comps = ["starting server"]
        guard let addr = addr else {
            return comps.joined()
        }

        switch addr {
        case let .ip4(address, port: port):
            if address == "0.0.0.0" {
                comps.append("port: \(port)")
            } else {
                comps.append("\(address):\(port)")
            }
        case let .ip6(address, port: port):
            if address == "::" {
                comps.append("port: \(port)")
            } else {
                comps.append("\(address):\(port)")
            }
        case let .unix(path):
            comps.append("path: \(path)")
        }
        return comps.joined(separator: " ")
    }
}

private extension HTTPConnection {
    var identifier: String {
        "<\(hostname)>"
    }
}
