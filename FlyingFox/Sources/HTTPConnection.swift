//
//  HTTPConnection.swift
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

struct HTTPConnection: Sendable {

    let hostname: String
    let socket: AsyncSocket
    private let bytes: AsyncBufferingSequence<AsyncSocketReadSequence>
    private let decoder: HTTPDecoder
    private let logger: any Logging
    private let webSocketMaxFrameSize: Int
    let requests: HTTPRequestSequence<AsyncBufferingSequence<AsyncSocketReadSequence>>

    init(socket: AsyncSocket, decoder: HTTPDecoder, logger: some Logging, webSocketMaxFrameSize: Int) {
        self.socket = socket
        self.decoder = decoder
        self.logger = logger
        self.webSocketMaxFrameSize = webSocketMaxFrameSize

        // Wrap socket.bytes once per connection so header parsing, body
        // reading, and any subsequent protocol upgrade all share a single
        // 4 KB read buffer. Without this, the HTTP decoder pulls one byte
        // per syscall through `iterator.next()` while parsing the status
        // line and headers.
        let bytes = AsyncBufferingSequence(socket.bytes)
        let (peer, identifier) = HTTPConnection.makeIdentifier(from: socket.socket)
        self.hostname = identifier
        self.bytes = bytes
        self.requests = HTTPRequestSequence(bytes: bytes, decoder: decoder, remoteAddress: peer)
    }

    /// Gracefully marks the connection complete: an in-flight request read is cancelled, but a
    /// request being handled keeps running to completion.
    func complete() async {
        await requests.complete()
    }

    /// Force-cancels the connection: a suspended request read is cancelled, and a request being
    /// handled — including a response being streamed — is cancelled so it unwinds promptly at
    /// the shutdown deadline rather than keeping the socket open.
    func forceComplete() async {
        await requests.forceComplete()
    }

    /// Associates the task running the current request's handler and response, so a forced
    /// shutdown can cancel it.
    func setHandlingTask(_ task: Task<Void, Never>?) async {
        await requests.setHandlingTask(task)
    }

    /// Records that the current request's response has started writing to the socket.
    /// After this point a force cancellation must not attempt another response.
    func setResponseBegan() async {
        await requests.setResponseBegan()
    }

    /// Whether the current request's response head has already been written.
    var hasResponseBegun: Bool {
        get async { await requests.hasResponseBegun }
    }

    func sendResponse(_ response: HTTPResponse) async throws {
        var response = response
        // RFC 9110 §6.6.1: an origin server with a clock MUST send Date on
        // 2xx/3xx/4xx responses and MAY on 1xx/5xx; handler-supplied values win.
        if response.headers[.date] == nil {
            response.headers[.date] = HTTPDate.string(from: Date())
        }
        let header = HTTPEncoder.encodeResponseHeader(response)
        // The head is about to go out; from here a forced shutdown cannot replace the response.
        await setResponseBegan()

        switch response.payload {
        case .httpBody(let sequence):
            try await socket.write(header)
            var sent = 0
            for try await chunk in sequence {
                do {
                    try await socket.write(chunk)
                    sent += chunk.count
                } catch {
                    let total = sequence.count.map(String.init) ?? "unknown"
                    throw Error("\(error.localizedDescription), sent: \(sent)/\(total).")
                }
            }
        case .webSocket(let handler):
            let tunnel = WSTunnelHandler(handler: handler, maxFrameSize: webSocketMaxFrameSize)
            try await switchToTunnel(with: tunnel, response: header, protocol: "websocket")
        case .tunnel(let handler):
            try await switchToTunnel(with: handler, response: header, protocol: "tunnel")
        }
    }

    func switchToTunnel(with handler: some HTTPTunnelHandler, response: Data, protocol name: String) async throws {
        try await socket.write(response)
        logger.logSwitchProtocol(self, to: name)
        await requests.complete()
        // the connection-wide buffered stream, so bytes already read past the request reach
        // the handler first. The handler never sees the socket itself, so the connection
        // alone reads from and closes it.
        try await handler.handleTunnel(HTTPTunnel(socket: socket, bytes: bytes))
    }

    func close() async throws {
        try await socket.close()
    }

    struct Error: LocalizedError {
        var errorDescription: String?

        init(_ description: String) {
            self.errorDescription = description
        }
    }
}

extension HTTPConnection: Hashable {

    static func == (lhs: HTTPConnection, rhs: HTTPConnection) -> Bool {
        lhs.socket.socket.file == rhs.socket.socket.file
    }

    func hash(into hasher: inout Hasher) {
        socket.socket.file.hash(into: &hasher)
    }
}

actor HTTPRequestSequence<S: AsyncBufferedSequence & Sendable>: AsyncSequence, AsyncIteratorProtocol where S.Element == UInt8 {
    typealias Element = HTTPRequest
    private let bytes: S
    private let remoteAddress: HTTPRequest.Address?
    private let decoder: HTTPDecoder

    private var isComplete: Bool
    private var task: Task<Element, any Error>?
    /// The task currently running a request's handler and writing its response, if any.
    /// Force cancellation cancels it so in-flight work unwinds at the shutdown deadline.
    private var handlingTask: Task<Void, Never>?
    /// Whether the current request's response has started writing, after which a forced
    /// shutdown cannot send a replacement 5xx response over the same connection.
    private var responseBegan = false

    init(bytes: S, decoder: HTTPDecoder, remoteAddress: Socket.Address?) {
        self.bytes = bytes
        self.decoder = decoder
        self.remoteAddress = remoteAddress.map(HTTPRequest.Address.make)
        self.isComplete = false
    }

    /// Gracefully stops the connection's request loop. An in-flight request keeps running;
    /// a suspended read is cancelled and ends the loop without surfacing an error.
    fileprivate func complete() {
        isComplete = true
        task?.cancel()
    }

    /// Force-cancels at the shutdown deadline: the suspended read and any in-flight request
    /// task are cancelled so the connection unwinds promptly.
    fileprivate func forceComplete() {
        isComplete = true
        task?.cancel()
        handlingTask?.cancel()
    }

    /// Records the task handling the current request so force cancellation can cancel it.
    fileprivate func setHandlingTask(_ task: Task<Void, Never>?) {
        handlingTask = task
        if task == nil {
            responseBegan = false
        }
    }

    fileprivate func setResponseBegan() {
        responseBegan = true
    }

    fileprivate var hasResponseBegun: Bool {
        responseBegan
    }

    nonisolated func makeAsyncIterator() -> HTTPRequestSequence { self }

    func next() async throws -> HTTPRequest? {
        guard !isComplete else { return nil }

        do {
            let task = Task { try await decoder.decodeRequest(from: bytes) }
            self.task = task
            defer { self.task = nil }
            var request = try await task.getValue(cancelling: .whenParentIsCancelled)
            request.remoteAddress = remoteAddress
            if !request.shouldKeepAlive {
                isComplete = true
            }
            return request
        } catch SocketError.disconnected, is SequenceTerminationError, is CancellationError {
            // A peer disconnect or a shutdown cancelling the read ends the request loop cleanly.
            return nil
        } catch {
            throw error
        }
    }
}

extension HTTPConnection {

    static func makeIdentifier(from socket: Socket) -> (address: Socket.Address?, identifier: String) {
        guard let peer = try? socket.remotePeer() else {
            return (nil, "unknown")
        }

        if case .unix = peer, let unixAddress = try? socket.sockname() {
            return (peer, makeIdentifier(from: unixAddress))
        } else {
            return (peer, makeIdentifier(from: peer))
        }
    }

    static func makeIdentifier(from peer: Socket.Address) -> String {
        switch peer {
        case .ip4(let address, port: _):
            return address
        case .ip6(let address, port: _):
            return address
        case .unix(let path):
            return path
        }
    }
}
