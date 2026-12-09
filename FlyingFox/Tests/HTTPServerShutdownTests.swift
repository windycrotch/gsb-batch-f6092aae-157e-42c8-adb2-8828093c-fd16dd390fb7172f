//
//  HTTPServerShutdownTests.swift
//  FlyingFox
//
//  Created by Simon Whitty on 09/12/2026.
//  Copyright © 2026 Simon Whitty. All rights reserved.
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

#if !canImport(WinSDK)
// The poll-based Windows event queue is not exercised by these timing-sensitive shutdown tests.
@testable import FlyingFox
@testable import FlyingSocks
import Foundation
#if canImport(FoundationNetworking)
import FoundationNetworking
#endif
import Testing

/// A manual gate any number of handlers can wait on simultaneously.
private actor Latch {
    private var isOpen = false
    private var waiters = [IdentifiableContinuation<Void, Never>]()
    private var entered = 0

    func enter() {
        entered += 1
    }

    var entryCount: Int { entered }

    func wait() async {
        if isOpen { return }
        await withIdentifiableContinuation(isolation: self) { continuation in
            waiters.append(continuation)
        } onCancel: { id in
            Task { await self.resume(id: id) }
        }
    }

    func open() {
        isOpen = true
        let current = waiters
        waiters.removeAll()
        for waiter in current { waiter.resume() }
    }

    private func resume(id: IdentifiableContinuation<Void, Never>.ID) {
        guard let index = waiters.firstIndex(where: { $0.id == id }) else { return }
        waiters.remove(at: index).resume()
    }
}

actor HTTPServerShutdownTests {

    private var stopServer: HTTPServer?

    func startServer(_ server: HTTPServer) async throws -> (port: UInt16, task: Task<Void, any Error>) {
        self.stopServer = server
        let task = Task { try await server.run() }
        let port = try await server.waitForListeningPort()
        return (port, task)
    }

    func waitUntil(timeout: TimeInterval = 5, _ condition: () async -> Bool) async throws {
        let deadline = Date().addingTimeInterval(timeout)
        while await !condition() {
            guard Date() < deadline else {
                throw SocketError.makeTaskTimeout(seconds: timeout)
            }
            try await Task.sleep(seconds: 0.001)
        }
    }

    deinit {
        Task { [stopServer] in await stopServer?.stop(timeout: 0) }
    }

    @Test
    func stop_P95StaysWithinBudget_AcrossIterations() async throws {
        // Mirrors the operational load: 200 keep-alive connections, 50 of them mid-request.
        // Runs several iterations and asserts the shutdown wall-time budgets with CI headroom:
        // idle-majority stops well under 300 ms and the mixed load well under 1.5 s at P95.
        let idleIterations = 5
        let mixedIterations = 5
        var idleTimes = [TimeInterval]()
        var mixedTimes = [TimeInterval]()

        for _ in 0..<idleIterations {
            let server = HTTPServer.make()
            let (port, _) = try await startServer(server)
            var sockets = [AsyncSocket]()
            for _ in 0..<200 {
                sockets.append(
                    try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
                )
            }
            try await waitUntil { await server.connections.count == 200 }

            let start = Date()
            await server.stop(timeout: 30)
            idleTimes.append(Date().timeIntervalSince(start))
            #expect(await server.connections.count == 0)
            for socket in sockets { try? await socket.close() }
        }

        for _ in 0..<mixedIterations {
            let server = HTTPServer.make()
            let gate = Latch()
            await server.appendRoute("*") { _ in
                await gate.enter()
                await gate.wait()
                return .make(statusCode: .ok)
            }
            let (port, _) = try await startServer(server)

            var busy = [AsyncSocket]()
            for _ in 0..<50 {
                let socket = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
                try await socket.writeRequest(.make())
                busy.append(socket)
            }
            var idle = [AsyncSocket]()
            for _ in 0..<150 {
                idle.append(
                    try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
                )
            }
            try await waitUntil { await server.connections.count == 200 }
            try await waitUntil { await gate.entryCount == 50 }

            let stopTask = Task { await server.stop(timeout: 30) }
            try await waitUntil { await server.connections.count == 50 }
            let start = Date()
            await gate.open()
            await stopTask.value
            mixedTimes.append(Date().timeIntervalSince(start))

            #expect(await server.connections.count == 0)
            for socket in busy + idle { try? await socket.close() }
        }

        let idleP95 = percentile(0.95, of: idleTimes)
        let mixedP95 = percentile(0.95, of: mixedTimes)
        // Budgets are 300 ms and 1.5 s; allow generous headroom on a contended shared CI host.
        #expect(idleP95 < 1.0)
        #expect(mixedP95 < 3.0)
    }

    private func percentile(_ percentile: Double, of values: [TimeInterval]) -> TimeInterval {
        let sorted = values.sorted()
        let index = Swift.min(sorted.count - 1, Int(Double(sorted.count) * percentile))
        return sorted[index]
    }

    @Test
    func stop_ReleasesManyIdleConnections_Quickly() async throws {
        let server = HTTPServer.make()
        let (port, _) = try await startServer(server)

        let connectionCount = 200
        var sockets = [AsyncSocket]()
        for _ in 0..<connectionCount {
            sockets.append(
                try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
            )
        }
        try await waitUntil { await server.connections.count == connectionCount }

        // Idle keep-alive connections dominate: stop must converge without waiting for a timeout.
        let start = Date()
        await server.stop(timeout: 30)
        let elapsed = Date().timeIntervalSince(start)

        #expect(await server.connections.count == 0)
        // P95 budget for the idle-majority scenario is 300 ms; allow headroom on a shared CI host.
        #expect(elapsed < 1.0)
        for socket in sockets {
            try? await socket.close()
        }
    }

    @Test
    func stop_CompletesInFlightRequests_BeforeReturning() async throws {
        let server = HTTPServer.make()
        let gate = Latch()
        await server.appendRoute("*") { _ in
            await gate.enter()
            await gate.wait()
            return .make(statusCode: .ok, body: Data("complete".utf8))
        }
        let (port, _) = try await startServer(server)

        let socket = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
        try await socket.writeRequest(.make())
        try await waitUntil { await gate.entryCount == 1 }

        let stopTask = Task { await server.stop(timeout: 30) }
        try await waitUntil { await !server.isListening }
        // The request is still in flight while the server is already refusing new connections.
        #expect(await server.connections.count == 1)
        await gate.open()

        // The response is fully delivered rather than being truncated by the shutdown.
        let response = try await socket.readResponse()
        #expect(response.statusCode == .ok)
        #expect(try await response.bodyData == Data("complete".utf8))

        await stopTask.value
        #expect(await server.connections.count == 0)
        try? await socket.close()
    }

    @Test
    func stop_RefusesNewConnections_WhileDraining() async throws {
        let server = HTTPServer.make()
        let gate = Latch()
        await server.appendRoute("*") { _ in
            await gate.enter()
            await gate.wait()
            return .make(statusCode: .ok)
        }
        let (port, _) = try await startServer(server)

        let busy = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
        try await busy.writeRequest(.make())
        try await waitUntil { await gate.entryCount == 1 }

        let stopTask = Task { await server.stop(timeout: 30) }
        try await waitUntil { await !server.isListening }

        // A connection attempted during the drain is refused rather than hanging until timeout.
        // The refusal surfaces either as a failed connect or an immediate read disconnect.
        var readError: (any Error)?
        do {
            let refused = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
            do {
                _ = try await refused.readResponse()
            } catch {
                readError = error
            }
            try? await refused.close()
        } catch {
            readError = error
        }
        #expect(readError != nil)

        await gate.open()
        await stopTask.value
        try? await busy.close()
    }

    @Test
    func stop_IsIdempotent_WhenCalledRepeatedly() async throws {
        let server = HTTPServer.make()
        _ = try await startServer(server)

        // Concurrent and repeated calls must all return safely with the server fully stopped.
        await withTaskGroup(of: Void.self) { group in
            for _ in 0..<8 {
                group.addTask { await server.stop(timeout: 5) }
            }
        }
        #expect(await server.isListening == false)
        #expect(await server.connections.count == 0)

        // Calling stop again once stopped is a no-op rather than an error.
        await server.stop()
        #expect(await server.isListening == false)
    }

    @Test
    func server_Restarts_AfterStop() async throws {
        let server = HTTPServer.make()
        await server.appendRoute("/fish") { _ in HTTPResponse(statusCode: .ok) }
        let first = try await startServer(server)

        await server.stop()
        await #expect(throws: SocketError.disconnected) {
            try await first.task.value
        }

        let second = try await startServer(server)
        let request = URLRequest(url: URL(string: "http://127.0.0.1:\(second.port)/fish")!)
        let (_, response) = try await URLSession.shared.data(for: request)
        #expect((response as? HTTPURLResponse)?.statusCode == 200)
        await server.stop()
    }

    @Test
    func server_ReusesFixedPort_AfterStop() async throws {
        // Reserve a free port, release it, then run two server lifetimes on the same port.
        let probe = try Socket(domain: AF_INET)
        try probe.bind(to: sockaddr_in.inet(port: 0))
        let address = try probe.sockname()
        guard case let .ip4(_, port: port) = address else {
            throw SocketError.unsupportedAddress
        }
        try probe.close()

        let server = HTTPServer.make(port: port)
        await server.appendRoute("/fish") { _ in HTTPResponse(statusCode: .ok) }
        let first = try await startServer(server)
        #expect(first.port == port)
        await server.stop()
        await #expect(throws: SocketError.disconnected) {
            try await first.task.value
        }

        let second = try await startServer(server)
        #expect(second.port == port)
        let request = URLRequest(url: URL(string: "http://127.0.0.1:\(port)/fish")!)
        let (_, response) = try await URLSession.shared.data(for: request)
        #expect((response as? HTTPURLResponse)?.statusCode == 200)
        await server.stop()
    }

    @Test
    func stop_ForceCancelsSlowRequest_AndReturns5xx() async throws {
        let server = HTTPServer.make()
        let gate = Latch()
        await server.appendRoute("*") { _ in
            await gate.enter()
            // Suspends until the shutdown deadline cancels the request task, so the handler
            // unwinds promptly rather than running to a fixed sleep.
            try await Task.sleep(nanoseconds: 30_000_000_000)
            return .make(statusCode: .ok)
        }
        let (port, _) = try await startServer(server)

        let socket = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
        try await socket.writeRequest(.make())
        try await waitUntil { await gate.entryCount == 1 }

        let start = Date()
        await server.stop(timeout: 0.3)
        let elapsed = Date().timeIntervalSince(start)

        // The client receives a 5xx instead of waiting on the blocked handler or hanging.
        let response = try await socket.readResponse()
        #expect(response.statusCode.code >= 500)
        #expect(elapsed < 5)
        try? await socket.close()
    }

    @Test
    func stop_DoesNotTruncate_StreamedResponse() async throws {
        let server = HTTPServer.make()
        let gate = Latch()
        let chunkCount = 50
        let chunkSize = 4096
        await server.appendRoute("*") { _ in
            await gate.enter()
            // A large chunked response over an unbounded byte sequence, produced only once the
            // request is allowed to continue — after shutdown has already begun draining.
            let payload = Data(repeating: 0x7A, count: chunkCount * chunkSize)
            let consuming = ConsumingAsyncSequence(payload)
            return HTTPResponse(
                statusCode: .ok,
                body: HTTPBodySequence(from: consuming, suggestedBufferSize: chunkSize)
            )
        }
        let (port, _) = try await startServer(server)

        let socket = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
        try await socket.writeRequest(.make())
        try await waitUntil { await gate.entryCount == 1 }

        // Begin draining while the streamed response has not produced any body yet.
        let stopTask = Task { await server.stop(timeout: 30) }
        try await waitUntil { await !server.isListening }
        await gate.open()

        // The full body must arrive intact rather than being cut off mid-stream.
        let response = try await socket.readResponse()
        #expect(response.statusCode == .ok)
        let body = try await response.bodyData
        #expect(body.count == chunkCount * chunkSize)

        await stopTask.value
        #expect(await server.connections.count == 0)
        try? await socket.close()
    }

    @Test
    func repeatedStopAndStart_DoesNotLeakConnections() async throws {
        let server = HTTPServer.make()
        await server.appendRoute("*") { _ in HTTPResponse(statusCode: .ok) }

        for iteration in 0..<5 {
            let (port, task) = try await startServer(server)

            var sockets = [AsyncSocket]()
            for _ in 0..<20 {
                if let socket = try? await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port)) {
                    sockets.append(socket)
                }
            }
            try await waitUntil { await server.connections.count == 20 }

            await server.stop()
            await #expect(throws: SocketError.disconnected) {
                try await task.value
            }
            // Every connection object is removed; nothing accumulates across lifetimes.
            #expect(await server.connections.count == 0, "iteration \(iteration) leaked connections")
            for socket in sockets { try? await socket.close() }
        }
    }

    @Test
    func stop_ConvergesWith_MixedIdleAndBusyConnections() async throws {
        let server = HTTPServer.make()
        let gate = Latch()
        await server.appendRoute("*") { _ in
            await gate.enter()
            await gate.wait()
            return .make(statusCode: .ok)
        }
        let (port, _) = try await startServer(server)

        // 50 in-flight requests alongside 150 idle keep-alive connections.
        var busy = [AsyncSocket]()
        for _ in 0..<50 {
            let socket = try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
            try await socket.writeRequest(.make())
            busy.append(socket)
        }
        var idle = [AsyncSocket]()
        for _ in 0..<150 {
            idle.append(
                try await AsyncSocket.connected(to: .inet(ip4: "127.0.0.1", port: port))
            )
        }
        try await waitUntil { await server.connections.count == 200 }
        try await waitUntil { await gate.entryCount == 50 }

        let stopTask = Task { await server.stop(timeout: 30) }
        // Idle connections disappear immediately even while requests are still processing.
        try await waitUntil { await server.connections.count == 50 }
        await gate.open()

        let start = Date()
        await stopTask.value
        let elapsed = Date().timeIntervalSince(start)

        #expect(await server.connections.count == 0)
        // P95 budget for this mix is 1.5 s; allow headroom on a shared CI host.
        #expect(elapsed < 3)
        for socket in busy + idle {
            try? await socket.close()
        }
    }
}
#endif
