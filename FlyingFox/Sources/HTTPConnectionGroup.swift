//
//  HTTPConnectionGroup.swift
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

import FlyingSocks
import Foundation

/// Tracks every open connection so the server can shut down observably and converge: idle
/// keep-alive connections are released immediately, in-flight requests are allowed to finish,
/// and any connection still open when the shutdown deadline expires is force-cancelled.
///
/// A connection moves between `.idle` (suspended reading the next request) and `.handling`
/// (a request is being processed or its response streamed). The actor is the single source of
/// truth for whether shutdown has begun, which makes `shutdown(timeout:)` idempotent:
/// concurrent or repeated calls share the same shutdown task.
actor HTTPConnectionGroup {

    enum Phase: Equatable {
        /// The connection is waiting for the next request on a keep-alive socket.
        case idle
        /// A request is being handled, or its response is being streamed back.
        case handling
    }

    private var phases: [HTTPConnection: Phase] = [:]
    private var isShuttingDown = false
    /// Continuations resumed once every connection has left the group.
    private var emptyWaiters: [IdentifiableContinuation<Void, Never>] = []
    /// The single in-flight shutdown; repeated `shutdown(timeout:)` calls await it.
    private var shutdownTask: Task<Void, Never>?

    /// Registers a connection. After shutdown has begun the connection is refused service and
    /// completed straight away, since the listener has stopped accepting new work.
    func add(_ connection: HTTPConnection) {
        phases[connection] = .idle
        if isShuttingDown {
            Task { await connection.complete() }
        }
    }

    func remove(_ connection: HTTPConnection) {
        let wasEmpty = phases.isEmpty
        phases.removeValue(forKey: connection)
        if !wasEmpty && phases.isEmpty {
            let waiters = emptyWaiters
            emptyWaiters.removeAll()
            for waiter in waiters {
                waiter.resume()
            }
        }
    }

    var count: Int { phases.count }

    /// Clears shutdown state so the server can be restarted. Called by `run()`; safe only once
    /// the previous run has fully stopped, when no connections remain.
    func reset() {
        if phases.isEmpty {
            isShuttingDown = false
            shutdownTask = nil
        }
    }

    func contains(_ connection: HTTPConnection) -> Bool {
        phases[connection] != nil
    }

    /// Every connection currently tracked.
    var allConnections: [HTTPConnection] {
        Array(phases.keys)
    }

    func phase(of connection: HTTPConnection) -> Phase? {
        phases[connection]
    }

    func setPhase(_ phase: Phase, for connection: HTTPConnection) {
        phases[connection] = phase
        // A request that finishes after shutdown began returns its connection to idle, having
        // already sent a complete response. Release it straight away so shutdown converges
        // even when the request was in flight during the initial idle sweep.
        if isShuttingDown, phase == .idle {
            Task { await connection.complete() }
        }
    }

    /// Begins shutting down. Idle connections are closed at once; handling connections keep
    /// running until they finish or `timeout` elapses, at which point everything remaining is
    /// force-cancelled. Repeated and concurrent calls await the same shutdown.
    /// - Returns: The connections still open when the deadline expired, or an empty array when
    ///   every connection drained naturally.
    @discardableResult
    func shutdown(timeout: TimeInterval) async -> [HTTPConnection] {
        if let shutdownTask {
            _ = await shutdownTask.result
            return phases.keys.map { $0 }
        }
        let task = Task { [weak self] in
            guard let self else { return }
            await self.runShutdown(timeout: timeout)
        }
        shutdownTask = task
        _ = await task.result
        return phases.keys.map { $0 }
    }

    private func runShutdown(timeout: TimeInterval) async {
        guard !isShuttingDown else { return }
        isShuttingDown = true

        // Release every idle keep-alive connection immediately. Handling connections are
        // untouched so their in-flight requests, including streamed responses, complete.
        for (connection, phase) in phases where phase == .idle {
            await connection.complete()
        }

        if timeout > 0 {
            // Give handling connections until the deadline to finish naturally.
            await waitUntilEmpty(within: timeout)
        }

        if !phases.isEmpty {
            // The deadline elapsed with connections still open. Force-cancel their suspended
            // reads and any in-flight request tasks so the connection tasks unwind; their
            // sockets close as they exit.
            for connection in phases.keys {
                await connection.forceComplete()
            }
        }
    }

    /// Suspends until no connections remain, returning early (without throwing) at `timeout`.
    private func waitUntilEmpty(within timeout: TimeInterval) async {
        guard !phases.isEmpty else { return }
        try? await withDeadline(in: timeout) {
            await self.doWaitUntilEmpty()
        }
    }

    private func doWaitUntilEmpty() async {
        guard !phases.isEmpty else { return }
        await withIdentifiableContinuation(isolation: self) { continuation in
            emptyWaiters.append(continuation)
        } onCancel: { id in
            Task { await self.resumeEmptyWaiter(id: id) }
        }
    }

    private func resumeEmptyWaiter(id: IdentifiableContinuation<Void, Never>.ID) {
        guard let index = emptyWaiters.firstIndex(where: { $0.id == id }) else { return }
        let continuation = emptyWaiters.remove(at: index)
        continuation.resume()
    }
}
