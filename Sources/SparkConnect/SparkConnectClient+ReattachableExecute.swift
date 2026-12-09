//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//  http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
//
import GRPCCore
import Synchronization

/// Tracks the progress of a single reattachable execution: the server-side session the
/// execution is bound to, the last response confirmed by the caller, and whether the result
/// is complete.
///
/// Every state instance belongs to exactly one ``SparkConnectClient/executePlanWithReattach(_:_:)``
/// call. Concurrent queries therefore never share progress, session identifiers, or confirmed
/// response IDs, and cannot pollute each other's result streams.
final class ReattachableExecuteState: Sendable {
  /// The number of recent response IDs retained for replay detection. The server resumes
  /// after the last confirmed response and only replays what is still in its buffer, so a
  /// bounded window is enough and keeps memory flat for very long results.
  static let replayWindow = 4096

  private struct Progress {
    /// The server-side session ID this execution is expected to run in. It is seeded from the
    /// `client_observed_server_side_session_id` of the request when the client has one, and
    /// otherwise established by the first confirmed response that carries the ID.
    var expectedServerSideSessionID: String? = nil
    var lastResponseID: String? = nil
    /// Recently delivered response IDs, oldest first. A reattached stream that replays
    /// responses (e.g. because the server lost its resume cursor) is skipped instead of
    /// delivered twice.
    var deliveredResponseIDs: [String] = []
    var deliveredResponseIDSet: Set<String> = []
    var responseCount = 0
    var resultComplete = false
  }

  private let progress: Mutex<Progress>

  init(observedServerSideSessionID: String? = nil) {
    progress = Mutex(Progress(expectedServerSideSessionID: observedServerSideSessionID))
  }

  /// The server-side session ID the execution is bound to, if known.
  var observedServerSideSessionID: String? {
    progress.withLock { $0.expectedServerSideSessionID }
  }

  /// The last response ID confirmed by the caller.
  var lastResponseID: String? { progress.withLock { $0.lastResponseID } }

  /// The number of responses handed to the caller.
  var responseCount: Int { progress.withLock { $0.responseCount } }

  var resultComplete: Bool { progress.withLock { $0.resultComplete } }

  /// Validates a response before it is handed to the caller.
  ///
  /// A server-side session ID that differs from the one this execution is bound to means the
  /// server switched the execution to another session, e.g. because it restarted. Continuing
  /// silently would mix results from two sessions and swap the caller's session without notice,
  /// so it is reported as an explicit error.
  func validate(_ response: ExecutePlanResponse) throws {
    guard !response.serverSideSessionID.isEmpty else { return }
    let expected = progress.withLock { $0.expectedServerSideSessionID }
    if let expected, expected != response.serverSideSessionID {
      // Track the session the server actually served, so the release below targets the
      // operation where it now lives instead of a stale session the server would reject.
      progress.withLock { $0.expectedServerSideSessionID = response.serverSideSessionID }
      throw SparkConnectError.invalidState(
        SparkConnectError.Details(
          message:
            "Server side session ID changed. Create a new SparkSession to continue. "
            + "(Old: \(expected), New: \(response.serverSideSessionID))"))
    }
  }

  /// Whether the response has already been handed to the caller.
  func isDuplicate(_ response: ExecutePlanResponse) -> Bool {
    guard !response.responseID.isEmpty else { return false }
    return progress.withLock { $0.deliveredResponseIDSet.contains(response.responseID) }
  }

  /// Records a response as delivered. It must be called only after the caller's handler
  /// returned successfully, so that a reconnect always resumes after a confirmed response.
  func commit(_ response: ExecutePlanResponse) {
    progress.withLock { p in
      if !response.responseID.isEmpty, p.deliveredResponseIDSet.insert(response.responseID).inserted
      {
        p.deliveredResponseIDs.append(response.responseID)
        if p.deliveredResponseIDs.count > Self.replayWindow {
          p.deliveredResponseIDSet.remove(p.deliveredResponseIDs.removeFirst())
        }
        p.lastResponseID = response.responseID
      }
      if p.expectedServerSideSessionID == nil, !response.serverSideSessionID.isEmpty {
        p.expectedServerSideSessionID = response.serverSideSessionID
      }
      p.responseCount += 1
      if case .resultComplete = response.responseType {
        p.resultComplete = true
      }
    }
  }
}

/// Drives one ``ExecutePlan`` execution to completion across any number of response streams.
///
/// The engine owns the lifecycle rules: the same operation ID is reused for every reconnect,
/// resumption continues after the last confirmed response, replayed responses are skipped,
/// a server-side session change is surfaced as an error, retry exhaustion releases the
/// operation, and cancellation wins over any pending retry. It is independent of the transport
/// so that these rules can be exercised without a live server.
struct ReattachableExecuteEngine: Sendable {
  /// Receives one response at a time. Throwing from it aborts the server stream and fails the
  /// execution; it is invoked inline by the RPC handler so that responses are not buffered.
  typealias Handler = @Sendable (ExecutePlanResponse) async throws -> Void
  /// Opens a stream and feeds every response to `handler` until it ends or throws. The
  /// handler is escaping because the RPC keeps it for the lifetime of the response stream.
  typealias StreamOpener = @Sendable (@escaping Handler) async throws -> Void

  /// A stream may end gracefully without `ResultComplete` while the server is still working.
  /// Only a run of streams that deliver no new responses is treated as a stall.
  static let defaultMaxEmptyReconnects = 8
  /// The initial `ExecutePlan` may be restarted when the server never received it, but only
  /// a bounded number of times so an answerless server cannot loop forever.
  static let defaultMaxInitialRestarts = 3

  let policy: RetryPolicy
  let maxEmptyReconnects: Int
  let maxInitialRestarts: Int

  init(
    policy: RetryPolicy = .defaultPolicy,
    maxEmptyReconnects: Int = defaultMaxEmptyReconnects,
    maxInitialRestarts: Int = defaultMaxInitialRestarts
  ) {
    self.policy = policy
    self.maxEmptyReconnects = maxEmptyReconnects
    self.maxInitialRestarts = maxInitialRestarts
  }

  /// Runs the execution to a terminal state.
  ///
  /// - Parameters:
  ///   - state: The progress of this execution.
  ///   - openInitial: Opens a fresh `ExecutePlan` stream.
  ///   - openReattach: Opens a `ReattachExecute` stream after `lastResponseID` and carrying
  ///     the server-side session ID observed so far.
  ///   - process: Hands a new response to the caller.
  ///   - release: Releases the server-side operation. It is invoked exactly once, whether
  ///     the execution succeeds, fails, or is cancelled, and must itself be bounded.
  func run(
    state: ReattachableExecuteState,
    openInitial: @escaping StreamOpener,
    openReattach: @escaping @Sendable (
      _ lastResponseID: String?, _ observedSessionID: String?
    ) -> StreamOpener,
    process: @Sendable @escaping (ExecutePlanResponse) async throws -> Void,
    release: @Sendable @escaping () async -> Void
  ) async throws {
    var retryState = RetryPolicyState(policy)
    var reattach = false
    var responsesAtLastError = 0
    var emptyReconnects = 0
    var initialRestarts = 0

    do {
      while !state.resultComplete {
        try Task.checkCancellation()

        let handler: Handler = { response in
          try Task.checkCancellation()
          try state.validate(response)
          guard !state.isDuplicate(response) else { return }
          try await process(response)
          state.commit(response)
        }

        do {
          let responsesBefore = state.responseCount
          if reattach {
            let opener = openReattach(state.lastResponseID, state.observedServerSideSessionID)
            try await opener(handler)
          } else {
            try await openInitial(handler)
          }
          // A gracefully ended stream without `ResultComplete` resumes with `ReattachExecute`.
          reattach = true
          try Task.checkCancellation()

          if state.resultComplete { break }
          if state.responseCount > responsesBefore {
            // The server made progress; this is normal continuation, not a stall.
            emptyReconnects = 0
          } else {
            emptyReconnects += 1
            guard emptyReconnects <= maxEmptyReconnects else {
              throw SparkConnectError.invalidState(
                SparkConnectError.Details(
                  message:
                    "The server ended \(emptyReconnects) reattached streams without responses "
                    + "or ResultComplete."))
            }
            // The server is still working; back off briefly instead of spinning hot.
            try await Task.sleep(for: .milliseconds(1))
          }
        } catch {
          // Cancellation always wins over a concurrent retryable failure.
          if Task.isCancelled { throw CancellationError() }
          reattach = true
          let responseCount = state.responseCount

          // A server-side session change is a hard error: rerunning the request in whatever
          // session the server now has would silently swap the caller's session.
          if Self.isSessionChanged(error) {
            throw SparkConnectError.invalidState(
              SparkConnectError.Details(
                message:
                  "Server side session changed. Create a new SparkSession to continue. "
                  + "\(Self.message(of: error))"))
          }

          if Self.isOperationNotFound(error) {
            guard responseCount == 0 else {
              throw SparkConnectError.invalidState(
                SparkConnectError.Details(
                  message:
                    "The server no longer knows the operation but responses were already "
                    + "received from it. (\(Self.message(of: error)))"))
            }
            // Nothing has been delivered yet, so it is safe to start over with a fresh
            // `ExecutePlan` instead of reattaching to an operation the server never had.
            initialRestarts += 1
            guard initialRestarts <= maxInitialRestarts else {
              throw SparkConnectError.invalidState(
                SparkConnectError.Details(
                  message:
                    "The server did not know the operation \(initialRestarts) times before any "
                    + "response. (\(Self.message(of: error)))"))
            }
            reattach = false
            continue
          }

          guard !(error is SparkConnectError) else {
            // Validation and other typed client errors are terminal; do not retry them.
            throw error
          }

          guard RetryPolicy.canRetry(error) else { throw error }

          if responseCount > responsesAtLastError {
            responsesAtLastError = responseCount
            retryState = RetryPolicyState(policy)
          }
          guard let wait = retryState.nextAttempt(error) else { throw error }
          try await Task.sleep(for: wait)
        }
      }
    } catch {
      await release()
      throw error
    }
    await release()
  }

  private static func message(of error: Error) -> String {
    if let error = error as? RPCError { return error.message }
    if let error = error as? SparkConnectError { return error.message }
    return "\(error)"
  }

  static func isOperationNotFound(_ error: Error) -> Bool {
    message(of: error).contains("INVALID_HANDLE.OPERATION_NOT_FOUND")
  }

  static func isSessionChanged(_ error: Error) -> Bool {
    let message = message(of: error)
    return message.contains("INVALID_HANDLE.SESSION_NOT_FOUND")
      || message.contains("INVALID_HANDLE.SESSION_CHANGED")
      || message.contains("INVALID_CURSOR.SESSION_CHANGED")
  }
}

extension SparkConnectClient {
  static func getReattachableExecutePlanRequest(
    _ request: ExecutePlanRequest
  ) -> ExecutePlanRequest {
    var reattachableRequest = request
    var option = ExecutePlanRequest.RequestOption()
    var reattachOptions = ReattachOptions()
    reattachOptions.reattachable = true
    option.reattachOptions = reattachOptions
    reattachableRequest.requestOptions.append(option)
    return reattachableRequest
  }

  static func getReattachExecuteRequest(
    _ request: ExecutePlanRequest, _ lastResponseID: String?
  ) -> ReattachExecuteRequest {
    getReattachExecuteRequest(
      request, lastResponseID, request.clientObservedServerSideSessionIDOrNil)
  }

  static func getReattachExecuteRequest(
    _ request: ExecutePlanRequest, _ lastResponseID: String?,
    _ observedServerSideSessionID: String?
  ) -> ReattachExecuteRequest {
    var reattach = ReattachExecuteRequest()
    reattach.sessionID = request.sessionID
    reattach.userContext = request.userContext
    // The operation ID of the initial `ExecutePlan` is reused so that every reconnect lands
    // on the same server-side operation.
    reattach.operationID = request.operationID
    reattach.clientType = request.clientType
    if let observedServerSideSessionID {
      reattach.clientObservedServerSideSessionID = observedServerSideSessionID
    }
    if let lastResponseID {
      reattach.lastResponseID = lastResponseID
    }
    return reattach
  }

  static func getReleaseAllRequest(_ request: ExecutePlanRequest) -> ReleaseExecuteRequest {
    getReleaseAllRequest(request, request.clientObservedServerSideSessionIDOrNil)
  }

  static func getReleaseAllRequest(
    _ request: ExecutePlanRequest, _ observedServerSideSessionID: String?
  ) -> ReleaseExecuteRequest {
    var release = ReleaseExecuteRequest()
    release.sessionID = request.sessionID
    release.userContext = request.userContext
    release.operationID = request.operationID
    release.clientType = request.clientType
    if let observedServerSideSessionID {
      release.clientObservedServerSideSessionID = observedServerSideSessionID
    }
    release.releaseAll = ReleaseExecuteRequest.ReleaseAll()
    return release
  }

  /// Executes `request` as a reattachable execution until `ResultComplete`, invoking
  /// `processResponse` once for every response, in order and without duplicates.
  func executePlanWithReattach(
    _ request: ExecutePlanRequest,
    _ processResponse: @Sendable @escaping (ExecutePlanResponse) async throws -> Void
  ) async throws {
    let initialRequest = Self.getReattachableExecutePlanRequest(request)
    let state = ReattachableExecuteState(
      observedServerSideSessionID: initialRequest.clientObservedServerSideSessionIDOrNil)
    let client = self

    try await ReattachableExecuteEngine(policy: .reattachPolicy).run(
      state: state,
      openInitial: { handler in
        try await client.openExecuteStream(initialRequest, handler)
      },
      openReattach: { lastResponseID, observedSessionID in
        let request = Self.getReattachExecuteRequest(
          initialRequest, lastResponseID, observedSessionID)
        return { handler in
          try await client.openExecuteStream(request, handler)
        }
      },
      process: { response in
        if !response.observedMetrics.isEmpty {
          await client.updateObservations(response.observedMetrics)
        }
        try await processResponse(response)
      },
      release: {
        await client.releaseAll(initialRequest, state.observedServerSideSessionID)
      })
  }

  private func openExecuteStream(
    _ request: ExecutePlanRequest,
    _ handler: @Sendable @escaping (ExecutePlanResponse) async throws -> Void
  ) async throws {
    try await withGPRC(retryable: false) { grpc in
      let service = SparkConnectService.Client(wrapping: grpc)
      try await service.executePlan(request, onResponse: { response in
        for try await message in response.messages {
          try await handler(message)
        }
      })
    }
  }

  private func openExecuteStream(
    _ request: ReattachExecuteRequest,
    _ handler: @Sendable @escaping (ExecutePlanResponse) async throws -> Void
  ) async throws {
    try await withGPRC(retryable: false) { grpc in
      let service = SparkConnectService.Client(wrapping: grpc)
      try await service.reattachExecute(request, onResponse: { response in
        for try await message in response.messages {
          try await handler(message)
        }
      })
    }
  }

  /// Inform the server to release the operation after receiving all responses, giving up, or
  /// being cancelled. The request runs detached so that cancellation of the caller does not
  /// cancel the release itself, and it is bounded so that cancellation returns promptly even
  /// if the server does not answer.
  private func releaseAll(
    _ request: ExecutePlanRequest, _ observedServerSideSessionID: String?
  ) async {
    let client = self
    let task = Task.detached {
      await withTaskGroup(of: Void.self) { group in
        group.addTask {
          await client.performReleaseAll(request, observedServerSideSessionID)
        }
        group.addTask {
          // Keep the cancellation budget comfortably below the 500ms requirement even if
          // the server is slow to answer the release.
          try? await Task.sleep(for: .milliseconds(400))
        }
        await group.next()
        group.cancelAll()
      }
    }
    await task.value
  }

  private func performReleaseAll(
    _ request: ExecutePlanRequest, _ observedServerSideSessionID: String?
  ) async {
    try? await withGPRC(retryable: false) { client in
      let service = SparkConnectService.Client(wrapping: client)
      _ = try await service.releaseExecute(
        Self.getReleaseAllRequest(request, observedServerSideSessionID))
    }
  }
}

extension ExecutePlanRequest {
  /// The server-side session observed by the client, or nil if the client has none.
  var clientObservedServerSideSessionIDOrNil: String? {
    hasClientObservedServerSideSessionID ? clientObservedServerSideSessionID : nil
  }
}
