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

#if canImport(FoundationEssentials)
import FoundationEssentials
#else
import Foundation
#endif
import GRPCCore
import Synchronization
import Testing

@testable import SparkConnect

/// A scripted, in-memory Spark Connect server for the reattachable execution lifecycle.
///
/// It serves `ExecutePlan` and `ReattachExecute` streams batch by batch, can drop a stream
/// with a retryable disconnect at chosen points, can replay responses on reattach (as the
/// server does after losing its resume cursor), and records every release it receives. It
/// never touches the network, so the lifecycle rules can be verified deterministically.
final class ScriptedReattachableServer: Sendable {
  struct Script {
    /// The total number of result batches the operation returns.
    var batchCount: Int
    /// How many responses each stream serves before a retryable disconnect. The entry is
    /// selected by call index and the last entry repeats. `nil` means "no disconnect".
    var disconnectAfter: [Int?] = [nil]
    /// How many responses each stream serves before a graceful end without `ResultComplete`.
    /// `nil` means "serve until `ResultComplete`".
    var endStreamAfter: [Int?] = [nil]
    /// On reattach, replay the two responses before the resume point.
    var replayOnReattach = false
    /// Switch the server-side session ID after this many responses.
    var sessionSwitchAfter: Int? = nil
    /// Fail the very first `ExecutePlan` with `OPERATION_NOT_FOUND`.
    var failInitialWithOperationNotFound = false
    /// Fail every `ReattachExecute` with `OPERATION_NOT_FOUND`, as if the operation was lost.
    var failReattachWithOperationNotFound = false
    /// The delay before serving each response.
    var responseDelay: Duration = .zero
  }

  struct RecordedRelease: Sendable, Equatable {
    var operationID: String
    var observedServerSideSessionID: String?
  }

  private struct State {
    /// Every response produced by the operation, for replay.
    var produced: [ExecutePlanResponse] = []
    /// The number of responses already served to the client.
    var served = 0
    var operationID: String?
    var initialCallCount = 0
    var callCount = 0
    var reattachCallCount = 0
    var releases: [RecordedRelease] = []
  }

  private let script: Script
  private let state = Mutex(State())
  private let sessionLabel: String

  init(_ script: Script, sessionLabel: String = "s0") {
    self.script = script
    self.sessionLabel = sessionLabel
  }

  var initialCallCount: Int { state.withLock { $0.initialCallCount } }
  var reattachCallCount: Int { state.withLock { $0.reattachCallCount } }
  var releases: [RecordedRelease] { state.withLock { $0.releases } }
  var isReleased: Bool { state.withLock { !$0.releases.isEmpty } }
  var servedCount: Int { state.withLock { $0.served } }

  private func baseSessionID() -> String { "sess-\(sessionLabel)" }
  private func switchedSessionID() -> String { "sess-\(sessionLabel)-switched" }

  private func sessionID(at index: Int) -> String {
    guard let switchAfter = script.sessionSwitchAfter, index >= switchAfter else {
      return baseSessionID()
    }
    return switchedSessionID()
  }

  private func ensureOperationID(_ s: inout State) -> String {
    if s.operationID == nil {
      s.operationID = "op-\(sessionLabel)"
    }
    return s.operationID ?? "op-\(sessionLabel)"
  }

  // MARK: RPC entry points

  func executePlan(
    _ handler: @Sendable @escaping (ExecutePlanResponse) async throws -> Void
  ) async throws {
    let (op, call) = state.withLock { s -> (String, Int) in
      s.initialCallCount += 1
      s.callCount += 1
      return (ensureOperationID(&s), s.callCount)
    }
    if script.failInitialWithOperationNotFound && call == 1 {
      throw RPCError(code: .notFound, message: "INVALID_HANDLE.OPERATION_NOT_FOUND")
    }
    let start = state.withLock { $0.served }
    try await serve(from: start, call: call, handler: handler, operationID: op)
  }

  func reattachExecute(
    lastResponseID: String?,
    _ handler: @Sendable @escaping (ExecutePlanResponse) async throws -> Void
  ) async throws {
    let (op, call) = state.withLock { s -> (String, Int) in
      s.callCount += 1
      s.reattachCallCount += 1
      return (ensureOperationID(&s), s.callCount)
    }
    if script.failReattachWithOperationNotFound {
      throw RPCError(code: .notFound, message: "INVALID_HANDLE.OPERATION_NOT_FOUND")
    }
    let start = Self.resumeIndex(after: lastResponseID) ?? state.withLock { $0.served }
    if script.replayOnReattach, start > 0 {
      let from = max(0, start - 2)
      let replay = state.withLock { Array($0.produced[from..<min(start, $0.produced.count)]) }
      for response in replay {
        try await handler(response)
      }
    }
    try await serve(from: start, call: call, handler: handler, operationID: op)
  }

  func release(operationID: String, observedServerSideSessionID: String?) {
    state.withLock { s in
      s.releases.append(
        RecordedRelease(
          operationID: operationID, observedServerSideSessionID: observedServerSideSessionID))
    }
  }

  // MARK: Streaming

  private static func resumeIndex(after lastResponseID: String?) -> Int? {
    guard let lastResponseID, lastResponseID.hasPrefix("r"),
      let index = Int(lastResponseID.dropFirst())
    else { return nil }
    return index + 1
  }

  private func pick(_ values: [Int?], forCall call: Int) -> Int? {
    guard !values.isEmpty else { return nil }
    return values[min(call - 1, values.count - 1)]
  }

  private func serve(
    from start: Int,
    call: Int,
    handler: @Sendable (ExecutePlanResponse) async throws -> Void,
    operationID: String
  ) async throws {
    let disconnectAfter = pick(script.disconnectAfter, forCall: call)
    let endAfter = pick(script.endStreamAfter, forCall: call)
    var served = 0
    var index = start
    while true {
      if let endAfter, served >= endAfter { return }
      if let disconnectAfter, served >= disconnectAfter {
        throw RPCError(code: .unavailable, message: "Connection reset")
      }
      if index >= script.batchCount {
        try await deliver(completeResponse(index, operationID), handler, index: index)
        return
      }
      try await deliver(batchResponse(index, operationID), handler, index: index)
      index += 1
      served += 1
    }
  }

  private func batchResponse(_ index: Int, _ operationID: String) -> ExecutePlanResponse {
    var response = ExecutePlanResponse()
    response.sessionID = baseSessionID()
    response.serverSideSessionID = sessionID(at: index)
    response.operationID = operationID
    response.responseID = "r\(index)"
    response.arrowBatch = ExecutePlanResponse.ArrowBatch()
    response.arrowBatch.rowCount = 1
    return response
  }

  private func completeResponse(_ index: Int, _ operationID: String) -> ExecutePlanResponse {
    var response = ExecutePlanResponse()
    response.sessionID = baseSessionID()
    response.serverSideSessionID = sessionID(at: index)
    response.operationID = operationID
    response.responseID = "r\(index)"
    response.resultComplete = ExecutePlanResponse.ResultComplete()
    return response
  }

  private func deliver(
    _ response: ExecutePlanResponse,
    _ handler: @Sendable (ExecutePlanResponse) async throws -> Void,
    index: Int
  ) async throws {
    if script.responseDelay > .zero {
      try await Task.sleep(for: script.responseDelay)
    }
    state.withLock { s in
      s.produced.append(response)
      s.served = max(s.served, index + 1)
    }
    try await handler(response)
  }
}

/// A test suite for the reattachable execution lifecycle.
@Suite(.serialized)
struct ReattachableExecuteTests {
  let TEST_REMOTE = ProcessInfo.processInfo.environment["SPARK_REMOTE"] ?? "sc://localhost"

  static func executePlanRequest() -> ExecutePlanRequest {
    var request = ExecutePlanRequest()
    request.clientType = "swift"
    request.userContext = "user".toUserContext
    request.sessionID = "session-id"
    request.operationID = "operation-id"
    return request
  }

  @Test
  func reattachableExecutePlanRequest() {
    let request = SparkConnectClient.getReattachableExecutePlanRequest(Self.executePlanRequest())
    #expect(request.requestOptions.count == 1)
    #expect(request.requestOptions[0].reattachOptions.reattachable)
    #expect(request.sessionID == "session-id")
    #expect(request.operationID == "operation-id")
  }

  @Test
  func reattachExecuteRequest() {
    let request =
      SparkConnectClient.getReattachExecuteRequest(Self.executePlanRequest(), "response-id")
    #expect(request.sessionID == "session-id")
    #expect(request.userContext.userID == "user")
    #expect(request.operationID == "operation-id")
    #expect(request.clientType == "swift")
    #expect(request.hasLastResponseID)
    #expect(request.lastResponseID == "response-id")
  }

  @Test
  func reattachExecuteRequestFromStart() {
    let request = SparkConnectClient.getReattachExecuteRequest(Self.executePlanRequest(), nil)
    #expect(!request.hasLastResponseID)
  }

  @Test
  func reattachReusesOperationID() {
    let initial = Self.executePlanRequest()
    let reattach = SparkConnectClient.getReattachExecuteRequest(initial, "response-id")
    #expect(reattach.operationID == initial.operationID)
    #expect(SparkConnectClient.getReleaseAllRequest(initial).operationID == initial.operationID)
  }

  @Test
  func releaseAllRequest() {
    let request = SparkConnectClient.getReleaseAllRequest(Self.executePlanRequest())
    #expect(request.sessionID == "session-id")
    #expect(request.userContext.userID == "user")
    #expect(request.operationID == "operation-id")
    #expect(request.clientType == "swift")
    #expect(request.release == .releaseAll(ReleaseExecuteRequest.ReleaseAll()))
  }

  @Test
  func clientObservedServerSideSessionID() {
    var request = Self.executePlanRequest()
    let reattachWithoutID = SparkConnectClient.getReattachExecuteRequest(request, nil)
    #expect(!reattachWithoutID.hasClientObservedServerSideSessionID)
    #expect(!SparkConnectClient.getReleaseAllRequest(request).hasClientObservedServerSideSessionID)

    request.clientObservedServerSideSessionID = "server-side-session-id"
    let reattach = SparkConnectClient.getReattachExecuteRequest(request, nil)
    #expect(reattach.clientObservedServerSideSessionID == "server-side-session-id")
    let release = SparkConnectClient.getReleaseAllRequest(request)
    #expect(release.clientObservedServerSideSessionID == "server-side-session-id")
  }

  /// Create an ``ExecutePlanRequest`` with `client` without connecting to the server.
  static func executePlanRequest(_ client: isolated SparkConnectClient) async
    -> ExecutePlanRequest
  {
    client.sessionID = UUID().uuidString.lowercased()
    return await client.getExecutePlanRequest(Plan())
  }

  @Test
  func lowercaseOperationID() async throws {
    let client = try SparkConnectClient(remote: "sc://localhost")
    let request = SparkConnectClient.getReattachableExecutePlanRequest(
      await Self.executePlanRequest(client))
    let operationID = request.operationID
    // The same as `UUID.fromString(operationId).toString` of `ExecutePlan` in the server side.
    #expect(UUID(uuidString: operationID)?.uuidString.lowercased() == operationID)
    #expect(SparkConnectClient.getReattachExecuteRequest(request, nil).operationID == operationID)
    #expect(SparkConnectClient.getReleaseAllRequest(request).operationID == operationID)
  }

  /// Release the session of `client` on the server without stopping `client`. With
  /// `allowReconnect`, the server forgets the session like after a restart, and the next
  /// `ReleaseExecute` fails with `SESSION_NOT_FOUND` instead of `SESSION_CLOSED`.
  static func releaseSession(_ client: SparkConnectClient, allowReconnect: Bool)
    async throws
  {
    var request = Spark_Connect_ReleaseSessionRequest()
    request.sessionID = await client.sessionID!
    request.userContext = await client.userContext
    request.clientType = await client.clientType
    request.allowReconnect = allowReconnect
    try await client.withGPRC { grpc in
      _ = try await SparkConnectService.Client(wrapping: grpc).releaseSession(request)
    }
  }

  @Test
  func releaseAllFailureAfterResultComplete() async throws {
    for allowReconnect in [true, false] {
      let client = try SparkConnectClient(remote: TEST_REMOTE)
      try await client.connect(UUID().uuidString)
      let request = await client.getExecutePlanRequest(await client.getPlanRange(0, 1, 1))
      // Make the final `release_all` fail after receiving all responses.
      try await client.executePlanWithReattach(request) { response in
        if case .resultComplete = response.responseType {
          try await Self.releaseSession(client, allowReconnect: allowReconnect)
        }
      }
      await client.stop()
    }
  }
}

// MARK: - Lifecycle engine tests (no live server)

extension ReattachableExecuteTests {
  /// Records what the engine delivered and what the scripted server released.
  final class Recorder: Sendable {
    private struct State {
      var delivered: [String] = []
      var lastResponseIDs: [String?] = []
      var observedSessionIDs: [String?] = []
      var releases: [ScriptedReattachableServer.RecordedRelease] = []
    }

    private let state = Mutex(State())

    var delivered: [String] { state.withLock { $0.delivered } }
    var lastResponseIDsUsedByReattach: [String?] { state.withLock { $0.lastResponseIDs } }
    var observedSessionIDsUsedByReattach: [String?] { state.withLock { $0.observedSessionIDs } }
    var releases: [ScriptedReattachableServer.RecordedRelease] { state.withLock { $0.releases } }

    func record(_ response: ExecutePlanResponse) {
      state.withLock { $0.delivered.append(response.responseID) }
    }

    func recordReattach(lastResponseID: String?, observedSessionID: String?) {
      state.withLock {
        $0.lastResponseIDs.append(lastResponseID)
        $0.observedSessionIDs.append(observedSessionID)
      }
    }

    func record(_ release: ScriptedReattachableServer.RecordedRelease) {
      state.withLock { $0.releases.append(release) }
    }
  }

  static func fastRetryPolicy(maxRetries: Int = 8) -> SparkConnect.RetryPolicy {
    RetryPolicy(
      maxRetries: maxRetries,
      initialBackoff: .milliseconds(1),
      maxBackoff: .milliseconds(4),
      backoffMultiplier: 2.0,
      jitter: .zero,
      minJitterThreshold: .zero,
      maxServerRetryDelay: .milliseconds(4))
  }

  static func makeEngine(
    maxRetries: Int = 8, maxEmptyReconnects: Int = 8
  ) -> ReattachableExecuteEngine {
    ReattachableExecuteEngine(
      policy: fastRetryPolicy(maxRetries: maxRetries), maxEmptyReconnects: maxEmptyReconnects)
  }

  static func run(
    _ engine: ReattachableExecuteEngine,
    server: ScriptedReattachableServer,
    recorder: Recorder,
    operationID: String = "operation-id",
    observedServerSideSessionID: String? = nil
  ) async throws {
    let state = ReattachableExecuteState(observedServerSideSessionID: observedServerSideSessionID)
    try await engine.run(
      state: state,
      openInitial: { handler in
        try await server.executePlan(handler)
      },
      openReattach: { lastResponseID, observed in
        recorder.recordReattach(lastResponseID: lastResponseID, observedSessionID: observed)
        return { handler in
          try await server.reattachExecute(lastResponseID: lastResponseID, handler)
        }
      },
      process: { response in
        recorder.record(response)
      },
      release: {
        let observed = state.observedServerSideSessionID
        server.release(operationID: operationID, observedServerSideSessionID: observed)
        recorder.record(
          ScriptedReattachableServer.RecordedRelease(
            operationID: operationID, observedServerSideSessionID: observed))
      })
  }

  /// Normal streaming: every batch is delivered exactly once, in order, and the operation
  /// is released exactly once.
  @Test
  func streamsAllBatchesWithoutDuplicates() async throws {
    let server = ScriptedReattachableServer(.init(batchCount: 200))
    let recorder = Recorder()
    try await Self.run(Self.makeEngine(), server: server, recorder: recorder)

    #expect(recorder.delivered == (0...200).map { "r\($0)" })
    #expect(server.releases.count == 1)
    #expect(server.isReleased)
  }

  /// A retryable disconnect mid-stream resumes right after the last confirmed response and
  /// reuses the same operation ID.
  @Test
  func reconnectResumesAfterLastConfirmedResponse() async throws {
    let server = ScriptedReattachableServer(
      .init(batchCount: 200, disconnectAfter: [100, 1, 1, nil]))
    let recorder = Recorder()
    try await Self.run(Self.makeEngine(), server: server, recorder: recorder)

    #expect(recorder.delivered == (0...200).map { "r\($0)" })
    #expect(server.reattachCallCount >= 1)
    // The first reconnect resumes immediately after the 100th batch (response "r99").
    #expect(recorder.lastResponseIDsUsedByReattach.first == "r99")
    #expect(server.isReleased)
  }

  /// The performance budget: 200 batches with three injectable disconnects stays well under
  /// two seconds and uses no more than eight reconnects.
  @Test
  func reconnectBudgetForLongQuery() async throws {
    let server = ScriptedReattachableServer(
      .init(batchCount: 200, disconnectAfter: [60, 1, 1, nil], responseDelay: .milliseconds(1)))
    let recorder = Recorder()
    let clock = ContinuousClock()
    let start = clock.now
    try await Self.run(Self.makeEngine(), server: server, recorder: recorder)
    let elapsed = clock.now - start

    #expect(recorder.delivered == (0...200).map { "r\($0)" })
    #expect(server.reattachCallCount <= 8)
    #expect(elapsed < .seconds(2))
    #expect(server.isReleased)
  }

  /// A graceful end without `ResultComplete` is normal continuation, and a server that replays
  /// responses on reattach does not make the caller see them twice.
  @Test
  func gracefulEndAndReplayAreNotDuplicated() async throws {
    let server = ScriptedReattachableServer(
      .init(batchCount: 200, endStreamAfter: [50, 40, nil], replayOnReattach: true))
    let recorder = Recorder()
    try await Self.run(Self.makeEngine(), server: server, recorder: recorder)

    #expect(recorder.delivered == (0...200).map { "r\($0)" })
    #expect(server.isReleased)
  }

  /// A server-side session change is surfaced as an explicit error instead of continuing in a
  /// new session, and the operation is still released.
  @Test
  func sessionChangeFailsWithExplicitError() async throws {
    let server = ScriptedReattachableServer(
      .init(batchCount: 200, disconnectAfter: [130, nil], sessionSwitchAfter: 120))
    let recorder = Recorder()
    let error = await #expect(throws: SparkConnectError.self) {
      try await Self.run(Self.makeEngine(), server: server, recorder: recorder)
    }
    #expect(error?.message.contains("Server side session ID changed") == true)
    #expect(server.isReleased)

    // Results delivered before the switch are intact, ordered, and never duplicated.
    let delivered = recorder.delivered
    #expect(delivered == (0..<120).map { "r\($0)" })
  }

  /// A disconnect that arrives together with a cancellation resolves as cancelled, releases
  /// the operation, and returns within the cancellation budget.
  @Test
  func cancellationWinsOverRetry() async throws {
    let server = ScriptedReattachableServer(.init(batchCount: 200, disconnectAfter: [5]))
    let recorder = Recorder()
    let task = Task {
      try await Self.run(Self.makeEngine(), server: server, recorder: recorder)
    }
    while recorder.delivered.count < 6 {
      try await Task.sleep(for: .milliseconds(1))
    }
    let clock = ContinuousClock()
    let start = clock.now
    task.cancel()
    let result = await task.result
    let elapsed = clock.now - start

    #expect(elapsed < .milliseconds(500))
    #expect(server.isReleased)
    switch result {
    case .success:
      Issue.record("Expected cancellation")
    case .failure(let error):
      #expect(error is CancellationError)
    }
  }

  /// `OPERATION_NOT_FOUND` before any response restarts the initial `ExecutePlan`.
  @Test
  func operationNotFoundBeforeFirstResponseRestartsInitialExecution() async throws {
    let server = ScriptedReattachableServer(
      .init(batchCount: 20, failInitialWithOperationNotFound: true))
    let recorder = Recorder()
    try await Self.run(Self.makeEngine(), server: server, recorder: recorder)

    #expect(server.initialCallCount == 2)
    #expect(server.reattachCallCount == 0)
    #expect(recorder.delivered == (0...20).map { "r\($0)" })
    #expect(server.isReleased)
  }

  /// `OPERATION_NOT_FOUND` after some responses fails and releases; it never reruns from the
  /// beginning.
  @Test
  func operationNotFoundAfterResponsesFailsAndReleases() async throws {
    let server = ScriptedReattachableServer(
      .init(
        batchCount: 200, disconnectAfter: [20, nil],
        failReattachWithOperationNotFound: true))
    let recorder = Recorder()
    await #expect(throws: SparkConnectError.self) {
      try await Self.run(Self.makeEngine(), server: server, recorder: recorder)
    }
    #expect(recorder.delivered == (0..<20).map { "r\($0)" })
    #expect(server.initialCallCount == 1)
    #expect(server.isReleased)
  }

  /// Retry exhaustion releases the operation and rethrows the last error.
  @Test
  func retryExhaustionReleasesOperation() async throws {
    let server = ScriptedReattachableServer(.init(batchCount: 200, disconnectAfter: [3, 0]))
    let recorder = Recorder()
    await #expect(throws: Error.self) {
      try await Self.run(Self.makeEngine(maxRetries: 4), server: server, recorder: recorder)
    }
    #expect(server.isReleased)
    #expect(server.reattachCallCount == 4)
  }

  /// 16 concurrent executions never cross-contaminate results or session identifiers, and
  /// each releases its own operation.
  @Test
  func concurrentExecutionsDoNotCrossContaminate() async throws {
    await withThrowingTaskGroup(of: Void.self) { group in
      for index in 0..<16 {
        let label = "q\(index)"
        group.addTask {
          let server = ScriptedReattachableServer(
            .init(batchCount: 50, disconnectAfter: [10, 1, nil]), sessionLabel: "s-\(label)")
          let recorder = Recorder()
          try await Self.run(
            Self.makeEngine(), server: server, recorder: recorder, operationID: "op-\(label)")
          #expect(recorder.delivered == (0...50).map { "r\($0)" })
          #expect(recorder.observedSessionIDsUsedByReattach.allSatisfy {
            $0 == nil || $0 == "sess-s-\(label)"
          })
          #expect(server.isReleased)
        }
      }
    }
  }
}
