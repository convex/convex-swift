import Network
import XCTest

@testable import ConvexMobile

final class ClientLifetimeTests: XCTestCase {
  func testClientDroppedWhileLoggedInIsFreed() async throws {
    let server = try await LocalServer(speaksWebSocket: true)
    let authProvider = FakeAuthProvider()
    var client: ConvexClientWithAuth<String>? = ConvexClientWithAuth(
      deploymentUrl: server.url, authProvider: authProvider)
    _ = try await client!.login().get()
    server.allowHandshake()
    await fulfillment(of: [server.receivedToken], timeout: 10)

    client = nil
    authProvider.simulateTokenRefresh(newToken: "late_token")

    await fulfillment(of: [server.closed], timeout: 10)
    XCTAssertFalse(server.received.contains("late_token"))
  }

  func testClientDroppedAfterOfflineLogoutIsFreed() async throws {
    try await dropClientAfterLogout(from: LocalServer(speaksWebSocket: false))
  }

  func testClientDroppedBeforeRustHandlesLogoutIsFreed() async throws {
    try await dropClientAfterLogout(from: LocalServer(speaksWebSocket: true))
  }

  private func dropClientAfterLogout(from server: LocalServer) async throws {
    var client: ConvexClientWithAuth<String>? = ConvexClientWithAuth(
      deploymentUrl: server.url, authProvider: FakeAuthProvider())
    _ = try await client!.login().get()
    await fulfillment(of: [server.contacted], timeout: 10)
    await client!.logout()

    client = nil
    server.allowHandshake()

    await fulfillment(of: [server.closed], timeout: 10)
    XCTAssertFalse(server.received.contains(FakeAuthProvider.CREDENTIALS))
  }

  func testClientDroppedOnSessionExpiryIsFreed() async throws {
    let server = try await LocalServer(speaksWebSocket: false)
    let dropped = expectation(description: "client dropped")
    let authProvider = FakeAuthProvider()
    var client: ConvexClientWithAuth<String>? = ConvexClientWithAuth(
      deploymentUrl: server.url, authProvider: authProvider)
    weak var ffiClient: MobileConvexClientProtocol?
    ffiClient = client!.ffiClient
    _ = try await client!.login().get()
    await fulfillment(of: [server.contacted], timeout: 10)
    let cancellable = client!.authState.sink { state in
      guard case .unauthenticated = state else { return }
      client = nil
      XCTAssertNil(ffiClient)
      dropped.fulfill()
    }

    authProvider.simulateTokenRefresh(newToken: nil)

    await fulfillment(of: [dropped], timeout: 10)
    cancellable.cancel()
  }

  func testRustClientDoesNotOwnAuthProvider() async throws {
    let server = try await LocalServer(speaksWebSocket: false)
    var authProvider: FakeAuthProvider? = FakeAuthProvider()
    weak var weakAuthProvider: FakeAuthProvider?
    weakAuthProvider = authProvider
    var client: ConvexClientWithAuth<String>? = ConvexClientWithAuth(
      deploymentUrl: server.url, authProvider: authProvider!)
    let ffiClient = client!.ffiClient
    _ = try await client!.login().get()
    await fulfillment(of: [server.contacted], timeout: 10)

    authProvider = nil
    client = nil

    XCTAssertNil(weakAuthProvider)
    withExtendedLifetime(ffiClient) {}
  }
}

private final class LocalServer: @unchecked Sendable {
  let contacted = XCTestExpectation(description: "client connecting")
  let receivedToken = XCTestExpectation(description: "token received")
  let closed = XCTestExpectation(description: "connection closed")
  private let listener: NWListener
  private let queue = DispatchQueue(label: "LocalServer")
  private let handshakeAllowed = DispatchSemaphore(value: 0)
  private var receivedText = ""

  var url: String { "http://127.0.0.1:\(listener.port!.rawValue)" }
  var received: String { queue.sync { receivedText } }

  init(speaksWebSocket: Bool) async throws {
    let parameters = NWParameters.tcp
    parameters.requiredLocalEndpoint = .hostPort(host: .ipv4(.loopback), port: .any)
    if speaksWebSocket {
      let webSocket = NWProtocolWebSocket.Options()
      webSocket.setClientRequestHandler(DispatchQueue(label: "LocalServer handshake")) {
        [contacted, handshakeAllowed] _, _ in
        contacted.fulfill()
        handshakeAllowed.wait()
        return NWProtocolWebSocket.Response(status: .accept, subprotocol: nil)
      }
      parameters.defaultProtocolStack.applicationProtocols = [webSocket]
    }
    listener = try NWListener(using: parameters)
    listener.newConnectionHandler = { [weak self, queue] connection in
      connection.start(queue: queue)
      if !speaksWebSocket { self?.contacted.fulfill() }
      self?.receive(from: connection)
    }
    let ready = XCTestExpectation(description: "listener ready")
    listener.stateUpdateHandler = { if case .ready = $0 { ready.fulfill() } }
    listener.start(queue: queue)
    await XCTWaiter().fulfillment(of: [ready], timeout: 10)
  }

  deinit {
    listener.cancel()
  }

  func allowHandshake() {
    handshakeAllowed.signal()
  }

  private func receive(from connection: NWConnection) {
    connection.receiveMessage { [self] data, _, _, error in
      guard let data, error == nil else {
        connection.cancel()
        closed.fulfill()
        return
      }
      let text = String(decoding: data, as: UTF8.self)
      receivedText += text
      if text.contains(FakeAuthProvider.CREDENTIALS) { receivedToken.fulfill() }
      receive(from: connection)
    }
  }
}
