import XCTest

@testable import ConvexMobile

final class ClientReleaseTests: XCTestCase {
  func testReleasingALoggedInClientStopsItsThreads() async throws {
    try await assertReleaseStopsThreads { client in
      _ = try await client.login().get()
    }
  }

  func testReleasingALoggedOutClientStopsItsThreads() async throws {
    try await assertReleaseStopsThreads { client in
      _ = try await client.login().get()
      await client.logout()
    }
  }

  // XCTest runs one test at a time, so no other client's threads are counted.
  private func assertReleaseStopsThreads(
    after use: (ConvexClientWithAuth<String>) async throws -> Void
  ) async throws {
    let server = try SilentServer()
    defer { server.close() }
    let threadsBefore = rustThreadCount()
    var client: ConvexClientWithAuth<String>? = ConvexClientWithAuth(
      deploymentUrl: server.url, authProvider: FakeAuthProvider())
    try await use(client!)
    XCTAssertGreaterThan(rustThreadCount(), threadsBefore)

    client = nil

    for _ in 0..<500 where rustThreadCount() > threadsBefore {
      try await Task.sleep(nanoseconds: 10_000_000)
    }
    XCTAssertLessThanOrEqual(
      rustThreadCount(), threadsBefore, "the released client's threads are still running")
  }
}

/// Never replies, so the client is still connecting when it's released. Released after a failed
/// connection, it can hang: https://github.com/convex/convex-swift/issues/36
private struct SilentServer {
  let url: String
  private let descriptor: Int32

  init() throws {
    descriptor = socket(AF_INET, SOCK_STREAM, 0)
    var address = sockaddr_in()
    address.sin_family = sa_family_t(AF_INET)
    address.sin_addr.s_addr = inet_addr("127.0.0.1")
    var size = socklen_t(MemoryLayout<sockaddr_in>.size)
    let isListening = withUnsafeMutablePointer(to: &address) { [descriptor] pointer in
      pointer.withMemoryRebound(to: sockaddr.self, capacity: 1) {
        bind(descriptor, $0, size) == 0 && listen(descriptor, 1) == 0
          && getsockname(descriptor, $0, &size) == 0
      }
    }
    guard isListening else { throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO) }
    url = "http://127.0.0.1:\(UInt16(bigEndian: address.sin_port))"
  }

  func close() {
    Darwin.close(descriptor)
  }
}

private func rustThreadCount() -> Int {
  var threads: thread_act_array_t?
  var count: mach_msg_type_number_t = 0
  guard task_threads(mach_task_self_, &threads, &count) == KERN_SUCCESS, let threads else {
    return 0
  }
  defer {
    let size = vm_size_t(Int(count) * MemoryLayout<thread_t>.stride)
    vm_deallocate(mach_task_self_, vm_address_t(UInt(bitPattern: threads)), size)
  }
  return (0..<Int(count)).filter { index in
    defer { mach_port_deallocate(mach_task_self_, threads[index]) }
    guard let thread = pthread_from_mach_thread_np(threads[index]) else { return false }
    var name = [CChar](repeating: 0, count: 64)
    pthread_getname_np(thread, &name, name.count)
    return String(cString: name).hasPrefix("tokio-")
  }.count
}
