import ConvexMobile
import XCTest

/// Links `ConvexMobile` the way an app does. `IntegrationTests.swift` imports SQLite3, which links
/// libsqlite3 into the `ConvexMobileTests` bundle, so that bundle links even if `Package.swift` leaves
/// out a library that the Rust code needs. This target imports only `ConvexMobile`, so it fails to
/// build instead.
final class LinkTests: XCTestCase {
  func testClientLinksWithoutOtherLibraries() {
    // `MobileConvexClient` in the Rust library doesn't connect until its first call.
    _ = ConvexClient(deploymentUrl: "https://offline.invalid")
  }
}
