import XCTest

@testable import ConvexMobile

final class DeploymentURLTests: XCTestCase {
  func testHttpActionsUrlsAreRefusedWithTheDeploymentUrl() throws {
    for (url, expected) in [
      ("https://flying-shark-123.convex.site", "https://flying-shark-123.convex.cloud"),
      ("wss://Flying-Shark-123.Convex.Site.:443/api", "https://flying-shark-123.convex.cloud"),
      (
        "https://flying-shark-123.eu-west-1.convex.site/",
        "https://flying-shark-123.eu-west-1.convex.cloud"
      ),
    ] {
      let problem = try XCTUnwrap(httpActionsUrlProblem(url), url)
      XCTAssertTrue(problem.hasSuffix(expected), problem)
    }
  }

  func testOtherUrlsAreAccepted() {
    for url in [
      "https://flying-shark-123.convex.cloud",
      "http://127.0.0.1:3210",
      "https://api.example.com",
      "https://notconvex.site",
      "https://example.com/flying-shark-123.convex.site",
      "https://flying-shark-123.convex.site.example.com",
    ] {
      XCTAssertNil(httpActionsUrlProblem(url), url)
    }
  }

  #if DEBUG
    func testDebugBuildsCanStillCreateAClient() {
      _ = ConvexClient(deploymentUrl: "https://flying-shark-123.convex.site")
    }
  #endif
}
