import Foundation

/// Returns why `deploymentUrl` can't be used if it's a `.convex.site` URL, or `nil` otherwise.
func httpActionsUrlProblem(_ deploymentUrl: String) -> String? {
  let suffix = ".convex.site"
  guard var host = URLComponents(string: deploymentUrl)?.host?.lowercased() else { return nil }
  if host.hasSuffix(".") { host.removeLast() }
  guard host.hasSuffix(suffix) else { return nil }
  let name = host.dropLast(suffix.count)
  return "Invalid deployment URL: \(host) only serves HTTP actions, so ConvexClient can't connect "
    + "to it. Use the deployment URL instead: https://\(name).convex.cloud"
}

func checkNotHttpActionsUrl(_ deploymentUrl: String) {
  guard let problem = httpActionsUrlProblem(deploymentUrl) else { return }
  #if DEBUG
    NSLog("%@", "\(problem). Release builds refuse this URL.")
  #else
    // Unlike `preconditionFailure`, `fatalError` keeps its message in optimized builds.
    fatalError(problem)
  #endif
}
