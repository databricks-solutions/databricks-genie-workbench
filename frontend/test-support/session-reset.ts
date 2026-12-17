/**
 * Lane B28k (the access hook keeps GET /config's answer in sessionStorage for the browser
 * session, so one test's answer would be a later test's page load. Every test starts with an empty session, as a new
 * browser tab does. A no-op in the node environment, which has no sessionStorage.
 */
import { beforeEach } from "vitest"

beforeEach(() => {
  // Only the hook's own key: a test that stubs sessionStorage with its own object keeps it as it made it.
  if (typeof sessionStorage !== "undefined" && typeof sessionStorage.removeItem === "function") {
    sessionStorage.removeItem("g1e-config-session")
  }
})
