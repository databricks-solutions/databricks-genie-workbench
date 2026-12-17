/**
 * Lane Q26k (ADR-117 Accepted Q1 and Q2): the Fixes screen reads a domain fix's current owners
 * live, as the viewer (GET /owners), so a stale record never misleads. The domain's Business owner first, then its
 * Technical owner; an ID the viewer's directory can't name reads "an owner the app can't name".
 */
import { describe, expect, it } from "vitest"
import { domainOwnersText, groupFixes, liveDomainOwners } from "@/lib/genie-one-eval-fixes"
import type { OwnerDomain, Recommendation } from "@/types"

const domain = (over: Partial<OwnerDomain> = {}): OwnerDomain => ({
  domain_id: "d1", tag_key: "syn_finance", name: "Finance",
  business_owners: [{ id: "111", name: "fin-leads" }, { id: "222", name: null }],
  technical_owners: [{ id: "333", name: "data-eng" }], catalog_explorer_url: null, ...over,
})
const rec = (over: Partial<Recommendation> = {}) => ({
  recommendation_id: "r1", category: "out_of_scope_agent", lever: "domain", action: "assign_domain",
  target_ref: "domain:syn_finance", owner_role: "domain_curator", owner_ref: "platform_admin:no_domain_owner",
  ...over,
}) as unknown as Recommendation

describe("q26k a domain fix's owners, read live", () => {
  it("the Business owner first, then the Technical owner; an unnamed ID says so", () => {
    expect(domainOwnersText(domain())).toBe("fin-leads, an owner the app can't name")
    expect(domainOwnersText(domain({ business_owners: [] }))).toBe("data-eng")
    expect(domainOwnersText(domain({ business_owners: [], technical_owners: [] }))).toBeNull()
  })

  it("a domain fix groups under its current owners, whatever the run recorded", () => {
    const live = liveDomainOwners([domain()])
    const [section] = groupFixes([rec()], "owner", live)
    expect(section.title).toBe("Domain curator · fin-leads, an owner the app can't name")
    expect(section.unknownOwner).toBe(false)
  })

  it("with no live owners the recorded owner stands", () => {
    const [section] = groupFixes([rec()], "owner", liveDomainOwners([domain({ business_owners: [], technical_owners: [] })]))
    expect(section.unknownOwner).toBe(true)
    expect(groupFixes([rec()], "owner")[0].unknownOwner).toBe(true)
  })
})
