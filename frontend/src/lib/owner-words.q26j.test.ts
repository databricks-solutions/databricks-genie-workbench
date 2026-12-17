/**
 * Lane Q26j (ADR-116 Q3; package/recommendation 1.10): a fix on a domain goes to the domain's own
 * Business owner, then its Technical owner. With neither set, or the domain's owners unreadable, the fix says so and
 * names the privilege that curates the domain, MANAGE DOMAIN; it never reads as a guessed owner.
 */
import { describe, expect, it } from "vitest"
import { ownerText } from "@/lib/genie-one-eval"
import { CATEGORY } from "@/lib/genie-one-eval-v2"

describe("q26j a domain's fix names its owner, or says none is set", () => {
  it("no owner set names MANAGE DOMAIN", () => {
    expect(ownerText("domain_curator", "platform_admin:no_domain_owner")).toBe(
      "Domain curator (no owner found: the domain has no Business or Technical owner set; whoever holds MANAGE DOMAIN on it can set one)")
  })

  it("unreadable owners say so and name MANAGE DOMAIN", () => {
    expect(ownerText("domain_curator", "platform_admin:domain_owners_unreadable")).toBe(
      "Domain curator (no owner found: the domain's owners couldn't be read; whoever holds MANAGE DOMAIN on it curates it)")
  })

  it("the out-of-scope causes read in words at their steps", () => {
    expect(CATEGORY.out_of_scope_agent).toEqual({ label: "Handed to an agent outside the scope", step: 3 })
    expect(CATEGORY.out_of_scope_source).toEqual({ label: "Used a source outside the scope", step: 2 })
  })
})
