/** The run page's crumb names the benchmark, with its version, never the dataset's raw name. */
import { describe, expect, it } from "vitest"
import { benchmarkCrumbLabel } from "./genie-one-eval-v2"

const RAW = "main.genie_one_eval.benchmark_retail_sales__b3"

describe("W38 the run crumb names the benchmark and its version", () => {
  it("a benchmark run reads the benchmark's name with v3, not the dataset name", () => {
    expect(benchmarkCrumbLabel({ name: "Retail sales checks", version: 3, benchmarked: true, setName: RAW }))
      .toBe("Retail sales checks · v3")
  })

  it("until the name is read, a benchmark run says Benchmark with its version, never the raw dataset name", () => {
    const label = benchmarkCrumbLabel({ version: 3, benchmarked: true, setName: RAW })
    expect(label).toBe("Benchmark · v3")
    expect(label).not.toContain("genie_one_eval")
  })

  it("a benchmark run with no version yet reads the name, or Benchmark, with no version", () => {
    expect(benchmarkCrumbLabel({ name: "Retail sales checks", version: null, benchmarked: true, setName: RAW }))
      .toBe("Retail sales checks")
    expect(benchmarkCrumbLabel({ version: null, benchmarked: true, setName: RAW })).toBe("Benchmark")
  })

  it("a plain set run keeps its set name", () => {
    expect(benchmarkCrumbLabel({ version: null, benchmarked: false, setName: "Finance questions" })).toBe("Finance questions")
  })
})
