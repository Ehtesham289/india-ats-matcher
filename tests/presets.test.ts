import { describe, expect, it } from "vitest";
import { currentPreset, modelFor, withPreset } from "../src/config/models.js";
import { env } from "../src/config/env.js";

const later = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * The console runs searches concurrently. A preset chosen for one run must
 * not leak into another that is already in flight, which is what happened
 * while the preset lived in process.env.
 */
describe("presets are scoped to a run", () => {
  it("keeps each overlapping run's preset to itself", async () => {
    const seen: Record<string, string[]> = {};
    const run = (preset: "cheap" | "thorough", delays: number[]) =>
      withPreset(preset, async () => {
        for (const ms of delays) {
          await later(ms);
          (seen[preset] ??= []).push(`${currentPreset()}:${modelFor("strong").id}:${env.rubricTopK}`);
        }
      });
    await Promise.all([run("cheap", [15, 15, 15]), run("thorough", [5, 20, 5])]);

    expect(new Set(seen.cheap)).toEqual(new Set(["cheap:claude-sonnet-5:20"]));
    expect(new Set(seen.thorough)).toEqual(new Set(["thorough:claude-opus-5:50"]));
  });

  it("falls back to the configured preset outside any run", () => {
    const prev = process.env.JOBSEARCH_PRESET;
    delete process.env.JOBSEARCH_PRESET;
    try {
      expect(currentPreset()).toBe("balanced");
      expect(withPreset(undefined, () => currentPreset())).toBe("balanced");
    } finally {
      if (prev !== undefined) process.env.JOBSEARCH_PRESET = prev;
    }
  });
});
