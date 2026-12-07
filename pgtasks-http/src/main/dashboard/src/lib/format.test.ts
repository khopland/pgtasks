import { describe, expect, it } from "vitest";
import { duration, gist, isLong, parseError, prettyJson, relative, shortType, stateTone, took } from "./format";

describe("format", () => {
  it("says how long, roughly", () => {
    expect(duration(400)).toBe("400 ms");
    expect(duration(4_200)).toBe("4.2 s");
    expect(duration(45_000)).toBe("45 s");
    expect(duration(12 * 60_000)).toBe("12 min");
    expect(duration(3.5 * 3_600_000)).toBe("3.5 h");
    expect(duration(3 * 86_400_000)).toBe("3 d");
  });

  it("says when, relative to now", () => {
    const now = Date.parse("2026-12-07T12:00:00Z");
    expect(relative("2026-12-07T11:57:00Z", now)).toBe("3 min ago");
    expect(relative("2026-12-07T14:00:00Z", now)).toBe("in 2 h");
    expect(relative("2026-12-07T12:00:00.500Z", now)).toBe("now");
  });

  it("reads stored errors in both shapes", () => {
    expect(parseError({ type: "java.lang.IllegalStateException", message: "boom" })?.message).toBe("boom");
    expect(parseError('{"type":"X","message":"m"}')?.type).toBe("X");
    expect(parseError("plain text")?.message).toBe("plain text");
    expect(parseError("******")).toBeNull();
    expect(shortType("java.lang.IllegalStateException")).toBe("IllegalStateException");
  });

  it("pretty-prints JSON and leaves other text alone", () => {
    expect(prettyJson('{"a":1}')).toBe('{\n  "a": 1\n}');
    expect(prettyJson("order 7")).toBeNull();
    expect(prettyJson("{broken")).toBeNull();
  });

  it("colours states by how bad they are", () => {
    expect(stateTone("succeeded")).toBe("ok");
    expect(stateTone("dead_letter")).toBe("bad");
    expect(stateTone("retrying")).toBe("warn");
  });

  it("colours a workflow run's status, and an extension's, in any case", () => {
    expect(stateTone("completed")).toBe("ok");
    expect(stateTone("stuck")).toBe("bad");
    expect(stateTone("COMPENSATION_FAILED")).toBe("bad");
    expect(stateTone("compensating")).toBe("warn");
    expect(stateTone("waiting")).toBe("info");
    expect(stateTone("half-open")).toBe("warn");
  });

  it("gives the gist of an error: its first line, without packages", () => {
    const error = "io.github.khopland.pgtasks.flow.StepFailedException: Step 'charge' failed after 3 attempts: "
      + "java.lang.IllegalStateException: Card declined for order-1212 at io.github.khopland.pgtasks.flow.Activation.execute(Activation.java:263)";
    expect(gist(error)).toBe("StepFailedException: Step 'charge' failed after 3 attempts: IllegalStateException: Card declined for order-1212");
    expect(gist("first line\nsecond line")).toBe("first line");
    expect(gist("cursor at 42 in eu.west")).toBe("cursor at 42 in eu.west");
    expect(isLong("short")).toBe(false);
    expect(isLong("a\nb")).toBe(true);
  });

  it("measures a task from push to completion", () => {
    expect(took({ createdAt: "2026-12-07T12:00:00Z", completedAt: "2026-12-07T12:00:02Z" })).toBe(2000);
    expect(took({ createdAt: "2026-12-07T12:00:00Z", completedAt: null })).toBeNull();
  });
});
