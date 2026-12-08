import { describe, expect, it } from "vitest";
import {
  logQueryApiParams,
  logQueryToSearch,
  parseAppId,
  parseLogQuery,
  parseTracesQuery,
  tracesQueryToSearch,
} from "./params";

describe("app_id filter", () => {
  it("accepts only positive decimal ids", () => {
    expect(parseAppId("12")).toBe("12");
    for (const bad of [null, "", "0", "-1", "abc", "1.5", "01"])
      expect(parseAppId(bad)).toBe("");
  });

  it("round-trips through the logs URL and API params", () => {
    const state = parseLogQuery(
      new URLSearchParams("from=1735689000000&to=1735689600000&app_id=7"),
    );
    expect(state.app_id).toBe("7");
    expect(logQueryToSearch(state).get("app_id")).toBe("7");
    expect(logQueryApiParams(state).app_id).toBe("7");
    expect(logQueryApiParams({ ...state, app_id: "" }).app_id).toBeUndefined();
  });

  it("round-trips through the traces URL", () => {
    const state = parseTracesQuery(
      new URLSearchParams("from=1735689000000&to=1735689600000&app_id=7"),
    );
    expect(state.app_id).toBe("7");
    expect(tracesQueryToSearch(state).get("app_id")).toBe("7");
  });
});
