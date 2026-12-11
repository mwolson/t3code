import { describe, expect, it, vi } from "vite-plus/test";

vi.mock("react-native", () => ({
  Dimensions: { get: () => ({ width: 951, height: 669 }) },
  I18nManager: { isRTL: false },
  Platform: { OS: "ios" },
}));

import {
  isLeadingEdgeTouch,
  SIDEBAR_EDGE_TOUCH_GUARD_PT,
  shouldIgnoreSidebarEdgePress,
} from "./sidebar-edge-touch";

describe("sidebar-edge-touch", () => {
  it("detects leading-edge touches in LTR and RTL", () => {
    expect(isLeadingEdgeTouch(9, { isRTL: false, windowWidth: 951 })).toBe(true);
    expect(isLeadingEdgeTouch(SIDEBAR_EDGE_TOUCH_GUARD_PT - 0.1, { isRTL: false })).toBe(true);
    expect(isLeadingEdgeTouch(SIDEBAR_EDGE_TOUCH_GUARD_PT, { isRTL: false })).toBe(false);
    expect(isLeadingEdgeTouch(61, { isRTL: false })).toBe(false);
    expect(isLeadingEdgeTouch(undefined, { isRTL: false })).toBe(false);

    expect(isLeadingEdgeTouch(942, { isRTL: true, windowWidth: 951 })).toBe(true);
    expect(isLeadingEdgeTouch(931, { isRTL: true, windowWidth: 951 })).toBe(false);
  });

  it("ignores iOS sidebar presses that start or end in the leading edge strip", () => {
    expect(
      shouldIgnoreSidebarEdgePress({
        enabled: true,
        identifier: 1,
        startPageX: 9,
        endPageX: 9,
        isRTL: false,
        windowWidth: 951,
      }),
    ).toBe(true);
    expect(
      shouldIgnoreSidebarEdgePress({
        enabled: true,
        identifier: 1,
        startPageX: 9,
        endPageX: 28,
        isRTL: false,
        windowWidth: 951,
      }),
    ).toBe(true);
    expect(
      shouldIgnoreSidebarEdgePress({
        enabled: true,
        identifier: 1,
        startPageX: null,
        endPageX: 12,
        isRTL: false,
        windowWidth: 951,
      }),
    ).toBe(true);
  });

  it("allows intentional taps, non-sidebar panes, and accessibility activations", () => {
    expect(
      shouldIgnoreSidebarEdgePress({
        enabled: true,
        identifier: 1,
        startPageX: 20,
        endPageX: 20,
        isRTL: false,
        windowWidth: 951,
      }),
    ).toBe(false);
    expect(
      shouldIgnoreSidebarEdgePress({
        enabled: false,
        identifier: 1,
        startPageX: 9,
        endPageX: 9,
        isRTL: false,
        windowWidth: 951,
      }),
    ).toBe(false);
    expect(
      shouldIgnoreSidebarEdgePress({
        enabled: true,
        identifier: undefined,
        startPageX: 0,
        endPageX: 0,
        isRTL: false,
        windowWidth: 951,
      }),
    ).toBe(false);
  });
});
