import { useRef } from "react";
import { Dimensions, I18nManager, Platform, type PressableProps } from "react-native";

import { usePaneRole } from "../components/ui/Pane";

// Sidebar rows sit at paddingLeft 8 pt with 12 pt inner padding, so content starts at 20 pt.
export const SIDEBAR_EDGE_TOUCH_GUARD_PT = 20;

export function isLeadingEdgeTouch(
  pageX: number | undefined,
  options?: {
    readonly isRTL?: boolean;
    readonly windowWidth?: number;
    readonly guardPt?: number;
  },
): boolean {
  if (typeof pageX !== "number" || !Number.isFinite(pageX)) return false;
  const guardPt = options?.guardPt ?? SIDEBAR_EDGE_TOUCH_GUARD_PT;
  if (options?.isRTL) {
    const windowWidth = options.windowWidth;
    if (typeof windowWidth !== "number" || !Number.isFinite(windowWidth) || windowWidth <= 0) {
      return false;
    }
    return windowWidth - pageX < guardPt;
  }
  return pageX < guardPt;
}

export function shouldIgnoreSidebarEdgePress(input: {
  readonly enabled: boolean;
  readonly identifier: unknown;
  readonly startPageX: number | null;
  readonly endPageX: number | undefined;
  readonly isRTL?: boolean;
  readonly windowWidth?: number;
  readonly guardPt?: number;
}): boolean {
  if (!input.enabled) return false;
  // Accessibility and keyboard activations lack numeric touch identifiers.
  if (typeof input.identifier !== "number") return false;
  const edgeOptions = {
    isRTL: input.isRTL ?? I18nManager.isRTL,
    windowWidth: input.windowWidth ?? Dimensions.get("window").width,
    guardPt: input.guardPt ?? SIDEBAR_EDGE_TOUCH_GUARD_PT,
  };
  return (
    (input.startPageX !== null && isLeadingEdgeTouch(input.startPageX, edgeOptions)) ||
    isLeadingEdgeTouch(input.endPageX, edgeOptions)
  );
}

export function useSidebarEdgePressGuard(options: {
  readonly enabled?: boolean;
  readonly onTouchStart?: PressableProps["onTouchStart"];
  readonly onTouchCancel?: PressableProps["onTouchCancel"];
  readonly onPress?: PressableProps["onPress"];
}): {
  readonly onTouchStart: PressableProps["onTouchStart"];
  readonly onTouchCancel: PressableProps["onTouchCancel"];
  readonly onPress: PressableProps["onPress"];
} {
  const paneRole = usePaneRole();
  const active = Platform.OS === "ios" && (options.enabled ?? paneRole === "sidebar");
  const touchStartPageXRef = useRef<number | null>(null);

  const onTouchStart: PressableProps["onTouchStart"] = active
    ? (event) => {
        const pageX = event.nativeEvent.pageX;
        touchStartPageXRef.current =
          typeof pageX === "number" && Number.isFinite(pageX) ? pageX : null;
        options.onTouchStart?.(event);
      }
    : options.onTouchStart;

  const onTouchCancel: PressableProps["onTouchCancel"] = active
    ? (event) => {
        touchStartPageXRef.current = null;
        options.onTouchCancel?.(event);
      }
    : options.onTouchCancel;

  const onPress: PressableProps["onPress"] =
    active && options.onPress
      ? (event) => {
          const startPageX = touchStartPageXRef.current;
          touchStartPageXRef.current = null;
          if (
            shouldIgnoreSidebarEdgePress({
              enabled: true,
              identifier: event.nativeEvent.identifier,
              startPageX,
              endPageX: event.nativeEvent.pageX,
            })
          ) {
            return;
          }
          options.onPress?.(event);
        }
      : options.onPress;

  return { onTouchStart, onTouchCancel, onPress };
}
