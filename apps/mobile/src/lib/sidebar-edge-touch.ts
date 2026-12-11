import { useRef } from "react";
import { Dimensions, I18nManager, Platform, type PressableProps } from "react-native";

import { usePaneRole } from "../components/ui/Pane";
import { shouldIgnoreSidebarEdgePress } from "./sidebar-edge-touch-logic";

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
              isRTL: I18nManager.isRTL,
              windowWidth: Dimensions.get("window").width,
            })
          ) {
            return;
          }
          options.onPress?.(event);
        }
      : options.onPress;

  return { onTouchStart, onTouchCancel, onPress };
}
