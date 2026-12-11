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
    isRTL: input.isRTL ?? false,
    ...(input.windowWidth !== undefined ? { windowWidth: input.windowWidth } : {}),
    guardPt: input.guardPt ?? SIDEBAR_EDGE_TOUCH_GUARD_PT,
  };
  return (
    (input.startPageX !== null && isLeadingEdgeTouch(input.startPageX, edgeOptions)) ||
    isLeadingEdgeTouch(input.endPageX, edgeOptions)
  );
}
