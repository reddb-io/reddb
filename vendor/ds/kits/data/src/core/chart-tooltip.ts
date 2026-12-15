// Shared positioning, parsing, and focus-dimming helpers for translucent
// chart hover tooltips across Svelte and React (ADR 0065).

export interface ChartTooltipItem {
  readonly id?: string;
  readonly label: string;
  readonly value: string;
  readonly color?: string;
  readonly detail?: string;
}

export interface ChartTooltipPayload {
  /** Pointer or anchor X coordinate relative to the plot container (px). */
  readonly x: number;
  /** Pointer or anchor Y coordinate relative to the plot container (px). */
  readonly y: number;
  /** Container width (px) for smart left/right edge flipping. */
  readonly containerWidth: number;
  /** Container height (px) for smart top/bottom edge clamping. */
  readonly containerHeight: number;
  /** Primary heading (timestamp, category, slice name, bin range). */
  readonly title?: string;
  /** Optional subtitle or aggregate summary (e.g. share %, delta). */
  readonly subtitle?: string;
  /** Structured series/value rows shown with swatches and tabular numbers. */
  readonly items: readonly ChartTooltipItem[];
}

export interface TooltipPlacement {
  readonly left: number;
  readonly top: number;
  readonly flipX: boolean;
  readonly flipY: boolean;
}

/**
 * Computes smart clamped tooltip placement so a floating hover card never
 * clips outside its chart container or covers the hovered mark.
 */
export function computeTooltipPlacement(
  x: number,
  y: number,
  containerWidth: number,
  containerHeight: number,
  offset = 12,
): TooltipPlacement {
  const safeW = Math.max(1, containerWidth);
  const safeH = Math.max(1, containerHeight);
  const clampedX = Math.max(4, Math.min(safeW - 4, x));
  const clampedY = Math.max(4, Math.min(safeH - 4, y));
  const flipX = clampedX > safeW * 0.52 && clampedX >= 140;
  const flipY = clampedY > safeH * 0.55;
  const left = flipX
    ? Math.max(clampedX - offset, Math.min(safeW - 4, 240))
    : safeW < 200
      ? Math.max(4, Math.min(clampedX + offset, Math.max(4, safeW - 96)))
      : clampedX + offset;
  return {
    left,
    top: flipY ? clampedY - offset : clampedY + offset,
    flipX,
    flipY,
  };
}

/**
 * Parses a VisualizationMark accessible label (e.g. `"Latency: 42ms (34.2%)"`
 * or `"CPU: 82 · Memory: 64"`) into structured title + tooltip items.
 */
export function parseMarkTooltip(
  label: string,
  titleFallback?: string,
  color?: string,
): { title?: string; items: ChartTooltipItem[] } {
  const trimmed = label.trim();
  if (!trimmed) return { title: titleFallback, items: [] };

  const segments = trimmed.split(/\s*·\s*/).filter(Boolean);
  if (segments.length > 1) {
    const items: ChartTooltipItem[] = segments.map((seg, i) => {
      const idx = seg.indexOf(":");
      if (idx > 0) {
        return {
          id: String(i),
          label: seg.slice(0, idx).trim(),
          value: seg.slice(idx + 1).trim(),
          color: i === 0 ? color : undefined,
        };
      }
      return { id: String(i), label: seg, value: "", color: i === 0 ? color : undefined };
    });
    return { title: titleFallback, items };
  }

  const colonIdx = trimmed.indexOf(":");
  if (colonIdx > 0) {
    const head = trimmed.slice(0, colonIdx).trim();
    const rest = trimmed.slice(colonIdx + 1).trim();
    const parenMatch = /^(.*?)\s*\(([^)]+)\)$/.exec(rest);
    if (parenMatch) {
      return {
        title: titleFallback && titleFallback !== head ? titleFallback : head,
        items: [
          {
            id: "0",
            label: titleFallback && titleFallback !== head ? head : "Value",
            value: parenMatch[1]!.trim(),
            detail: parenMatch[2]!.trim(),
            color,
          },
        ],
      };
    }
    return {
      title: titleFallback && titleFallback !== head ? titleFallback : head,
      items: [
        {
          id: "0",
          label: titleFallback && titleFallback !== head ? head : "Value",
          value: rest,
          color,
        },
      ],
    };
  }

  return {
    title: titleFallback,
    items: [{ id: "0", label: trimmed, value: "", color }],
  };
}
