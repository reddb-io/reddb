import type { KpiCardSize, KpiCardTone } from "../../kpi-card.variants";
import type { KpiPolarity } from "../kpi-card";
/** Portable KpiCard properties shared by native adapters. */
export interface KpiCardContract {
    /** Optional footer button for an application-owned operation on this metric. */
    action?: { label: string; onselect: () => void };
    /** Name of the metric, shown above the value and used as the card's accessible name. */
    label: string;
    /**
         * The headline figure, shown as given: format it before passing it (a number is rendered as
         * is).
         */
    value: string | number;
    /**
         * Change against the comparison period, as a number (`4.2` shows `+4.2%`). Its sign sets the
         * direction and, with `polarity`, the colour; omitted or `null`, no delta is shown.
         */
    delta?: number | null;
    /** Text appended to the delta in its visible figure, such as a unit. Defaults to `%`. */
    deltaSuffix?: string;
    /**
         * Visible comparison context, also read after the delta. Defaults to
         * `versus previous period`.
         */
    deltaLabel?: string;
    /** Optional visible context below the value, such as the measured period or a short explanation. The comparison label appears alongside the delta when a delta is supplied. */
    description?: string;
    /**
         * Which direction of change is good news. Delta colour follows meaning, not
         * sign: a latency drop is an improvement under `lower-is-better`, and a
         * `neutral` metric never claims a direction is good or bad.
         */
    polarity?: KpiPolarity;
    /**
         * What the metric means: the shared tone vocabulary, each on its
         * Feedback Role's surface with its paired readable foreground. Defaults to
         * `neutral`.
         */
    tone?: KpiCardTone;
    /**
         * Density layout mode: `"default"` renders the full card with comparison copy;
         * `"compact"` switches to a wallboard/NOC layout with tight insets, inline delta badge,
         * and zero wasted whitespace under `tiny` density.
         */
    layout?: "default" | "compact";
    /** Optional 0–100 target/SLA fill percentage rendered as a hairline bottom progress meter. */
    progress?: number | null;
    /**
         * `xs` to `lg`, each relative to Density: `xs` and `sm` are dense tiles on the small
         * inset and gap (`xs` sets the figure in the heading role), `md` (default) is the card,
         * `lg` opens to the large inset and gap.
         */
    size?: KpiCardSize;
    /** Optional real-time tick direction (`"up" | "down" | "flat"`) highlighting live updates. */
    tick?: "up" | "down" | "flat";
}
