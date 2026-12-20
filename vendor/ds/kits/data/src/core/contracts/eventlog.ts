import type { CollectionStateContract } from "@reddb-io/design-system/base";
import type { LogEvent } from "../../operational";
import type { ListRowLeadingWidth } from "@reddb-io/design-system/app/recipes";
import type { EventLogLayout, EventLogSize, EventLogTimePosition } from "../../event-log.variants";
/** The event history; its state follows the shared collection contract. */
export interface EventLogContract extends CollectionStateContract {
  /** Accessible name of this event history. */
  label: string;
  /**
   * Caller-ordered events with stable ids and machine-readable timestamps. Events
   * added after the first load rise in on the motion level's settle spring.
   */
  events: readonly LogEvent[];
  /** Retained tail before filtering; clamped to 1–10000. */
  limit?: number;
  /** Case-insensitive source/message query, supplied by the caller. */
  query?: string;
  /** Follow new entries; wheel, touch and history navigation suspend following. */
  following?: boolean;
  /** Reports suspension or resume intent; no live stream is owned here. */
  onfollowingchange?: (following: boolean) => void;
  /** Visible empty-filter explanation. */
  emptyLabel?: string;
  /** Row rhythm: each event is units of `row-xs` (`xs`), `row-sm` (`sm`), the md control height (`md`, default) or the lg one (`lg`). */
  size?: EventLogSize;
  /**
   * `stacked` (default) puts each event on two units: the muted time and source over the
   * tone-inked message. `line` puts it on one unit for developer and network logs: the tone's
   * status dot, the source as a muted tag, the message truncating, then the duration and the
   * time as trailing tabular figures in the code family.
   */
  layout?: EventLogLayout;
  /**
   * A fixed width for the line layout's source column, so messages start at one x across rows
   * whose sources differ (GET, PATCH, DELETE): a Density icon size, or a width in `ch` such as
   * `"6ch"`, as ListRow's `leadingWidth`. An event without a source keeps the empty column.
   * Omitted, each tag takes its own width.
   */
  sourceWidth?: ListRowLeadingWidth;
  /**
   * `true` (default) scrolls the events in a framed region: the md radius, the muted edge and
   * the base surface. `false` draws them flush, with no edge, radius or surface, and keeps the
   * title for assistive technology only, for a host pane that frames and names the log, such as
   * a developer console. A follow control keeps its row.
   */
  framed?: boolean;
  /** Take the parent's height: the events scroll inside it, virtualized, instead of six rows' worth. */
  fill?: boolean;
  /**
   * A faint rule (the muted colour at 60%) under each event but the last, for a dense console
   * read row by row. Defaults to `false`.
   */
  dividers?: boolean;
  /**
   * Where the `line` layout puts the time: `trailing` (default) after the duration, or `leading`
   * straight after the status dot, before the source, as a developer console reads
   * (`time · source · message … duration`). The stacked layout always leads with it.
   */
  timePosition?: EventLogTimePosition;
  /** The selected event's id, drawn in the shared selection fill a selected ListRow takes. */
  selected?: string | null;
  /**
   * Makes each event selectable, for a detail pane: a click, the arrow keys, Home and End move
   * the selection and report the event's id; Enter and Space report the selected one.
   */
  onselect?: (id: string) => void;
}
