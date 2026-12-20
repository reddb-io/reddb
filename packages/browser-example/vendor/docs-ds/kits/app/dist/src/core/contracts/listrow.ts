import type { ListRowLeadingWidth, ListRowSize, ListRowVariant } from "../../composites/list-row.variants";

/** Portable ListRow properties shared by native adapters. */
export interface ListRowContract {
/** The row's primary line. Ignored when a `children` snippet is given. */
    title?: string;
/** The secondary line under the title. */
    description?: string;
/** Renders the row as a link to here. */
    href?: string;
/**
 * Row height and inset, relative to Density: `xs`, `sm` (the default, a `group` header's too),
 * `md` (exactly a one-line table row) or `lg`.
 */
    size?: ListRowSize;
/**
 * The row's chrome: `list` (the default) draws a divider under each row;
 * `nav`, for a sidebar tree or navigation, has no divider and a rounded
 * selected fill; `group` is a collection header: an eyebrow title (uppercase,
 * muted, tracked) with its `count` and disclosure chevron at the end, and no divider.
 */
    variant?: ListRowVariant;
/** A muted count at the row's end, such as how many items a `group` holds. Zero is shown. */
    count?: number;
/**
 * Whether the rows this one heads are shown, bindable. Set it, or listen for
 * its change, and the row becomes a disclosure: pressing it toggles, and a
 * chevron at its end points down while expanded. Defaults to expanded.
 */
    expanded?: boolean;
/**
 * A fixed width for the leading rail, so titles align across rows whose
 * leading tags differ (GET, PATCH, DELETE): a Density icon size, or a width in
 * `ch` such as `"6ch"`. A row without leading content keeps the empty rail.
 */
    leadingWidth?: ListRowLeadingWidth;
/** Mark the row as the one the list is currently about. */
    selected?: boolean;
/** The row cannot be activated: it keeps its place, half-strength, and ignores the pointer. */
    disabled?: boolean;
/**
 * The row is briefly locked, such as while its item is busy: no hover, press or
 * selection, its action rail included, but drawn at full strength. Use
 * `disabled` for a row that is unavailable.
 */
    inert?: boolean;
/** Nesting level, from `0`: each level indents the row by one inset, as in a tree. */
    depth?: number;
}
