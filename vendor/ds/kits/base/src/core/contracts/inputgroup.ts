import type { InputGroupSize } from "../input-group";

/** Shared canonical InputGroup properties. */
export interface InputGroupContract {
  /** The accessible name of the row, such as `Request`. */
  label: string;
  /** `xs`, `sm`, `md` (default) or `lg`, each relative to Density. Every part takes it unless it names its own. */
  size?: InputGroupSize;
  /** Writes the field in the Code role's family, for a URL or a query; the field's own `mono` wins. */
  mono?: boolean;
}
