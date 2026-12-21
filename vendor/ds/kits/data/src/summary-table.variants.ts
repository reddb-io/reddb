import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { summaryTableSpec } from "./summary-table.spec-recipe";

/** The Spec's root (summary-table.spec.json) as the container the column tiers query. */
export const summaryTable = tv({ extend: summaryTableSpec, base: "@container/summary" }, typeRoleMerge);
