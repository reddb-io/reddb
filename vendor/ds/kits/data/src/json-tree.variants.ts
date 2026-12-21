import { tv } from "@reddb-io/design-system/base/recipes";
import { JSON_TREE_SPEC_SIZE_OPTIONS, jsonTreeSpec } from "./json-tree.spec-recipe";
import type { TreeViewSize } from "./tree-view.variants";

/** A JsonTree's four sizes, each relative to Density: the height of its TreeView rows. */
export type JsonTreeSize = "xs" | "sm" | "md" | "lg";
/** The JsonTree sizes, smallest first. */
export const JSON_TREE_SIZES: readonly JsonTreeSize[] = JSON_TREE_SPEC_SIZE_OPTIONS;

/** The TreeView row each JsonTree size draws: `xs` is today's dense `2xs` inspector. */
export const JSON_TREE_ROW_SIZE: Readonly<Record<JsonTreeSize, TreeViewSize>> = {
  xs: "2xs",
  sm: "xs",
  md: "sm",
  lg: "md",
};

/**
 * The wrapper around the tree is the Spec's (json-tree.spec.json); the rows are the
 * TreeView's, at the step `JSON_TREE_ROW_SIZE` names.
 */
export const jsonTree = tv({ extend: jsonTreeSpec, base: "" });
