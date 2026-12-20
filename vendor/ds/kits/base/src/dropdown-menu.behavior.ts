import type { IconGlyph } from "./Icon.svelte";
import type { BuiltinIconName } from "./core/icon";
import type * as Portable from "./core/dropdown-menu";
export { dropdownMenuGroups, dropdownMenuItems, isDropdownMenuGroup } from "./core/dropdown-menu";
export type DropdownMenuItem = Portable.DropdownMenuItem<IconGlyph | BuiltinIconName>;
export type DropdownMenuGroup = Portable.DropdownMenuGroup<IconGlyph | BuiltinIconName>;
export type DropdownMenuEntry = Portable.DropdownMenuEntry<IconGlyph | BuiltinIconName>;
