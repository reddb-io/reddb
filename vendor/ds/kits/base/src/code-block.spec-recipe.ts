// Generated from packages/catalogue/specs/base/code-block.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const codeBlockSpec = tv(
  {
    slots: {
      root: "flex flex-col w-full rounded-lg bg-transparent border border-muted text-foreground",
      toolbar: "flex flex-row items-center justify-between gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] border-b border-muted",
      language: "text-ink-muted text-body",
      pre: "p-[var(--reddb-spatial-inset-md)]",
      code: "text-foreground text-code font-code",
    },
    variants: {
      flush: {
        false: {},
        true: {
          root: "rounded-none border-0",
          pre: "p-0",
        },
      },
    },
    defaultVariants: {
      flush: false,
    },
  },
  typeRoleMerge,
);

export type CodeBlockSpecVariants = VariantProps<typeof codeBlockSpec>;
