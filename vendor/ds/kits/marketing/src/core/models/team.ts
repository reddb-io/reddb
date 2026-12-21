export interface TeamMember {
    /** Stable consumer-owned identity. */
    id: string;
    name: string;
    role: string;
    bio?: string;
    href?: string;
    avatarSrc?: string;
    /** Required visible fallback delegated to the canonical Avatar. */
    avatarFallback: string;
}
