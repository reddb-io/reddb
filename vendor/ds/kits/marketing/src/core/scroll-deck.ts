/** Native entry treatments shared by both rendering adapters. */
export type ScrollDeckEffect = "fade" | "rise" | "scale" | "none";
const entryFrames: Record<Exclude<ScrollDeckEffect, "none">, Keyframe[]> = {
    fade: [{ opacity: 0 }, { opacity: 1 }],
    rise: [
        { opacity: 0, transform: "translate3d(0, 2rem, 0)" },
        { opacity: 1, transform: "translate3d(0, 0, 0)" },
    ],
    scale: [
        { opacity: 0, transform: "scale(0.96)" },
        { opacity: 1, transform: "scale(1)" },
    ],
};
export function enhanceSlide(node: HTMLElement, options: {
    effect: ScrollDeckEffect;
    reduced: boolean;
}): {
    update: (next: typeof options) => void;
    destroy: () => void;
} {
    const effectPath = typeof globalThis.CSS !== "undefined" && globalThis.CSS.supports("animation-timeline: view()") ? "css" : "js";
    let animation: Animation | undefined;
    let observer: IntersectionObserver | undefined;
    function cleanup(): void {
        animation?.cancel();
        animation = undefined;
        observer?.disconnect();
        observer = undefined;
    }
    function clearFallbackStyles(): void {
        node.style.removeProperty("opacity");
        node.style.removeProperty("transform");
        node.style.removeProperty("transition");
    }
    function entered(effect: ScrollDeckEffect): void {
        node.dataset.scrollDeckEntered = "";
        node.style.opacity = "1";
        if (effect === "rise")
            node.style.transform = "translate3d(0, 0, 0)";
        if (effect === "scale")
            node.style.transform = "scale(1)";
        observer?.disconnect();
    }
    function apply(next: typeof options): void {
        cleanup();
        clearFallbackStyles();
        node.dataset.scrollDeckPath = effectPath;
        if (next.reduced || next.effect === "none") {
            node.dataset.scrollDeckEntered = "";
            return;
        }
        delete node.dataset.scrollDeckEntered;
        if (effectPath === "css") {
            const ViewTimeline = (globalThis as typeof globalThis & {
                ViewTimeline?: new (options: {
                    subject: Element;
                }) => AnimationTimeline;
            }).ViewTimeline;
            if (typeof node.animate !== "function" || ViewTimeline === undefined) {
                node.dataset.scrollDeckEntered = "";
                return;
            }
            animation = node.animate(entryFrames[next.effect], {
                duration: 1,
                easing: "cubic-bezier(0.22, 1, 0.36, 1)",
                fill: "both",
                timeline: new ViewTimeline({ subject: node }),
                rangeStart: "entry 0%",
                rangeEnd: "entry 40%",
            } as KeyframeAnimationOptions);
            return;
        }
        const first = entryFrames[next.effect][0]!;
        node.style.opacity = "0";
        if (first.transform !== undefined)
            node.style.transform = String(first.transform);
        node.style.transition = "opacity 500ms ease, transform 500ms ease";
        if (typeof globalThis.IntersectionObserver === "undefined") {
            entered(next.effect);
            return;
        }
        observer = new IntersectionObserver((entries) => {
            if (!entries.some((entry) => entry.isIntersecting))
                return;
            entered(next.effect);
        });
        observer.observe(node);
    }
    apply(options);
    return { update: apply, destroy: cleanup };
}
