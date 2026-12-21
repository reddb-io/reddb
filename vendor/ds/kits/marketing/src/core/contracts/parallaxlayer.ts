/** Portable ParallaxLayer properties shared by native adapters. */
export interface ParallaxLayerContract {
    /** Signed depth multiplier: 0 is fixed, 1 is normal, negatives counter-scroll. */
    speed?: number;
    /** Show this layer's boundary while tuning depth. */
    debug?: boolean;
}
