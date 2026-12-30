# Origin of the regression cases

These cases target the RedDB implementations directly. Their expected results are independent of the test-only reference versions in the parent Cargo manifest. Each original crate was distributed under MIT or offered MIT as an option. The adjacent license files reproduce the notices from the published packages.

| Original source at the packaged revision | RedDB tests | Adaptation |
|---|---|---|
| [base64 0.22.1](https://github.com/marshallpierce/rust-base64/tree/e14400697453bcc85997119b874bc03d9601d0af) · tests/encode.rs, tests/tests.rs, src/encode.rs, src/engine/tests.rs | [17](base64.rs) | ASCII and byte vectors, lengths, random short and long inputs, nonempty buffers, trailing chunks, malleability, invalid symbols, padding and exhaustive final sextets. The URL alphabet uses no padding. Random streams replay deterministically. |
| [hex 0.4.3](https://github.com/KokaKiwi/rust-hex/tree/b2b4370b5bf021b98ee7adc92233e8de3f2de792) · src/lib.rs, src/error.rs | [7](hex.rs) | Combine equivalent string, slice, array and trait cases. Check both input cases, odd lengths, whitespace, offsets, output lengths and error text. |
| [itoa 1.0.18](https://github.com/dtolnay/itoa/tree/af77385d0daf4d0e949e81f2588be2e44f69f086) · tests/test.rs | [7](itoa.rs) | All six representable macro examples and the maximum formatted lengths for both 64-bit buffers. Widen the two i16 values. |
| [strsim 0.11.1](https://github.com/rapidfuzz/strsim-rs/tree/76c5a900e6e12cfc605eee5ab6e36300384c8682) · src/lib.rs, tests/lib.rs | [8](strsim.rs) | All eight Levenshtein unit tests. The integration example repeats one of them. |

Only the APIs that RedDB uses are in scope. Examples specific to 128-bit integer formatting, uppercase hex output, serde traits, other distance algorithms, custom alphabets, configurable padding policies, stream wrappers and library-private buffer APIs stay upstream. The base64 suffix tests preserve the original 256 prefix lengths and check decoded bytes or rejection, since RedDB returns an Option instead of position-specific errors.
