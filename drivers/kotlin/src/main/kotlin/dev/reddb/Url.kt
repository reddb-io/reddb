package dev.reddb

import java.net.URI
import java.net.URISyntaxException
import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import java.util.Locale

/**
 * Connection-string parser. Mirrors `drivers/js/src/url.js` semantics:
 * one URL covers every transport.
 *
 * Supported shapes:
 * ```
 *   red://[user[:pass]@]host[:port][?...]      plain RedWire (TCP)
 *   reds://[user[:pass]@]host[:port][?...]     RedWire over TLS
 *   http://host[:port]/                        HTTP (REST)
 *   https://host[:port]/                       HTTPS
 *   file:///abs/path/file.rdb  red:///abs/path  embedded single-file
 *   memory://  red://memory                    embedded in-memory
 * ```
 *
 * Default ports follow the RedDB listener contract: RedWire 5050,
 * HTTP 5000, HTTPS 55555.
 */
public class Url private constructor(
    public val original: String,
    public val kind: Kind,
    public val host: String? = null,
    public val port: Int = DEFAULT_PORT,
    public val path: String? = null,
    public val username: String? = null,
    public val password: String? = null,
    public val token: String? = null,
    public val apiKey: String? = null,
    public val params: Map<String, String> = emptyMap(),
) {
    public enum class Kind { REDWIRE, REDWIRE_TLS, HTTP, HTTPS, EMBEDDED_FILE, EMBEDDED_MEMORY }

    /** True for `red://` and `reds://` (the binary protocol). */
    public fun isRedwire(): Boolean = kind == Kind.REDWIRE || kind == Kind.REDWIRE_TLS

    /** True for `reds://` or `https://`. */
    public fun isTls(): Boolean = kind == Kind.REDWIRE_TLS || kind == Kind.HTTPS

    /** True for either embedded variant. */
    public fun isEmbedded(): Boolean = kind == Kind.EMBEDDED_FILE || kind == Kind.EMBEDDED_MEMORY

    public companion object {
        /** Default RedWire port. */
        public const val DEFAULT_PORT: Int = 5050

        private val EMBEDDED_MEMORY_ALIASES: Set<String> = setOf(
            "memory:", "memory://",
            "red:", "red:/", "red://",
            "red://memory", "red://memory/",
            "red://:memory", "red://:memory:",
        )

        /**
         * Parse any supported URI string.
         *
         * @throws IllegalArgumentException for unsupported schemes / malformed inputs
         */
        public fun parse(uri: String?): Url {
            if (uri.isNullOrEmpty()) {
                throw IllegalArgumentException(
                    "connect requires a URI string (e.g. 'red://localhost:5050')"
                )
            }
            // Embedded shortcuts.
            if (uri in EMBEDDED_MEMORY_ALIASES) {
                return Url(uri, Kind.EMBEDDED_MEMORY)
            }
            if (uri == "tmp:" || uri == "tmp://") {
                return Url(uri, Kind.EMBEDDED_FILE, path = "tmp://")
            }
            if (uri.startsWith("red:///")) {
                val path = uri.substring("red://".length) // keeps leading '/'
                return Url(uri, Kind.EMBEDDED_FILE, path = path)
            }
            if (uri.lowercase(Locale.ROOT).startsWith("file://")) {
                val parsed = parseAsJavaUri(uri)
                if (!parsed.host.isNullOrEmpty() && parsed.host != "localhost") {
                    throw IllegalArgumentException("embedded file URI must not name a remote host")
                }
                if (parsed.path.isNullOrEmpty()) {
                    throw IllegalArgumentException("embedded file URI is missing a path")
                }
                return Url(uri, Kind.EMBEDDED_FILE, path = parsed.path)
            }

            val scheme = schemeOf(uri)
            require(scheme != "content") {
                "For Android content:// URIs, use ContentResolver to copy the .rdb to a local file, " +
                    "then open its file:// URI."
            }
            val schemeKind = kindFromScheme(scheme)
                ?: throw IllegalArgumentException(
                    "unsupported URI scheme: '$scheme' in '$uri'." +
                        " Supported: red, reds, http, https"
                )

            val parsed = parseAsJavaUri(uri)
            val host = parsed.host
            if (host.isNullOrEmpty()) {
                throw IllegalArgumentException("URI is missing a host: '$uri'")
            }
            val params = parseQuery(parsed.rawQuery)
            val kind = kindFromParams(schemeKind, params)
            val port = if (parsed.port < 0) defaultPortFor(kind) else parsed.port

            var username: String? = null
            var password: String? = null
            val rawUserInfo = parsed.rawUserInfo
            if (!rawUserInfo.isNullOrEmpty()) {
                val colon = rawUserInfo.indexOf(':')
                if (colon >= 0) {
                    username = decode(rawUserInfo.substring(0, colon))
                    password = decode(rawUserInfo.substring(colon + 1))
                } else {
                    username = decode(rawUserInfo)
                }
            }

            val token = params["token"]
            val apiKey = params["apiKey"] ?: params["api_key"]

            var path: String? = parsed.rawPath
            if (path != null && (path.isEmpty() || path == "/")) path = null

            return Url(
                original = uri,
                kind = kind,
                host = host,
                port = port,
                path = path,
                username = username,
                password = password,
                token = token,
                apiKey = apiKey,
                params = params,
            )
        }

        private fun schemeOf(uri: String): String {
            val colon = uri.indexOf(':')
            require(colon > 0) { "URI missing scheme: '$uri'" }
            return uri.substring(0, colon).lowercase(Locale.ROOT)
        }

        private fun kindFromScheme(scheme: String): Kind? = when (scheme) {
            "red" -> Kind.REDWIRE
            "reds" -> Kind.REDWIRE_TLS
            "http" -> Kind.HTTP
            "https" -> Kind.HTTPS
            else -> null
        }

        /**
         * An address that asks for TLS gets it or is an error. `proto=` picks the transport of
         * `red://`. A TLS transport there, `tls=true|1` and every `sslmode=` except `disable`
         * mean the same as the TLS scheme. TLS always checks the certificate and the host name.
         * `ca`, `cert` and `key` need TLS.
         */
        private fun kindFromParams(schemeKind: Kind, params: Map<String, String>): Kind {
            val proto = when (val name = params["proto"].orEmpty().lowercase(Locale.ROOT)) {
                "", "redwire", "grpc" -> Kind.REDWIRE
                "redwires", "grpcs" -> Kind.REDWIRE_TLS
                else -> kindFromScheme(name) ?: throw IllegalArgumentException(
                    "unknown proto='$name'. Supported: red, reds, http, https, grpc, grpcs"
                )
            }
            val tls = when (val value = params["tls"]?.lowercase(Locale.ROOT)) {
                "true", "1" -> true
                null, "false", "0" -> false
                else -> throw IllegalArgumentException("tls='$value' must be true or false")
            }
            val sslmode = when (val value = params["sslmode"].orEmpty().lowercase(Locale.ROOT)) {
                "require", "verify-ca", "verify-full" -> true
                "", "disable" -> false
                else -> throw IllegalArgumentException("unknown sslmode='$value'")
            }
            val secure = tls || sslmode || proto == Kind.REDWIRE_TLS || proto == Kind.HTTPS
            val kind = if (schemeKind == Kind.REDWIRE) proto else schemeKind
            if (kind != Kind.REDWIRE && kind != Kind.HTTP) return kind
            if (secure) return if (kind == Kind.HTTP) Kind.HTTPS else Kind.REDWIRE_TLS
            listOf("ca", "cert", "key").firstOrNull { it in params }?.let {
                throw IllegalArgumentException("$it needs TLS: use reds:// or https://, or tls=true")
            }
            return kind
        }

        private fun defaultPortFor(kind: Kind): Int = when (kind) {
            Kind.HTTP -> 5000
            Kind.HTTPS -> 55555
            else -> DEFAULT_PORT
        }

        private fun parseAsJavaUri(uri: String): URI = try {
            URI(uri)
        } catch (e: URISyntaxException) {
            throw IllegalArgumentException("failed to parse URI '$uri': ${e.message}", e)
        }

        private fun parseQuery(raw: String?): Map<String, String> {
            if (raw.isNullOrEmpty()) return emptyMap()
            val out = LinkedHashMap<String, String>()
            for (pair in raw.split('&')) {
                if (pair.isEmpty()) continue
                val eq = pair.indexOf('=')
                val k = if (eq < 0) pair else pair.substring(0, eq)
                val v = if (eq < 0) "" else pair.substring(eq + 1)
                out[decode(k)] = decode(v)
            }
            return out
        }

        private fun decode(s: String): String = URLDecoder.decode(s, StandardCharsets.UTF_8)
    }
}
