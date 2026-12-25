<?php
/**
 * Connection-string parser. Mirrors `drivers/js/src/url.js`
 * semantics: one URL covers every transport.
 *
 * Supported shapes:
 *
 *   red://[user[:pass]@]host[:port][?...]      plain RedWire (TCP)
 *   reds://[user[:pass]@]host[:port][?...]     RedWire over TLS
 *   http://host[:port]/                        HTTP (REST)
 *   https://host[:port]/                       HTTPS
 *   memory://  red://memory                    embedded in-memory
 *   file:///abs/path/file.rdb  red:///abs/path  embedded single-file
 *
 * Default ports follow the RedDB listener contract: RedWire 5050,
 * HTTP 5000, HTTPS 55555.
 */

declare(strict_types=1);

namespace Reddb;

use Reddb\RedDBException\EmbeddedUnsupported;

final class Url
{
    /** Default RedWire port. */
    public const DEFAULT_PORT = 5050;

    public const KIND_REDWIRE = 'redwire';
    public const KIND_REDWIRE_TLS = 'redwire_tls';
    public const KIND_HTTP = 'http';
    public const KIND_HTTPS = 'https';
    public const KIND_EMBEDDED_FILE = 'embedded_file';
    public const KIND_EMBEDDED_MEMORY = 'embedded_memory';

    public function __construct(
        public readonly string $original,
        public readonly string $kind,
        public readonly ?string $host = null,
        public readonly int $port = self::DEFAULT_PORT,
        public readonly ?string $path = null,
        public readonly ?string $username = null,
        public readonly ?string $password = null,
        public readonly ?string $token = null,
        public readonly ?string $apiKey = null,
        /** @var array<string,string> */
        public readonly array $params = [],
    ) {
    }

    /** True for `red://` and `reds://` — the binary protocol. */
    public function isRedwire(): bool
    {
        return $this->kind === self::KIND_REDWIRE || $this->kind === self::KIND_REDWIRE_TLS;
    }

    /** True for `reds://` or `https://`. */
    public function isTls(): bool
    {
        return $this->kind === self::KIND_REDWIRE_TLS || $this->kind === self::KIND_HTTPS;
    }

    /** True for either embedded variant. */
    public function isEmbedded(): bool
    {
        return $this->kind === self::KIND_EMBEDDED_FILE || $this->kind === self::KIND_EMBEDDED_MEMORY;
    }

    /**
     * Parse any supported URI string.
     *
     * @throws \InvalidArgumentException for unsupported schemes / malformed inputs.
     */
    public static function parse(string $uri): self
    {
        if ($uri === '') {
            throw new \InvalidArgumentException(
                "connect requires a URI string (e.g. 'red://localhost:5050')"
            );
        }

        // Embedded shortcuts.
        $memoryAliases = [
            'memory:', 'memory://',
            'red:', 'red:/', 'red://',
            'red://memory', 'red://memory/',
            'red://:memory', 'red://:memory:',
        ];
        if (in_array($uri, $memoryAliases, true)) {
            return new self(original: $uri, kind: self::KIND_EMBEDDED_MEMORY);
        }
        if ($uri === 'tmp:' || $uri === 'tmp://') {
            return new self(original: $uri, kind: self::KIND_EMBEDDED_FILE, path: 'tmp://');
        }
        if (str_starts_with($uri, 'red:///')) {
            $path = substr($uri, strlen('red://')); // keeps leading '/'
            return new self(
                original: $uri,
                kind: self::KIND_EMBEDDED_FILE,
                path: $path,
            );
        }
        if (str_starts_with(strtolower($uri), 'file://')) {
            $parts = parse_url($uri);
            if ($parts === false) {
                throw new \InvalidArgumentException("failed to parse embedded file URI: '{$uri}'");
            }
            $host = $parts['host'] ?? '';
            if ($host !== '' && $host !== 'localhost') {
                throw new \InvalidArgumentException('embedded file URI must not name a remote host');
            }
            $path = $parts['path'] ?? '';
            if ($path === '') {
                throw new \InvalidArgumentException('embedded file URI is missing a path');
            }
            return new self(original: $uri, kind: self::KIND_EMBEDDED_FILE, path: $path);
        }

        $scheme = self::schemeOf($uri);
        $kind = self::kindFromScheme($scheme);
        if ($kind === null) {
            throw new \InvalidArgumentException(
                "unsupported URI scheme: '{$scheme}' in '{$uri}'."
                . " Supported: red, reds, http, https"
            );
        }

        $parts = parse_url($uri);
        if ($parts === false || !isset($parts['host']) || $parts['host'] === '') {
            throw new \InvalidArgumentException("URI is missing a host: '{$uri}'");
        }

        $host = $parts['host'];
        $username = isset($parts['user']) ? rawurldecode($parts['user']) : null;
        $password = isset($parts['pass']) ? rawurldecode($parts['pass']) : null;

        $params = [];
        if (isset($parts['query']) && $parts['query'] !== '') {
            // Hand-rolled parser: parse_str() mangles keys like `api.key` → `api_key`.
            foreach (explode('&', $parts['query']) as $pair) {
                if ($pair === '') {
                    continue;
                }
                $eq = strpos($pair, '=');
                if ($eq === false) {
                    $params[rawurldecode($pair)] = '';
                } else {
                    $params[rawurldecode(substr($pair, 0, $eq))] = rawurldecode(substr($pair, $eq + 1));
                }
            }
        }
        $kind = self::kindFromParams($kind, $params);
        $port = isset($parts['port']) ? (int) $parts['port'] : self::defaultPortFor($kind);
        $token = $params['token'] ?? null;
        $apiKey = $params['apiKey'] ?? ($params['api_key'] ?? null);

        $path = $parts['path'] ?? null;
        if ($path !== null && ($path === '' || $path === '/')) {
            $path = null;
        }

        return new self(
            original: $uri,
            kind: $kind,
            host: $host,
            port: $port,
            path: $path,
            username: $username,
            password: $password,
            token: $token,
            apiKey: $apiKey,
            params: $params,
        );
    }

    private static function schemeOf(string $uri): string
    {
        $colon = strpos($uri, ':');
        if ($colon === false || $colon === 0) {
            throw new \InvalidArgumentException("URI missing scheme: '{$uri}'");
        }
        return strtolower(substr($uri, 0, $colon));
    }

    private static function kindFromScheme(string $scheme): ?string
    {
        return match ($scheme) {
            'red' => self::KIND_REDWIRE,
            'reds' => self::KIND_REDWIRE_TLS,
            'http' => self::KIND_HTTP,
            'https' => self::KIND_HTTPS,
            default => null,
        };
    }

    /**
     * An address that asks for TLS gets it or is an error. `proto=` picks the transport of
     * `red://`. A TLS transport there, `tls=true|1` and every `sslmode=` except `disable` mean
     * the same as the TLS scheme. TLS always checks the certificate and the host name.
     * `ca`, `cert` and `key` need TLS.
     *
     * @param array<string, string> $params
     */
    private static function kindFromParams(string $kind, array $params): string
    {
        $name = strtolower($params['proto'] ?? '');
        $proto = match ($name) {
            '', 'redwire', 'grpc' => self::KIND_REDWIRE,
            'redwires', 'grpcs' => self::KIND_REDWIRE_TLS,
            default => self::kindFromScheme($name)
                ?? throw new \InvalidArgumentException("unknown proto='{$name}'. Supported: red, reds, http, https, grpc, grpcs"),
        };
        $tls = match (strtolower($params['tls'] ?? 'false')) {
            'true', '1' => true,
            'false', '0' => false,
            default => throw new \InvalidArgumentException("tls='{$params['tls']}' must be true or false"),
        };
        $sslmode = match (strtolower($params['sslmode'] ?? '')) {
            'require', 'verify-ca', 'verify-full' => true,
            '', 'disable' => false,
            default => throw new \InvalidArgumentException("unknown sslmode='{$params['sslmode']}'"),
        };
        if ($kind === self::KIND_REDWIRE) {
            $kind = $proto;
        }
        if ($kind !== self::KIND_REDWIRE && $kind !== self::KIND_HTTP) {
            return $kind;
        }
        if ($tls || $sslmode || $proto === self::KIND_REDWIRE_TLS || $proto === self::KIND_HTTPS) {
            return $kind === self::KIND_HTTP ? self::KIND_HTTPS : self::KIND_REDWIRE_TLS;
        }
        foreach (['ca', 'cert', 'key'] as $file) {
            if (array_key_exists($file, $params)) {
                throw new \InvalidArgumentException("{$file} needs TLS: use reds:// or https://, or tls=true");
            }
        }
        return $kind;
    }

    private static function defaultPortFor(string $kind): int
    {
        return match ($kind) {
            self::KIND_HTTP => 5000,
            self::KIND_HTTPS => 55555,
            default => self::DEFAULT_PORT,
        };
    }

    /**
     * Validate that a caller explicitly requiring a remote transport did not
     * receive an embedded URI. The main Reddb factory supports embedded URLs.
     */
    public function assertNotEmbedded(): void
    {
        if ($this->isEmbedded()) {
            throw new EmbeddedUnsupported(
                "URI '{$this->original}' selects embedded mode, but this caller requires a remote transport"
            );
        }
    }
}
