<?php
declare(strict_types=1);
namespace Reddb;
final class Options
{
    public const DEFAULT_TIMEOUT = 30.0;
    public function __construct(
        public readonly ?string $username = null,
        public readonly ?string $password = null,
        public readonly ?string $token = null,
        public readonly ?string $apiKey = null,
        public readonly ?string $clientName = null,
        public readonly float $timeout = self::DEFAULT_TIMEOUT,
        public readonly array $ssl = [],
    ) {
    }
    public static function fromArray(array $opts): self
    {
        $timeout = $opts['timeout'] ?? self::DEFAULT_TIMEOUT;
        if (!is_int($timeout) && !is_float($timeout)) {
            throw new \InvalidArgumentException("Options.timeout must be int|float seconds");
        }
        $ssl = $opts['ssl'] ?? [];
        if (!is_array($ssl)) {
            throw new \InvalidArgumentException("Options.ssl must be an array of stream context entries");
        }
        return new self(
            username: self::optStr($opts, 'username'),
            password: self::optStr($opts, 'password'),
            token: self::optStr($opts, 'token'),
            apiKey: self::optStr($opts, 'apiKey') ?? self::optStr($opts, 'api_key'),
            clientName: self::optStr($opts, 'clientName') ?? self::optStr($opts, 'client_name'),
            timeout: (float) $timeout,
            ssl: $ssl,
        );
    }
    private static function optStr(array $opts, string $key): ?string
    {
        if (!array_key_exists($key, $opts)) {
            return null;
        }
        $v = $opts[$key];
        if ($v === null) {
            return null;
        }
        if (!is_string($v)) {
            throw new \InvalidArgumentException("Options.{$key} must be string|null");
        }
        return $v;
    }
}
