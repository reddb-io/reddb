<?php
declare(strict_types=1);
namespace Reddb\Redwire;
use Reddb\RedDBException\ProtocolError;
final class Scram
{
    public const DEFAULT_ITER = 16384;
    public const MIN_ITER = 4096;
    public static function newClientNonce(): string
    {
        return base64_encode(random_bytes(24));
    }
    public static function clientFirst(string $username, string $clientNonce): string
    {
        return 'n,,n=' . self::saslPrep($username) . ',r=' . $clientNonce;
    }
    public static function clientFirstBare(string $clientFirst): string
    {
        if (!str_starts_with($clientFirst, 'n,,')) {
            throw new ProtocolError("client-first must start with 'n,,' (no channel binding)");
        }
        return substr($clientFirst, 3);
    }
    public static function parseServerFirst(string $serverFirst, string $clientNonce): array
    {
        $combined = null;
        $saltB64 = null;
        $iter = null;
        foreach (explode(',', $serverFirst) as $part) {
            if (str_starts_with($part, 'r=')) {
                $combined = substr($part, 2);
            } elseif (str_starts_with($part, 's=')) {
                $saltB64 = substr($part, 2);
            } elseif (str_starts_with($part, 'i=')) {
                $raw = substr($part, 2);
                if ($raw === '' || !ctype_digit($raw)) {
                    throw new ProtocolError("server-first iter is not an int: {$part}");
                }
                $iter = (int) $raw;
            }
        }
        if ($combined === null) {
            throw new ProtocolError('server-first missing r=');
        }
        if ($saltB64 === null) {
            throw new ProtocolError('server-first missing s=');
        }
        if ($iter === null) {
            throw new ProtocolError('server-first missing i=');
        }
        if (!str_starts_with($combined, $clientNonce)) {
            throw new ProtocolError(
                'server-first nonce does not start with our client nonce — replay protection'
            );
        }
        if ($iter < self::MIN_ITER) {
            throw new ProtocolError(
                "server-first iter {$iter} < MIN_ITER " . self::MIN_ITER
            );
        }
        $salt = base64_decode($saltB64, true);
        if ($salt === false) {
            throw new ProtocolError('server-first salt is not base64');
        }
        return [
            'combinedNonce' => $combined,
            'salt' => $salt,
            'iter' => $iter,
            'raw' => $serverFirst,
        ];
    }
    public static function clientFinalNoProof(string $combinedNonce): string
    {
        return 'c=biws,r=' . $combinedNonce;
    }
    public static function authMessage(string $clientFirstBare, string $serverFirst, string $clientFinalNoProof): string
    {
        return $clientFirstBare . ',' . $serverFirst . ',' . $clientFinalNoProof;
    }
    public static function saltedPassword(string $password, string $salt, int $iter): string
    {
        return hash_pbkdf2('sha256', $password, $salt, $iter, 32, true);
    }
    public static function hmacSha256(string $key, string $data): string
    {
        return hash_hmac('sha256', $data, $key, true);
    }
    public static function sha256(string $data): string
    {
        return hash('sha256', $data, true);
    }
    public static function xor(string $a, string $b): string
    {
        $la = strlen($a);
        $lb = strlen($b);
        if ($la !== $lb) {
            throw new \InvalidArgumentException("xor length mismatch: {$la} vs {$lb}");
        }
        $out = '';
        for ($i = 0; $i < $la; $i++) {
            $out .= chr(ord($a[$i]) ^ ord($b[$i]));
        }
        return $out;
    }
    public static function clientProof(string $password, string $salt, int $iter, string $authMessage): string
    {
        $salted = self::saltedPassword($password, $salt, $iter);
        $clientKey = self::hmacSha256($salted, 'Client Key');
        $storedKey = self::sha256($clientKey);
        $sig = self::hmacSha256($storedKey, $authMessage);
        return self::xor($clientKey, $sig);
    }
    public static function verifyServerSignature(
        string $password,
        string $salt,
        int $iter,
        string $authMessage,
        string $presentedSignature,
    ): bool {
        if (strlen($presentedSignature) !== 32) {
            return false;
        }
        $salted = self::saltedPassword($password, $salt, $iter);
        $serverKey = self::hmacSha256($salted, 'Server Key');
        $expected = self::hmacSha256($serverKey, $authMessage);
        return hash_equals($expected, $presentedSignature);
    }
    public static function clientFinal(string $combinedNonce, string $proof): string
    {
        return 'c=biws,r=' . $combinedNonce . ',p=' . base64_encode($proof);
    }
    public static function saslPrep(string $input): string
    {
        if (str_contains($input, ',')) {
            throw new \InvalidArgumentException("SCRAM username contains illegal ',': {$input}");
        }
        if (str_contains($input, '=')) {
            throw new \InvalidArgumentException("SCRAM username contains illegal '=': {$input}");
        }
        return $input;
    }
}
