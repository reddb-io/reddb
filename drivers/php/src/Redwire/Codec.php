<?php
declare(strict_types=1);
namespace Reddb\Redwire;
use Reddb\RedDBException\CompressedButNoZstd;
use Reddb\RedDBException\ProtocolError;
final class Codec
{
    private static ?bool $available = null;
    public static function isAvailable(): bool
    {
        if (self::$available === null) {
            self::$available = function_exists('zstd_compress') && function_exists('zstd_uncompress');
        }
        return self::$available;
    }
    public static function compress(string $plain): string
    {
        if (!self::isAvailable()) {
            throw new CompressedButNoZstd(
                'ext-zstd not loaded — cannot encode COMPRESSED frame'
            );
        }
        $level = self::level();
        $out = \zstd_compress($plain, $level);
        if ($out === false) {
            throw new ProtocolError('zstd_compress failed');
        }
        return $out;
    }
    public static function decompress(string $compressed): string
    {
        if (!self::isAvailable()) {
            throw new CompressedButNoZstd(
                'incoming frame has COMPRESSED flag but ext-zstd is not loaded'
            );
        }
        $out = \zstd_uncompress($compressed);
        if ($out === false) {
            throw new ProtocolError('zstd_uncompress failed');
        }
        if (strlen($out) > Frame::MAX_FRAME_SIZE) {
            throw new ProtocolError(
                'zstd decompressed size exceeds MAX_FRAME_SIZE'
            );
        }
        return $out;
    }
    private static function level(): int
    {
        $env = getenv('RED_REDWIRE_ZSTD_LEVEL');
        if ($env === false || $env === '') {
            return 1;
        }
        $n = filter_var($env, FILTER_VALIDATE_INT);
        if ($n === false || $n < 1 || $n > 22) {
            return 1;
        }
        return $n;
    }
}
