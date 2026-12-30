<?php
declare(strict_types=1);
namespace Reddb\Helpers;
final class BulkInsertResult
{
    public function __construct(
        public readonly int $affected,
        public readonly array $rids,
    ) {}
}
