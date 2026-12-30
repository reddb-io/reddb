<?php
declare(strict_types=1);
namespace Reddb\Helpers;
interface Querier
{
    public function query(string $sql, array $params = []): string;
}
