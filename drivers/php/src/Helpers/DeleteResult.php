<?php
declare(strict_types=1);
namespace Reddb\Helpers;
final class DeleteResult
{
    public readonly bool $deleted;
    public function __construct(public readonly int $affected, ?bool $deleted = null)
    {
        $this->deleted = $deleted ?? ($affected > 0);
    }
}
