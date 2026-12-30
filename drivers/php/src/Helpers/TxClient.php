<?php
declare(strict_types=1);
namespace Reddb\Helpers;
final class TxClient
{
    public function __construct(
        private readonly Querier $q,
        private readonly bool $inTx = false,
    ) {}
    public function begin(): string
    {
        return $this->q->query('BEGIN');
    }
    public function commit(): string
    {
        return $this->q->query('COMMIT');
    }
    public function rollback(): string
    {
        return $this->q->query('ROLLBACK');
    }
    public function query(string $sql, array $params = []): string
    {
        return $this->q->query($sql, $params);
    }
    public function run(callable $fn): void
    {
        if ($this->inTx) {
            throw new InvalidArgument(
                'tx.run does not support nested transactions; use SAVEPOINT explicitly'
            );
        }
        $this->begin();
        $child = new self($this->q, true);
        try {
            $fn($child);
        } catch (\Throwable $e) {
            try {
                $this->rollback();
            } catch (\Throwable) {
            }
            throw $e;
        }
        $this->commit();
    }
}
