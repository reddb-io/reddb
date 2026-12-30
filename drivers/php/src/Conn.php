<?php
declare(strict_types=1);
namespace Reddb;
interface Conn
{
    public function query(string $sql, array $params = []): string;
    public function insert(string $collection, array|object $payload): void;
    public function bulkInsert(string $collection, iterable $rows): void;
    public function get(string $collection, string $id): string;
    public function delete(string $collection, string $id): void;
    public function ping(): void;
    public function close(): void;
}
