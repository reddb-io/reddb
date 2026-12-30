<?php
declare(strict_types=1);
namespace Reddb\Helpers;
use Reddb\Conn;
final class Helpers
{
    public const HELPER_SPEC_VERSION = '1.0';
    public function __construct(private readonly Querier $q) {}
    public static function for(Querier|Conn $target): self
    {
        if ($target instanceof Querier) return new self($target);
        return new self(new ConnQuerier($target));
    }
    public function helperSpecVersion(): string { return self::HELPER_SPEC_VERSION; }
    public function documents(): Documents { return new Documents($this->q); }
    public function kv(string $collection = 'kv_default'): Kv { return new Kv($this->q, $collection); }
    public function secrets(string $collection): Secrets { return new Secrets($this->q, $collection); }
    public function queue(?string $name = null): Queue|ScopedQueue
    {
        $queue = new Queue($this->q);
        return $name === null ? $queue : $queue->scope($name);
    }
    public function queueNamed(string $name): ScopedQueue { return (new Queue($this->q))->scope($name); }
    public function queues(): Queue { return new Queue($this->q); }
    public function tx(): TxClient { return new TxClient($this->q); }
    public function query(string $sql, array $params = []): string
    {
        if (trim($sql) === '') {
            throw new InvalidArgument('query SQL must not be empty');
        }
        return $this->q->query($sql, $params);
    }
    public function insert(string $collection, array $payload): InsertResult
    {
        return $this->documents()->insert($collection, $payload);
    }
    public function bulkInsert(string $collection, array $payloads): BulkInsertResult
    {
        if (count($payloads) === 0) {
            return new BulkInsertResult(0, []);
        }
        $docs = $this->documents();
        $rids = [];
        foreach ($payloads as $payload) {
            if (!is_array($payload)) {
                throw new InvalidArgument('bulk_insert entries must be objects');
            }
            $rids[] = $docs->insert($collection, $payload)->rid;
        }
        return new BulkInsertResult(count($rids), $rids);
    }
    public function delete(string $collection, string $rid): DeleteResult
    {
        return $this->documents()->delete($collection, $rid);
    }
}
