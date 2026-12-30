<?php
declare(strict_types=1);
namespace Reddb\Helpers;
final readonly class ScopedQueue
{
    public function __construct(private Queue $queue, public string $name) {}
    public function push(mixed $payload, array $opts = []): QueuePushResult
    {
        return $this->queue->push($this->name, $payload, $opts);
    }
    public function pop(?int $count = null): array { return $this->queue->pop($this->name, $count); }
    public function peek(?int $count = null): array { return $this->queue->peek($this->name, $count); }
    public function len(): int { return $this->queue->len($this->name); }
    public function purge(): DeleteResult { return $this->queue->purge($this->name); }
    public function readWait(string $consumer, array $opts): array
    {
        return $this->queue->readWaitEntries($this->name, $consumer, $opts);
    }
    public function ack(string $deliveryId): void { $this->queue->ack($this->name, $deliveryId); }
    public function nack(string $deliveryId, ?string $delay = null): void
    {
        $this->queue->nack($this->name, $deliveryId, $delay);
    }
    public function extend(string $deliveryId): void
    {
        $this->queue->extend($this->name, $deliveryId);
    }
    public function consumer(callable $handler, array $opts): QueueConsumer
    {
        return new QueueConsumer($this, $handler, $opts);
    }
}
