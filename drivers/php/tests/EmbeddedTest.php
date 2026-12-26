<?php

declare(strict_types=1);

namespace Reddb\Tests;

use PHPUnit\Framework\TestCase;
use Reddb\Conn;
use Reddb\Helpers\Helpers;
use Reddb\Reddb;
use Reddb\RedDBException\EngineError;

final class EmbeddedTest extends TestCase
{
    protected function setUp(): void
    {
        if (getenv('REDDB_EMBEDDED_SMOKE') !== '1') {
            $this->markTestSkipped('REDDB_EMBEDDED_SMOKE=1 not set');
        }
    }

    public function test_memory_and_single_file_journey(): void
    {
        $memory = Reddb::connect('memory://');
        $memory->query('CREATE TABLE php_embedded (id INTEGER, name TEXT)');
        $memory->query('INSERT INTO php_embedded (id, name) VALUES ($1, $2)', [7, 'embedded']);
        self::assertStringContainsString(
            'embedded',
            $memory->query('SELECT name FROM php_embedded WHERE id = $1', [7]),
        );
        $this->checkNumbers($memory);
        $memory->close();

        $directory = sys_get_temp_dir() . '/reddb-php-' . bin2hex(random_bytes(8));
        self::assertTrue(mkdir($directory));
        $database = $directory . '/driver-contract.rdb';
        $uri = 'file://' . $database;
        try {
            $first = Reddb::connect($uri);
            $first->query('CREATE TABLE durable (id INTEGER, name TEXT)');
            $first->query("INSERT INTO durable (id, name) VALUES (1, 'persisted')");
            $this->expectExceptionForSecondWriter($uri);
            $first->close();

            $reopened = Reddb::connect($uri);
            self::assertStringContainsString(
                'persisted',
                $reopened->query('SELECT name FROM durable WHERE id = 1'),
            );
            $reopened->close();
            self::assertSame(['driver-contract.rdb'], array_values(array_diff(scandir($directory), ['.', '..'])));
        } finally {
            if (is_file($database)) unlink($database);
            if (is_dir($directory)) rmdir($directory);
        }
    }

    /** B-1178: the numbers that every client returns the same way. */
    private function checkNumbers(Conn $db): void
    {
        $file = dirname(__DIR__, 3) . '/testdata/conformance/results/numbers.json';
        $numbers = json_decode((string) file_get_contents($file), true, 512, JSON_THROW_ON_ERROR);
        foreach ($numbers['setup'] as $statement) $db->query($statement);
        $list = Helpers::for($db)->documents()->list('client_numbers', ['orderBy' => 'id']);
        self::assertCount(count($numbers['rows']), $list->items);
        foreach ($numbers['rows'] as $at => $expected) {
            foreach ($expected as $name => $digits) {
                $value = $list->items[$at][$name];
                if (is_string($digits) && !in_array($name, ['price', 'loss'], true)) {
                    self::assertIsInt($value, $name);
                    $value = (string) $value;
                }
                self::assertSame($digits, $value, $name);
            }
        }
    }

    private function expectExceptionForSecondWriter(string $uri): void
    {
        try {
            $second = Reddb::connect($uri);
            $second->close();
            self::fail('second writer unexpectedly opened');
        } catch (EngineError) {
            self::assertTrue(true);
        }
    }
}
