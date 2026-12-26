package dev.reddb;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.reddb.helpers.DocumentClient;
import dev.reddb.helpers.Helpers;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class EmbeddedTest {
    @TempDir Path directory;

    @Test
    void memoryAndSingleFileJourney() throws Exception {
        Assumptions.assumeTrue("1".equals(System.getenv("REDDB_EMBEDDED_SMOKE")));

        try (Conn memory = Reddb.connect("memory://")) {
            memory.query("CREATE TABLE java_embedded (id INTEGER, name TEXT)");
            memory.query("INSERT INTO java_embedded (id, name) VALUES ($1, $2)", 7, "embedded");
            String rows = new String(memory.query(
                "SELECT name FROM java_embedded WHERE id = $1", 7), StandardCharsets.UTF_8);
            assertTrue(rows.contains("embedded"), rows);
            checkNumbers(memory);
        }

        Path database = directory.resolve("driver-contract.rdb");
        String uri = database.toUri().toString();
        Conn first = Reddb.connect(uri);
        first.query("CREATE TABLE durable (id INTEGER, name TEXT)");
        first.query("INSERT INTO durable (id, name) VALUES (1, 'persisted')");
        assertThrows(RedDBException.EngineError.class, () -> Reddb.connect(uri));
        first.close();

        try (Conn reopened = Reddb.connect(uri)) {
            String rows = new String(reopened.query(
                "SELECT name FROM durable WHERE id = 1"), StandardCharsets.UTF_8);
            assertTrue(rows.contains("persisted"), rows);
        }
        try (var entries = Files.list(directory)) {
            assertEquals(1, entries.count());
        }
    }

    /** B-1178: the numbers that every client returns the same way. */
    private static void checkNumbers(Conn db) throws Exception {
        ObjectMapper json = new ObjectMapper();
        JsonNode numbers = json.readTree(
            Path.of("../../testdata/conformance/results/numbers.json").toFile());
        for (JsonNode statement : numbers.get("setup")) db.query(statement.asText());
        var list = Helpers.of(db).documents().list(
            "client_numbers", new DocumentClient.ListOptions().orderBy("id"));
        assertEquals(numbers.get("rows").size(), list.items().size());
        for (int at = 0; at < list.items().size(); at++) {
            var fields = numbers.get("rows").get(at).fields();
            while (fields.hasNext()) {
                var field = fields.next();
                String name = field.getKey();
                Object value = list.items().get(at).get(name);
                if (!field.getValue().isTextual()) {
                    assertEquals(field.getValue(), json.valueToTree(value), name);
                    continue;
                }
                boolean isDecimal = name.equals("price") || name.equals("loss");
                assertEquals(isDecimal, value instanceof BigDecimal, name);
                assertEquals(!isDecimal, value instanceof Long || value instanceof Integer, name);
                assertEquals(field.getValue().asText(), value.toString(), name);
            }
        }
    }
}
