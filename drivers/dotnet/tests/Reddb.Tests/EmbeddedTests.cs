using System;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Reddb;
using Reddb.Helpers;
using Xunit;

namespace Reddb.Tests;

public class EmbeddedTests
{
    [Fact]
    public async Task MemoryAndSingleFileRoundTripThroughNativeAbi()
    {
        if (Environment.GetEnvironmentVariable("REDDB_EMBEDDED_SMOKE") != "1") return;

        await using (IConn memory = await Reddb.ConnectAsync("memory://"))
        {
            await memory.QueryAsync("CREATE TABLE dotnet_embedded (id INTEGER, name TEXT)");
            await memory.QueryAsync(
                "INSERT INTO dotnet_embedded (id, name) VALUES ($1, $2)",
                7,
                "embedded");
            ReadOnlyMemory<byte> rows = await memory.QueryAsync(
                "SELECT name FROM dotnet_embedded WHERE id = $1",
                7);
            Assert.Contains("embedded", Encoding.UTF8.GetString(rows.Span));
            await CheckNumbersAsync(memory);
        }

        string directory = Directory.CreateTempSubdirectory("reddb-dotnet-embedded-").FullName;
        string database = Path.Combine(directory, "driver-contract.rdb");
        string uri = new Uri(database).AbsoluteUri;
        try
        {
            await using (IConn first = await Reddb.ConnectAsync(uri))
            {
                await first.QueryAsync("CREATE TABLE durable (id INTEGER, name TEXT)");
                await first.QueryAsync("INSERT INTO durable (id, name) VALUES (1, 'persisted')");
                await Assert.ThrowsAnyAsync<Exception>(async () =>
                {
                    await using IConn _ = await Reddb.ConnectAsync(uri);
                });
            }

            await using (IConn second = await Reddb.ConnectAsync(uri))
            {
                ReadOnlyMemory<byte> rows = await second.QueryAsync(
                    "SELECT name FROM durable WHERE id = 1");
                Assert.Contains("persisted", Encoding.UTF8.GetString(rows.Span));
            }

            Assert.Equal(new[] { database }, Directory.GetFiles(directory));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>B-1178: the numbers that every client returns the same way.</summary>
    private static async Task CheckNumbersAsync(IConn db)
    {
        using JsonDocument numbers = JsonDocument.Parse(File.ReadAllText(NumbersFile()));
        foreach (JsonElement statement in numbers.RootElement.GetProperty("setup").EnumerateArray())
            await db.QueryAsync(statement.GetString()!);
        ListResult list = await Helpers.Helpers.For(db).Documents().ListAsync(
            "client_numbers", new DocumentClient.ListOptions { OrderBy = "id" });
        JsonElement expected = numbers.RootElement.GetProperty("rows");
        Assert.Equal(expected.GetArrayLength(), list.Items.Count);
        int at = 0;
        foreach (JsonElement row in expected.EnumerateArray())
        {
            foreach (JsonProperty field in row.EnumerateObject())
            {
                object? value = list.Items[at][field.Name];
                if (field.Value.ValueKind != JsonValueKind.String)
                {
                    Assert.Equal(JsonSerializer.Serialize(field.Value), JsonSerializer.Serialize(value));
                    continue;
                }
                if (field.Name is "price" or "loss") Assert.IsType<decimal>(value);
                else Assert.IsType<long>(value);
                Assert.Equal(field.Value.GetString(), Convert.ToString(value, CultureInfo.InvariantCulture));
            }
            at++;
        }
    }

    private static string NumbersFile()
    {
        const string name = "testdata/conformance/results/numbers.json";
        DirectoryInfo? folder = new(AppContext.BaseDirectory);
        while (folder is not null && !File.Exists(Path.Combine(folder.FullName, name)))
            folder = folder.Parent;
        return Path.Combine(folder?.FullName ?? "", name);
    }
}
