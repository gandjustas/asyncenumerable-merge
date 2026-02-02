using System.Linq.Async;

// Check if "benchmark" command is provided
if (args.Length > 0 && args[0] == "benchmark")
{
    // Run benchmark
    BenchmarkDotNet.Running.BenchmarkRunner.Run<Benchmarks>();
    return;
}

List<IAsyncEnumerable<int>> sources = [
    GetNumbersAsync(1, 5),
    GetNumbersAsync(6, 5),
    GetNumbersAsync(11, 5)
];

await foreach (var number in sources.MergeOptimized())
{
    Console.WriteLine(number);
}

static async IAsyncEnumerable<int> GetNumbersAsync(int start, int count)
{
    for (int i = 0; i < count; i++)
    {
        yield return start + i;
    }
}