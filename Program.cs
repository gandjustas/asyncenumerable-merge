using System.Linq.Async;

// Check if "benchmark" command is provided
if (args.Length > 0 && args[0] == "benchmark")
{
    // Run benchmark
    //BenchmarkDotNet.Running.BenchmarkRunner.Run<Benchmarks>();
    BenchmarkDotNet.Running.BenchmarkRunner.Run<AsyncBenchmarks>();
    return;
}

var sources = Enumerable.Range(0,100).Select(i => GetNumbersAsync(i*100, 100));

var counter = 0;
await foreach (var number in sources.MergeAsync())
{
    counter++;
    Console.WriteLine(number);
}

Console.WriteLine($"total = {counter}");

static async IAsyncEnumerable<int> GetNumbersAsync(int start, int count)
{
    for (int i = 0; i < count; i++)
    {
        yield return start + i;
        await Task.Delay(1);        
    }
}