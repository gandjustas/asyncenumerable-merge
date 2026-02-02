using System.Linq.Async;
using BenchmarkDotNet.Attributes;

[SimpleJob]
[MemoryDiagnoser]
public class Benchmarks
{
    private IEnumerable<IAsyncEnumerable<int>> _sources = null!;
    private const int SourceCount = 10;
    private const int ItemsPerSource = 1000;

    [GlobalSetup]
    public void Setup()
    {
        _sources = Enumerable.Range(0, SourceCount).Select(i => CreateAsyncEnumerable(i * ItemsPerSource, ItemsPerSource));
    }

    [Benchmark(Baseline = true)]
    public async Task<int> NaiveSequential()
    {
        var sum = 0;
        foreach (var source in _sources)
        {
            await foreach (var item in source)
            {
                sum += item;
            }
        }
        return sum;
    }

    [Benchmark]
    public async Task<int> MergeNaive()
    {
        var sum = 0;
        await foreach (var item in _sources.MergeNaive())
        {
            sum += item;
        }
        return sum;
    }

    [Benchmark]
    public async Task<int> MergeOptimized()
    {
        var sum = 0;
        await foreach (var item in _sources.MergeOptimized())
        {
            sum += item;
        }
        return sum;
    }

    [Benchmark]
    public async Task<int> MergeMicrosoft()
    {
        var sum = 0;
        await foreach (var item in _sources.MergeAsync())
        {
            sum += item;
        }
        return sum;
    }

    private static async IAsyncEnumerable<int> CreateAsyncEnumerable(int start, int count)
    {
        for (int i = 0; i < count; i++)
        {
            yield return start + i;
            await Task.Delay(0);
        }
    }
}


[SimpleJob]
[MemoryDiagnoser]
public class AsyncBenchmarks
{
    private IEnumerable<IAsyncEnumerable<int>> _sources = null!;
    
    private int SourceCount  => CountAndItems.Count;
    private  int ItemsPerSource => CountAndItems.Items;

    [ParamsSource(nameof(CountAndItemsValues))]
    public (int Items,int Count) CountAndItems { get; set; }

    public static IEnumerable<(int Items,int Count)> CountAndItemsValues => [(10,1000), (100,100)];


    [GlobalSetup]
    public void Setup()
    {
        _sources = Enumerable.Range(0, SourceCount).Select(i => CreateAsyncEnumerable(i * ItemsPerSource, ItemsPerSource));
    }

    [Benchmark]
    public async Task<int> MergeOptimized()
    {
        var sum = 0;
        await foreach (var item in _sources.MergeOptimized())
        {
            sum += item;
        }
        return sum;
    }

    [Benchmark(Baseline = true)]
    public async Task<int> MergeMicrosoft()
    {
        var sum = 0;
        await foreach (var item in _sources.MergeAsync())
        {
            sum += item;
        }
        return sum;
    }

    private static async IAsyncEnumerable<int> CreateAsyncEnumerable(int start, int count)
    {
        for (int i = 0; i < count; i++)
        {
            yield return start + i;
            await Task.Delay(1);
        }
    }
}
