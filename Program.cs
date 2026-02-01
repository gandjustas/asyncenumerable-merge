using System;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Async;
using System.Threading;
using System.Threading.Tasks;

List<IAsyncEnumerable<int>> sources =[
    GetNumbersAsync(1, 5),
    GetNumbersAsync(6, 5),
    GetNumbersAsync(11, 5)
];

await foreach (var number in sources.MergeNaive())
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

namespace System.Linq.Async
{
    public static class AsyncEnumerableExtensions
    {
public static IAsyncEnumerable<T> MergeNaive<T>(this IEnumerable<IAsyncEnumerable<T>> sources)
{
    ArgumentNullException.ThrowIfNull(sources);
    return MergeNaiveInternal(sources);
}

private static async IAsyncEnumerable<T> MergeNaiveInternal<T>(IEnumerable<IAsyncEnumerable<T>> sources,
    [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
{
    List<IAsyncEnumerator<T>> enumerators = [];
    List<Task<IAsyncEnumerator<T>>> tasks = [];
    List<CancellationTokenSource> cancellationTokens = [];

    try
    {
        // Start all enumerators
        foreach (var source in sources)
        {
            var enumerator = source.GetAsyncEnumerator(cancellationToken);
            enumerators.Add(enumerator);
            tasks.Add(Task.FromResult(enumerator));
        }

        // Process results as they become available
        while (tasks.Count > 0)
        {
            var completedTask = await Task.WhenAny(tasks).ConfigureAwait(false);
            var enumerator = await completedTask.ConfigureAwait(false);
            var index = tasks.IndexOf(completedTask);

            if (await enumerator.MoveNextAsync().ConfigureAwait(false))
            {
                yield return enumerator.Current;
            }
            else
            {
                // This enumerator is done, remove it
                tasks.RemoveAt(index);
                enumerators.RemoveAt(index);
            }
        }
    }
    finally
    {
        // Clean up all enumerators
        foreach (var enumerator in enumerators)
        {
            await enumerator.DisposeAsync().ConfigureAwait(false);
        }
    }
}
}
}
