namespace System.Linq.Async;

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
        List<Task<bool>> tasks = [];
        List<CancellationTokenSource> cancellationTokens = [];

        try
        {
            // Start all enumerators
            foreach (var source in sources)
            {
                var enumerator = source.GetAsyncEnumerator(cancellationToken);
                enumerators.Add(enumerator);
                tasks.Add(enumerator.MoveNextAsync().AsTask());
            }

            // Process results as they become available
            while (tasks.Count > 0)
            {
                var completedTask = await Task.WhenAny(tasks).ConfigureAwait(false);
                var index = tasks.IndexOf(completedTask);
                var enumerator = enumerators[index];

                if (await completedTask)
                {
                    yield return enumerator.Current;
                    tasks[index] = enumerator.MoveNextAsync().AsTask();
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
