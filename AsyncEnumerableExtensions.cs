using System.Collections.Immutable;
using System.Diagnostics;
using System.Threading.Channels;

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


    public static IAsyncEnumerable<T> MergeOptimized<T>(this IEnumerable<IAsyncEnumerable<T>> sources)
    {
        ArgumentNullException.ThrowIfNull(sources);
        return MergeOptimizedInternal(sources);
    }

    private static async IAsyncEnumerable<T> MergeOptimizedInternal<T>(IEnumerable<IAsyncEnumerable<T>> sources,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        List<IAsyncEnumerator<T>>? enumerators = null;
        List<Task<bool>>? tasks = null;
        TaskCompletionSource<bool> tcs = new(); // Never completes
        Task<bool>[]? tasksToWait = null;

        try
        {
            // Start all enumerators
            foreach (var source in sources)
            {
                var enumerator = source.GetAsyncEnumerator(cancellationToken);
                var moveNext = enumerator.MoveNextAsync();
                while (moveNext.IsCompleted)
                {
                    if (!moveNext.Result) break;
                    yield return enumerator.Current;
                    moveNext = enumerator.MoveNextAsync();
                }

                if (!moveNext.IsCompleted)
                {
                    enumerators ??= [];
                    enumerators.Add(enumerator);
                    tasks ??= [];
                    tasks.Add(moveNext.AsTask());
                }
            }


            // Process results as they become available
            while (tasks?.Count > 0)
            {
                Debug.Assert(enumerators is not null);
                Debug.Assert(tasks is not null);
                if (tasksToWait is null)
                {
                    tasksToWait = tasks.ToArray();
                }
                else
                {
                    for (int i = 0; i < tasks.Count; i++)
                    {
                        tasksToWait[i] = tasks[i];
                    }
                    for (int i = tasks.Count; i < tasksToWait.Length; i++)
                    {
                        tasksToWait[i] = tcs.Task;
                    }
                }

                await Task.Factory.ContinueWhenAny(tasksToWait, t => { }, cancellationToken).ConfigureAwait(false);
                foreach (var completedTask in tasksToWait.Where(t => t.IsCompleted))
                {
                    var index = tasks.IndexOf(completedTask);
                    var enumerator = enumerators[index];

                    if (completedTask.Result)
                    {
                        while (true)
                        {
                            yield return enumerator.Current;
                            var moveNext = enumerator.MoveNextAsync();
                            if (!moveNext.IsCompleted)
                            {
                                // Need to wait for next element
                                tasks[index] = moveNext.AsTask();
                                break;
                            }

                            if (!moveNext.Result)
                            {
                                // This enumerator is done, remove it
                                tasks.RemoveAt(index);
                                enumerators.RemoveAt(index);
                                break;
                            }
                        }
                    }
                    else
                    {
                        // This enumerator is done, remove it
                        tasks.RemoveAt(index);
                        enumerators.RemoveAt(index);
                    }
                }
            }
        }
        finally
        {
            if (enumerators is not null)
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
