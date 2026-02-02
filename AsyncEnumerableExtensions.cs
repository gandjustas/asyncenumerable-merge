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
                while (true)
                {
                    var moveNext = enumerator.MoveNextAsync();
                    if (!moveNext.IsCompleted)
                    {
                        enumerators ??= [];
                        enumerators.Add(enumerator);
                        tasks ??= [];
                        tasks.Add(moveNext.AsTask());
                        break;
                    }

                    if (!moveNext.Result) break;
                    yield return enumerator.Current;                    
                }

            }


            // Process results as they become available
            while (tasks?.Count > 0)
            {
                Debug.Assert(enumerators is not null);
                Debug.Assert(tasks is not null);
                if (tasksToWait is null)
                {
                    tasksToWait = [.. tasks];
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

    /// <summary>
    /// Takes an array of <see cref="IAsyncEnumerable{T}"/>s and produces a single resultant <see
    /// cref="IAsyncEnumerable{T}"/> with all their values merged together.  Absolutely no ordering guarantee is
    /// provided.  It will be expected that the individual values from distinct enumerables will be interleaved
    /// together.
    /// </summary>
    /// <remarks>This helper is useful when doign parallel processing of work where each job returns an <see
    /// cref="IAsyncEnumerable{T}"/>, but one final stream is desired as the result.</remarks>
    public static IAsyncEnumerable<T> MergeAsync<T>(this IEnumerable<IAsyncEnumerable<T>> source, CancellationToken cancellationToken = default)
    {
        // Code provided by Stephen Toub, but heavily modified after that.

        // 1024 chosen as a way to ensure we don't necessarily create a huge unbounded channel, while also making it
        // so that we're unlikely to throttle on any stream unless there is truly a huge amount of results in it.
        var channel = Channel.CreateBounded<T>(1024);
        var tasks = source.Select(s => ProcessAsync(s, channel.Writer, cancellationToken)).ToArray();

        // Complete the channel writer with the result of all the tasks.  If nothing failed, t.Exception will be
        // null and this will complete successfully.  If anything failed, the exception will propagate out.
        //
        // Note: passing CancellationToken.None here is intentional/correct.  We must complete all the channels to
        // allow reading to complete as well.
        Task.WhenAll(tasks).CompletesChannel(channel);

        return channel.Reader.ReadAllAsync(cancellationToken);

        static async Task ProcessAsync(IAsyncEnumerable<T> stream, ChannelWriter<T> writer, CancellationToken cancellationToken)
        {
            await foreach (var value in stream.ConfigureAwait(false))
                await writer.WriteAsync(value, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Runs after task completes in any fashion (success, cancellation, faulting) and ensures the channel writer is
    /// always completed.  If the task faults then the exception from that task will be used to complete the channel
    /// </summary>
    private static void CompletesChannel<T>(this Task task, Channel<T> channel)
    {
        // Note: using `Complete(task.Exception)` is always fine.  Exception is only produced in the case of
        // faulting. it is null otherwise.
        task.ContinueWith(
            static (task, channel) => ((Channel<T>)channel!).Writer.Complete(task.Exception),
            channel, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
    }

}
