#if DEBUG
#nullable disable
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace System.Collections.Concurrent.Extended;

internal static class RegressionTest {
    private sealed class Key : IComparable<Key> {
        private readonly int value;
        private readonly Action<int> onCompare;

        public Key(int value, Action<int> onCompare = null) {
            this.value = value;
            this.onCompare = onCompare;
        }

        public int CompareTo(Key other) {
            onCompare?.Invoke(other.value);
            return value.CompareTo(other.value);
        }
    }

    // Block a writer inside a leaf, after it has released the root latch.
    private static void withPausedWriter(int k, int count, bool remove,
        Action<ConcurrentSortedDictionary<Key, int>> check) {
        var tree = new ConcurrentSortedDictionary<Key, int>(k);
        for (int i = 1; i <= count; i++) tree.TryAdd(new Key(i), i);
        using var paused = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var key = new Key(remove ? count : count + 1, other => {
            if (other != count) return;
            paused.Set();
            Test.Assert(resume.Wait(5000));
        });
        var writer = Task.Run(() => remove ? tree.TryRemove(key) : tree.TryAdd(key, count + 1));
        try {
            Test.Assert(paused.Wait(5000));
            check(tree);
        } finally {
            resume.Set();
            Test.Assert(writer.GetAwaiter().GetResult());
        }
        Test.Assert(tree.Count == tree.LongCount());
        Test.Assert(tree.IsEmpty == !tree.Any());
    }

    private static void checkComparisonFailure(bool write) {
        var tree = new ConcurrentSortedDictionary<Key, int>();
        tree.TryAdd(new Key(1), 1);
        var bad = new Key(2, _ => throw new FormatException());
        try {
            if (write) tree.TryAdd(bad, 2);
            else tree.ContainsKey(bad);
            Test.Assert(false);
        } catch (FormatException) { }
        var result = Task.Run(() => tree.TryAdd(new Key(3), 3, 100)).GetAwaiter().GetResult();
        Test.Assert(result == InsertResult.success && tree.Count == 2);
    }

    public static void run() {
        withPausedWriter(32, 1, false, tree => Test.Assert(tree.Clear(0)));
        withPausedWriter(32, 3, true, tree => Test.Assert(tree.Clear(0)));
        checkComparisonFailure(false);
        checkComparisonFailure(true);

        var tree = new ConcurrentSortedDictionary<int, int>(3);
        for (int i = 1; i <= 4; i++) tree.TryAdd(i, i);
        Test.Assert(tree.Depth == 2);
        tree.TryRemove(1);
        Test.Assert(tree.Depth == 1);

        tree.RootLockForTest.EnterWriteLock();
        try {
            var worker = Task.Run(() => {
                Test.Assert(tree.TryPeekMin(out _, 0) == SearchResult.timedOut);
                Test.Assert(tree.TryPeekMax(out _, 0) == SearchResult.timedOut);
                Test.Assert(!tree.Clear(0));
            });
            Test.Assert(worker.Wait(2000));
        } finally {
            tree.RootLockForTest.ExitWriteLock();
        }
        Test.Assert(tree.Count == 3);

        // First leaf is readable. The next leaf stays locked across retries.
        foreach (int timeout in new[] { 0, 25 }) {
            withPausedWriter(3, 4, false, blocked => {
                using var it = blocked.Items(timeout).GetEnumerator();
                Test.Assert(it.MoveNext() && it.MoveNext());
                try {
                    it.MoveNext();
                    Test.Assert(false);
                } catch (TimeoutException) { }
            });
        }
    }
}
#endif
