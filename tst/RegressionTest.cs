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

    private static void checkMergeTimeouts() {
        foreach (int timeout in new[] { 0, 25 }) {
            foreach (bool reverse in new[] { false, true }) {
                var tree = new ConcurrentSortedDictionary<int, int>(3);
                for (int i = 1; i <= 4; i++) tree.TryAdd(i, i);
                int key = reverse ? 1 : 4;
                using (var it = tree.GetEnumerator(-1, reverse)) {
                    Test.Assert(it.MoveNext());
                    var remove = Task.Run(() => tree.TryRemove(key, timeout));
                    Test.Assert(remove.Wait(2000) && remove.Result == RemoveResult.timedOut);
                    Test.Assert(tree.Count == 4);
                }
                tree.AssertTreeState(4);
                Test.Assert(tree.Keys.SequenceEqual(Enumerable.Range(1, 4)));
                Test.Assert(tree.TryRemove(key, 0) == RemoveResult.success);
                tree.AssertTreeState(3);
            }
        }
        #if ConcurrentSortedDictionary_DEBUG
        var cascade = new ConcurrentSortedDictionary<int, int>(3);
        for (int i = 1; i <= 8; i++) cascade.TryAdd(i, i);
        Test.Assert(cascade.Depth == 3);
        cascade.WithSecondChildBusy(() => {
            var remove = Task.Run(() => cascade.TryRemove(1, 0));
            Test.Assert(remove.Wait(2000) && remove.Result == RemoveResult.timedOut);
        });
        cascade.AssertTreeState(8);
        Test.Assert(cascade.TryRemove(1, 0) == RemoveResult.success);
        cascade.AssertTreeState(7);

        var links = new ConcurrentSortedDictionary<int, int>(3);
        for (int i = 2; i <= 5; i++) links.TryAdd(i, i);
        // Removing the first leaf has a null previous link and a busy next link.
        links.WithSecondLinkBusy(() => Test.Assert(links.TryRemove(5, 0) == RemoveResult.timedOut));
        links.AssertTreeState(4);
        links.TryAdd(1, 1);
        links.WithSecondLinkBusy(() => Test.Assert(links.TryAdd(0, 6, 1) == InsertResult.timedOut));
        links.AssertTreeState(5);
        Test.Assert(links.TryAdd(0, 6, 0) == InsertResult.success);
        Test.Assert(links.Keys.SequenceEqual(Enumerable.Range(0, 6)));
        #endif
    }

    private static void checkScans() {
        var tree = new ConcurrentSortedDictionary<int, int>(3);
        var stable = Enumerable.Range(1, 100).Select(i => i * 2).ToArray();
        foreach (var key in stable) tree.TryAdd(key, key);
        Test.Assert(tree.Range(7, 15).Select(p => p.Key).SequenceEqual(new[] { 8, 10, 12, 14 }));
        Test.Assert(tree.Range(15, 7).Select(p => p.Key).SequenceEqual(new[] { 14, 12, 10, 8 }));
        Test.Assert(!tree.StartingWith(201).Any() && !tree.StartingWith(1, true).Any());

        // Mutate the odd keys only. Even keys must remain visible exactly once
        // across leaf splits, merges and restarts in either direction.
        var writer = Task.Run(() => {
            for (int pass = 0; pass < 20; pass++) {
                foreach (int key in stable) tree.TryAdd(key - 1, key);
                foreach (int key in stable) tree.TryRemove(key - 1);
            }
        });
        for (int pass = 0; pass < 40; pass++) {
            var scan = pass % 2 == 0 ? tree.Items(5000) : tree.Reversed(5000);
            var keys = scan.Select(p => p.Key).ToArray();
            if (pass % 2 != 0) Array.Reverse(keys);
            Test.Assert(keys.Where(k => k % 2 == 0).SequenceEqual(stable));
            for (int i = 1; i < keys.Length; i++) Test.Assert(keys[i - 1] < keys[i]);
        }
        Test.Assert(writer.Wait(5000));
        tree.AssertTreeState(stable.Length);
    }

    public static void run() {
        checkScans();
        checkMergeTimeouts();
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
