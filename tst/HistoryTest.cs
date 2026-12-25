#if DEBUG
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace System.Collections.Concurrent.Extended;

// Exhaustively order each short recorded history, respecting real-time precedence.
// Enumeration is intentionally excluded: the iterator is not a snapshot.
internal static class HistoryTest {
    private enum Op { Add, Remove, Get, Put, GetOrAdd, Clear, Count, Min, Max }

    private sealed class Call {
        public Op op;
        public int key, value, start, end;
        public long result;

        public long invoke(ConcurrentSortedDictionary<int, int> tree) {
            switch (op) {
                case Op.Add: return tree.TryAdd(key, value) ? 1 : 0;
                case Op.Remove: return tree.TryRemove(key) ? 1 : 0;
                case Op.Get: return tree.TryGetValue(key, out int v) ? v : 0;
                case Op.Put: tree.AddOrUpdate(key, value); return 0;
                case Op.GetOrAdd: return tree.GetOrAdd(key, value);
                case Op.Clear: tree.Clear(); return 0;
                case Op.Count: return tree.Count;
                case Op.Min: return tree.GetMinOrDefault().Key;
                case Op.Max: return tree.GetMaxOrDefault().Key;
                default: throw new InvalidOperationException();
            }
        }

        public long apply(SortedDictionary<int, int> model) {
            switch (op) {
                case Op.Add: return model.TryAdd(key, value) ? 1 : 0;
                case Op.Remove: return model.Remove(key) ? 1 : 0;
                case Op.Get: return model.TryGetValue(key, out int v) ? v : 0;
                case Op.Put: model[key] = value; return 0;
                case Op.GetOrAdd:
                    model.TryAdd(key, value);
                    return model[key];
                case Op.Clear: model.Clear(); return 0;
                case Op.Count: return model.Count;
                case Op.Min: return model.FirstOrDefault().Key;
                case Op.Max: return model.LastOrDefault().Key;
                default: throw new InvalidOperationException();
            }
        }

        public override string ToString() => $"[{start},{end}] {op}({key},{value}) => {result}";
    }

    private static bool matches(Call[] calls, int remaining, SortedDictionary<int, int> model,
        KeyValuePair<int, int>[] final) {
        if (remaining == 0) return model.SequenceEqual(final);
        int earliestEnd = int.MaxValue;
        for (int i = 0; i < calls.Length; i++)
            if ((remaining & (1 << i)) != 0) earliestEnd = Math.Min(earliestEnd, calls[i].end);
        for (int i = 0; i < calls.Length; i++) {
            var call = calls[i];
            if ((remaining & (1 << i)) == 0 || call.start > earliestEnd) continue;
            var next = new SortedDictionary<int, int>(model);
            if (call.apply(next) == call.result && matches(calls, remaining ^ (1 << i), next, final))
                return true;
        }
        return false;
    }

    public static void run(int rounds = 300) {
        var random = new Random(147);
        for (int round = 0; round < rounds; round++) {
            var model = new SortedDictionary<int, int>();
            for (int i = 1; i <= round % 10; i++) model.Add(i, i);
            var tree = new ConcurrentSortedDictionary<int, int>(model, 3 + round % 2);
            var calls = Enumerable.Range(0, 9).Select(i => new Call {
                op = (Op)random.Next(9), key = random.Next(1, 7), value = i + 11
            }).ToArray();
            int clock = 0;
            using var start = new Barrier(3);
            var workers = Enumerable.Range(0, 3).Select(worker => Task.Run(() => {
                for (int i = worker; i < calls.Length; i += 3) {
                    Test.Assert(start.SignalAndWait(5000));
                    var call = calls[i];
                    call.start = Interlocked.Increment(ref clock);
                    call.result = call.invoke(tree);
                    call.end = Interlocked.Increment(ref clock);
                }
            })).ToArray();
            Test.Assert(Task.WaitAll(workers, 5000));
            var final = tree.ToArray();
            tree.AssertTreeState(final.Length);
            if (!matches(calls, (1 << calls.Length) - 1, model, final))
                throw new Exception($"No sequential ordering in round {round}: " +
                    string.Join(" ", calls.Select(call => call.ToString())));
        }
    }
}
#endif
