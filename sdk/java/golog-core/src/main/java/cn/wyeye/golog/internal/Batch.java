package cn.wyeye.golog.internal;

import java.util.ArrayList;
import java.util.List;

/** One batch of encoded records (one HTTP request). */
final class Batch {

    final EntryKind kind;
    final String id;
    final List<byte[]> items = new ArrayList<byte[]>();
    long size;
    final long createdNanos;
    int attempts;
    long nextAtNanos;

    Batch(EntryKind kind, String id, long createdNanos) {
        this.kind = kind;
        this.id = id;
        this.createdNanos = createdNanos;
    }

    void add(Entry e) {
        items.add(e.data);
        size += e.data.length;
    }

    int count() {
        return items.size();
    }
}
