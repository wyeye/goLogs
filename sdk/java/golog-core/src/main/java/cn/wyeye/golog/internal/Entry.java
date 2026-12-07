package cn.wyeye.golog.internal;

import cn.wyeye.golog.Level;

/** One encoded record waiting in a queue. */
public final class Entry {

    /** Log or span. */
    public final EntryKind kind;
    /** Level used for the WARN+ queue reserve (ERROR spans use WARN). */
    public final Level level;
    /** Encoded JSON object of the record. */
    public final byte[] data;

    /** Creates an entry. */
    public Entry(EntryKind kind, Level level, byte[] data) {
        this.kind = kind;
        this.level = level;
        this.data = data;
    }

    /** Encoded size in bytes. */
    public int size() {
        return data.length;
    }
}
