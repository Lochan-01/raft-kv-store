package com.lochan.raft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Turns messages and log entries into bytes (for the network and the disk) and back.
 * A small hand-written binary format: compact, fast, and no library needed.
 */
public final class Codec {

    private Codec() { }

    // ------------------------------------------------------------------ commands / entries
    static void writeCommand(DataOutputStream out, Command c) throws IOException {
        out.writeByte(c.op().ordinal());
        out.writeUTF(c.key());
        writeNullable(out, c.value());
        writeNullable(out, c.expected());
        out.writeLong(c.clientId());
        out.writeLong(c.seq());
    }

    static Command readCommand(DataInputStream in) throws IOException {
        Command.Op op = Command.Op.values()[in.readByte()];
        return new Command(op, in.readUTF(), readNullable(in), readNullable(in), in.readLong(), in.readLong());
    }

    static void writeEntry(DataOutputStream out, LogEntry e) throws IOException {
        out.writeLong(e.term());
        writeCommand(out, e.command());
    }

    static LogEntry readEntry(DataInputStream in) throws IOException {
        return new LogEntry(in.readLong(), readCommand(in));
    }

    public static byte[] encodeEntry(LogEntry e) {
        return bytes(out -> writeEntry(out, e));
    }

    public static LogEntry decodeEntry(byte[] data) {
        try {
            return readEntry(new DataInputStream(new ByteArrayInputStream(data)));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ------------------------------------------------------------------ messages
    public static byte[] encode(Message m) {
        return bytes(out -> {
            switch (m) {
                case Message.RequestVote v -> {
                    out.writeByte(1); out.writeInt(v.from()); out.writeLong(v.term());
                    out.writeLong(v.lastLogIndex()); out.writeLong(v.lastLogTerm());
                }
                case Message.VoteReply v -> {
                    out.writeByte(2); out.writeInt(v.from()); out.writeLong(v.term()); out.writeBoolean(v.granted());
                }
                case Message.AppendEntries a -> {
                    out.writeByte(3); out.writeInt(a.from()); out.writeLong(a.term());
                    out.writeLong(a.prevLogIndex()); out.writeLong(a.prevLogTerm()); out.writeLong(a.leaderCommit());
                    out.writeInt(a.entries().size());
                    for (LogEntry e : a.entries()) writeEntry(out, e);
                }
                case Message.AppendReply r -> {
                    out.writeByte(4); out.writeInt(r.from()); out.writeLong(r.term()); out.writeBoolean(r.success());
                    out.writeLong(r.matchIndex()); out.writeLong(r.conflictIndex()); out.writeLong(r.conflictTerm());
                }
            }
        });
    }

    public static Message decode(byte[] data) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
            int type = in.readByte();
            return switch (type) {
                case 1 -> new Message.RequestVote(in.readInt(), in.readLong(), in.readLong(), in.readLong());
                case 2 -> new Message.VoteReply(in.readInt(), in.readLong(), in.readBoolean());
                case 3 -> {
                    int from = in.readInt();
                    long term = in.readLong(), prevIdx = in.readLong(), prevTerm = in.readLong(), commit = in.readLong();
                    int n = in.readInt();
                    List<LogEntry> entries = new ArrayList<>(n);
                    for (int i = 0; i < n; i++) entries.add(readEntry(in));
                    yield new Message.AppendEntries(from, term, prevIdx, prevTerm, entries, commit);
                }
                case 4 -> new Message.AppendReply(in.readInt(), in.readLong(), in.readBoolean(),
                        in.readLong(), in.readLong(), in.readLong());
                default -> throw new IOException("unknown message type " + type);
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ------------------------------------------------------------------ helpers
    private interface Writer { void write(DataOutputStream out) throws IOException; }

    private static byte[] bytes(Writer w) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream(128);
            DataOutputStream out = new DataOutputStream(bos);
            w.write(out);
            out.flush();
            return bos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void writeNullable(DataOutputStream out, String s) throws IOException {
        out.writeBoolean(s != null);
        if (s != null) out.writeUTF(s);
    }

    private static String readNullable(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readUTF() : null;
    }
}
