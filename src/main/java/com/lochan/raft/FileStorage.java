package com.lochan.raft;

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Durable storage on disk.
 *
 * <ul>
 *   <li><b>meta</b>: term + votedFor. Written to a temp file and then atomically renamed, so a
 *       crash in the middle never leaves a half-written file.</li>
 *   <li><b>raft.log</b>: append-only. Each record = [length][CRC32 checksum][bytes]. On load,
 *       a record with a bad checksum or cut short (a crash during the write) ends the log.</li>
 * </ul>
 * {@code fsync=true} forces data onto the physical disk before returning (safe but slower).
 */
public class FileStorage implements Storage {

    private final Path dir, metaFile, logFile;
    private final boolean fsync;
    private final List<LogEntry> cache = new ArrayList<>();   // in-memory copy, for truncation
    private FileChannel logChannel;

    public FileStorage(Path dir, boolean fsync) {
        this.dir = dir;
        this.metaFile = dir.resolve("meta");
        this.logFile = dir.resolve("raft.log");
        this.fsync = fsync;
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized State load() {
        try {
            long term = 0;
            int votedFor = -1;
            if (Files.exists(metaFile)) {
                try (DataInputStream in = new DataInputStream(Files.newInputStream(metaFile))) {
                    term = in.readLong();
                    votedFor = in.readInt();
                }
            }
            cache.clear();
            long validBytes = 0;
            if (Files.exists(logFile)) {
                try (DataInputStream in = new DataInputStream(new java.io.BufferedInputStream(Files.newInputStream(logFile)))) {
                    while (true) {
                        int len;
                        long crc;
                        byte[] data;
                        try {
                            len = in.readInt();
                            crc = in.readLong();
                            if (len < 0 || len > 64 * 1024 * 1024) break;                // garbage length
                            data = new byte[len];
                            in.readFully(data);
                        } catch (EOFException eof) {
                            break;                                                     // torn write: record cut short by a crash
                        }
                        CRC32 c = new CRC32();
                        c.update(data);
                        if (c.getValue() != crc) break;                                    // corrupted record
                        cache.add(Codec.decodeEntry(data));
                        validBytes += 12 + len;
                    }
                }
            }
            logChannel = FileChannel.open(logFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            logChannel.truncate(validBytes);        // cut off any broken tail
            logChannel.position(validBytes);
            return new State(term, votedFor, new ArrayList<>(cache));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void saveTermAndVote(long term, int votedFor) {
        try {
            Path tmp = dir.resolve("meta.tmp");
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING);
                 DataOutputStream out = new DataOutputStream(java.nio.channels.Channels.newOutputStream(ch))) {
                out.writeLong(term);
                out.writeInt(votedFor);
                out.flush();
                if (fsync) ch.force(true);
            }
            Files.move(tmp, metaFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void append(List<LogEntry> entries) {
        if (entries.isEmpty()) return;
        try {
            java.io.ByteArrayOutputStream bos = new java.io.ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(bos));
            for (LogEntry e : entries) {
                byte[] data = Codec.encodeEntry(e);
                CRC32 c = new CRC32();
                c.update(data);
                out.writeInt(data.length);
                out.writeLong(c.getValue());
                out.write(data);
            }
            out.flush();
            logChannel.write(java.nio.ByteBuffer.wrap(bos.toByteArray()));   // one write for the whole batch
            if (fsync) logChannel.force(false);
            cache.addAll(entries);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void truncateFrom(long index) {
        // Rare (only when a follower's log conflicts with the leader's), so simply rewrite the file.
        while (cache.size() >= index) cache.remove(cache.size() - 1);
        try {
            logChannel.close();
            Files.deleteIfExists(logFile);
            logChannel = FileChannel.open(logFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            List<LogEntry> keep = new ArrayList<>(cache);
            cache.clear();
            append(keep);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public synchronized void close() throws IOException {
        if (logChannel != null) logChannel.close();
    }
}
