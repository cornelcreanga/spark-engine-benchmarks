package dev.sparkbench.benchmarks;

import dev.sparkbench.core.Json;

import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Opt-in file: implementation for one sequential local Spark diagnostic in a single JVM.
 * Records ranges returned through Hadoop's stream API, including metadata and repeated reads.
 */
public final class LocalReadTrace extends LocalFileSystem {
    private static Map<String, Reads> active;

    private static final class Reads {
        long calls;
        long bytes;
        final List<long[]> ranges = new ArrayList<>();

        synchronized void add(long pos, int count) {
            if (count < 1) return;
            calls++;
            bytes += count;
            // Keep sequential small reads compact. Preserve duplicate ranges.
            if (!ranges.isEmpty()) {
                long[] last = ranges.get(ranges.size() - 1);
                if (last[1] == pos) {
                    last[1] += count;
                    return;
                }
            }
            ranges.add(new long[] {pos, pos + count});
        }

        synchronized Map<String, Object> snapshot() {
            return Map.of("calls", calls, "bytes", bytes, "ranges", ranges);
        }
    }

    public static synchronized void begin() {
        if (active != null) throw new IllegalStateException("Overlapping local traces");
        active = new LinkedHashMap<>();
    }

    public static synchronized String finish() {
        if (active == null) throw new IllegalStateException("No local trace");
        Map<String, Object> result = new LinkedHashMap<>();
        active.forEach((path, reads) -> result.put(path, reads.snapshot()));
        active = null;
        return Json.encode(result);
    }

    private static synchronized Reads track(Path path) {
        if (active == null || !path.getName().endsWith(".parquet")) return null;
        return active.computeIfAbsent(path.toUri().getPath(), unused -> new Reads());
    }

    @Override
    public FSDataInputStream open(Path path, int bufferSize) throws IOException {
        FSDataInputStream input = super.open(path, bufferSize);
        Reads reads = track(path);
        if (reads == null) return input;
        return new FSDataInputStream(
                new FSInputStream() {
                    @Override
                    public int read() throws IOException {
                        long position = input.getPos();
                        int value = input.read();
                        if (value >= 0) reads.add(position, 1);
                        return value;
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        long position = input.getPos();
                        int count = input.read(b, off, len);
                        reads.add(position, count);
                        return count;
                    }

                    @Override
                    public int read(long pos, byte[] b, int off, int len) throws IOException {
                        int count = input.read(pos, b, off, len);
                        reads.add(pos, count);
                        return count;
                    }

                    @Override
                    public void seek(long pos) throws IOException {
                        input.seek(pos);
                    }

                    @Override
                    public long getPos() throws IOException {
                        return input.getPos();
                    }

                    @Override
                    public boolean seekToNewSource(long pos) throws IOException {
                        return input.seekToNewSource(pos);
                    }

                    @Override
                    public int available() throws IOException {
                        return input.available();
                    }

                    @Override
                    public long skip(long count) throws IOException {
                        return input.skip(count);
                    }

                    @Override
                    public void close() throws IOException {
                        input.close();
                    }
                });
    }
}
