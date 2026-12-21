package InSAR4SMCore.InSAR4SMExecution.Logging;

import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** Bounded access to application-owned diagnostic files. */
@Service
public class InSAR4SMLogService {
    private static final int MAX_LINES = 2000;
    private static final int MAX_BYTES = 2 * 1024 * 1024;
    private final Path dataRoot;

    public enum Source {
        PYTHON("logs/python/insar4sm.log"),
        MANAGEMENT("logs/management/management.log");

        private final String relativePath;
        Source(String relativePath) { this.relativePath = relativePath; }
    }

    public record LogTail(Source source, boolean available, List<String> lines,
                          boolean truncated, Instant readAt) { }

    public InSAR4SMLogService(InSAR4SMContainerConfiguration configuration) {
        dataRoot = Path.of(configuration.getManagementDataDirectory())
                .toAbsolutePath().normalize();
    }

    /** Read only complete lines from the current file, oldest first. */
    public synchronized LogTail tail(Source source, int requestedLines) throws IOException {
        if (source == null || requestedLines < 1 || requestedLines > MAX_LINES) {
            throw new IllegalArgumentException("Invalid log source or line limit.");
        }
        Path file = dataRoot.resolve(source.relativePath).normalize();
        try {
            Path root = dataRoot.toRealPath();
            Path parent = file.getParent().toRealPath();
            if (!parent.startsWith(root) || Files.isSymbolicLink(file)) {
                throw new IOException("Invalid diagnostic log location.");
            }
            Path safeFile = parent.resolve(file.getFileName());
            if (!Files.isRegularFile(safeFile, LinkOption.NOFOLLOW_LINKS)) {
                return empty(source);
            }
            try (SeekableByteChannel channel = Files.newByteChannel(safeFile,
                    StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
                long size = channel.size();
                long offset = Math.max(0, size - MAX_BYTES);
                channel.position(offset);
                ByteBuffer buffer = ByteBuffer.allocate((int) (size - offset));
                while (buffer.hasRemaining()) {
                    if (channel.read(buffer) <= 0) break;
                }
                byte[] bytes = buffer.array();
                int end = buffer.position();
                int start = 0;
                if (offset > 0) {
                    while (start < end && bytes[start] != '\n') start++;
                    if (start < end) start++;
                }
                // Ignore a concurrent writer's unfinished last line.
                while (end > start && bytes[end - 1] != '\n') end--;
                List<String> lines = new ArrayList<>();
                int lineStart = start;
                for (int i = start; i < end; i++) {
                    if (bytes[i] == '\n') {
                        int lineEnd = i;
                        if (lineEnd > lineStart && bytes[lineEnd - 1] == '\r') lineEnd--;
                        lines.add(new String(bytes, lineStart, lineEnd - lineStart,
                                StandardCharsets.UTF_8));
                        lineStart = i + 1;
                    }
                }
                boolean truncated = offset > 0 || lines.size() > requestedLines;
                int first = Math.max(0, lines.size() - requestedLines);
                return new LogTail(source, true,
                        List.copyOf(lines.subList(first, lines.size())), truncated, Instant.now());
            }
        } catch (NoSuchFileException missingOrRotated) {
            return empty(source);
        }
    }

    public record ClearResult(int clearedFiles, Instant clearedAt) { }

    /** Clear only the configured diagnostic files and their known rotated backups.
     * Truncate rather than unlink active files so open appenders can continue writing.
     */
    public synchronized ClearResult clearAll() throws IOException {
        List<Path> targets = new ArrayList<>();
        Path root = dataRoot.toRealPath();
        for (Source source : Source.values()) {
            Path file = dataRoot.resolve(source.relativePath).normalize();
            Path parent;
            try {
                parent = file.getParent().toRealPath();
            } catch (NoSuchFileException missing) {
                continue;
            }
            if (!parent.startsWith(root)) {
                throw new IOException("Invalid diagnostic log location.");
            }
            for (int i = 0; i <= 3; i++) {
                Path target = parent.resolve(file.getFileName().toString()
                        + (i == 0 ? "" : "." + i));
                if (Files.isSymbolicLink(target)) {
                    throw new IOException("Invalid diagnostic log location.");
                }
                if (Files.notExists(target, LinkOption.NOFOLLOW_LINKS)) continue;
                if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("Invalid diagnostic log file.");
                }
                targets.add(target);
            }
        }
        int cleared = 0;
        for (Path target : targets) {
            try (SeekableByteChannel channel = Files.newByteChannel(target,
                    StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS)) {
                channel.truncate(0);
                cleared++;
            } catch (NoSuchFileException missingOrRotated) {
                // A concurrent rotation may have removed the file.
            }
        }
        return new ClearResult(cleared, Instant.now());
    }

    private LogTail empty(Source source) {
        return new LogTail(source, false, List.of(), false, Instant.now());
    }
}
