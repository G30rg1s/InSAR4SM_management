package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import InSAR4SMCore.InSAR4SMProgress.Visualization.ProgressService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import java.nio.file.*;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

import java.time.Duration;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;

@Slf4j
@Service
@RequiredArgsConstructor
public class GeographicFileService {

    private static final int BUFFER_SIZE = 128 * 1024;

    private final ProgressService progressService;

    private final Map<Path, Object> fileLocks =
            new ConcurrentHashMap<>();

    private final HttpClient httpClient =
            HttpClient.newBuilder()
                    .followRedirects(HttpClient.Redirect.NORMAL)
                    .connectTimeout(Duration.ofSeconds(30))
                    .build();

    public Path download(
            String url,
            Path destination
    ) throws IOException, InterruptedException {
        return download(url, destination, StandardCharsets.UTF_8);
    }

    public Path download(String url, Path destination, Charset zipCharset)
            throws IOException, InterruptedException {
        java.util.Objects.requireNonNull(zipCharset, "zipCharset");

        Path normalized = destination
                .toAbsolutePath()
                .normalize();

        Object lock = fileLocks.computeIfAbsent(
                normalized,
                path -> new Object()
        );

        synchronized (lock) {

            return downloadInternal(
                    url,
                    normalized,
                    zipCharset
            );
        }
    }

    private Path downloadInternal(
            String url,
            Path destination,
            Charset zipCharset
    ) throws IOException, InterruptedException {

        String key = downloadKey(destination);

        progressService.start(
                key,
                "Checking existing archive",
                -1,
                "bytes"
        );

        Path temporaryFile = null;

        try {

            Files.createDirectories(
                    destination.getParent()
            );

            if (isValidZip(destination, zipCharset)) {

                long size = Files.size(destination);

                progressService.start(
                        key,
                        "Download",
                        size,
                        "bytes"
                );

                progressService.skip(
                        key,
                        "Archive already available"
                );

                log.info(
                        "File already available: {}",
                        destination
                );

                return destination;
            }

            if (Files.exists(destination)) {

                log.warn(
                        "Invalid archive. Downloading again: {}",
                        destination
                );
            }

            temporaryFile = Files.createTempFile(
                    destination.getParent(),
                    "download-",
                    ".part"
            );

            log.info("Downloading: {}", url);

            HttpRequest request =
                    HttpRequest.newBuilder()
                            .uri(URI.create(url))
                            .timeout(Duration.ofHours(2))
                            .GET()
                            .build();

            HttpResponse<InputStream> response =
                    httpClient.send(
                            request,
                            HttpResponse.BodyHandlers
                                    .ofInputStream()
                    );

            try (InputStream input = response.body()) {

                if (response.statusCode() != 200) {

                    throw new IOException(
                            "HTTP error: "
                                    + response.statusCode()
                    );
                }

                long totalBytes = response.headers()
                        .firstValueAsLong("Content-Length")
                        .orElse(-1);

                progressService.start(
                        key,
                        "Downloading archive",
                        totalBytes,
                        "bytes"
                );

                long downloaded = 0;

                byte[] buffer =
                        new byte[BUFFER_SIZE];

                try (OutputStream output =
                             Files.newOutputStream(
                                     temporaryFile,
                                     StandardOpenOption.WRITE,
                                     StandardOpenOption
                                             .TRUNCATE_EXISTING
                             )) {

                    int bytesRead;

                    while ((bytesRead =
                            input.read(buffer)) != -1) {

                        if (Thread.currentThread()
                                .isInterrupted()) {

                            throw new InterruptedException(
                                    "Download interrupted."
                            );
                        }

                        output.write(
                                buffer,
                                0,
                                bytesRead
                        );

                        downloaded += bytesRead;

                        progressService.update(
                                key,
                                downloaded,
                                "Downloading archive"
                        );
                    }
                }

                if (totalBytes >= 0
                        && downloaded != totalBytes) {

                    throw new IOException(
                            "Incomplete download."
                    );
                }

                progressService.update(
                        key,
                        downloaded,
                        "Validating downloaded archive"
                );
            }

            if (!isValidZip(temporaryFile, zipCharset)) {

                throw new IOException(
                        "Invalid downloaded ZIP archive."
                );
            }

            moveFile(
                    temporaryFile,
                    destination
            );

            progressService.complete(
                    key,
                    "Download completed"
            );

            log.info(
                    "Download completed: {}",
                    destination
            );

            return destination;

        } catch (InterruptedException e) {

            Thread.currentThread().interrupt();

            progressService.fail(
                    key,
                    "Download interrupted"
            );

            throw e;

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    key,
                    e.getMessage()
            );

            log.error(
                    "Download failed: {}",
                    destination,
                    e
            );

            throw e;

        } finally {

            if (temporaryFile != null) {

                Files.deleteIfExists(
                        temporaryFile
                );
            }
        }
    }

    public Path extractZip(
            Path archive,
            Path destination
    ) throws IOException {
        return extractZip(archive, destination, StandardCharsets.UTF_8);
    }

    public Path extractZip(Path archive, Path destination, Charset zipCharset)
            throws IOException {
        java.util.Objects.requireNonNull(zipCharset, "zipCharset");

        Path normalizedArchive = archive
                .toAbsolutePath()
                .normalize();

        Path normalizedDestination = destination
                .toAbsolutePath()
                .normalize();

        Object archiveLock =
                fileLocks.computeIfAbsent(
                        normalizedArchive,
                        path -> new Object()
                );

        Object destinationLock =
                fileLocks.computeIfAbsent(
                        normalizedDestination,
                        path -> new Object()
                );

        synchronized (archiveLock) {

            synchronized (destinationLock) {

                return extractInternal(
                        normalizedArchive,
                        normalizedDestination,
                        zipCharset
                );
            }
        }
    }

    private Path extractInternal(
            Path archive,
            Path destination,
            Charset zipCharset
    ) throws IOException {

        String key = extractionKey(destination);

        progressService.start(
                key,
                "Checking extracted files",
                -1,
                "bytes"
        );

        Path marker = destination.resolve(
                ".extraction-complete"
        );

        try {

            Files.createDirectories(destination);

            try (ZipFile zip =
                         new ZipFile(archive.toFile(), zipCharset)) {

                long totalBytes =
                        getUncompressedSize(zip);

                if (Files.isRegularFile(marker)
                        && isExtractionValid(
                        zip,
                        destination
                )) {

                    progressService.start(
                            key,
                            "Extraction",
                            totalBytes,
                            "bytes"
                    );

                    progressService.skip(
                            key,
                            "Archive already extracted"
                    );

                    log.info(
                            "Archive already extracted: {}",
                            destination
                    );

                    return destination;
                }

                Files.deleteIfExists(marker);

                progressService.start(
                        key,
                        "Extracting archive",
                        totalBytes,
                        "bytes"
                );

                long extractedBytes = 0;

                byte[] buffer =
                        new byte[BUFFER_SIZE];

                var entries = zip.entries();

                while (entries.hasMoreElements()) {

                    ZipEntry entry =
                            entries.nextElement();

                    Path target = resolveEntry(
                            destination,
                            entry
                    );

                    if (entry.isDirectory()) {

                        Files.createDirectories(target);

                        continue;
                    }

                    Files.createDirectories(
                            target.getParent()
                    );

                    if (isExtractedFileValid(
                            target,
                            entry
                    )) {

                        extractedBytes +=
                                Files.size(target);

                        progressService.update(
                                key,
                                extractedBytes,
                                "Reusing: "
                                        + entry.getName()
                        );

                        continue;
                    }

                    Path temporaryFile =
                            Files.createTempFile(
                                    target.getParent(),
                                    "extract-",
                                    ".part"
                            );

                    CRC32 crc = new CRC32();

                    long entryBytes = 0;

                    try {

                        try (
                                InputStream input =
                                        zip.getInputStream(entry);

                                OutputStream output =
                                        Files.newOutputStream(
                                                temporaryFile,
                                                StandardOpenOption.WRITE,
                                                StandardOpenOption
                                                        .TRUNCATE_EXISTING
                                        )
                        ) {

                            int bytesRead;

                            while ((bytesRead =
                                    input.read(buffer)) != -1) {

                                if (Thread.currentThread()
                                        .isInterrupted()) {

                                    throw new IOException(
                                            "Extraction interrupted."
                                    );
                                }

                                output.write(
                                        buffer,
                                        0,
                                        bytesRead
                                );

                                crc.update(
                                        buffer,
                                        0,
                                        bytesRead
                                );

                                entryBytes += bytesRead;

                                extractedBytes += bytesRead;

                                progressService.update(
                                        key,
                                        extractedBytes,
                                        "Extracting: "
                                                + entry.getName()
                                );
                            }
                        }

                        if (entry.getSize() >= 0
                                && entryBytes
                                != entry.getSize()) {

                            throw new IOException(
                                    "Invalid extracted file size: "
                                            + entry.getName()
                            );
                        }

                        if (entry.getCrc() >= 0
                                && crc.getValue()
                                != entry.getCrc()) {

                            throw new IOException(
                                    "CRC validation failed: "
                                            + entry.getName()
                            );
                        }

                        moveFile(
                                temporaryFile,
                                target
                        );

                    } finally {

                        Files.deleteIfExists(
                                temporaryFile
                        );
                    }
                }
            }

            Files.createFile(marker);

            progressService.complete(
                    key,
                    "Extraction completed"
            );

            log.info(
                    "Extraction completed: {}",
                    destination
            );

            return destination;

        } catch (IOException | RuntimeException e) {

            progressService.fail(
                    key,
                    e.getMessage()
            );

            log.error(
                    "Extraction failed: {}",
                    destination,
                    e
            );

            throw e;
        }
    }

    private boolean isValidZip(Path archive, Charset zipCharset) {

        if (!Files.isRegularFile(archive)) {

            return false;
        }

        try (ZipFile zip =
                     new ZipFile(archive.toFile(), zipCharset)) {

            if (zip.size() == 0) {

                return false;
            }

            byte[] buffer =
                    new byte[BUFFER_SIZE];

            var entries = zip.entries();

            boolean containsFiles = false;

            while (entries.hasMoreElements()) {

                ZipEntry entry =
                        entries.nextElement();

                if (entry.isDirectory()) {

                    continue;
                }

                containsFiles = true;

                CRC32 crc = new CRC32();

                long bytes = 0;

                try (InputStream input =
                             zip.getInputStream(entry)) {

                    int bytesRead;

                    while ((bytesRead =
                            input.read(buffer)) != -1) {

                        crc.update(
                                buffer,
                                0,
                                bytesRead
                        );

                        bytes += bytesRead;
                    }
                }

                if (entry.getSize() >= 0
                        && bytes != entry.getSize()) {

                    return false;
                }

                if (entry.getCrc() >= 0
                        && crc.getValue()
                        != entry.getCrc()) {

                    return false;
                }
            }

            return containsFiles;

        } catch (IOException e) {

            return false;
        }
    }

    private boolean isExtractionValid(
            ZipFile zip,
            Path destination
    ) throws IOException {

        var entries = zip.entries();

        boolean containsFiles = false;

        while (entries.hasMoreElements()) {

            ZipEntry entry =
                    entries.nextElement();

            Path target = resolveEntry(
                    destination,
                    entry
            );

            if (entry.isDirectory()) {

                if (!Files.isDirectory(target)) {

                    return false;
                }

                continue;
            }

            containsFiles = true;

            if (!isExtractedFileValid(
                    target,
                    entry
            )) {

                return false;
            }
        }

        return containsFiles;
    }

    private boolean isExtractedFileValid(
            Path target,
            ZipEntry entry
    ) {

        try {

            if (!Files.isRegularFile(target)) {

                return false;
            }

            if (entry.getSize() >= 0
                    && Files.size(target)
                    != entry.getSize()) {

                return false;
            }

            CRC32 crc = new CRC32();

            byte[] buffer =
                    new byte[BUFFER_SIZE];

            try (InputStream input =
                         Files.newInputStream(target)) {

                int bytesRead;

                while ((bytesRead =
                        input.read(buffer)) != -1) {

                    crc.update(
                            buffer,
                            0,
                            bytesRead
                    );
                }
            }

            return entry.getCrc() >= 0
                    && crc.getValue()
                    == entry.getCrc();

        } catch (IOException e) {

            return false;
        }
    }

    private long getUncompressedSize(
            ZipFile zip
    ) {

        long total = 0;

        var entries = zip.entries();

        while (entries.hasMoreElements()) {

            ZipEntry entry =
                    entries.nextElement();

            if (!entry.isDirectory()) {

                if (entry.getSize() < 0) {

                    return -1;
                }

                total += entry.getSize();
            }
        }

        return total;
    }

    private Path resolveEntry(
            Path destination,
            ZipEntry entry
    ) throws IOException {

        Path target = destination
                .resolve(entry.getName())
                .normalize();

        if (!target.startsWith(destination)) {

            throw new IOException(
                    "Invalid ZIP entry: "
                            + entry.getName()
            );
        }

        return target;
    }

    private void moveFile(
            Path source,
            Path destination
    ) throws IOException {

        try {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE
            );

        } catch (AtomicMoveNotSupportedException e) {

            Files.move(
                    source,
                    destination,
                    StandardCopyOption.REPLACE_EXISTING
            );
        }
    }

    public String downloadKey(Path destination) {

        return "download:"
                + destination
                .toAbsolutePath()
                .normalize();
    }

    public String extractionKey(Path destination) {

        return "extraction:"
                + destination
                .toAbsolutePath()
                .normalize();
    }
}