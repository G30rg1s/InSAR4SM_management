package InSAR4SMCore.InSAR4SMExecution.Acquisition;

import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.BatchInputs;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.BatchOperationException;
import InSAR4SMCore.InSAR4SMExecution.Communication.InSAR4SMContainerConfiguration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.zip.ZipFile;
import java.util.zip.CRC32;
import InSAR4SMCore.InSAR4SMExecution.Acquisition.InSAR4SMDataBatchService.CoverageAssessment;
import java.util.regex.Pattern;

@Service
public class InSAR4SMLocalBatchReuseService {
    private static final System.Logger LOG = System.getLogger(InSAR4SMLocalBatchReuseService.class.getName());
    private static final Pattern CHIP = Pattern.compile(
            "NISAR_L2_PR_GSLC_[0-9]{3}_[0-9]{3}_[AD]_[0-9]{3}_[A-Za-z0-9_]+?_([0-9]{8}T[0-9]{6})_[0-9]{8}T[0-9]{6}_[A-Za-z0-9_]+_HH[.]npz");
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("uuuuMMdd'T'HHmmss")
            .withResolverStyle(java.time.format.ResolverStyle.STRICT);

    private final Path root;
    private final Path archive;
    private final Path container;
    private final boolean enabled;
    private final boolean replayCutoff;
    private final long reserve;

    public InSAR4SMLocalBatchReuseService(InSAR4SMContainerConfiguration configuration,
            @Value("${insar4sm.execution.local-batch-reuse.enabled:false}") boolean enabled,
            @Value("${insar4sm.execution.local-batch-reuse.directory}") String directory,
            @Value("${insar4sm.execution.local-batch-reuse.allow-snapshot-cutoff:false}") boolean replayCutoff,
            @Value("${insar4sm.storage.emergency-reserve-bytes:67108864}") long reserve) {
        this.root = Path.of(configuration.getManagementDataDirectory()).toAbsolutePath().normalize();
        this.archive = Path.of(directory).toAbsolutePath().normalize();
        this.container = Path.of(configuration.getContainerDataDirectory()).normalize();
        this.enabled = enabled;
        this.replayCutoff = replayCutoff;
        this.reserve = Math.max(0, reserve);
        if (enabled && (directory.isBlank() || root.startsWith(archive)
                || List.of("sar","dem","era5","processing","executions","results").stream()
                    .anyMatch(d -> archive.startsWith(root.resolve(d))))) {
            throw new IllegalArgumentException("Local batch backups require a separate directory.");
        }
    }

    private record FileCopy(Path source, Path target, long size) {}
    private record Plan(UUID sourceId, BatchInputs inputs, List<FileCopy> files) {}

    record Reused(BatchInputs inputs, CoverageAssessment coverage) {}

    Optional<Reused> tryReuse(InSAR4SMDataBatch batch, Instant start, Instant end,
            int margin, int minimum, BooleanSupplier stop, Function<BatchInputs, CoverageAssessment> verify) {
        if (!enabled || !Files.isDirectory(archive, LinkOption.NOFOLLOW_LINKS)) return Optional.empty();
        checkStop(stop);
        List<Path> sources;
        try {
            if (!archive.toRealPath().equals(archive) || !root.toRealPath().equals(root)) {
                throw new IOException("Non-canonical storage path");
            }
            List<Path> backups = new ArrayList<>();
            backups.add(archive);
            try (var children = Files.list(archive)) {
                children.filter(p -> Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS)).sorted().forEach(backups::add);
            }
            sources = new ArrayList<>();
            for (Path base : backups) {
                Path dir = base.resolve("executions/batches");
                if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS) || !dir.toRealPath().equals(dir)) continue;
                try (var paths = Files.list(dir)) {
                    paths.filter(p -> Files.isDirectory(p, LinkOption.NOFOLLOW_LINKS))
                            .sorted().forEach(sources::add);
                }
            }
        } catch (IOException | UncheckedIOException e) {
            LOG.log(System.Logger.Level.WARNING, "Cannot read local batch archive: {0}", e.getMessage());
            return Optional.empty();
        }
        List<Plan> plans = new ArrayList<>();
        for (Path source : sources) {
            checkStop(stop);
            try {
                Plan plan = plan(source, batch, start, end, margin, minimum);
                if (plan != null) plans.add(plan);
            } catch (IOException | IllegalArgumentException | DateTimeException | ArithmeticException e) {
                LOG.log(System.Logger.Level.WARNING, "Skipping incompatible backup {0}: {1}", source, e.getMessage());
            }
        }
        plans.sort(Comparator.comparing((Plan p) -> p.inputs().end()).reversed());
        for (Plan plan : plans) {
            checkStop(stop);
            List<Path> created = new ArrayList<>();
            boolean accepted = false;
            try {
                long bytes = plan.files().stream().mapToLong(FileCopy::size).reduce(0L, Math::addExact);
                if (Files.getFileStore(root).getUsableSpace() - reserve < bytes) continue;
                for (FileCopy file : plan.files()) copy(file, created, stop);
                checkStop(stop);
                CoverageAssessment coverage = verify.apply(plan.inputs());
                if (!coverage.fullyCovered()) continue;
                checkStop(stop);
                batch.setImportedFiles(created);
                accepted = true;
                LOG.log(System.Logger.Level.INFO, "Local batch {0} reused for {1} through {2}",
                        plan.sourceId(), batch.getBatchId(), plan.inputs().end());
                return Optional.of(new Reused(plan.inputs(), coverage));
            } catch (BatchOperationException e) {
                if (!e.getResult().isNoData()) throw e;
            } catch (IOException e) {
                checkStop(stop);
                LOG.log(System.Logger.Level.WARNING, "Skipping unavailable batch copy: {0}", e.getMessage());
            } finally {
                if (!accepted) removeCopies(created);
            }
        }
        return Optional.empty();
    }

    private Plan plan(Path source, InSAR4SMDataBatch batch, Instant start, Instant end,
                      int margin, int minimum) throws IOException {
        UUID previous = UUID.fromString(source.getFileName().toString());
        UUID active = batch.getBatchId();
        if (active.equals(previous)) return null;
        Path base = source.getParent().getParent().getParent();
        Path manifest = source.resolve("scheduler.properties");
        if (size(manifest) > 4_194_304) throw new IOException("Oversized checkpoint");
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(manifest, LinkOption.NOFOLLOW_LINKS)) {
            p.load(in);
        }
        if (!Set.of("1","2").contains(p.getProperty("version",""))
                || !previous.toString().equals(p.getProperty("batch"))
                || !batch.getTargetDate().toString().equals(p.getProperty("target"))
                || !Integer.toString(margin).equals(p.getProperty("input.margin"))
                || !Integer.toString(minimum).equals(p.getProperty("input.minimum"))) return null;
        Instant from = Instant.parse(p.getProperty("input.start",""));
        Instant until = Instant.parse(p.getProperty("input.end",""));
        Instant weather = Instant.parse(p.getProperty("input.era5End",""));
        if (from.isAfter(start) || !start.isBefore(weather) || weather.isAfter(until)
                || until.isAfter(end) || !until.atZone(ZoneOffset.UTC).toLocalDate().equals(batch.getTargetDate())
                || (!replayCutoff && !until.equals(end))) return null;

        int count = Integer.parseInt(p.getProperty("input.chips",""));
        if (count < minimum || count > p.size()) return null;
        List<FileCopy> files = new ArrayList<>();
        List<String> chips = new ArrayList<>();
        Set<String> names = new HashSet<>();
        Path original = Path.of("sar/batches", previous.toString(), "chips");
        Path destination = Path.of("sar/batches", active.toString(), "chips");
        Instant latest = null;
        for (int i = 0; i < count; i++) {
            String raw = p.getProperty("input.chip." + i, "");
            Path path = Path.of(raw);
            if (path.getFileName() == null) return null;
            String name = path.getFileName().toString();
            var matcher = CHIP.matcher(name);
            if (!container.resolve(original).resolve(name).toString().equals(raw)
                    || !matcher.matches() || !names.add(name)) return null;
            Instant time = LocalDateTime.parse(matcher.group(1), STAMP).toInstant(ZoneOffset.UTC);
            if (time.isBefore(from) || time.isAfter(until)) return null;
            if (time.isBefore(start)) continue;
            if (latest == null || time.isAfter(latest)) latest = time;
            Path chip = base.resolve(original).resolve(name);
            files.add(new FileCopy(chip, root.resolve(destination).resolve(name), size(chip)));
            chips.add(container.resolve(destination).resolve(name).toString());
        }
        if (chips.size() < minimum || latest == null || latest.isAfter(weather)) return null;
        for (String dataset : List.of("dem", "era5")) {
            String suffix = dataset.equals("dem") ? "dem.tif" : "ERA5/merged_ERA5.nc";
            Path path = base.resolve(dataset + "/batches").resolve(previous.toString()).resolve(suffix);
            Path target = root.resolve(dataset + "/batches").resolve(active.toString()).resolve(suffix);
            files.add(new FileCopy(path, target, size(path)));
        }
        return new Plan(previous, new BatchInputs(active, start, until, margin, minimum, chips, weather), files);
    }

    private static long size(Path path) throws IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) || !path.toRealPath().equals(path)
                || Files.size(path) == 0) throw new IOException("Missing or invalid " + path.getFileName());
        return Files.size(path);
    }

    private void copy(FileCopy file, List<Path> created, BooleanSupplier stop) throws IOException {
        checkStop(stop);
        Path parent = root;
        for (Path part : root.relativize(file.target().getParent())) {
            parent = parent.resolve(part);
            if (!Files.exists(parent, LinkOption.NOFOLLOW_LINKS)) {
                try { Files.createDirectory(parent); } catch (FileAlreadyExistsException ignored) {}
            }
            if (!Files.isDirectory(parent, LinkOption.NOFOLLOW_LINKS)) throw new IOException("Invalid batch path");
        }
        try (InputStream in = Files.newInputStream(file.source(), LinkOption.NOFOLLOW_LINKS);
             OutputStream out = Files.newOutputStream(file.target(), StandardOpenOption.CREATE_NEW)) {
            created.add(file.target());
            byte[] buffer = new byte[131072];
            for (int n; (n = in.read(buffer)) != -1;) {
                checkStop(stop);
                out.write(buffer, 0, n);
            }
        }
        if (size(file.target()) != file.size()) throw new IOException("Incomplete backup copy");
        if (file.target().toString().endsWith(".npz")) {
            try (ZipFile npz = new ZipFile(file.target().toFile())) {
                for (String key : List.of("chip","x","y","native_id","track","frame","date","polarization",
                        "datetime","epsg","dx","dy","x0","y0","freq_GHz","orbit_time","orbit_pos","orbit_vel")) {
                    var item = npz.getEntry(key + ".npy");
                    if (item == null || item.getSize() <= 0 || item.getSize() > 64L * 1024 * 1024)
                        throw new IOException("Invalid chip array " + key);
                    CRC32 crc = new CRC32();
                    try (InputStream input = npz.getInputStream(item)) {
                        byte[] block = new byte[32768];
                        long length = 0;
                        for (int n; (n = input.read(block)) != -1;) {
                            checkStop(stop);
                            length += n;
                            if (length > item.getSize()) throw new IOException("Oversized chip array");
                            crc.update(block, 0, n);
                        }
                        if (length != item.getSize() || crc.getValue() != item.getCrc())
                            throw new IOException("Damaged chip array " + key);
                    }
                }
            }
        }
    }

    void releaseCopies(InSAR4SMDataBatch batch) {
        removeCopies(batch.importedFiles());
        batch.setImportedFiles(List.of());
    }

    private void removeCopies(List<Path> files) {
        try {
            for (Path path : files) {
                if (!path.startsWith(root) || path.startsWith(archive)
                        || !path.getParent().toRealPath().equals(path.getParent())) {
                    throw new IOException("Unsafe batch cleanup path");
                }
                Files.deleteIfExists(path);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot roll back local batch import", e);
        }
    }

    private static void checkStop(BooleanSupplier stop) {
        if (Thread.currentThread().isInterrupted() || stop.getAsBoolean()) {
            throw new CancellationException("Local batch import stopped");
        }
    }
}
