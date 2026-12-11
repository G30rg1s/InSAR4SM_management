package InSAR4SMCore.InSAR4SMDataAcquisition.AdministrativeBoundaries;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.*;
import java.util.zip.ZipFile;
import javax.xml.stream.*;

/** Reads Eurostat LAU 2024 / NUTS 2024 correspondences, not legal municipality definitions. */
public final class LAUNUTSCorrespondenceService {
    public static final String FILENAME = "EU-27-LAU-2024-NUTS-2024.xlsx";
    public static final URI DEFAULT_URI = URI.create(
            "https://ec.europa.eu/eurostat/documents/345175/501971/" + FILENAME
                    + "/12971f56-c035-dbab-4d9f-ff1dcc617bb3?t=1737036272863");
    private static final String REL_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships";
    private static final long MAX_DOWNLOAD = 64L * 1024 * 1024;
    private static final long MAX_XML = 256L * 1024 * 1024;
    private static final Set<String> EU = Set.of("BE","BG","CZ","DK","DE","EE","IE","EL","ES","FR","HR","IT","CY","LV","LT","LU","HU","MT","NL","AT","PL","PT","RO","SI","SK","FI","SE");

    public record Entry(String countryCode, String nationalCode, String euLauCode,
                        String nuts3Code, String nationalName, String latinName,
                        boolean validated) {}

    public record Result(Map<String, Entry> byEuLauCode, Map<String, Integer> countsByCountry,
                         Set<String> validatedCountries) {
        public Result {
            byEuLauCode = Map.copyOf(byEuLauCode);
            countsByCountry = Map.copyOf(countsByCountry);
            validatedCountries = Set.copyOf(validatedCountries);
        }
        public Optional<Entry> findValidated(String countryCode, String giscoId) {
            Entry e = byEuLauCode.get(giscoId);
            return e != null && e.validated() && e.countryCode().equals(countryCode)
                    ? Optional.of(e) : Optional.empty();
        }
        public Set<String> missingValidatedCountries(Set<String> requested) {
            Set<String> missing = new TreeSet<>(requested);
            missing.removeAll(validatedCountries);
            return Collections.unmodifiableSet(missing);
        }
    }

    /** Cache is validated before reuse. No database changes take place here. */
    public synchronized Result acquire(Path downloadDirectory, URI source, int maxAttempts,
                                       long retryDelayMs) throws IOException, InterruptedException {
        Objects.requireNonNull(source);
        if (!"https".equalsIgnoreCase(source.getScheme()) || maxAttempts < 1 || retryDelayMs < 0)
            throw new IllegalArgumentException("Invalid correspondence download configuration");
        Path directory = downloadDirectory.resolve("eurostat-2024");
        Files.createDirectories(directory);
        Path target = directory.resolve(FILENAME);
        if (Files.isRegularFile(target)) {
            try { return read(target); }
            catch (IOException invalid) { /* retain old file until a valid replacement is ready */ }
        }
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(30))
                .followRedirects(HttpClient.Redirect.NORMAL).build();
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
            Path tmp = Files.createTempFile(directory, "lau-nuts-", ".part");
            try {
                HttpRequest request = HttpRequest.newBuilder(source).timeout(Duration.ofMinutes(5)).GET().build();
                HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
                try (InputStream in = response.body(); var out = Files.newOutputStream(tmp)) {
                    if (response.statusCode() != 200) throw new IOException("Eurostat HTTP " + response.statusCode());
                    byte[] buffer = new byte[65536];
                    long bytes = 0;
                    for (int n; (n = in.read(buffer)) != -1;) {
                        if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                        bytes += n;
                        if (bytes > MAX_DOWNLOAD) throw new IOException("Correspondence file exceeds size limit");
                        out.write(buffer, 0, n);
                    }
                }
                Result result = read(tmp);
                try { Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
                catch (java.nio.file.AtomicMoveNotSupportedException ex) {
                    Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
                }
                return result;
            } catch (IOException ex) {
                if (attempt == maxAttempts) throw ex;
            } finally { Files.deleteIfExists(tmp); }
            Thread.sleep(retryDelayMs);
        }
        throw new IOException("Correspondence acquisition failed");
    }

    public Result read(Path workbook) throws IOException {
        if (!Files.isRegularFile(workbook) || Files.size(workbook) > MAX_DOWNLOAD)
            throw new IOException("Missing or oversized correspondence workbook: " + workbook);
        try (ZipFile zip = new ZipFile(workbook.toFile())) {
            Map<String, String> rels = relationships(zip);
            Map<String, String> sheets = sheets(zip, rels);
            List<String> strings = sharedStrings(zip);
            Set<String> validated = new HashSet<>();
            boolean[] yearConfirmed = {false};
            String overview = sheets.get("Overview");
            if (overview == null) throw new IOException("Missing Overview sheet");
            rows(zip, overview, strings, Set.of("A","F","G"), row -> {
                if ("Transmission of LAU 2024 lists".equals(row.get("A"))) { yearConfirmed[0] = true; return; }
                String code = row.getOrDefault("F", "");
                if (code.matches("[A-Z]{2}") && "validated".equalsIgnoreCase(row.get("G"))) validated.add(code);
            });
            if (!yearConfirmed[0]) throw new IOException("Expected LAU 2024 Overview heading");
            if (!validated.containsAll(EU)) throw new IOException("EU-27 code/name validation incomplete");
            Map<String, Entry> entries = new LinkedHashMap<>();
            Map<String, Integer> counts = new TreeMap<>();
            for (var sheet : sheets.entrySet()) {
                String code = sheet.getKey();
                if (!code.matches("[A-Z]{2}")) continue;
                boolean[] header = {false};
                int[] count = {0};
                rows(zip, sheet.getValue(), strings, Set.of("A","B","C","D","E"), row -> {
                    String a = row.getOrDefault("A", ""), b = row.getOrDefault("B", ""),
                            c = row.getOrDefault("C", ""), d = row.getOrDefault("D", ""), e = row.getOrDefault("E", "");
                    if (a.isBlank() && b.isBlank() && c.isBlank() && d.isBlank() && e.isBlank()) return;
                    if (!header[0]) {
                        if (!a.replace(" ", "").matches("NUTS3(CODE)?") || !"LAU CODE".equals(b)
                                || !"EU LAU CODE".equals(c) || !"LAU NAME NATIONAL".equals(d)
                                || !"LAU NAME LATIN".equals(e)) throw new IOException("Unexpected headers: " + code);
                        header[0] = true; return;
                    }
                    if (a.isBlank() && b.isBlank() && c.isBlank() && d.isBlank() && e.stripLeading().startsWith("*")) return;
                    if (c.isBlank()) throw new IOException("Missing LAU identifier in " + code);
                    if (!a.matches(code + "[A-Z0-9]{3}") || !c.startsWith(code + "_") || b.isBlank() || d.isBlank())
                        throw new IOException("Invalid correspondence: " + code + " / " + c + " / " + a);
                    Entry entry = new Entry(code, b, c, a, d, e, validated.contains(code));
                    if (entries.putIfAbsent(c, entry) != null) throw new IOException("Duplicate LAU: " + c);
                    count[0]++;
                });
                if (!header[0] || count[0] == 0) throw new IOException("Empty country sheet: " + code);
                counts.put(code, count[0]);
            }
            if (!counts.keySet().containsAll(EU) || entries.size() < 90000)
                throw new IOException("Incomplete LAU 2024 workbook");
            validated.retainAll(counts.keySet());
            return new Result(entries, counts, validated);
        } catch (XMLStreamException | IllegalArgumentException ex) {
            throw new IOException("Invalid correspondence workbook: " + workbook, ex);
        }
    }

    private static XMLStreamReader xml(InputStream in) throws XMLStreamException {
        XMLInputFactory f = XMLInputFactory.newFactory();
        f.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        f.setProperty("javax.xml.stream.isSupportingExternalEntities", false);
        return f.createXMLStreamReader(in);
    }

    private static InputStream part(ZipFile zip, String name) throws IOException {
        var entry = zip.getEntry(name);
        if (entry == null || entry.getSize() < 0 || entry.getSize() > MAX_XML)
            throw new IOException("Missing or oversized XLSX part: " + name);
        return zip.getInputStream(entry);
    }

    private static Map<String, String> relationships(ZipFile zip) throws IOException, XMLStreamException {
        Map<String, String> result = new HashMap<>();
        try (InputStream in = part(zip, "xl/_rels/workbook.xml.rels")) {
            XMLStreamReader r = xml(in);
            try {
                while (r.hasNext()) if (r.next() == XMLStreamConstants.START_ELEMENT && r.getLocalName().equals("Relationship")) {
                    String type = r.getAttributeValue(null, "Type");
                    if (type == null || !type.endsWith("/worksheet")) continue;
                    String target = r.getAttributeValue(null, "Target");
                    String path = target.startsWith("/") ? target.substring(1) : "xl/" + target;
                    if (!path.matches("xl/worksheets/[^/]+\\.xml")) throw new IOException("Invalid worksheet path");
                    result.put(r.getAttributeValue(null, "Id"), path);
                }
            } finally { r.close(); }
        }
        return result;
    }

    private static Map<String, String> sheets(ZipFile zip, Map<String, String> rels) throws IOException, XMLStreamException {
        Map<String, String> result = new LinkedHashMap<>();
        try (InputStream in = part(zip, "xl/workbook.xml")) {
            XMLStreamReader r = xml(in);
            try {
                while (r.hasNext()) if (r.next() == XMLStreamConstants.START_ELEMENT && r.getLocalName().equals("sheet")) {
                    String name = r.getAttributeValue(null, "name"), path = rels.get(r.getAttributeValue(REL_NS, "id"));
                    if (path == null || result.putIfAbsent(name, path) != null) throw new IOException("Invalid worksheet relationship: " + name);
                }
            } finally { r.close(); }
        }
        return result;
    }

    private static List<String> sharedStrings(ZipFile zip) throws IOException, XMLStreamException {
        List<String> result = new ArrayList<>();
        if (zip.getEntry("xl/sharedStrings.xml") == null) return result;
        try (InputStream in = part(zip, "xl/sharedStrings.xml")) {
            XMLStreamReader r = xml(in);
            try {
                StringBuilder value = null;
                while (r.hasNext()) {
                    int event = r.next();
                    if (event == XMLStreamConstants.START_ELEMENT) {
                        if (r.getLocalName().equals("si")) value = new StringBuilder();
                        else if (r.getLocalName().equals("t") && value != null) value.append(r.getElementText());
                    } else if (event == XMLStreamConstants.END_ELEMENT && r.getLocalName().equals("si")) {
                        result.add(value.toString()); value = null;
                    }
                }
            } finally { r.close(); }
        }
        return result;
    }

    @FunctionalInterface private interface RowConsumer { void accept(Map<String, String> row) throws IOException; }

    private static void rows(ZipFile zip, String path, List<String> strings, Set<String> wanted,
                             RowConsumer consumer) throws IOException, XMLStreamException {
        try (InputStream in = part(zip, path)) {
            XMLStreamReader r = xml(in);
            try {
                Map<String, String> row = new HashMap<>();
                String col = null, type = null;
                while (r.hasNext()) {
                    int event = r.next();
                    if (event == XMLStreamConstants.START_ELEMENT) {
                        switch (r.getLocalName()) {
                            case "row" -> row.clear();
                            case "c" -> {
                                String ref = r.getAttributeValue(null, "r");
                                col = ref == null ? null : ref.replaceFirst("[0-9]+$", "");
                                type = r.getAttributeValue(null, "t");
                            }
                            case "v", "t" -> {
                                if (col == null || !wanted.contains(col)) continue;
                                String v = r.getElementText();
                                if ("s".equals(type)) {
                                    int index = Integer.parseInt(v);
                                    if (index < 0 || index >= strings.size()) throw new IOException("Invalid shared string index");
                                    v = strings.get(index);
                                }
                                row.merge(col, v, String::concat);
                            }
                        }
                    } else if (event == XMLStreamConstants.END_ELEMENT) {
                        if (r.getLocalName().equals("c")) col = null;
                        else if (r.getLocalName().equals("row") && !row.isEmpty()) consumer.accept(row);
                    }
                }
            } finally { r.close(); }
        }
    }
}
