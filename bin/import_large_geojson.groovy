import qupath.lib.objects.PathObject
import qupath.lib.io.GsonTools
import qupath.lib.measurements.MeasurementList
import com.google.gson.Gson
import com.google.gson.JsonObject
import com.google.gson.TypeAdapter
import com.google.gson.JsonElement
import com.google.gson.stream.JsonReader
import com.google.gson.stream.JsonToken
import groovy.transform.CompileStatic
import java.lang.reflect.Field
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.Callable
import java.util.concurrent.Future
import java.util.zip.GZIPInputStream
import qupath.lib.objects.PathDetectionObject
import qupath.lib.objects.PathAnnotationObject
import org.slf4j.LoggerFactory

// ============================================================
// PARSING
// ============================================================

/**
 * Splits the features of a GeoJSON stream into byte arrays, one per feature, without parsing them.
 * Accepts a FeatureCollection or a bare array of features. Only brackets and strings are followed,
 * so this is much faster than a JSON parser, and the features can be parsed on several threads.
 */
@CompileStatic
class FeatureSplitter {

    private final InputStream input
    private final byte[] buffer = new byte[1 << 20]
    private int position = 0
    private int limit = 0
    private byte[] feature = new byte[1 << 16]

    FeatureSplitter(InputStream input) throws IOException {
        this.input = input
        int c = nextToken()
        if (c == 0xEF && next() == 0xBB && next() == 0xBF)  // UTF-8 byte order mark
            c = nextToken()
        if (c == (int) ('[' as char))
            return
        if (c != (int) ('{' as char))
            throw new IOException("Unexpected JSON structure: the file must start with an object or an array")
        findFeatures()
    }

    /** Bytes of the next feature, or null after the last one. */
    byte[] nextFeature() throws IOException {
        int c = nextToken()
        if (c == (int) (',' as char))
            c = nextToken()
        if (c == (int) (']' as char))
            return null
        if (c < 0)
            throw new IOException("The file ends before the end of the features")
        if (c != (int) ('{' as char))
            throw new IOException("Expected a feature, found '" + (char) c + "'")
        int length = 0
        int depth = 0
        boolean inString = false
        boolean escaped = false
        while (true) {
            if (length == feature.length)
                feature = Arrays.copyOf(feature, length * 2)
            feature[length++] = (byte) c
            if (inString) {
                if (escaped)
                    escaped = false
                else if (c == 92)  // backslash
                    escaped = true
                else if (c == 34)  // double quote
                    inString = false
            } else if (c == 34) {
                inString = true
            } else if (c == 123 || c == 91) {  // { [
                depth++
            } else if (c == 125 || c == 93) {  // } ]
                depth--
                if (depth == 0)
                    return Arrays.copyOf(feature, length)
            }
            c = next()
            if (c < 0)
                throw new IOException("The file ends inside a feature")
        }
    }

    /** Move to the start of the "features" array of the root object. */
    private void findFeatures() throws IOException {
        int depth = 1
        while (true) {
            int c = nextToken()
            if (c < 0)
                throw new IOException("The file has no 'features' array")
            if (c == 34) {
                String text = readString()
                if (depth == 1 && text == 'features') {
                    c = nextToken()
                    if (c == (int) (':' as char)) {
                        if (nextToken() != (int) ('[' as char))
                            throw new IOException("'features' is not an array")
                        return
                    }
                }
            } else if (c == 123 || c == 91) {
                depth++
            } else if (c == 125 || c == 93) {
                depth--
                if (depth == 0)
                    throw new IOException("The file has no 'features' array")
            }
        }
    }

    private String readString() throws IOException {
        def bytes = new ByteArrayOutputStream()
        boolean escaped = false
        while (true) {
            int c = next()
            if (c < 0)
                throw new IOException("The file ends inside a string")
            if (!escaped && c == 34)
                return bytes.toString('UTF-8')
            escaped = !escaped && c == 92
            bytes.write(c)
        }
    }

    private int nextToken() throws IOException {
        int c = next()
        while (c == 32 || c == 10 || c == 13 || c == 9)
            c = next()
        return c
    }

    private int next() throws IOException {
        if (position == limit) {
            limit = input.read(buffer, 0, buffer.length)
            position = 0
            if (limit <= 0) {
                limit = 0
                return -1
            }
        }
        return buffer[position++] & 0xFF
    }
}

/**
 * Converts one GeoJSON feature to a PathObject.
 *
 * QuPath (0.6 to 0.7) adds measurements one at a time, and each time searches the list of names for
 * the new name. With thousands of measurements per cell this takes most of the import time. Cells
 * from one file normally have the same names in the same order, so here QuPath reads the first
 * object with a given list of names, and later objects share that list and only get their own values.
 *
 * This sets private fields of QuPath's measurement list, because there is no public method for it.
 * If the fields are not as expected (another QuPath version), or a feature has unusual values,
 * QuPath reads the whole feature as before. The result is the same.
 */
@CompileStatic
class FeatureParser {

    private final Gson gson = GsonTools.getInstance()
    private final TypeAdapter<JsonElement> elements = gson.getAdapter(JsonElement.class)
    private final Map<List<String>, MeasurementList> templates = new ConcurrentHashMap<>()
    private Class<?> listClass
    private Field names, namesUnmodifiable, nameMap, closed, values
    /** Reason that the fast method is not used, or null. */
    final String unavailable

    FeatureParser(boolean fast) {
        String reason = fast ? null : 'switched off'
        if (fast) {
            try {
                listClass = Class.forName('qupath.lib.measurements.NumericMeasurementList$FloatList')
                Class<?> parent = listClass.getSuperclass()
                names = field(parent, 'names', List.class)
                namesUnmodifiable = field(parent, 'namesUnmodifiable', List.class)
                nameMap = field(parent, 'map', Map.class)
                closed = field(parent, 'isClosed', boolean.class)
                values = field(listClass, 'values', float[].class)
            } catch (Exception | LinkageError e) {
                reason = e.toString()
            }
        }
        unavailable = reason
    }

    private static Field field(Class<?> type, String name, Class<?> expected) {
        Field f = type.getDeclaredField(name)
        if (f.getType() != expected)
            throw new NoSuchFieldException("${name} has type ${f.getType()}")
        f.setAccessible(true)
        return f
    }

    PathObject parse(byte[] json) throws IOException {
        if (unavailable == null) {
            PathObject pathObject = parseFast(json)
            if (pathObject != null)
                return pathObject
        }
        return gson.fromJson(new String(json, StandardCharsets.UTF_8), PathObject.class)
    }

    /** Returns null if QuPath should read this feature. */
    private PathObject parseFast(byte[] json) throws IOException {
        def reader = new JsonReader(new InputStreamReader(new ByteArrayInputStream(json), StandardCharsets.UTF_8))
        def featureNames = new ArrayList<String>(templates.isEmpty() ? 16 : templates.keySet().iterator().next().size())
        float[] featureValues = new float[Math.max(16, featureNames.size())]
        def feature = new JsonObject()
        reader.beginObject()
        while (reader.hasNext()) {
            String key = reader.nextName()
            if (key == 'properties' && reader.peek() == JsonToken.BEGIN_OBJECT) {
                def properties = new JsonObject()
                reader.beginObject()
                while (reader.hasNext()) {
                    String property = reader.nextName()
                    if (property == 'measurements' && reader.peek() == JsonToken.BEGIN_OBJECT) {
                        reader.beginObject()
                        while (reader.hasNext()) {
                            featureNames.add(reader.nextName())
                            JsonToken token = reader.peek()
                            double value
                            if (token == JsonToken.NUMBER)
                                value = reader.nextDouble()
                            else if (token == JsonToken.STRING && reader.nextString() == 'NaN')
                                value = Double.NaN
                            else
                                return null
                            if (featureNames.size() > featureValues.length)
                                featureValues = Arrays.copyOf(featureValues, featureValues.length * 2)
                            featureValues[featureNames.size() - 1] = (float) value
                        }
                        reader.endObject()
                    } else {
                        properties.add(property, elements.read(reader))
                    }
                }
                reader.endObject()
                feature.add(key, properties)
            } else {
                feature.add(key, elements.read(reader))
            }
        }
        reader.endObject()

        if (featureNames.isEmpty())
            return null
        MeasurementList template = templates.get(featureNames)
        if (template == null) {
            // First object with these names: let QuPath read it, and keep its list if it can be shared
            PathObject first = gson.fromJson(new String(json, StandardCharsets.UTF_8), PathObject.class)
            MeasurementList list = first.getMeasurementList()
            list.close()
            if (listClass.isInstance(list) && list.getNames() == featureNames)
                templates.putIfAbsent(new ArrayList<String>(featureNames), list)
            return first
        }
        PathObject pathObject = gson.fromJson(feature, PathObject.class)
        MeasurementList list = pathObject.getMeasurementList()
        if (!listClass.isInstance(list) || !list.isEmpty())
            return null
        synchronized (list) {
            names.set(list, names.get(template))
            namesUnmodifiable.set(list, namesUnmodifiable.get(template))
            nameMap.set(list, nameMap.get(template))
            values.set(list, Arrays.copyOf(featureValues, featureNames.size()))
            closed.setBoolean(list, true)
        }
        return pathObject
    }
}

// ============================================================
// LOGGING
// ============================================================
// Route all script output through slf4j/logback rather than the scripting
// `print` builtin. QuPath's per-image batch runner (0.7+) captures a script's
// stdout and only emits it when the script returns normally — so any output
// produced before this script's `System.exit` (used below to skip the
// remaining project images) is silently discarded. logback's ConsoleAppender
// holds the original stdout and bypasses that capture, so log lines survive the
// exit and reach the per-image .log file that is this pipeline's only artifact.
def log = LoggerFactory.getLogger('import_large_geojson')

// ============================================================
// CONFIGURATION (from environment variables set by Nextflow)
// ============================================================

def envVars = System.getenv()

def geojsonDir    = envVars.getOrDefault('GEOJSON_DIR', '')
def clearRaw      = envVars.getOrDefault('CLEAR_EXISTING', 'true').trim().toLowerCase()
def clearExisting = (clearRaw == '1' || clearRaw == 'true' || clearRaw == 'yes' || clearRaw == 'y')
def filePattern   = envVars.getOrDefault('FILE_PATTERN', '{stem}.geojson')

// Skip resolveHierarchy if all objects are flat detections (no parent-child nesting).
// resolveHierarchy() is O(n^2) and is the single biggest bottleneck at scale.
// Set RESOLVE_HIERARCHY=false in Nextflow env for a major speedup.
def resolveHierarchyRaw = envVars.getOrDefault('RESOLVE_HIERARCHY', 'true').trim().toLowerCase()
def doResolveHierarchy  = (resolveHierarchyRaw == '1' || resolveHierarchyRaw == 'true' || resolveHierarchyRaw == 'yes')

// Read measurements with FeatureParser (see above). Set FAST_PARSING=false to use only QuPath's parser.
def fastParsing = envVars.getOrDefault('FAST_PARSING', 'true').trim().toLowerCase() in ['1', 'true', 'yes', 'y']

if (!geojsonDir) {
    log.error "GEOJSON_DIR environment variable is not set."
    return
}

def geojsonDirFile = new File(geojsonDir)
if (!geojsonDirFile.exists() || !geojsonDirFile.isDirectory()) {
    log.error "GeoJSON directory does not exist or is not a directory: ${geojsonDir}"
    return
}

// ============================================================
// MAIN — QuPath runs this script once per image in batch mode
// ============================================================

def imageName = getProjectEntry()?.getImageName() ?: '(unknown image)'

// Strip extension to get stem (handles .ome.tif, .ome.tiff, .tiff, etc.)
def stem = imageName
    .replaceAll(/(?i)\.ome\.tiff?$/, "")
    .replaceAll(/\.[^.]+$/, "")

// Per-image parallelism: if IMAGE_STEM is set, only process the matching image.
// This allows Nextflow to launch one QuPath process per image concurrently.
// Match by checking imageName == targetStem (no extension) or imageName starts with targetStem + '.'
// This handles dots in image stems (e.g. "01041-2.1_Scan1") that confuse naive extension-stripping.
def targetStem = envVars.getOrDefault('IMAGE_STEM', '')
def matchedTarget = false
if (targetStem) {
    def imageMatchesStem = (imageName == targetStem) || imageName.startsWith(targetStem + '.')
    if (!imageMatchesStem) {
        log.info "  Skipping '${imageName}' (does not match target stem '${targetStem}')"
        return
    }
    matchedTarget = true
}

// When targetStem is set, use it directly for the GeoJSON lookup — it is derived from
// the actual GeoJSON filename and is more reliable than the stem extracted from the
// QuPath image name (which can be wrong when the name contains dots).
def effectiveStem = targetStem ?: stem

// Build expected GeoJSON filename from pattern
def geojsonFileName = filePattern.replace('{stem}', effectiveStem)
def geojsonFile = new File(geojsonDirFile, geojsonFileName)

// Also check for gzipped variant
if (!geojsonFile.exists() && !geojsonFileName.endsWith('.gz')) {
    def gzFile = new File(geojsonDirFile, geojsonFileName + '.gz')
    if (gzFile.exists()) {
        geojsonFile = gzFile
        geojsonFileName = geojsonFileName + '.gz'
    }
}

def isGzipped = geojsonFile.name.endsWith('.gz')

log.info "═".repeat(60)
log.info "Import Large GeoJSON into QuPath"
log.info "═".repeat(60)
log.info "  Image             : ${imageName}"
log.info "  Stem              : ${stem}"
log.info "  GeoJSON directory : ${geojsonDir}"
log.info "  Looking for       : ${geojsonFileName}${isGzipped ? '' : ' (or .gz)'}"
log.info "  Clear existing    : ${clearExisting}"
log.info "  Resolve hierarchy : ${doResolveHierarchy}"

if (!geojsonFile.exists()) {
    log.warn "No GeoJSON found for '${imageName}' (looked for ${filePattern.replace('{stem}', stem)}{,.gz})"
    log.warn "  Available files in directory:"
    geojsonDirFile.listFiles()?.findAll { it.name.endsWith('.geojson') || it.name.endsWith('.geojson.gz') }?.take(20)?.each {
        log.warn "    ${it.name}"
    }
    log.info "═".repeat(60)
    return
}

def fileSizeMB = geojsonFile.length() / (1024.0 * 1024.0)
log.info "  File size         : ${String.format('%.1f', fileSizeMB)} MB"

def failed = false
try {
    long t0 = System.currentTimeMillis()

    // PathIO.readObjects() loads the whole file into memory. Here, one thread splits the file into
    // features, and the other threads parse them.
    def nThreads = Math.max(2, Runtime.getRuntime().availableProcessors())
    def BATCH_BYTES = 4L * 1024 * 1024
    def parser = new FeatureParser(fastParsing)
    log.info "  [1/5] Parsing GeoJSON file (${String.format('%.1f', fileSizeMB)} MB) with ${nThreads} threads..."
    if (parser.unavailable)
        log.warn "  Fast parsing of measurements is not used: ${parser.unavailable}"

    def pathObjects = new ArrayList<PathObject>()
    int featureCount = 0
    int errorCount = 0
    String firstError = null

    def executor = Executors.newFixedThreadPool(nThreads)
    def pending = new ArrayDeque<Future<List>>()

    def submitBatch = { List<byte[]> batch ->
        pending.add(executor.submit({
            def results = new ArrayList<PathObject>(batch.size())
            int errors = 0
            String error = null
            for (json in batch) {
                try {
                    def obj = parser.parse(json)
                    if (obj != null) results.add(obj)
                } catch (Exception e) {
                    errors++
                    if (error == null) error = e.toString()
                }
            }
            return [results, errors, error]
        } as Callable<List>))
    }

    // Collect the oldest batches, so that the objects keep the order of the file
    def collectBatches = { int maxPending ->
        while (pending.size() > maxPending) {
            def (objects, errors, error) = pending.remove().get()
            pathObjects.addAll(objects)
            errorCount += errors
            if (firstError == null) firstError = error
        }
    }

    def fis = new FileInputStream(geojsonFile)
    try {
        def splitter = new FeatureSplitter(isGzipped ? new GZIPInputStream(fis, 1 << 20) : fis)
        def batch = new ArrayList<byte[]>()
        long batchBytes = 0
        byte[] json
        while ((json = splitter.nextFeature()) != null) {
            batch.add(json)
            batchBytes += json.length
            featureCount++
            if (batchBytes >= BATCH_BYTES) {
                submitBatch(batch)
                batch = new ArrayList<byte[]>()
                batchBytes = 0
                collectBatches(nThreads * 3)
            }
            if (featureCount % 100_000 == 0) {
                def rt = Runtime.getRuntime()
                def usedMB = (rt.totalMemory() - rt.freeMemory()).intdiv(1024L * 1024L)
                def elapsed = (System.currentTimeMillis() - t0) / 1000.0
                log.info "    ... read ${featureCount} features (memory: ${usedMB}/${rt.maxMemory().intdiv(1024L * 1024L)} MB, ${String.format('%.0f', featureCount / elapsed)} feat/s)"
            }
        }
        if (batch)
            submitBatch(batch)
        collectBatches(0)
    } finally {
        fis.close()
        executor.shutdownNow()
    }

    long tRead = System.currentTimeMillis()
    def rt = Runtime.getRuntime()
    def usedMB = (rt.totalMemory() - rt.freeMemory()).intdiv(1024L * 1024L)
    def maxMB  = rt.maxMemory().intdiv(1024L * 1024L)
    log.info "  [1/5] Read complete: ${pathObjects.size()} objects from ${featureCount} features in ${(tRead - t0) / 1000.0}s (memory: ${usedMB}/${maxMB} MB)"
    if (errorCount > 0) {
        log.warn "  ${errorCount} features failed to parse. First error: ${firstError}"
    }

    if (pathObjects.isEmpty() && errorCount > 0)
        throw new IOException("None of the ${featureCount} features could be read. First error: ${firstError}".toString())

    if (pathObjects.isEmpty()) {
        log.warn "  GeoJSON contained no valid objects, skipping"
        log.info "═".repeat(60)
        return
    }

    // Count object types for reporting
    def typeCounts = pathObjects.groupBy { it.getClass().getSimpleName() }.collectEntries { k, v -> [k, v.size()] }
    log.info "  Object types: ${typeCounts}"

    // Separate annotations from detections — adding annotations first lets
    // QuPath build its spatial index once, then bulk-insert detections.
    def annotations = pathObjects.findAll { it instanceof PathAnnotationObject }
    def detections  = pathObjects.findAll { it instanceof PathDetectionObject }
    def others      = pathObjects.findAll { !(it instanceof PathAnnotationObject) && !(it instanceof PathDetectionObject) }
    log.info "  Annotations: ${annotations.size()}, Detections: ${detections.size()}, Other: ${others.size()}"

    log.info "  [2/5] Getting current hierarchy..."
    def hierarchy = getCurrentHierarchy()
    long tHierarchy = System.currentTimeMillis()
    log.info "  [2/5] Hierarchy loaded in ${(tHierarchy - tRead) / 1000.0}s"

    if (clearExisting) {
        int existingCount = hierarchy.getAllObjects(false).size()
        if (existingCount > 0) {
            log.info "  [3/5] Clearing ${existingCount} existing objects..."
            hierarchy.clearAll()
            long tClear = System.currentTimeMillis()
            log.info "  [3/5] Cleared in ${(tClear - tHierarchy) / 1000.0}s"
        } else {
            log.info "  [3/5] No existing objects to clear"
        }
    } else {
        int existingCount = hierarchy.getAllObjects(false).size()
        log.info "  [3/5] Keeping ${existingCount} existing objects (clear_existing=false)"
    }

    // Add in order: annotations -> detections -> other
    // This avoids repeated spatial index rebuilds inside QuPath.
    log.info "  [4/5] Adding objects (annotations first, then detections)..."
    long tAddStart = System.currentTimeMillis()

    if (!annotations.isEmpty()) {
        annotations.each { it.setLocked(true) }
        hierarchy.addObjects(annotations)
        log.info "    Added ${annotations.size()} annotations (locked) in ${(System.currentTimeMillis() - tAddStart) / 1000.0}s"
    }

    long tDetStart = System.currentTimeMillis()
    if (!detections.isEmpty()) {
        // For very large counts, add in chunks to avoid a single enormous hierarchy update
        if (detections.size() > 200_000) {
            def chunkSize = 100_000
            def chunks = detections.collate(chunkSize)
            chunks.eachWithIndex { chunk, idx ->
                hierarchy.addObjects(chunk)
                log.info "    Detection chunk ${idx + 1}/${chunks.size()} added (${chunk.size()} objects)"
            }
        } else {
            hierarchy.addObjects(detections)
        }
        log.info "    Added ${detections.size()} detections in ${(System.currentTimeMillis() - tDetStart) / 1000.0}s"
    }

    if (!others.isEmpty()) {
        hierarchy.addObjects(others)
        log.info "    Added ${others.size()} other objects"
    }

    long tAdd = System.currentTimeMillis()
    log.info "  [4/5] All objects added in ${(tAdd - tAddStart) / 1000.0}s"

    // resolveHierarchy is O(n^2) and VERY expensive at scale.
    // Skip it if objects are all flat detections (no nesting needed).
    // Set RESOLVE_HIERARCHY=false in Nextflow env to bypass.
    if (doResolveHierarchy) {
        log.info "  [4/5] Resolving hierarchy (set RESOLVE_HIERARCHY=false to skip)..."
        hierarchy.resolveHierarchy()
        long tResolve = System.currentTimeMillis()
        log.info "  [4/5] Resolved in ${(tResolve - tAdd) / 1000.0}s"
    } else {
        log.info "  [4/5] Skipping resolveHierarchy (RESOLVE_HIERARCHY=false)"
    }

    log.info "  [5/5] Firing hierarchy update and saving..."
    fireHierarchyUpdate()
    def entry = getProjectEntry()
    entry.saveImageData(getCurrentImageData())
    long tDone = System.currentTimeMillis()
    log.info "  [5/5] Saved in ${(tDone - tAdd) / 1000.0}s"

    def totalObjects = hierarchy.getAllObjects(false).size()
    log.info "  OK: Imported ${pathObjects.size()} objects in ${(tDone - t0) / 1000.0}s (total in hierarchy: ${totalObjects})"

} catch (Throwable e) {
    // Throwable, so that running out of memory is also reported as a failure
    failed = true
    log.error("Error processing '${imageName}': ${e.getMessage()}", e)
}

log.info "═".repeat(60)

// Per-image mode: target was located and processed (success or failure).
// Skip the remaining images in the project — each one costs ~20s of QuPath
// image initialization before our script even gets a chance to `return`.
// Safe because Nextflow launches one QuPath process per IMAGE_STEM and the
// project is guaranteed to contain no duplicate stems.
//
// NOTE: all output above goes through slf4j/logback (not `print`) precisely so
// it survives this System.exit — see the LOGGING note at the top of the file.
if (matchedTarget) {
    log.info "Per-image mode: target ${failed ? 'failed' : 'processed'}, exiting JVM to skip remaining images."
    // A non-zero exit code makes the Nextflow task fail
    System.exit(failed ? 1 : 0)
}
