// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package io.varve.seekparquet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.varve.seekparquet.storage.LocalStorage;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Reads the shared conformance fixtures (written by an independent Parquet writer, with SNAPPY, GZIP
 * and ZSTD, dictionary and delta encodings, and data page v1 and v2) end to end. The conformance
 * harness checks their answers exactly; this test checks that every valid fixture opens, verifies
 * its part bounds, and reads all its rows.
 */
class ConformanceFixturesTest {

    static Path fixture(String relative) {
        String dir = System.getProperty("seekparquet.conformance");
        assumeTrue(dir != null && Files.isDirectory(Path.of(dir)), "the conformance directory is not available");
        return Path.of(dir).resolve(relative);
    }

    private static final Pattern FORMAT_VERSION = Pattern.compile("\"format_version\"\\s*:\\s*(\\d+)");
    private static final Pattern DRAFT_REVISION = Pattern.compile("\"draft_revision\"\\s*:\\s*(\\d+)");

    /**
     * {@return the version pair a valid fixture's manifest declares} Read from the manifest text, not
     * through the reader, so that a reader that refuses the pair cannot hide the fixture.
     */
    static FormatVersion manifestVersion(Path dataset) throws IOException {
        String manifest = Files.readString(dataset.resolve("manifest.json"));
        Matcher f = FORMAT_VERSION.matcher(manifest);
        Matcher d = DRAFT_REVISION.matcher(manifest);
        assertTrue(f.find(), dataset + ": no format_version");
        long format = Long.parseLong(f.group(1));
        return new FormatVersion(format, d.find() ? OptionalLong.of(Long.parseLong(d.group(1))) : OptionalLong.empty());
    }

    /** {@return the names of the valid fixtures whose version this reader does not support (draft revision 2)} */
    static Stream<String> validUnsupportedDatasets() throws IOException {
        List<String> out = new ArrayList<>();
        try (Stream<Path> dirs = Files.list(fixture("datasets"))) {
            for (Path dir : dirs.sorted().toList()) {
                Path structure = dir.resolve("STRUCTURE.txt");
                if (Files.exists(structure) && Files.readString(structure).contains("\nvalid: yes\n")
                        && !manifestVersion(dir).isSupported()) {
                    out.add(dir.getFileName().toString());
                }
            }
        }
        return out.stream();
    }

    /**
     * Tests that loop over every valid fixture cover those of a supported version; each of the others is
     * refused on open with {@code unsupported_version} (VER-1), so that skipping them hides no regression.
     */
    @ParameterizedTest
    @MethodSource("validUnsupportedDatasets")
    void validDatasetsOfAnUnsupportedVersionAreRefused(String name) {
        Path root = fixture("datasets/" + name);
        RefusalException e = assertThrows(RefusalException.class,
                () -> Dataset.open(LocalStorage.of(root), OpenOptions.DEFAULT, Cancellation.none()).close());
        assertEquals(RefusalCode.UNSUPPORTED_VERSION, e.code(), name);
    }

    @ParameterizedTest
    @ValueSource(strings = {"basic", "binary-keys", "delimiter", "empty", "key-legacy-utf8", "list-bounds", "multipart",
            "no-value-page-index", "non-monotone-bounds", "non-utf8-keys", "projection", "repeated-keys", "one-large-group", "named-key", "binary-bounds-truncated-2-byte", "binary-bounds-truncated-16-byte"})
    void everyValidFixtureReadsInFull(String name) {
        Path root = fixture("datasets/" + name);
        OpenOptions options = OpenOptions.DEFAULT;
        try (Dataset ds = Dataset.open(LocalStorage.of(root), options, Cancellation.none())) {
            ds.verify();
            List<String> columns = Reads.columns(ds).stream().filter(Column::projectable).map(Column::name).toList();
            List<Row> rows = ds.rows(Reads.builder().limit(1_000_000).columns(columns).build());
            assertEquals(ds.rowCount(), rows.size());
            for (int i = 1; i < rows.size(); i++) {
                assertTrue(rows.get(i - 1).key().compareTo(rows.get(i).key()) <= (ds.manifest().key().unique() ? -1 : 0));
            }
        }
    }
}
