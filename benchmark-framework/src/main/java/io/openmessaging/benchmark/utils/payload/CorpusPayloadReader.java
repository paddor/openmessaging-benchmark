/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.openmessaging.benchmark.utils.payload;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.GZIPInputStream;

/**
 * Real-data payloads: a corpus file (gzip when its name ends in {@code .gz}) cut into consecutive
 * payloads of one size. Every payload holds different bytes, so no record repeats unless the
 * producer picks the same one again.
 */
public final class CorpusPayloadReader {

    private CorpusPayloadReader() {}

    public static List<byte[]> load(String file, int size) {
        if (size <= 0) {
            throw new PayloadException("Corpus payloads need a positive messageSize");
        }
        byte[] corpus;
        try (InputStream raw = Files.newInputStream(Path.of(file));
                InputStream in = file.endsWith(".gz") ? new GZIPInputStream(raw, 1 << 16) : raw) {
            corpus = in.readAllBytes();
        } catch (IOException e) {
            throw new PayloadException("Cannot read payload corpus " + file + ": " + e.getMessage());
        }
        int count = corpus.length / size;
        if (count == 0) {
            throw new PayloadException(
                    MessageFormat.format(
                            "Payload corpus {0} has {1} bytes, less than one {2} byte payload",
                            file, corpus.length, size));
        }
        List<byte[]> payloads = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            payloads.add(Arrays.copyOfRange(corpus, i * size, (i + 1) * size));
        }
        return payloads;
    }
}
