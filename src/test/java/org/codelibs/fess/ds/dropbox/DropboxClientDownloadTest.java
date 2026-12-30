/*
 * Copyright 2012-2025 CodeLibs Project and the Others.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the specific language
 * governing permissions and limitations under the License.
 */
package org.codelibs.fess.ds.dropbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.dropbox.core.DbxDownloader;
import com.dropbox.core.NetworkIOException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.codelibs.fess.entity.DataStoreParams;
import org.junit.jupiter.api.Test;

import com.dropbox.core.DbxRequestConfig;
import com.dropbox.core.http.HttpRequestor;
import com.dropbox.core.v2.DbxClientV2;
import com.dropbox.core.v2.files.FileMetadata;

public class DropboxClientDownloadTest {

    private static final String CONTENT = "hello";

    private final List<String> requestUrls = new ArrayList<>();

    @Test
    void getFileInputStreamDownloadsTheFileOnce() throws Exception {
        final FileMetadata file =
                FileMetadata.newBuilder("a.txt", "id:abc", new Date(0L), new Date(0L), "0123456789abcdef", CONTENT.length())
                        .withPathLower("/a.txt")
                        .build();
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        final DropboxClient client = new DropboxClient(params);
        client.basicClient =
                new DbxClientV2(DbxRequestConfig.newBuilder("test").withHttpRequestor(downloadRequestor(file)).build(), "test_token");

        try (final InputStream in = client.getFileInputStream(file)) {
            assertEquals(CONTENT, new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
        assertEquals(List.of("https://content.dropboxapi.com/2/files/download"), requestUrls);
    }

    /** A large content goes to a temporary file, which must not stay when the connection is then lost. */
    @Test
    void lostConnectionLeavesNoTemporaryFile(@TempDir final Path tmpDir) throws Exception {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        final DropboxClient client = new DropboxClient(params);
        client.maxCachedContentSize = 10;
        final InputStream lost = new InputStream() {
            private int count;

            @Override
            public int read() throws IOException {
                if (count++ < 100) {
                    return 'a';
                }
                throw new IOException("Connection reset");
            }
        };

        final String original = System.setProperty("java.io.tmpdir", tmpDir.toString());
        try {
            assertThrows(NetworkIOException.class, () -> client.readBody(new DbxDownloader<>("result", lost)));
        } finally {
            System.setProperty("java.io.tmpdir", original);
        }

        try (final Stream<Path> files = Files.list(tmpDir)) {
            assertEquals(List.of(), files.toList());
        }
    }

    /** Answers every request with a successful download of the given file and records its URL. */
    private HttpRequestor downloadRequestor(final FileMetadata file) {
        return new HttpRequestor() {
            @Override
            public Response doGet(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }

            @Override
            public Uploader startPost(final String url, final Iterable<Header> headers) {
                requestUrls.add(url);
                return new Uploader() {
                    private final OutputStream body = new ByteArrayOutputStream();

                    @Override
                    public OutputStream getBody() {
                        return body;
                    }

                    @Override
                    public void close() {
                        // nothing to release
                    }

                    @Override
                    public void abort() {
                        // nothing to abort
                    }

                    @Override
                    public Response finish() {
                        return new Response(200, new ByteArrayInputStream(CONTENT.getBytes(StandardCharsets.UTF_8)),
                                Map.of("dropbox-api-result", List.of(file.toString())));
                    }
                };
            }

            @Override
            public Uploader startPut(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }
        };
    }
}
