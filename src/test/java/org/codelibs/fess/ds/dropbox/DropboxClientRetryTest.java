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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Queue;

import org.codelibs.fess.entity.DataStoreParams;
import org.junit.jupiter.api.Test;

import com.dropbox.core.http.HttpRequestor;
import com.dropbox.core.v2.DbxTeamClientV2;
import com.dropbox.core.v2.team.MembersListResult;

/**
 * A rate limited request is sent again by the SDK instead of failing the crawl. The request configuration built by
 * {@link DropboxClient} is used as it is, except that the responses come from memory.
 */
public class DropboxClientRetryTest {

    @Test
    void rateLimitedRequestIsSentAgain() throws Exception {
        assertEquals(0, rateLimitedThenEmptyMembers(params()).size());
    }

    @Test
    void rateLimitedRequestIsSentAgainWithAProxy() throws Exception {
        final DataStoreParams params = params();
        params.put(DropboxClient.PROXY_HOST, "127.0.0.1");
        params.put(DropboxClient.PROXY_PORT, "8080");

        assertEquals(0, rateLimitedThenEmptyMembers(params).size());
    }

    private static DataStoreParams params() {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        return params;
    }

    /** Lists the members of a team that answers 429 first and then an empty page. */
    private static List<?> rateLimitedThenEmptyMembers(final DataStoreParams params) throws Exception {
        final DropboxClient client = new DropboxClient(params);
        final Queue<HttpRequestor.Response> responses = new ArrayDeque<>();
        responses.add(response(429, "{\"error_summary\":\"too_many_requests/\"}", Map.of("Retry-After", List.of("0"))));
        responses.add(response(200, new MembersListResult(List.of(), "c1", false).toString(), Map.of()));
        client.teamClient = new DbxTeamClientV2(client.config.copy().withHttpRequestor(requestor(responses)).build(), "test_token");
        return client.getMembers();
    }

    private static HttpRequestor.Response response(final int status, final String body, final Map<String, List<String>> headers) {
        return new HttpRequestor.Response(status, new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8)), headers);
    }

    /** Answers each POST with the next response. */
    private static HttpRequestor requestor(final Queue<HttpRequestor.Response> responses) {
        return new HttpRequestor() {
            @Override
            public Response doGet(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }

            @Override
            public Uploader startPost(final String url, final Iterable<Header> headers) {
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
                        return responses.remove();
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
