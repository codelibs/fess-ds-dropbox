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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.stream.Collectors;

import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.junit.jupiter.api.Test;

import com.dropbox.core.http.HttpRequestor;
import com.dropbox.core.v2.files.ListFolderResult;
import com.dropbox.core.v2.team.MembersListResult;

/**
 * Tests for the {@code refresh_token} / {@code app_key} / {@code app_secret} parameters. The request configuration built
 * by {@link DropboxClient} is used as it is, except that the requests are recorded and the responses come from memory.
 */
public class DropboxClientRefreshTokenTest {

    private static final String TOKEN_URL = "https://api.dropboxapi.com/oauth2/token";

    private final Queue<HttpRequestor.Response> responses = new ArrayDeque<>();
    private final List<Request> requests = new ArrayList<>();

    private record Request(String url, Map<String, String> headers, ByteArrayOutputStream body) {
        String authorization() {
            return headers.get("Authorization");
        }

        Map<String, String> form() {
            return Arrays.stream(body.toString(StandardCharsets.UTF_8).split("&"))
                    .map(pair -> pair.split("=", 2))
                    .collect(Collectors.toMap(pair -> pair[0], pair -> URLDecoder.decode(pair[1], StandardCharsets.UTF_8)));
        }
    }

    @Test
    void refreshTokenIsExchangedForAnAccessToken() throws Exception {
        final DataStoreParams params = refreshParams();
        // left over from an earlier setting, and expired by now
        params.put(DropboxClient.ACCESS_TOKEN, "stale-access-token");
        responses.add(token("access-1", 14400));
        responses.add(members());

        client(params).getMembers();

        assertEquals(2, requests.size());
        assertEquals(TOKEN_URL, requests.get(0).url());
        assertEquals("refresh_token", requests.get(0).form().get("grant_type"));
        assertEquals("the-refresh-token", requests.get(0).form().get("refresh_token"));
        assertEquals("Basic " + Base64.getEncoder().encodeToString("the-app-key:the-app-secret".getBytes(StandardCharsets.UTF_8)),
                requests.get(0).authorization());
        assertEquals("Bearer access-1", requests.get(1).authorization());
    }

    @Test
    void expiringAccessTokenIsRefreshedForEveryClient() throws Exception {
        // within the margin of the SDK, so it is already about to expire
        responses.add(token("access-1", 60));
        final DropboxClient client = client(refreshParams());
        responses.add(token("access-2", 14400));
        responses.add(members());
        responses.add(emptyFolder());
        responses.add(emptyFolder());

        client.getMembers();
        client.getMemberFiles("member-1", "", false, metadata -> {});
        client.listFiles("", false, metadata -> {});

        assertEquals(List.of(TOKEN_URL, TOKEN_URL), requests.subList(0, 2).stream().map(Request::url).toList());
        assertEquals(List.of("Bearer access-2", "Bearer access-2", "Bearer access-2"),
                requests.subList(2, requests.size()).stream().map(Request::authorization).toList());
    }

    @Test
    void rejectedRefreshTokenFailsWithoutTheSecrets() {
        responses.add(response(400, "{\"error\":\"invalid_grant\",\"error_description\":\"refresh token is invalid or revoked\"}"));

        final DataStoreException e = assertThrows(DataStoreException.class, () -> client(refreshParams()));

        assertTrue(e.getMessage().contains("refresh_token"), e.getMessage());
        assertTrue(e.getMessage().contains("invalid_grant"), e.getMessage());
        for (Throwable t = e; t != null; t = t.getCause()) {
            assertFalse(String.valueOf(t.getMessage()).contains("the-refresh-token"), t.getMessage());
            assertFalse(String.valueOf(t.getMessage()).contains("the-app-secret"), t.getMessage());
        }
        assertEquals(1, requests.size());
    }

    @Test
    void incompleteRefreshParametersAreRejected() {
        for (final String name : List.of("refresh_token", "app_key", "app_secret")) {
            for (final boolean withAccessToken : new boolean[] { false, true }) {
                final DataStoreParams params = refreshParams();
                params.put(name, " ");
                if (withAccessToken) {
                    params.put(DropboxClient.ACCESS_TOKEN, "the-access-token");
                }

                final DataStoreException e = assertThrows(DataStoreException.class, () -> client(params));

                assertTrue(e.getMessage().startsWith("Missing parameters: " + name + "."), e.getMessage());
            }
        }
        assertEquals(List.of(), requests);
    }

    @Test
    void noTokenAtAllNamesBothWays() {
        final DataStoreException e = assertThrows(DataStoreException.class, () -> client(new DataStoreParams()));

        assertTrue(e.getMessage().contains("'access_token' is required"), e.getMessage());
        assertTrue(e.getMessage().contains("'refresh_token'"), e.getMessage());
    }

    @Test
    void accessTokenAloneIsSentAsItIs() throws Exception {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "the-access-token");
        responses.add(members());

        client(params).getMembers();

        assertEquals(1, requests.size());
        assertEquals("Bearer the-access-token", requests.get(0).authorization());
    }

    private static DataStoreParams refreshParams() {
        final DataStoreParams params = new DataStoreParams();
        params.put("refresh_token", "the-refresh-token");
        params.put("app_key", "the-app-key");
        params.put("app_secret", "the-app-secret");
        return params;
    }

    private DropboxClient client(final DataStoreParams params) {
        return new DropboxClient(params, DropboxClient.createRequestConfig(params).copy().withHttpRequestor(requestor()).build());
    }

    private static HttpRequestor.Response token(final String accessToken, final int expiresIn) {
        return response(200, "{\"access_token\":\"" + accessToken + "\",\"token_type\":\"bearer\",\"expires_in\":" + expiresIn + "}");
    }

    private static HttpRequestor.Response members() {
        return response(200, new MembersListResult(List.of(), "c1", false).toString());
    }

    private static HttpRequestor.Response emptyFolder() {
        return response(200, new ListFolderResult(List.of(), "c1", false).toString());
    }

    private static HttpRequestor.Response response(final int status, final String body) {
        return new HttpRequestor.Response(status, new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8)), Map.of());
    }

    /** Records each POST and answers it with the next response. */
    private HttpRequestor requestor() {
        return new HttpRequestor() {
            @Override
            public Response doGet(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }

            @Override
            public Uploader startPost(final String url, final Iterable<Header> headers) {
                final Map<String, String> headerMap = new HashMap<>();
                headers.forEach(header -> headerMap.put(header.getKey(), header.getValue()));
                final ByteArrayOutputStream body = new ByteArrayOutputStream();
                requests.add(new Request(url, headerMap, body));
                return new Uploader() {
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
