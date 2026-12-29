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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.dropbox.core.DbxRequestConfig;
import com.dropbox.core.http.HttpRequestor;
import com.dropbox.core.v2.DbxClientV2;
import com.dropbox.core.v2.DbxTeamClientV2;
import com.dropbox.core.v2.files.ContentSyncSetting;
import com.dropbox.core.v2.files.ExportMetadata;
import com.dropbox.core.v2.files.ExportResult;
import com.dropbox.core.v2.files.FileMetadata;
import com.dropbox.core.v2.files.FolderMetadata;
import com.dropbox.core.v2.files.Metadata;
import com.dropbox.core.v2.files.SyncSetting;
import com.dropbox.core.v2.team.AdminTier;
import com.dropbox.core.v2.team.TeamFolderMetadata;
import com.dropbox.core.v2.team.TeamFolderStatus;
import com.dropbox.core.v2.team.TeamMemberInfo;
import com.dropbox.core.v2.team.TeamMemberProfile;
import com.dropbox.core.v2.team.TeamMemberStatus;
import com.dropbox.core.v2.team.TeamMembershipType;
import com.dropbox.core.v2.users.Name;

/** The paths which a team account uses: the URLs of team folder files and the export of member Paper files. */
public class DropboxTeamPathTest extends UnitDsTestCase {

    @Override
    protected String prepareConfigFile() {
        return "test_app.xml";
    }

    @Override
    protected boolean isSuppressTestCaseTransaction() {
        return true;
    }

    @Override
    public void setUp(TestInfo testInfo) throws Exception {
        super.setUp(testInfo);
        ComponentUtil.register(new SystemHelper() {
            @Override
            public String getSearchRoleByUser(final String name) {
                return "1" + name;
            }
        }, "systemHelper");
        ComponentUtil.register(new PermissionHelper(), "permissionHelper");
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_teamFolderUrlsHaveTheTeamFolderName() {
        final List<String> urls = Collections.synchronizedList(new ArrayList<>());
        final DropboxDataStore dataStore = new DropboxDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return new TwoTeamFoldersClient();
            }

            @Override
            protected void storeFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Config config,
                    final DropboxClient client, final String memberId, final String adminId, final String teamFolderId, final String path,
                    final Metadata metadata, final List<String> roles) {
                try {
                    urls.add(getUrl(path));
                } catch (final URISyntaxException e) {
                    throw new IllegalStateException(e);
                }
            }
        };
        final DataStoreParams params = params();
        params.put("use_team_folder_members", "false");

        dataStore.storeData(null, null, params, new HashMap<>(), new HashMap<>());

        // the same files in both team folders, at the top and in a folder
        assertEquals(
                "[https://www.dropbox.com/home/%E9%96%8B%E7%99%BA/a.txt, https://www.dropbox.com/home/%E9%96%8B%E7%99%BA/sub/b.txt, "
                        + "https://www.dropbox.com/home/Sales%20%231/a.txt, https://www.dropbox.com/home/Sales%20%231/sub/b.txt]",
                urls.stream().sorted().toList().toString());
    }

    @Test
    public void test_aTeamFolderSubfolderNamedAsAMemberIsCrawled() {
        // the only team member is "m1"
        assertEquals("[/team/a.txt, /team/m1/b.txt]", crawlMemberNamedFolder(false).toString());
    }

    @Test
    public void test_memberFoldersOfASharedTeamRootAreLeftToTheMemberCrawl() {
        assertEquals("[/team/a.txt]", crawlMemberNamedFolder(true).toString());
    }

    /** Crawls a team folder with a file at the top and another one in a folder named as the team member. */
    private List<String> crawlMemberNamedFolder(final boolean teamSharedDropbox) {
        final DropboxClient client = new TwoTeamFoldersClient() {
            @Override
            public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) {
                consumer.accept(new TeamFolderMetadata("tf1", "team", TeamFolderStatus.ACTIVE, teamSharedDropbox, SyncSetting.DEFAULT,
                        List.<ContentSyncSetting> of()));
            }

            @Override
            public void getTeamFiles(final String adminId, final String teamFolderId, final String path, final boolean recursive,
                    final Consumer<Metadata> consumer) {
                if (path.isEmpty()) {
                    consumer.accept(TwoTeamFoldersClient.file("a.txt", "/a.txt"));
                    consumer.accept(FolderMetadata.newBuilder("m1", "id:m1").withPathDisplay("/m1").build());
                } else {
                    consumer.accept(TwoTeamFoldersClient.file("b.txt", path + "/b.txt"));
                }
            }
        };
        final List<String> paths = Collections.synchronizedList(new ArrayList<>());
        final DropboxDataStore dataStore = new DropboxDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }

            @Override
            protected void storeFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Config config,
                    final DropboxClient dropboxClient, final String memberId, final String adminId, final String teamFolderId,
                    final String path, final Metadata metadata, final List<String> roles) {
                paths.add(path);
            }
        };
        final DataStoreParams params = params();
        params.put("use_team_folder_members", "false");

        dataStore.storeData(null, null, params, new HashMap<>(), new HashMap<>());

        return paths.stream().sorted().toList();
    }

    @Test
    public void test_memberPaperFileIsExportedByThatMember() {
        assertEquals("[https://content.dropboxapi.com/2/files/export as m1, path=/dir/a.paper, content=# a]",
                exportPaperFile("m1").toString());
    }

    @Test
    public void test_basicPaperFileIsExportedWithoutAMember() {
        assertEquals("[https://content.dropboxapi.com/2/files/export as null, path=/dir/a.paper, content=# a]",
                exportPaperFile(null).toString());
    }

    /** Stores one Paper file, and returns who requested which export and the content of the document. */
    private List<String> exportPaperFile(final String memberId) {
        final List<String> log = new ArrayList<>();
        final FileMetadata file = FileMetadata.newBuilder("a.paper", "id:2", new Date(0L), new Date(0L), "0123456789", 1L)
                .withPathDisplay("/dir/a.paper")
                .build();
        final DbxRequestConfig config = DbxRequestConfig.newBuilder("test").withHttpRequestor(exportRequestor(file, log)).build();
        final DropboxClient client = new DropboxClient(params());
        client.basicClient = new DbxClientV2(config, "test_token");
        client.teamClient = new DbxTeamClientV2(config, "test_token");
        final DataStoreParams params = params();
        final IndexUpdateCallback callback = new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                log.add("content=" + dataMap.get("content"));
            }

            @Override
            public long getExecuteTime() {
                return 0;
            }

            @Override
            public long getDocumentSize() {
                return 0;
            }

            @Override
            public void commit() {
                // no-op
            }
        };
        final DropboxPaperDataStore dataStore = new DropboxPaperDataStore() {
            @Override
            protected String getPaperContents(final java.io.InputStream in, final String mimeType, final String url,
                    final boolean ignoreError) {
                try {
                    return new String(in.readAllBytes(), StandardCharsets.UTF_8);
                } catch (final java.io.IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }

            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                return ((Map<?, ?>) resultMap.get("paper")).get("contents");
            }
        };

        dataStore.storePaperFile(new DataConfig(), callback, params, Map.of("content", "paper.contents"), new HashMap<>(),
                new DropboxDataStore.Config(params), client, memberId, null, null, "/User/dir/a.paper", file, Collections.emptyList());

        return log;
    }

    private static DataStoreParams params() {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        return params;
    }

    /** Answers every request with an export of the given file and records who requested it. */
    private static HttpRequestor exportRequestor(final FileMetadata file, final List<String> log) {
        return new HttpRequestor() {
            @Override
            public Response doGet(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }

            @Override
            public Uploader startPost(final String url, final Iterable<Header> headers) {
                String member = null;
                String path = null;
                for (final Header header : headers) {
                    if ("Dropbox-API-Select-User".equals(header.getKey())) {
                        member = header.getValue();
                    } else if ("Dropbox-API-Arg".equals(header.getKey())) {
                        path = header.getValue().replaceAll(".*\"path\":\"([^\"]*)\".*", "$1");
                    }
                }
                log.add(url + " as " + member + ", path=" + path);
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
                        final ExportResult result = new ExportResult(new ExportMetadata("a.md", 3L), file);
                        return new Response(200, new ByteArrayInputStream("# a".getBytes(StandardCharsets.UTF_8)),
                                Map.of("dropbox-api-result", List.of(result.toString())));
                    }
                };
            }

            @Override
            public Uploader startPut(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }
        };
    }

    /** A team of one with two team folders, each with a file at the top and another one in a folder. */
    private static class TwoTeamFoldersClient extends DropboxClient {

        TwoTeamFoldersClient() {
            super(params());
        }

        @Override
        public List<TeamMemberInfo> getMembers() {
            return List.of(new TeamMemberInfo(new TeamMemberProfile("m1", "m1@example.com", true, TeamMemberStatus.ACTIVE,
                    new Name("m1", "m1", "m1", "m1", "m1"), TeamMembershipType.FULL, List.of(), "1", "1"), AdminTier.TEAM_ADMIN));
        }

        @Override
        public void getMemberFiles(final String memberId, final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
            // no personal files
        }

        @Override
        public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) {
            consumer.accept(teamFolder("tf1", "Sales #1"));
            consumer.accept(teamFolder("tf2", "開発"));
        }

        @Override
        public void getTeamFiles(final String adminId, final String teamFolderId, final String path, final boolean recursive,
                final Consumer<Metadata> consumer) {
            // the paths of a listing are relative to the team folder
            if (path.isEmpty()) {
                consumer.accept(file("a.txt", "/a.txt"));
                consumer.accept(FolderMetadata.newBuilder("sub", "id:sub").withPathDisplay("/sub").build());
            } else {
                consumer.accept(file("b.txt", path + "/b.txt"));
            }
        }

        private static TeamFolderMetadata teamFolder(final String id, final String name) {
            return new TeamFolderMetadata(id, name, TeamFolderStatus.ACTIVE, false, SyncSetting.DEFAULT, List.<ContentSyncSetting> of());
        }

        private static FileMetadata file(final String name, final String pathDisplay) {
            return FileMetadata.newBuilder(name, "id:" + name, new Date(0L), new Date(0L), "0123456789", 1L)
                    .withPathDisplay(pathDisplay)
                    .build();
        }
    }
}
