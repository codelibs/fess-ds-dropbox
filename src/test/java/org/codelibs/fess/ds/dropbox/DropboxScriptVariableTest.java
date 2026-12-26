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
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.FileTypeHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.dropbox.core.DbxDownloader;
import com.dropbox.core.v2.files.ExportMetadata;
import com.dropbox.core.v2.files.ExportResult;
import com.dropbox.core.v2.files.FileMetadata;
import com.dropbox.core.v2.files.FolderMetadata;
import com.dropbox.core.v2.paper.PaperDocExportResult;

/** The parameters of the refresh token authentication are not variables of the scripts. */
public class DropboxScriptVariableTest extends UnitDsTestCase {

    private final List<Set<String>> variables = new ArrayList<>();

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
        ComponentUtil.register(new SystemHelper(), "systemHelper");
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new PermissionHelper(), "permissionHelper");
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_storeFile_hides_the_refresh_parameters() {
        final DataStoreParams paramMap = params();
        paramMap.put("ignore_folder", "false");
        final FolderMetadata folder = FolderMetadata.newBuilder("folder", "id:1").withPathDisplay("/dir/folder").build();
        final DropboxDataStore dataStore = new DropboxDataStore() {
            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                variables.add(new HashSet<>(resultMap.keySet()));
                return template;
            }
        };

        dataStore.storeFile(new DataConfig(), callback(), paramMap, Map.of("title", "file.name"), new HashMap<>(),
                new DropboxDataStore.Config(paramMap), null, null, null, null, "/dir/folder", folder, Collections.emptyList());

        assertVariables("file");
    }

    @Test
    public void test_storePaper_hides_the_refresh_parameters() {
        final DataStoreParams paramMap = params();

        paperDataStore().storePaper(new DataConfig(), callback(), paramMap, Map.of("title", "paper.title"), new HashMap<>(),
                new DropboxDataStore.Config(paramMap), client(), "member-1", "doc-1", Collections.emptyList());

        assertVariables("paper");
    }

    @Test
    public void test_storePaperFile_hides_the_refresh_parameters() {
        final DataStoreParams paramMap = params();
        final FolderMetadata metadata = FolderMetadata.newBuilder("a.paper", "id:2").withPathDisplay("/dir/a.paper").build();

        paperDataStore().storePaperFile(new DataConfig(), callback(), paramMap, Map.of("title", "paper.title"), new HashMap<>(),
                new DropboxDataStore.Config(paramMap), client(), null, null, null, "/dir/a.paper", metadata, Collections.emptyList());

        assertVariables("paper");
    }

    private void assertVariables(final String document) {
        Assertions.assertEquals(1, variables.size());
        // the parameters which were variables before stay as they are
        Assertions.assertTrue(variables.get(0).containsAll(Set.of(document, "access_token")), variables.toString());
        for (final String name : List.of("refresh_token", "app_key", "app_secret")) {
            Assertions.assertFalse(variables.get(0).contains(name), name);
        }
    }

    private DropboxPaperDataStore paperDataStore() {
        return new DropboxPaperDataStore() {
            @Override
            protected Object convertValue(final String scriptType, final String template, final Map<String, Object> resultMap) {
                variables.add(new HashSet<>(resultMap.keySet()));
                return template;
            }
        };
    }

    private static DataStoreParams params() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("access_token", "token");
        paramMap.put("refresh_token", "the-refresh-token");
        paramMap.put("app_key", "the-app-key");
        paramMap.put("app_secret", "the-app-secret");
        return paramMap;
    }

    /** A client whose Paper exports come from memory. */
    private static DropboxClient client() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put("access_token", "token");
        return new DropboxClient(paramMap) {
            @Override
            public DbxDownloader<PaperDocExportResult> getPaperDownloader(final String memberId, final String docId) {
                return new DbxDownloader<>(new PaperDocExportResult("owner", "title", 1L, "text/markdown"),
                        new ByteArrayInputStream(new byte[0]));
            }

            @Override
            public DbxDownloader<ExportResult> getBasicExporter(final String path) {
                final FileMetadata file = FileMetadata.newBuilder("a.paper", "id:2", new Date(), new Date(), "0123456789", 1L).build();
                return new DbxDownloader<>(new ExportResult(new ExportMetadata("a.md", 1L), file), new ByteArrayInputStream(new byte[0]));
            }
        };
    }

    private static IndexUpdateCallback callback() {
        return new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                // nothing to index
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
    }
}
