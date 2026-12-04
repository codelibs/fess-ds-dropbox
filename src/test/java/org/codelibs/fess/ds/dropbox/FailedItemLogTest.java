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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.dropbox.core.v2.files.ExportResult;
import com.dropbox.core.v2.files.FolderMetadata;
import com.dropbox.core.v2.paper.PaperDocExportResult;
import com.dropbox.core.DbxDownloader;

/** What the data stores log about an item that could not be processed. */
public class FailedItemLogTest extends UnitDsTestCase {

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
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_storeFile_logs_the_path_of_a_failed_item_and_none_of_its_values() {
        final DataStoreParams paramMap = params();
        paramMap.put("ignore_folder", "false");
        final DropboxDataStore.Config config = new DropboxDataStore.Config(paramMap);
        final FolderMetadata folder = FolderMetadata.newBuilder("folder", "id:1").withPathDisplay("/dir/folder").build();

        assertLogsTheIdentifierOnly(DropboxDataStore.class, "/dir/folder",
                failure -> new DropboxDataStore().storeFile(new DataConfig(), throwingCallback(failure), paramMap, new HashMap<>(),
                        documentValues(), config, null, null, null, null, "/dir/folder", folder, Collections.emptyList()));
    }

    @Test
    public void test_storePaper_logs_the_id_of_a_failed_paper_and_none_of_its_values() {
        final DataStoreParams paramMap = params();
        final DropboxDataStore.Config config = new DropboxDataStore.Config(paramMap);

        assertLogsTheIdentifierOnly(DropboxPaperDataStore.class, "doc-1",
                failure -> new DropboxPaperDataStore().storePaper(new DataConfig(), throwingCallback(failure), paramMap, new HashMap<>(),
                        documentValues(), config, failingClient(paramMap, failure), "member-1", "doc-1", Collections.emptyList()));
    }

    @Test
    public void test_storePaperFile_logs_the_path_of_a_failed_paper_and_none_of_its_values() {
        final DataStoreParams paramMap = params();
        final DropboxDataStore.Config config = new DropboxDataStore.Config(paramMap);
        final FolderMetadata metadata = FolderMetadata.newBuilder("a.paper", "id:2").withPathDisplay("/dir/a.paper").build();

        assertLogsTheIdentifierOnly(DropboxPaperDataStore.class, "/dir/a.paper",
                failure -> new DropboxPaperDataStore().storePaperFile(new DataConfig(), throwingCallback(failure), paramMap,
                        new HashMap<>(), documentValues(), config, failingClient(paramMap, failure), null, null, null, "/dir/a.paper",
                        metadata, Collections.emptyList()));
    }

    /** Fails one item in both ways and checks the single warning of each. */
    private void assertLogsTheIdentifierOnly(final Class<?> dataStoreClass, final String identifier,
            final Consumer<RuntimeException> process) {
        for (final RuntimeException failure : List.of(new IllegalStateException("rejected"),
                new CrawlingAccessException("not accessible"))) {
            final List<LogEvent> warnings = captureWarnings(dataStoreClass, () -> process.accept(failure));

            Assertions.assertEquals(1, warnings.size());
            Assertions.assertEquals("Crawling Access Exception at : " + identifier, warnings.get(0).getMessage().getFormattedMessage());
            Assertions.assertSame(failure, warnings.get(0).getThrown());
        }
    }

    private static List<LogEvent> captureWarnings(final Class<?> clazz, final Runnable action) {
        final List<LogEvent> events = new ArrayList<>();
        final Logger target = (Logger) LogManager.getLogger(clazz);
        final AbstractAppender appender = new AbstractAppender("FailedItemLogTest", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(final LogEvent event) {
                if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
                    events.add(event.toImmutable());
                }
            }
        };
        appender.start();
        target.addAppender(appender);
        try {
            action.run();
        } finally {
            target.removeAppender(appender);
            appender.stop();
        }
        return events;
    }

    private static DataStoreParams params() {
        final DataStoreParams paramMap = new DataStoreParams();
        paramMap.put(DropboxClient.ACCESS_TOKEN, "token");
        return paramMap;
    }

    /** Values that end up in the data map of the document. */
    private static Map<String, Object> documentValues() {
        return Map.of("content", "SECRET-MARKER");
    }

    /** A client whose Paper export fails without touching the network. */
    private static DropboxClient failingClient(final DataStoreParams paramMap, final RuntimeException failure) {
        return new DropboxClient(paramMap) {
            @Override
            public DbxDownloader<PaperDocExportResult> getPaperDownloader(final String memberId, final String docId) {
                throw failure;
            }

            @Override
            public DbxDownloader<ExportResult> getBasicExporter(final String path) {
                throw failure;
            }
        };
    }

    private static IndexUpdateCallback throwingCallback(final RuntimeException failure) {
        return new IndexUpdateCallback() {
            @Override
            public void store(final DataStoreParams paramMap, final Map<String, Object> dataMap) {
                Assertions.assertEquals("SECRET-MARKER", dataMap.get("content"));
                throw failure;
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
