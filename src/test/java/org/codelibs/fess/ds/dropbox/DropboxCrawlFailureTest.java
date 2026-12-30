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

import org.codelibs.fess.helper.FileTypeHelper;
import com.dropbox.core.v2.files.ExportMetadata;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Level;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.CrawlerStatsHelper;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.CrawlingConfig;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.opensearch.config.exentity.FailureUrl;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.dropbox.core.BadRequestException;
import com.dropbox.core.BadResponseCodeException;
import com.dropbox.core.DbxDownloader;
import com.dropbox.core.DbxException;
import com.dropbox.core.DbxRequestConfig;
import com.dropbox.core.NetworkIOException;
import com.dropbox.core.RetryException;
import com.dropbox.core.ServerException;
import com.dropbox.core.http.HttpRequestor;
import com.dropbox.core.v2.DbxTeamClientV2;
import com.dropbox.core.v2.files.ExportResult;
import com.dropbox.core.v2.files.FileMetadata;
import com.dropbox.core.v2.files.Metadata;
import com.dropbox.core.v2.team.AdminTier;
import com.dropbox.core.v2.team.MembersListResult;
import com.dropbox.core.v2.team.TeamFolderMetadata;
import com.dropbox.core.v2.team.TeamMemberInfo;
import com.dropbox.core.v2.team.TeamMemberProfile;
import com.dropbox.core.v2.team.TeamMemberStatus;
import com.dropbox.core.v2.team.TeamMembershipType;
import com.dropbox.core.v2.users.Name;

/**
 * A listing that could not be completed must fail the crawl: Fess keeps the documents of earlier crawls only
 * when the data store reports the failure.
 */
public class DropboxCrawlFailureTest extends UnitDsTestCase {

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
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_getMembers_readsEveryPage() throws Exception {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        final DropboxClient client = new DropboxClient(params);
        final Map<String, String> responses = new HashMap<>();
        responses.put("https://api.dropboxapi.com/2/team/members/list",
                new MembersListResult(List.of(member("m1", TeamMemberStatus.ACTIVE)), "c1", true).toString());
        responses.put("https://api.dropboxapi.com/2/team/members/list/continue",
                new MembersListResult(List.of(member("m2", TeamMemberStatus.ACTIVE)), "c2", false).toString());
        client.teamClient =
                new DbxTeamClientV2(DbxRequestConfig.newBuilder("test").withHttpRequestor(requestor(responses)).build(), "test_token");

        assertEquals(2, client.getMembers().size());
        final List<String> ids = new ArrayList<>();
        client.getMembers(m -> ids.add(m.getProfile().getTeamMemberId()));
        assertEquals("[m1, m2]", ids.toString());
    }

    @Test
    public void test_memberListingFailureFailsTheCrawlAfterTheOtherMembers() throws Exception {
        final StubClient client = new StubClient(member("m1", TeamMemberStatus.ACTIVE), member("m2", TeamMemberStatus.ACTIVE));
        client.failingMember = "m1";

        assertCrawlFails(client, "false");
        assertEquals("[m1, m2]", client.listedMembers.toString());
    }

    @Test
    public void test_invitedMemberIsNotListed() throws Exception {
        final StubClient client = new StubClient(member("m1", TeamMemberStatus.INVITED), member("m2", TeamMemberStatus.ACTIVE));

        crawl(client, "false");

        assertEquals("[m2]", client.listedMembers.toString());
    }

    @Test
    public void test_teamFolderListingFailureFailsTheCrawl() throws Exception {
        final StubClient client = new StubClient(member("m1", TeamMemberStatus.ACTIVE));
        client.failTeamFolders = true;

        assertCrawlFails(client, "false");
    }

    @Test
    public void test_basicListingFailureFailsTheCrawl() throws Exception {
        assertCrawlFails(new StubClient(), "true");
    }

    @Test
    public void test_paperMemberListingFailureFailsTheCrawl() throws Exception {
        final StubClient client = new StubClient(member("m1", TeamMemberStatus.ACTIVE));
        client.failingMember = "m1";
        final DropboxPaperDataStore store = new DropboxPaperDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        };

        try {
            store.storeData(null, null, params("false"), new HashMap<>(), new HashMap<>());
            fail("the crawl must fail");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("m1"));
        }
    }

    @Test
    public void test_paperInvitedMemberIsNotListed() throws Exception {
        final StubClient client = new StubClient(member("m1", TeamMemberStatus.INVITED), member("m2", TeamMemberStatus.ACTIVE));
        final DropboxPaperDataStore store = new DropboxPaperDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        };

        store.storeData(null, null, params("false"), new HashMap<>(), new HashMap<>());

        assertEquals("[m2]", client.listedMembers.toString());
    }

    /** The file stays on Dropbox, so its document must not be deleted, also with the default ignore_error=true. */
    @Test
    public void test_downloadWhichMaySucceedLater_isRecordedAndTheCrawlFails() {
        for (final DbxException failure : List.of(new ServerException("r", "internal error"), new RetryException("r", "unavailable"),
                new BadResponseCodeException("r", "bad gateway", 502), new NetworkIOException(new IOException("reset")))) {
            final List<String> failureUrls = registerFileCrawl();

            final DataStoreException e =
                    org.junit.jupiter.api.Assertions.assertThrows(DataStoreException.class, () -> crawlOneFile(failure));

            assertTrue(e.getMessage(), e.getMessage().contains("incomplete"));
            assertEquals("[https://www.dropbox.com/home/a.txt]", failureUrls.toString());
        }
    }

    /** A file which may not be downloaded is left out, as one which was deleted. */
    @Test
    public void test_refusedDownload_isIgnored() {
        final List<String> failureUrls = registerFileCrawl();

        crawlOneFile(new BadRequestException("r", "not allowed"));

        assertEquals("[]", failureUrls.toString());
    }

    @Test
    public void test_paperExportWhichMaySucceedLater_isRecordedAndTheCrawlFails() {
        final List<String> failureUrls = registerFileCrawl();
        final StubClient client = new StubClient() {
            @Override
            public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
                consumer.accept(file());
            }

            @Override
            public DbxDownloader<ExportResult> getBasicExporter(final String path) throws DbxException {
                throw new ServerException("r", "internal error");
            }
        };
        final DropboxPaperDataStore store = new DropboxPaperDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        };

        final DataStoreException e = org.junit.jupiter.api.Assertions.assertThrows(DataStoreException.class,
                () -> store.storeData(new DataConfig(), null, params("true"), new HashMap<>(), new HashMap<>()));

        assertTrue(e.getMessage(), e.getMessage().contains("incomplete"));
        assertEquals("[https://www.dropbox.com/home/a.txt]", failureUrls.toString());
    }

    /** The text of a Paper document arrives after the answer, so the connection can be lost while it is read. */
    @Test
    public void test_paperExportWhoseConnectionIsLost_isRecordedAndTheCrawlFails() {
        final List<String> failureUrls = registerFileCrawl();
        ComponentUtil.register(new FileTypeHelper(), "fileTypeHelper");
        final InputStream lost = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("Connection reset");
            }
        };
        final StubClient client = new StubClient() {
            @Override
            public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
                consumer.accept(file());
            }

            @Override
            public DbxDownloader<ExportResult> getBasicExporter(final String path) {
                return new DbxDownloader<>(new ExportResult(new ExportMetadata("a.md", 1L), file()), lost);
            }
        };
        final DropboxPaperDataStore store = new DropboxPaperDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        };

        final DataStoreException e = org.junit.jupiter.api.Assertions.assertThrows(DataStoreException.class,
                () -> store.storeData(new DataConfig(), null, params("true"), new HashMap<>(), new HashMap<>()));

        assertTrue(e.getMessage(), e.getMessage().contains("incomplete"));
        assertEquals("[https://www.dropbox.com/home/a.txt]", failureUrls.toString());
    }

    /** Registers what storing a file needs and returns the URLs recorded as failures. */
    private List<String> registerFileCrawl() {
        final CrawlerStatsHelper crawlerStatsHelper = new CrawlerStatsHelper();
        crawlerStatsHelper.init();
        ComponentUtil.register(crawlerStatsHelper, "crawlerStatsHelper");
        ComponentUtil.register(new PermissionHelper(), "permissionHelper");
        final List<String> failureUrls = new ArrayList<>();
        ComponentUtil.register(new FailureUrlService() {
            @Override
            public FailureUrl store(final CrawlingConfig crawlingConfig, final String errorName, final String url, final Throwable e) {
                failureUrls.add(url);
                return null;
            }
        }, FailureUrlService.class.getCanonicalName());
        return failureUrls;
    }

    /** Crawls a Basic plan account whose only file cannot be downloaded. */
    private void crawlOneFile(final DbxException failure) {
        final StubClient client = new StubClient() {
            @Override
            public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
                consumer.accept(file());
            }

            @Override
            public InputStream getFileInputStream(final FileMetadata file) throws DbxException {
                throw failure;
            }
        };
        new DropboxDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        }.storeData(new DataConfig(), null, params("true"), new HashMap<>(), new HashMap<>());
    }

    private static FileMetadata file() {
        return FileMetadata.newBuilder("a.txt", "id:1", new Date(0L), new Date(0L), "0123456789abcdef", 1L).withPathLower("/a.txt").build();
    }

    @Test
    public void test_noRoleScript_warnsOnce() {
        final List<String> warnings = roleWarnings(params("false"), new HashMap<>());

        assertEquals(1, warnings.size());
        assertTrue(warnings.get(0), warnings.get(0).contains("role=file.roles"));
    }

    @Test
    public void test_roleScript_noWarning() {
        assertEquals("[]", roleWarnings(params("false"), new HashMap<>(Map.of("role", "file.roles"))).toString());
    }

    /** A Basic plan has no member roles, so there is nothing to lose without default_permissions. */
    @Test
    public void test_basicPlanWithoutDefaultPermissions_noWarning() {
        assertEquals("[]", roleWarnings(params("true"), new HashMap<>()).toString());
    }

    @Test
    public void test_basicPlanWithDefaultPermissions_warnsOnce() {
        final DataStoreParams params = params("true");
        params.put("default_permissions", "{role}admin");

        assertEquals(1, roleWarnings(params, new HashMap<>()).size());
    }

    /** Crawls an empty Dropbox and returns the data store's WARN messages about roles. */
    private List<String> roleWarnings(final DataStoreParams paramMap, final Map<String, String> scriptMap) {
        final List<String> warnings = new ArrayList<>();
        final Appender appender = new AbstractAppender("roleWarnings", null, null, true, Property.EMPTY_ARRAY) {
            @Override
            public void append(final LogEvent event) {
                if (event.getLevel() == Level.WARN && event.getMessage().getFormattedMessage().contains("scripts")) {
                    warnings.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();
        final org.apache.logging.log4j.core.Logger target =
                (org.apache.logging.log4j.core.Logger) LogManager.getLogger(DropboxDataStore.class);
        target.addAppender(appender);
        try {
            new DropboxDataStore() {
                @Override
                protected DropboxClient createClient(final DataStoreParams params) {
                    return new StubClient(member("m1", TeamMemberStatus.ACTIVE)) {
                        @Override
                        public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
                            // an empty Basic plan account
                        }
                    };
                }
            }.storeData(null, null, paramMap, scriptMap, new HashMap<>());
        } finally {
            target.removeAppender(appender);
            appender.stop();
        }
        return warnings;
    }

    @Test
    public void test_awaitCompletion_waitsUntilTheTasksAreDone() throws Exception {
        final int[] calls = new int[1];
        final AbstractExecutorService executor = new AbstractExecutorService() {
            @Override
            public boolean awaitTermination(final long timeout, final TimeUnit unit) {
                return ++calls[0] > 2;
            }

            @Override
            public void shutdown() {
                // nothing to release
            }

            @Override
            public List<Runnable> shutdownNow() {
                return List.of();
            }

            @Override
            public boolean isShutdown() {
                return true;
            }

            @Override
            public boolean isTerminated() {
                return false;
            }

            @Override
            public void execute(final Runnable command) {
                command.run();
            }
        };

        DropboxDataStore.awaitCompletion(executor);

        assertEquals(3, calls[0]);
    }

    /** Answers each POST with the JSON registered for its URL. */
    private static HttpRequestor requestor(final Map<String, String> responses) {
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
                        return new Response(200, new ByteArrayInputStream(responses.get(url).getBytes(StandardCharsets.UTF_8)), Map.of());
                    }
                };
            }

            @Override
            public Uploader startPut(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }
        };
    }

    private void assertCrawlFails(final StubClient client, final String basicPlan) {
        try {
            crawl(client, basicPlan);
            fail("the crawl must fail");
        } catch (final DataStoreException e) {
            // expected
        }
    }

    private void crawl(final StubClient client, final String basicPlan) {
        new DropboxDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        }.storeData(null, null, params(basicPlan), new HashMap<>(), new HashMap<>());
    }

    private static DataStoreParams params(final String basicPlan) {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        params.put(DropboxDataStore.BASIC_PLAN, basicPlan);
        return params;
    }

    private static TeamMemberInfo member(final String id, final TeamMemberStatus status) {
        return new TeamMemberInfo(new TeamMemberProfile(id, id + "@example.com", true, status, new Name(id, id, id, id, id),
                TeamMembershipType.FULL, List.of(), "1", "1"), AdminTier.TEAM_ADMIN);
    }

    /** Client double whose listings are empty, or fail where asked to. */
    private static class StubClient extends DropboxClient {
        private final List<TeamMemberInfo> members;
        private final List<String> listedMembers = new ArrayList<>();
        private String failingMember;
        private boolean failTeamFolders;

        StubClient(final TeamMemberInfo... members) {
            super(params("false"));
            this.members = List.of(members);
        }

        @Override
        public List<TeamMemberInfo> getMembers() {
            return members;
        }

        @Override
        public void getMembers(final Consumer<TeamMemberInfo> consumer) {
            members.forEach(consumer);
        }

        @Override
        public void getMemberFiles(final String memberId, final String path, final boolean crawlPapers, final Consumer<Metadata> consumer)
                throws DbxException {
            listedMembers.add(memberId);
            if (memberId.equals(failingMember)) {
                throw new DbxException("listing failed");
            }
        }

        @Override
        public void getMemberPaperIds(final String memberId, final Consumer<String> consumer) {
            // no Paper documents
        }

        @Override
        public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) throws DbxException {
            if (failTeamFolders) {
                throw new DbxException("listing failed");
            }
        }

        @Override
        public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) throws DbxException {
            throw new DbxException("listing failed");
        }
    }
}
