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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import com.dropbox.core.DbxException;
import com.dropbox.core.DbxRequestConfig;
import com.dropbox.core.http.HttpRequestor;
import com.dropbox.core.v2.DbxTeamClientV2;
import com.dropbox.core.v2.files.FileMetadata;
import com.dropbox.core.v2.files.Metadata;
import com.dropbox.core.v2.sharing.AccessLevel;
import com.dropbox.core.v2.sharing.GroupInfo;
import com.dropbox.core.v2.sharing.GroupMembershipInfo;
import com.dropbox.core.v2.sharing.SharedFolderMembers;
import com.dropbox.core.v2.sharing.UserInfo;
import com.dropbox.core.v2.sharing.UserMembershipInfo;
import com.dropbox.core.v2.team.AdminTier;
import com.dropbox.core.v2.team.GroupMemberInfo;
import com.dropbox.core.v2.team.GroupsMembersListResult;
import com.dropbox.core.v2.team.MemberProfile;
import com.dropbox.core.v2.team.TeamFolderMetadata;
import com.dropbox.core.v2.team.TeamFolderStatus;
import com.dropbox.core.v2.team.TeamMemberInfo;
import com.dropbox.core.v2.team.TeamMemberProfile;
import com.dropbox.core.v2.team.TeamMemberStatus;
import com.dropbox.core.v2.team.TeamMembershipType;
import com.dropbox.core.v2.teamcommon.GroupManagementType;
import com.dropbox.core.v2.teamcommon.GroupType;
import com.dropbox.core.v2.files.ContentSyncSetting;
import com.dropbox.core.v2.files.SyncSetting;
import com.dropbox.core.v2.users.Name;

/** The roles which the files of a team folder get. */
public class DropboxTeamFolderRoleTest extends UnitDsTestCase {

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
    }

    @Override
    public void tearDown(TestInfo testInfo) throws Exception {
        ComponentUtil.setFessConfig(null);
        super.tearDown(testInfo);
    }

    @Test
    public void test_byDefaultOnlyTheFolderMembersGetTheFiles() {
        final StubClient client = new StubClient();
        client.folderMembers = Set.of("m2");

        assertEquals("[1m2@example.com]", crawl(client, null).toString());
    }

    @Test
    public void test_everyTeamMemberGetsTheFilesWhenTurnedOff() {
        final StubClient client = new StubClient();

        assertEquals("[1m1@example.com, 1m2@example.com, 1m3@example.com]", crawl(client, "false").toString());
        assertEquals("the folder members must not be requested", 0, client.folderMemberRequests);
    }

    @Test
    public void test_onlyFalseTurnsItOff() {
        final StubClient client = new StubClient();
        client.folderMembers = Set.of("m2");

        assertEquals("[1m2@example.com]", crawl(client, "").toString());
        assertEquals("[1m2@example.com]", crawl(client, "off").toString());
        assertEquals("[1m1@example.com, 1m2@example.com, 1m3@example.com]", crawl(client, "False").toString());
    }

    @Test
    public void test_onlyTheFolderMembersGetTheFiles() {
        final StubClient client = new StubClient();
        // one user by ID, one by e-mail address, and someone outside the team
        client.folderMembers = Set.of("m1", "m3@example.com", "guest@other.example");

        assertEquals("[1m1@example.com, 1m3@example.com]", crawl(client, "true").toString());
    }

    @Test
    public void test_aFolderWithoutTeamMembersGetsNoMemberRole() {
        final StubClient client = new StubClient();
        client.folderMembers = Set.of("guest@other.example");

        assertEquals("[]", crawl(client, "true").toString());
    }

    @Test
    public void test_folderMemberFailureFailsTheCrawlWithoutStoringTheFolder() {
        final StubClient client = new StubClient();
        client.folderMembers = null;
        final List<List<String>> stored = new ArrayList<>();

        try {
            store(client, stored).storeData(null, null, params("true"), new HashMap<>(), new HashMap<>());
            fail("the crawl must fail");
        } catch (final DataStoreException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("tf1"));
        }
        assertEquals("[]", stored.toString());
    }

    @Test
    public void test_onlyActiveTeamFoldersAreCrawled() {
        final List<String> listed = new ArrayList<>();
        final StubClient client = new StubClient() {
            @Override
            public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) {
                for (final TeamFolderStatus status : TeamFolderStatus.values()) {
                    consumer.accept(new TeamFolderMetadata(status.name(), status.name(), status, false, SyncSetting.DEFAULT,
                            List.<ContentSyncSetting> of()));
                }
            }

            @Override
            public void getTeamFiles(final String adminId, final String teamFolderId, final String path, final boolean recursive,
                    final Consumer<Metadata> consumer) {
                listed.add(teamFolderId);
            }
        };

        store(client, new ArrayList<>()).storeData(null, null, params("false"), new HashMap<>(), new HashMap<>());

        assertEquals("[ACTIVE]", listed.toString());
    }

    @Test
    public void test_getTeamFolderMembers_readsUsersAndGroupMembersOfEveryPage() throws Exception {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        final DropboxClient client = new DropboxClient(params);
        final Map<String, String> responses = new HashMap<>();
        responses.put("https://api.dropboxapi.com/2/sharing/list_folder_members",
                new SharedFolderMembers(List.of(user("m1", "m1@example.com")), List.of(group("g1")), List.of(), "c1").toString());
        responses.put("https://api.dropboxapi.com/2/sharing/list_folder_members/continue",
                new SharedFolderMembers(List.of(user(null, "guest@other.example")), List.of(), List.of()).toString());
        responses.put("https://api.dropboxapi.com/2/team/groups/members/list",
                new GroupsMembersListResult(List.of(groupMember("m2")), "g-c1", true).toString());
        responses.put("https://api.dropboxapi.com/2/team/groups/members/list/continue",
                new GroupsMembersListResult(List.of(groupMember("m3")), "g-c2", false).toString());
        client.teamClient = teamClient((url, body) -> responses.get(url));

        assertEquals("[guest@other.example, m1, m1@example.com, m2, m3]",
                client.getTeamFolderMembers("admin", "tf1").stream().sorted().toList().toString());
    }

    @Test
    public void test_getTeamFolderMembers_onlyThoseWhoCanViewTheFiles() throws Exception {
        final List<List<UserMembershipInfo>> users = List.of(new ArrayList<>(), new ArrayList<>());
        final List<List<GroupMembershipInfo>> groups = List.of(new ArrayList<>(), new ArrayList<>());
        for (final AccessLevel level : AccessLevel.values()) {
            final String name = level.name().toLowerCase(Locale.ROOT);
            // every other one is on the second page
            users.get(level.ordinal() % 2).add(user("u-" + name, name + "@example.com", level));
            groups.get(level.ordinal() % 2).add(group("g-" + name, level));
        }
        final List<String> requestedGroups = new ArrayList<>();
        final DropboxClient client = new DropboxClient(params(null));
        client.teamClient = teamClient((url, body) -> {
            if (url.endsWith("/sharing/list_folder_members")) {
                return new SharedFolderMembers(users.get(0), groups.get(0), List.of(), "c1").toString();
            }
            if (url.endsWith("/sharing/list_folder_members/continue")) {
                return new SharedFolderMembers(users.get(1), groups.get(1), List.of()).toString();
            }
            // each group has one member, named after the access level of the group
            final String name = body.replaceAll("(?s).*\"g-([a-z_]+)\".*", "$1");
            requestedGroups.add(name);
            return new GroupsMembersListResult(List.of(groupMember("gm-" + name)), "g-c1", false).toString();
        });

        assertEquals(
                "[editor@example.com, gm-editor, gm-owner, gm-viewer, gm-viewer_no_comment, owner@example.com, "
                        + "u-editor, u-owner, u-viewer, u-viewer_no_comment, viewer@example.com, viewer_no_comment@example.com]",
                client.getTeamFolderMembers("admin", "tf1").stream().sorted().toList().toString());
        assertEquals("[editor, owner, viewer, viewer_no_comment]", requestedGroups.stream().sorted().toList().toString());
    }

    @Test
    public void test_aMemberWhoOnlyPassesThroughGetsTheFilesOnlyThroughAGroup() {
        final StubClient client = new StubClient();
        client.readFolderMembers = true;
        final Map<String, String> responses = new HashMap<>();
        responses.put("https://api.dropboxapi.com/2/sharing/list_folder_members",
                new SharedFolderMembers(List.of(user("m1", "m1@example.com", AccessLevel.TRAVERSE),
                        user("m2", "m2@example.com", AccessLevel.TRAVERSE), user("m3", "m3@example.com", AccessLevel.NO_ACCESS)),
                        List.of(group("g1", AccessLevel.VIEWER)), List.of()).toString());
        responses.put("https://api.dropboxapi.com/2/team/groups/members/list",
                new GroupsMembersListResult(List.of(groupMember("m1")), "g-c1", false).toString());
        client.teamClient = teamClient((url, body) -> responses.get(url));

        assertEquals("[1m1@example.com]", crawl(client, "true").toString());
    }

    private List<String> crawl(final StubClient client, final String useFolderMembers) {
        final List<List<String>> stored = new ArrayList<>();
        store(client, stored).storeData(null, null, params(useFolderMembers), new HashMap<>(), new HashMap<>());
        assertEquals(1, stored.size());
        return stored.get(0);
    }

    /** A data store which records the roles of each file instead of indexing it. */
    private static DropboxDataStore store(final DropboxClient client, final List<List<String>> stored) {
        final List<List<String>> roleLists = Collections.synchronizedList(stored);
        return new DropboxDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }

            @Override
            protected void storeFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
                    final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Config config,
                    final DropboxClient dropboxClient, final String memberId, final String adminId, final String teamFolderId,
                    final String path, final Metadata metadata, final List<String> roles) {
                roleLists.add(roles);
            }
        };
    }

    private static DataStoreParams params(final String useFolderMembers) {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        if (useFolderMembers != null) {
            params.put("use_team_folder_members", useFolderMembers);
        }
        return params;
    }

    private static TeamMemberInfo member(final String id) {
        return new TeamMemberInfo(new TeamMemberProfile(id, id + "@example.com", true, TeamMemberStatus.ACTIVE,
                new Name(id, id, id, id, id), TeamMembershipType.FULL, List.of(), "1", "1"), AdminTier.TEAM_ADMIN);
    }

    private static UserMembershipInfo user(final String teamMemberId, final String email) {
        return user(teamMemberId, email, AccessLevel.EDITOR);
    }

    private static UserMembershipInfo user(final String teamMemberId, final String email, final AccessLevel level) {
        return new UserMembershipInfo(level, new UserInfo("dbid:" + "0".repeat(35), email, email, true, teamMemberId));
    }

    private static GroupMembershipInfo group(final String id) {
        return group(id, AccessLevel.EDITOR);
    }

    private static GroupMembershipInfo group(final String id, final AccessLevel level) {
        return new GroupMembershipInfo(level,
                new GroupInfo(id, id, GroupManagementType.COMPANY_MANAGED, GroupType.USER_MANAGED, true, false, false));
    }

    private static GroupMemberInfo groupMember(final String id) {
        return new GroupMemberInfo(new MemberProfile(id, id + "@example.com", true, TeamMemberStatus.ACTIVE, new Name(id, id, id, id, id),
                TeamMembershipType.FULL), com.dropbox.core.v2.team.GroupAccessType.MEMBER);
    }

    private static DbxTeamClientV2 teamClient(final BiFunction<String, String, String> responses) {
        return new DbxTeamClientV2(DbxRequestConfig.newBuilder("test").withHttpRequestor(requestor(responses)).build(), "test_token");
    }

    /** Answers each POST with the JSON given for its URL and request body. */
    private static HttpRequestor requestor(final BiFunction<String, String, String> responses) {
        return new HttpRequestor() {
            @Override
            public Response doGet(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }

            @Override
            public Uploader startPost(final String url, final Iterable<Header> headers) {
                return new Uploader() {
                    private final ByteArrayOutputStream body = new ByteArrayOutputStream();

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
                        final String response = responses.apply(url, body.toString(StandardCharsets.UTF_8));
                        return new Response(200, new ByteArrayInputStream(response.getBytes(StandardCharsets.UTF_8)), Map.of());
                    }
                };
            }

            @Override
            public Uploader startPut(final String url, final Iterable<Header> headers) {
                throw new UnsupportedOperationException(url);
            }
        };
    }

    /** A team of three with one team folder which holds one file. */
    private static class StubClient extends DropboxClient {
        private Set<String> folderMembers = Set.of();
        private int folderMemberRequests;
        /** Whether the folder members are read from the responses given to the team client. */
        private boolean readFolderMembers;

        StubClient() {
            super(params(null));
        }

        @Override
        public List<TeamMemberInfo> getMembers() {
            return List.of(member("m1"), member("m2"), member("m3"));
        }

        @Override
        public void getMemberFiles(final String memberId, final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
            // no personal files
        }

        @Override
        public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) {
            consumer.accept(new TeamFolderMetadata("tf1", "team", TeamFolderStatus.ACTIVE, false, SyncSetting.DEFAULT,
                    List.<ContentSyncSetting> of()));
        }

        @Override
        public void getTeamFiles(final String adminId, final String teamFolderId, final String path, final boolean recursive,
                final Consumer<Metadata> consumer) {
            consumer.accept(new FileMetadata("a.txt", "id:a", new Date(0), new Date(0), "0123456789", 1L));
        }

        @Override
        public Set<String> getTeamFolderMembers(final String adminId, final String teamFolderId) throws DbxException {
            folderMemberRequests++;
            if (readFolderMembers) {
                return super.getTeamFolderMembers(adminId, teamFolderId);
            }
            if (folderMembers == null) {
                throw new DbxException("listing failed");
            }
            return folderMembers;
        }
    }
}
