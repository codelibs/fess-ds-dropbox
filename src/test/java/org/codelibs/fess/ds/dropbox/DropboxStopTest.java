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
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import org.codelibs.fess.ds.AbstractDataStore;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.helper.SystemHelper;
import org.codelibs.fess.util.ComponentUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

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

/**
 * A stopped data store does not go on to the next member, team folder or entry of a Basic plan listing.
 */
public class DropboxStopTest extends UnitDsTestCase {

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
    public void test_stopSkipsTheRemainingMembers() {
        final StubClient client = new StubClient();

        crawl(client, "false");

        assertEquals("[m1]", client.listedMembers.toString());
    }

    @Test
    public void test_stopSkipsTheRemainingTeamFolders() {
        final StubClient client = new StubClient();
        client.stopOnMember = false;

        crawl(client, "false");

        assertEquals("[tf1]", client.listedTeamFolders.toString());
    }

    @Test
    public void test_stopSkipsTheRemainingBasicEntries() {
        final StubClient client = new StubClient();

        crawl(client, "true");

        assertEquals("[, /a]", client.listedPaths.toString());
    }

    @Test
    public void test_stopSkipsTheRemainingPaperMembers() {
        final StubClient client = new StubClient();

        crawlPapers(client, "false");

        assertEquals("[m1]", client.listedMembers.toString());
    }

    @Test
    public void test_stopSkipsTheRemainingBasicPaperEntries() {
        final StubClient client = new StubClient();

        crawlPapers(client, "true");

        assertEquals("[, /a]", client.listedPaths.toString());
    }

    private void crawl(final StubClient client, final String basicPlan) {
        final DropboxDataStore store = new DropboxDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        };
        client.store = store;
        store.storeData(null, null, params(basicPlan), new HashMap<>(), new HashMap<>());
    }

    private void crawlPapers(final StubClient client, final String basicPlan) {
        final DropboxPaperDataStore store = new DropboxPaperDataStore() {
            @Override
            protected DropboxClient createClient(final DataStoreParams paramMap) {
                return client;
            }
        };
        client.store = store;
        store.storeData(null, null, params(basicPlan), new HashMap<>(), new HashMap<>());
    }

    private static DataStoreParams params(final String basicPlan) {
        final DataStoreParams params = new DataStoreParams();
        params.put(DropboxClient.ACCESS_TOKEN, "test_token");
        params.put(DropboxDataStore.BASIC_PLAN, basicPlan);
        return params;
    }

    private static TeamMemberInfo member(final String id) {
        return new TeamMemberInfo(new TeamMemberProfile(id, id + "@example.com", true, TeamMemberStatus.ACTIVE,
                new Name(id, id, id, id, id), TeamMembershipType.FULL, List.of(), "1", "1"), AdminTier.TEAM_ADMIN);
    }

    private static TeamFolderMetadata teamFolder(final String id) {
        return new TeamFolderMetadata(id, id, TeamFolderStatus.ACTIVE, false, SyncSetting.DEFAULT, List.of());
    }

    private static FolderMetadata folder(final String name) {
        return new FolderMetadata(name, "id:" + name, "/" + name, "/" + name, null, null, null, null, null);
    }

    /** Client double that stops the data store while the first member, team folder or folder is being listed. */
    private static class StubClient extends DropboxClient {
        private final List<String> listedMembers = new ArrayList<>();
        private final List<String> listedTeamFolders = new ArrayList<>();
        private final List<String> listedPaths = new ArrayList<>();
        private AbstractDataStore store;
        private boolean stopOnMember = true;

        StubClient() {
            super(params("false"));
        }

        @Override
        public List<TeamMemberInfo> getMembers() {
            return List.of(member("m1"), member("m2"));
        }

        @Override
        public void getMembers(final Consumer<TeamMemberInfo> consumer) {
            getMembers().forEach(consumer);
        }

        @Override
        public void getMemberFiles(final String memberId, final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
            listedMembers.add(memberId);
            if (stopOnMember) {
                store.stop();
            }
        }

        @Override
        public void getMemberPaperIds(final String memberId, final Consumer<String> consumer) {
            // no Paper documents
        }

        @Override
        public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) {
            List.of(teamFolder("tf1"), teamFolder("tf2")).forEach(consumer);
        }

        @Override
        public Set<String> getTeamFolderMembers(final String adminId, final String teamFolderId) {
            return Set.of("m1");
        }

        @Override
        public void getTeamFiles(final String adminId, final String teamFolderId, final String path, final boolean recursive,
                final Consumer<Metadata> consumer) {
            listedTeamFolders.add(teamFolderId);
            store.stop();
        }

        @Override
        public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) {
            listedPaths.add(path);
            if (path.isEmpty()) {
                List.<Metadata> of(folder("a"), folder("b")).forEach(consumer);
            } else {
                store.stop();
            }
        }
    }
}
