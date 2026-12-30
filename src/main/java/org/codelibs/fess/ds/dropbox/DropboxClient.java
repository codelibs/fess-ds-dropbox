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
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import org.apache.commons.io.output.DeferredFileOutputStream;
import org.apache.commons.lang3.SystemUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.crawler.util.TemporaryFileInputStream;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreException;

import com.dropbox.core.DbxDownloader;
import com.dropbox.core.DbxException;
import com.dropbox.core.DbxRequestConfig;
import com.dropbox.core.http.StandardHttpRequestor;
import com.dropbox.core.oauth.DbxCredential;
import com.dropbox.core.oauth.DbxOAuthException;
import com.dropbox.core.v2.DbxClientV2;
import com.dropbox.core.v2.DbxTeamClientV2;
import com.dropbox.core.v2.common.PathRoot;
import com.dropbox.core.v2.files.ExportResult;
import com.dropbox.core.v2.files.FileMetadata;
import com.dropbox.core.v2.files.FolderMetadata;
import com.dropbox.core.v2.files.ListFolderResult;
import com.dropbox.core.v2.files.Metadata;
import com.dropbox.core.v2.paper.ExportFormat;
import com.dropbox.core.v2.paper.ListPaperDocsResponse;
import com.dropbox.core.v2.paper.PaperDocExportResult;
import com.dropbox.core.v2.sharing.AccessLevel;
import com.dropbox.core.v2.sharing.DbxUserSharingRequests;
import com.dropbox.core.v2.sharing.SharedFolderMembers;
import com.dropbox.core.v2.sharing.UserMembershipInfo;
import com.dropbox.core.v2.team.AdminTier;
import com.dropbox.core.v2.team.GroupSelector;
import com.dropbox.core.v2.team.GroupsMembersListResult;
import com.dropbox.core.v2.team.MembersListResult;
import com.dropbox.core.v2.team.TeamFolderListResult;
import com.dropbox.core.v2.team.TeamFolderMetadata;
import com.dropbox.core.v2.team.TeamMemberInfo;

/**
 * This class provides a client for accessing Dropbox APIs.
 * It supports both individual and team accounts.
 */
public class DropboxClient {

    private static final Logger logger = LogManager.getLogger(DropboxClient.class);

    /** Key for the App Key parameter. */
    protected static final String APP_KEY = "app_key";
    /** Key for the App Secret parameter. */
    protected static final String APP_SECRET = "app_secret";
    /** Key for the Access Token parameter. */
    protected static final String ACCESS_TOKEN = "access_token";
    /** Key for the Refresh Token parameter. */
    protected static final String REFRESH_TOKEN = "refresh_token";

    /** The parameters of the refresh token authentication, which are set together. Scripts cannot read them. */
    static final List<String> REFRESH_PARAMS = List.of(REFRESH_TOKEN, APP_KEY, APP_SECRET);

    /** Key for the proxy host parameter. */
    protected static final String PROXY_HOST = "proxy_host";
    /** Key for the proxy port parameter. */
    protected static final String PROXY_PORT = "proxy_port";

    /** Key for the maximum cached content size parameter. */
    protected static final String MAX_CACHED_CONTENT_SIZE = "max_cached_content_size";

    /** The access levels with which a member of a shared folder can view its files. */
    private static final Set<AccessLevel> VIEW_ACCESS_LEVELS =
            Set.of(AccessLevel.OWNER, AccessLevel.EDITOR, AccessLevel.VIEWER, AccessLevel.VIEWER_NO_COMMENT);

    /** Dropbox request configuration. */
    protected DbxRequestConfig config;
    /** Dropbox client for basic accounts. */
    protected DbxClientV2 basicClient;
    /** Dropbox client for team accounts. */
    protected DbxTeamClientV2 teamClient;
    /** DataStore parameters. */
    protected DataStoreParams params;

    /** Maximum size of content to be cached in memory. */
    protected int maxCachedContentSize = 1024 * 1024;

    /**
     * Constructs a new DropboxClient with the given DataStore parameters.
     *
     * @param params The DataStore parameters for configuration.
     * @throws DataStoreException If neither an access token nor a refresh token is provided, or the refresh token
     *         cannot be used.
     */
    public DropboxClient(final DataStoreParams params) {
        this(params, createRequestConfig(params));
    }

    /**
     * Constructs a new DropboxClient with the given DataStore parameters and request configuration.
     *
     * @param params The DataStore parameters for configuration.
     * @param config The request configuration.
     * @throws DataStoreException If neither an access token nor a refresh token is provided, or the refresh token
     *         cannot be used.
     */
    protected DropboxClient(final DataStoreParams params, final DbxRequestConfig config) {
        this.params = params;
        this.config = config;

        // one credential for both, so a refreshed access token is seen by every client made from them
        final DbxCredential credential = createCredential(params, config);
        this.basicClient = new DbxClientV2(config, credential);
        this.teamClient = new DbxTeamClientV2(config, credential);

        final String size = params.getAsString(MAX_CACHED_CONTENT_SIZE);
        if (StringUtil.isNotBlank(size)) {
            maxCachedContentSize = Integer.parseInt(size);
        }
    }

    /**
     * Creates the credential. With {@code refresh_token}, {@code app_key} and {@code app_secret}, an access token is
     * requested here, and the SDK requests another one when it expires; {@code access_token} is not used. Without
     * them, {@code access_token} is used as it is.
     *
     * @param params The DataStore parameters.
     * @param config The request configuration.
     * @return The credential.
     * @throws DataStoreException If the parameters are incomplete or no access token can be requested with them.
     */
    private static DbxCredential createCredential(final DataStoreParams params, final DbxRequestConfig config) {
        final List<String> missing =
                REFRESH_PARAMS.stream().filter(name -> StringUtil.isBlank(params.getAsString(name, StringUtil.EMPTY))).toList();
        if (missing.size() == REFRESH_PARAMS.size()) {
            final String accessToken = params.getAsString(ACCESS_TOKEN, StringUtil.EMPTY);
            if (StringUtil.isBlank(accessToken)) {
                throw new DataStoreException("Parameter '" + ACCESS_TOKEN + "' is required, unless '" + REFRESH_TOKEN + "', '" + APP_KEY
                        + "' and '" + APP_SECRET + "' are set");
            }
            return new DbxCredential(accessToken);
        }
        if (!missing.isEmpty()) {
            throw new DataStoreException("Missing parameters: " + String.join(", ", missing) + ". '" + REFRESH_TOKEN + "', '" + APP_KEY
                    + "' and '" + APP_SECRET + "' have to be set together.");
        }
        // there is no access token yet, so it starts as an expired one
        final DbxCredential credential = new DbxCredential(StringUtil.EMPTY, 0L, params.getAsString(REFRESH_TOKEN),
                params.getAsString(APP_KEY), params.getAsString(APP_SECRET));
        try {
            // Refreshed here because, before a request, the SDK ignores a refused refresh token (invalid_grant)
            // and sends the request with the expired access token.
            credential.refresh(config);
        } catch (final DbxException e) {
            final String cause =
                    e instanceof final DbxOAuthException oauth ? oauth.getDbxOAuthError().getError() : e.getClass().getSimpleName();
            throw new DataStoreException("Failed to get an access token with '" + REFRESH_TOKEN + "'. Check '" + REFRESH_TOKEN + "', '"
                    + APP_KEY + "' and '" + APP_SECRET + "'. cause=" + cause, e);
        }
        return credential;
    }

    /**
     * Creates the request configuration. The SDK sends a request again, up to three times and after the
     * time given by the server, when it is rate limited (429) or the service is unavailable (503).
     * <p>
     * The SDK's default requestor always connects directly (it is built with {@code Proxy.NO_PROXY} and
     * ignores the JVM proxy properties), so a proxy given by the {@code proxy_host} and {@code proxy_port}
     * parameters is passed to it explicitly.
     *
     * @param params The DataStore parameters.
     * @return The request configuration.
     * @throws DataStoreException If {@code proxy_host} is set but {@code proxy_port} is missing or invalid.
     */
    protected static DbxRequestConfig createRequestConfig(final DataStoreParams params) {
        final DbxRequestConfig.Builder builder = DbxRequestConfig.newBuilder("fess").withAutoRetryEnabled();
        final String proxyHost = params.getAsString(PROXY_HOST, StringUtil.EMPTY);
        if (StringUtil.isBlank(proxyHost)) {
            return builder.build();
        }
        final String proxyPort = params.getAsString(PROXY_PORT, StringUtil.EMPTY);
        if (StringUtil.isBlank(proxyPort)) {
            throw new DataStoreException("Parameter '" + PROXY_PORT + "' is required when '" + PROXY_HOST + "' is set");
        }
        final int port;
        try {
            port = Integer.parseInt(proxyPort.trim());
        } catch (final NumberFormatException e) {
            throw new DataStoreException("Parameter '" + PROXY_PORT + "' is invalid: " + proxyPort, e);
        }
        if (logger.isDebugEnabled()) {
            logger.debug("proxy: {}:{}", proxyHost, port);
        }
        final Proxy proxy = new Proxy(Proxy.Type.HTTP, new InetSocketAddress(proxyHost.trim(), port));
        return builder.withHttpRequestor(new StandardHttpRequestor(StandardHttpRequestor.Config.builder().withProxy(proxy).build()))
                .build();
    }

    /**
     * Retrieves all members of the team and processes them with the given consumer.
     *
     * @param consumer A consumer to process each team member.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void getMembers(final Consumer<TeamMemberInfo> consumer) throws DbxException {
        getMembers().forEach(consumer);
    }

    /**
     * Retrieves a list of all members in the team.
     *
     * @return A list of team members.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public List<TeamMemberInfo> getMembers() throws DbxException {
        MembersListResult result = teamClient.team().membersList();
        final List<TeamMemberInfo> members = new ArrayList<>(result.getMembers());
        while (result.getHasMore()) {
            result = teamClient.team().membersListContinue(result.getCursor());
            members.addAll(result.getMembers());
        }
        return members;
    }

    /**
     * Retrieves files and folders for a specific team member and processes them.
     *
     * @param memberId The ID of the team member.
     * @param path The path to list files from.
     * @param crawlPapers Whether to include Paper documents.
     * @param consumer A consumer to process each metadata entry.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void getMemberFiles(final String memberId, final String path, final boolean crawlPapers, final Consumer<Metadata> consumer)
            throws DbxException {
        ListFolderResult listFolderResult = teamClient.asMember(memberId).files().listFolderBuilder(path).withRecursive(true).start();
        while (true) {
            for (final Metadata file : listFolderResult.getEntries()) {
                if (crawlPapers) {
                    if (file.getName().endsWith(".paper")) {
                        // process only paper files (DropboxPaperDataStore)
                        consumer.accept(file);
                    }
                } else if (!file.getName().endsWith(".paper")) {
                    // process files except paper files (DropboxDataStore)
                    consumer.accept(file);
                }
            }
            if (!listFolderResult.getHasMore()) {
                break;
            }
            listFolderResult = teamClient.asMember(memberId).files().listFolderContinue(listFolderResult.getCursor());
        }
    }

    /**
     * Retrieves Paper document IDs for a specific team member.
     *
     * @param memberId The ID of the team member.
     * @param consumer A consumer to process each Paper document ID.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void getMemberPaperIds(final String memberId, final Consumer<String> consumer) throws DbxException {
        ListPaperDocsResponse listPaperDocsResponse = teamClient.asMember(memberId).paper().docsListBuilder().start();
        while (true) {
            listPaperDocsResponse.getDocIds().forEach(consumer);
            if (!listPaperDocsResponse.getHasMore()) {
                break;
            }
            listPaperDocsResponse = teamClient.asMember(memberId).paper().docsListContinue(listPaperDocsResponse.getCursor().getValue());
        }
    }

    /**
     * Retrieves all team folders and processes them.
     *
     * @param consumer A consumer to process each team folder metadata.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void getTeamFolders(final Consumer<TeamFolderMetadata> consumer) throws DbxException {
        TeamFolderListResult teamFolderListResult = teamClient.team().teamFolderList();
        while (true) {
            teamFolderListResult.getTeamFolders().forEach(consumer);
            if (!teamFolderListResult.getHasMore()) {
                break;
            }
            teamFolderListResult = teamClient.team().teamFolderListContinue(teamFolderListResult.getCursor());
        }
    }

    /**
     * Retrieves who can view the files of a team folder, either directly or through a group. A user or a group counts
     * only as an owner, editor or viewer of the folder, not with traverse or no access.
     *
     * @param adminId The ID of the administrator.
     * @param teamFolderId The ID of the team folder.
     * @return The team member IDs and e-mail addresses of those direct members, and the team member IDs of the members of
     *         those member groups.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public Set<String> getTeamFolderMembers(final String adminId, final String teamFolderId) throws DbxException {
        final DbxUserSharingRequests sharing = teamClient.asAdmin(adminId).sharing();
        final Set<String> members = new HashSet<>();
        final Set<String> groupIds = new LinkedHashSet<>();
        SharedFolderMembers folderMembers = sharing.listFolderMembers(teamFolderId);
        while (true) {
            for (final UserMembershipInfo user : folderMembers.getUsers()) {
                if (!VIEW_ACCESS_LEVELS.contains(user.getAccessType())) {
                    continue;
                }
                if (user.getUser().getTeamMemberId() != null) {
                    members.add(user.getUser().getTeamMemberId());
                }
                members.add(user.getUser().getEmail());
            }
            folderMembers.getGroups()
                    .stream()
                    .filter(group -> VIEW_ACCESS_LEVELS.contains(group.getAccessType()))
                    .forEach(group -> groupIds.add(group.getGroup().getGroupId()));
            if (folderMembers.getCursor() == null) {
                break;
            }
            folderMembers = sharing.listFolderMembersContinue(folderMembers.getCursor());
        }
        for (final String groupId : groupIds) {
            GroupsMembersListResult groupMembers = teamClient.team().groupsMembersList(GroupSelector.groupId(groupId));
            while (true) {
                groupMembers.getMembers().forEach(member -> members.add(member.getProfile().getTeamMemberId()));
                if (!groupMembers.getHasMore()) {
                    break;
                }
                groupMembers = teamClient.team().groupsMembersListContinue(groupMembers.getCursor());
            }
        }
        return members;
    }

    /**
     * Retrieves files from a team folder.
     *
     * @param adminId The ID of the administrator.
     * @param teamFolderId The ID of the team folder.
     * @param consumer A consumer to process each metadata entry.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void getTeamFiles(final String adminId, final String teamFolderId, final Consumer<Metadata> consumer) throws DbxException {
        getTeamFiles(adminId, teamFolderId, "", true, consumer);
    }

    /**
     * Retrieves files from a team folder with more options.
     *
     * @param adminId The ID of the administrator.
     * @param teamFolderId The ID of the team folder.
     * @param path The path within the team folder.
     * @param recursive Whether to list files recursively.
     * @param consumer A consumer to process each metadata entry.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void getTeamFiles(final String adminId, final String teamFolderId, final String path, final boolean recursive,
            final Consumer<Metadata> consumer) throws DbxException {
        final DbxClientV2 clientV2 = teamClient.asAdmin(adminId).withPathRoot(PathRoot.namespaceId(teamFolderId));
        ListFolderResult listFolderResult =
                clientV2.files().listFolderBuilder("ns:" + teamFolderId + path).withRecursive(recursive).start();
        while (true) {
            listFolderResult.getEntries().forEach(consumer);
            if (!listFolderResult.getHasMore()) {
                break;
            }
            listFolderResult = clientV2.files().listFolderContinue(listFolderResult.getCursor());
        }
    }

    /**
     * Lists files and folders in a given path for a basic account.
     *
     * @param path The path to list.
     * @param crawlPapers Whether to include Paper documents.
     * @param consumer A consumer to process each metadata entry.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public void listFiles(final String path, final boolean crawlPapers, final Consumer<Metadata> consumer) throws DbxException {
        ListFolderResult listFolderResult = basicClient.files().listFolder(path);
        while (true) {
            for (final Metadata file : listFolderResult.getEntries()) {
                if (crawlPapers) {
                    if (file instanceof FolderMetadata) {
                        consumer.accept(file);
                    } else if (file.getName().endsWith(".paper")) {
                        // process only paper files (DropboxPaperDataStore)
                        consumer.accept(file);
                    }
                } else if (!file.getName().endsWith(".paper")) {
                    // process files except paper files (DropboxDataStore)
                    consumer.accept(file);
                }
            }
            if (!listFolderResult.getHasMore()) {
                break;
            }
            listFolderResult = basicClient.files().listFolderContinue(listFolderResult.getCursor());
        }
    }

    /**
     * Gets an input stream for a file.
     *
     * @param file The file metadata.
     * @return An input stream for the file content.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public InputStream getFileInputStream(final FileMetadata file) throws DbxException {
        return receive(out -> basicClient.files().downloadBuilder(file.getPathLower()).download(out),
                "Failed to create an input stream from " + file.getId());
    }

    /**
     * Receives the whole body of an export before it is used, so that a lost connection fails the request and not
     * the extraction of the text, whose failure is taken for a broken file.
     *
     * @param downloader The download, which is closed.
     * @return An input stream for the body.
     * @throws DbxException If the body cannot be received.
     */
    public InputStream readBody(final DbxDownloader<?> downloader) throws DbxException {
        try (downloader) {
            return receive(downloader::download, "Failed to read an export");
        }
    }

    /**
     * Gets an input stream for a file of a specific team member.
     *
     * @param memberId The ID of the team member.
     * @param file The file metadata.
     * @return An input stream for the file content.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public InputStream getMemberFileInputStream(final String memberId, final FileMetadata file) throws DbxException {
        return receive(out -> teamClient.asMember(memberId).files().download(file.getPathDisplay()).download(out),
                "Failed to create an input stream from " + file.getId());
    }

    /**
     * Gets an input stream for a file in a team folder.
     *
     * @param adminId The ID of the administrator.
     * @param teamFolderId The ID of the team folder.
     * @param file The file metadata.
     * @return An input stream for the file content.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public InputStream getTeamFileInputStream(final String adminId, final String teamFolderId, final FileMetadata file)
            throws DbxException {
        return receive(out -> teamClient.asAdmin(adminId)
                .withPathRoot(PathRoot.namespaceId(teamFolderId))
                .files()
                .download(file.getPathDisplay())
                .download(out), "Failed to create an input stream from " + file.getId());
    }

    /** Writes the content of a download. */
    @FunctionalInterface
    private interface Download {
        void writeTo(OutputStream out) throws DbxException, IOException;
    }

    /**
     * Receives a download, in memory or, when it is large, in a temporary file. The file is deleted when the returned
     * stream is closed, or here when the download fails.
     */
    private InputStream receive(final Download download, final String failureMessage) throws DbxException {
        final DeferredFileOutputStream dfos =
                new DeferredFileOutputStream(maxCachedContentSize, "crawler-DropboxClient-", ".out", SystemUtils.getJavaIoTmpDir());
        boolean received = false;
        try {
            try (dfos) {
                download.writeTo(dfos);
            }
            final InputStream in =
                    dfos.isInMemory() ? new ByteArrayInputStream(dfos.getData()) : new TemporaryFileInputStream(dfos.getFile());
            received = true;
            return in;
        } catch (final IOException e) {
            throw new CrawlingAccessException(failureMessage, e);
        } finally {
            if (!received && !dfos.isInMemory() && !dfos.getFile().delete()) {
                logger.warn("Failed to delete {}.", dfos.getFile());
            }
        }
    }

    /**
     * Gets a downloader for a Paper document.
     *
     * @param memberId The ID of the team member.
     * @param docId The ID of the Paper document.
     * @return A downloader for the Paper document.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public DbxDownloader<PaperDocExportResult> getPaperDownloader(final String memberId, final String docId) throws DbxException {
        return teamClient.asMember(memberId).paper().docsDownload(docId, ExportFormat.MARKDOWN);
    }

    /**
     * Gets an exporter for a file for basic plan.
     *
     * @param path The path of the file.
     * @return An exporter for the file.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public DbxDownloader<ExportResult> getBasicExporter(final String path) throws DbxException {
        return basicClient.files().export(path, "markdown");
    }

    /**
     * Gets an exporter for a file of a specific team member.
     *
     * @param memberId The ID of the team member.
     * @param path The path of the file.
     * @return An exporter for the file.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public DbxDownloader<ExportResult> getMemberExporter(final String memberId, final String path) throws DbxException {
        return teamClient.asMember(memberId).files().export(path, "markdown");
    }

    /**
     * Gets a downloader for a Paper document for basic plan.
     *
     * @param docId The ID of the Paper document.
     * @return A downloader for the Paper document.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public DbxDownloader<PaperDocExportResult> getBasicPaperDownloader(final String docId) throws DbxException {
        return basicClient.paper().docsDownload(docId, ExportFormat.MARKDOWN);
    }

    /**
     * Gets the administrator of the team.
     *
     * @return The team member info of the administrator.
     * @throws DbxException If an error occurs while accessing the Dropbox API.
     */
    public TeamMemberInfo getAdmin() throws DbxException {
        return getAdmin(getMembers());
    }

    /**
     * Finds the administrator from a list of team members.
     *
     * @param members The list of team members.
     * @return The team member info of the administrator.
     * @throws DataStoreException If no administrator is found.
     */
    public TeamMemberInfo getAdmin(final List<TeamMemberInfo> members) {
        for (final TeamMemberInfo member : members) {
            if (member.getRole() == AdminTier.TEAM_ADMIN) {
                return member;
            }
        }
        throw new DataStoreException("Admin is not found");
    }
}
