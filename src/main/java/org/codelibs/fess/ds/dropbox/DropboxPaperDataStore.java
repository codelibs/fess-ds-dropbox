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

import static org.codelibs.fess.ds.dropbox.DropboxDataStore.DEFAULT_PERMISSIONS;
import static org.codelibs.fess.ds.dropbox.DropboxDataStore.NUMBER_OF_THREADS;

import java.io.InputStream;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.http.client.utils.URIBuilder;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.codelibs.core.lang.StringUtil;
import org.codelibs.core.stream.StreamUtil;
import org.codelibs.fess.app.service.FailureUrlService;
import org.codelibs.fess.crawler.exception.CrawlingAccessException;
import org.codelibs.fess.crawler.exception.MultipleCrawlingAccessException;
import org.codelibs.fess.crawler.filter.UrlFilter;
import org.codelibs.fess.ds.AbstractDataStore;
import org.codelibs.fess.ds.callback.IndexUpdateCallback;
import org.codelibs.fess.ds.dropbox.DropboxDataStore.Config;
import org.codelibs.fess.entity.DataStoreParams;
import org.codelibs.fess.exception.DataStoreCrawlingException;
import org.codelibs.fess.exception.DataStoreException;
import org.codelibs.fess.helper.PermissionHelper;
import org.codelibs.fess.opensearch.config.exentity.DataConfig;
import org.codelibs.fess.util.ComponentUtil;

import com.dropbox.core.BadResponseCodeException;
import com.dropbox.core.DbxDownloader;
import com.dropbox.core.DbxException;
import com.dropbox.core.InvalidAccessTokenException;
import com.dropbox.core.NetworkIOException;
import com.dropbox.core.v2.files.ExportResult;
import com.dropbox.core.v2.files.FileMetadata;
import com.dropbox.core.v2.files.FolderMetadata;
import com.dropbox.core.v2.files.Metadata;
import com.dropbox.core.v2.paper.PaperDocExportResult;
import com.dropbox.core.v2.team.TeamMemberInfo;
import com.dropbox.core.v2.team.TeamMemberStatus;

/**
 * DataStore for Dropbox Paper.
 * It crawls Dropbox Paper documents and indexes them.
 * This class supports both individual and team accounts.
 *
 * The following parameters are available:
 * <ul>
 * <li>basic_plan: Set to "true" for individual accounts, "false" for team accounts. Default is "false".</li>
 * <li>number_of_threads: Number of threads to use for crawling. Default is 1.</li>
 * </ul>
 */
public class DropboxPaperDataStore extends AbstractDataStore {

    private static final Logger logger = LogManager.getLogger(DropboxPaperDataStore.class);

    // parameters
    /** Parameter key for the basic plan flag. */
    protected static final String BASIC_PLAN = "basic_plan";

    // scripts
    /** Script key for Paper data. */
    protected static final String PAPER = "paper";
    /** Field key for the Paper URL. */
    protected static final String PAPER_URL = "url";
    /** Field key for the Paper title. */
    protected static final String PAPER_TITLE = "title";
    /** Field key for the Paper contents. */
    protected static final String PAPER_CONTENTS = "contents";
    /** Field key for the Paper owner. */
    protected static final String PAPER_OWNER = "owner";
    /** Field key for the Paper MIME type. */
    protected static final String PAPER_MIMETYPE = "mimetype";
    /** Field key for the Paper file type. */
    protected static final String PAPER_FILETYPE = "filetype";
    /** Field key for the Paper revision. */
    protected static final String PAPER_REVISION = "revision";
    /** Field key for the Paper roles. */
    protected static final String PAPER_ROLES = "roles";

    // other
    /** The name of the extractor to be used for content extraction. */
    protected String extractorName = "tikaExtractor";

    /**
     * Default constructor.
     */
    public DropboxPaperDataStore() {
        super();
    }

    @Override
    protected String getName() {
        return this.getClass().getSimpleName();
    }

    @Override
    protected void storeData(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap) {
        final Config config = new Config(paramMap);
        if (logger.isDebugEnabled()) {
            logger.debug("config: {}", config);
        }
        DropboxDataStore.warnIfRolesNotApplied(paramMap, scriptMap, "paper.roles");
        final ExecutorService executorService =
                Executors.newFixedThreadPool(Integer.parseInt(paramMap.getAsString(NUMBER_OF_THREADS, "1")));
        final List<String> failures = Collections.synchronizedList(new ArrayList<>());
        try {
            final DropboxClient client = createClient(paramMap);
            final Boolean isBasicPlan = Boolean.parseBoolean(paramMap.getAsString(BASIC_PLAN, "false"));
            if (isBasicPlan) {
                crawlBasicPapers(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, config, client, "", failures);
            } else {
                crawlMemberPapers(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, config, client, failures);
            }
            // awaitTermination() only returns early once the executor has been shut down; without
            // this it always waits out the full timeout, even when nothing was submitted.
            executorService.shutdown();
            DropboxDataStore.awaitCompletion(executorService);
            DropboxDataStore.checkFailures(failures);
            DropboxDataStore.checkIncomplete(config);
        } catch (final InterruptedException e) {
            throw new DataStoreException("Interrupted.", e);
        } finally {
            executorService.shutdown();
        }
    }

    /**
     * Crawls Paper documents for each member of a team account.
     *
     * @param dataConfig The data configuration.
     * @param callback The callback for index updates.
     * @param paramMap The DataStore parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param config The configuration object.
     * @param client The Dropbox client.
     * @param failures Receives what could not be listed.
     */
    protected void crawlMemberPapers(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final ExecutorService executorService,
            final Config config, final DropboxClient client, final List<String> failures) {
        if (logger.isDebugEnabled()) {
            logger.debug("Crawling member papers.");
        }
        try {
            client.getMembers(member -> {
                // an invited member has not joined yet and has no documents to list
                if (!alive || member.getProfile().getStatus() == TeamMemberStatus.INVITED) {
                    return;
                }
                final String memberId = member.getProfile().getTeamMemberId();
                final List<String> roles = Collections.singletonList(getMemberRole(member));
                try {
                    client.getMemberPaperIds(memberId, docId -> executorService.execute(() -> storePaper(dataConfig, callback, paramMap,
                            scriptMap, defaultDataMap, config, client, memberId, docId, roles)));
                    client.getMemberFiles(memberId, "", true,
                            metadata -> executorService.execute(() -> storePaperFile(dataConfig, callback, paramMap, scriptMap,
                                    defaultDataMap, config, client, memberId, null, null,
                                    "/" + member.getProfile().getName().getDisplayName() + metadata.getPathDisplay(), metadata, roles)));
                } catch (final DbxException e) {
                    logger.warn("Failed to crawl member papers. memberId={}, cause={}", memberId, describe(e), e);
                    failures.add("member=" + memberId);
                }
            });
        } catch (final DbxException e) {
            throw new DataStoreException("Failed to get team members. cause=" + describe(e), e);
        }
    }

    /**
     * Crawls Paper documents for a basic (individual) account.
     *
     * @param dataConfig The data configuration.
     * @param callback The callback for index updates.
     * @param paramMap The DataStore parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param executorService The executor service.
     * @param config The configuration object.
     * @param client The Dropbox client.
     * @param path The path to crawl.
     * @param failures Receives what could not be listed.
     */
    protected void crawlBasicPapers(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final ExecutorService executorService,
            final Config config, final DropboxClient client, final String path, final List<String> failures) {
        if (logger.isDebugEnabled()) {
            logger.debug("Crawling files: {}", path);
        }

        try {
            client.listFiles(path, true, metadata -> {
                if (!alive) {
                    return;
                }
                if (metadata instanceof FileMetadata) {
                    executorService.execute(() -> {
                        storePaperFile(dataConfig, callback, paramMap, scriptMap, defaultDataMap, config, client, null, null, null,
                                metadata.getPathLower(), metadata, Collections.emptyList());
                    });
                } else if (metadata instanceof FolderMetadata) {
                    crawlBasicPapers(dataConfig, callback, paramMap, scriptMap, defaultDataMap, executorService, config, client,
                            metadata.getPathLower(), failures);
                } else {
                    logger.warn("Unexpected metadata: {}", metadata);
                }
            });
        } catch (DbxException e) {
            logger.warn("Failed to list files. path={}, cause={}", path, describe(e), e);
            failures.add("path=" + path);
        }
    }

    /**
     * Stores a single Paper document in the index.
     *
     * @param dataConfig The data configuration.
     * @param callback The callback for index updates.
     * @param paramMap The DataStore parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param config The configuration object.
     * @param client The Dropbox client.
     * @param memberId The ID of the team member (if applicable).
     * @param docId The ID of the Paper document.
     * @param roles The roles associated with the document.
     */
    protected void storePaper(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Config config, final DropboxClient client,
            final String memberId, final String docId, final List<String> roles) {
        final Map<String, Object> dataMap = new HashMap<>(defaultDataMap);
        // FailureUrlService does not accept an empty URL
        String failureUrl = docId;
        try {
            final Map<String, Object> resultMap = DropboxDataStore.createResultMap(paramMap);
            final Map<String, Object> paperMap = new HashMap<>();

            final String url = getUrlFromId(docId);
            failureUrl = url;

            final UrlFilter urlFilter = config.urlFilter;
            if (urlFilter != null && !urlFilter.match(url)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Not matched: {}", url);
                }
                return;
            }

            logger.info("Crawling URL: {}", url);

            paperMap.put(PAPER_URL, url);

            final DbxDownloader<PaperDocExportResult> downloader = client.getPaperDownloader(memberId, docId);
            final PaperDocExportResult result = downloader.getResult();
            paperMap.put(PAPER_TITLE, result.getTitle());
            final String mimeType = result.getMimeType();
            final String fileType = ComponentUtil.getFileTypeHelper().get(mimeType);
            try (final InputStream in = client.readBody(downloader)) {
                paperMap.put(PAPER_CONTENTS, getPaperContents(in, mimeType, url, config.ignoreError));
            }
            paperMap.put(PAPER_OWNER, result.getOwner());
            paperMap.put(PAPER_MIMETYPE, mimeType);
            paperMap.put(PAPER_FILETYPE, fileType);
            paperMap.put(PAPER_REVISION, result.getRevision());

            // TODO permissions
            // final List<String> permissions = getPaperPermissions(client, memberId, docId);
            final List<String> permissions = new ArrayList<>(roles);
            final PermissionHelper permissionHelper = ComponentUtil.getPermissionHelper();
            StreamUtil.split(paramMap.getAsString(DEFAULT_PERMISSIONS, StringUtil.EMPTY), ",")
                    .of(stream -> stream.filter(StringUtil::isNotBlank).map(permissionHelper::encode).forEach(permissions::add));
            paperMap.put(PAPER_ROLES, permissions.stream().distinct().collect(Collectors.toList()));

            resultMap.put(PAPER, paperMap);

            if (logger.isDebugEnabled()) {
                logger.debug("paperMap: {}", paperMap);
            }

            final String scriptType = getScriptType(paramMap);
            for (final Map.Entry<String, String> entry : scriptMap.entrySet()) {
                final Object convertValue = convertValue(scriptType, entry.getValue(), resultMap);
                if (convertValue != null) {
                    dataMap.put(entry.getKey(), convertValue);
                }
            }
            if (logger.isDebugEnabled()) {
                logger.debug("dataMap: {}", dataMap);
            }

            callback.store(paramMap, dataMap);
        } catch (final CrawlingAccessException e) {
            logger.warn("Crawling Access Exception at : {}", docId, e);

            Throwable target = e;
            if (target instanceof MultipleCrawlingAccessException ex) {
                final Throwable[] causes = ex.getCauses();
                if (causes.length > 0) {
                    target = causes[causes.length - 1];
                }
            }

            String errorName;
            final Throwable cause = target.getCause();
            if (cause != null) {
                errorName = cause.getClass().getCanonicalName();
            } else {
                errorName = target.getClass().getCanonicalName();
            }

            if (DropboxDataStore.isTransientFailure(e)) {
                config.incomplete.set(true);
            }
            final FailureUrlService failureUrlService = ComponentUtil.getComponent(FailureUrlService.class);
            failureUrlService.store(dataConfig, errorName, failureUrl, target);
        } catch (final Throwable t) {
            logger.warn("Crawling Access Exception at : {}", docId, t);
            if (DropboxDataStore.isTransientFailure(t)) {
                config.incomplete.set(true);
            }
            final FailureUrlService failureUrlService = ComponentUtil.getComponent(FailureUrlService.class);
            failureUrlService.store(dataConfig, t.getClass().getCanonicalName(), failureUrl, t);
        }
    }

    /**
     * Stores a single Paper file in the index.
     *
     * @param dataConfig The data configuration.
     * @param callback The callback for index updates.
     * @param paramMap The DataStore parameters.
     * @param scriptMap The script map.
     * @param defaultDataMap The default data map.
     * @param config The configuration object.
     * @param client The Dropbox client.
     * @param memberId The ID of the team member (if applicable).
     * @param adminId The ID of the administrator (if applicable).
     * @param teamFolderId The ID of the team folder (if applicable).
     * @param path The path of the Paper file.
     * @param metadata The metadata of the Paper file.
     * @param roles The roles associated with the file.
     */
    protected void storePaperFile(final DataConfig dataConfig, final IndexUpdateCallback callback, final DataStoreParams paramMap,
            final Map<String, String> scriptMap, final Map<String, Object> defaultDataMap, final Config config, final DropboxClient client,
            final String memberId, final String adminId, final String teamFolderId, final String path, final Metadata metadata,
            final List<String> roles) {
        final Map<String, Object> dataMap = new HashMap<>(defaultDataMap);
        String failureUrl = path;
        try {
            final String url = getUrlFromPath(path);
            failureUrl = url;

            final UrlFilter urlFilter = config.urlFilter;
            if (urlFilter != null && !urlFilter.match(url)) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Not matched: {}", url);
                }
                return;
            }

            final Map<String, Object> resultMap = DropboxDataStore.createResultMap(paramMap);
            final Map<String, Object> paperMap = new HashMap<>();

            logger.info("Crawling URL: {}", url);

            paperMap.put(PAPER_URL, url);
            // TODO permissions
            // final List<String> permissions = getFilePermissions(client, metadata);
            // the file of a team member is exported by that member, as it is listed in their Dropbox
            final DbxDownloader<ExportResult> downloader = memberId != null ? client.getMemberExporter(memberId, metadata.getPathDisplay())
                    : client.getBasicExporter(metadata.getPathDisplay());
            final ExportResult exported = downloader.getResult();
            // Retain the original file name as title
            paperMap.put(PAPER_TITLE, metadata.getName());
            final String mimeType = "text/markdown";
            try (final InputStream in = client.readBody(downloader)) {
                paperMap.put(PAPER_CONTENTS, getPaperContents(in, mimeType, url, config.ignoreError));
            }

            final List<String> permissions = new ArrayList<>(roles);
            final PermissionHelper permissionHelper = ComponentUtil.getPermissionHelper();
            StreamUtil.split(paramMap.getAsString(DEFAULT_PERMISSIONS, StringUtil.EMPTY), ",")
                    .of(stream -> stream.filter(StringUtil::isNotBlank).map(permissionHelper::encode).forEach(permissions::add));
            paperMap.put(PAPER_ROLES, permissions.stream().distinct().collect(Collectors.toList()));

            resultMap.put(PAPER, paperMap);

            if (logger.isDebugEnabled()) {
                logger.debug("paperMap: {}", paperMap);
            }

            final String scriptType = getScriptType(paramMap);
            for (final Map.Entry<String, String> entry : scriptMap.entrySet()) {
                final Object convertValue = convertValue(scriptType, entry.getValue(), resultMap);
                if (convertValue != null) {
                    dataMap.put(entry.getKey(), convertValue);
                }
            }
            if (logger.isDebugEnabled()) {
                logger.debug("dataMap: {}", dataMap);
            }

            callback.store(paramMap, dataMap);
        } catch (final CrawlingAccessException e) {
            logger.warn("Crawling Access Exception at : {}", path, e);

            Throwable target = e;
            if (target instanceof MultipleCrawlingAccessException ex) {
                final Throwable[] causes = ex.getCauses();
                if (causes.length > 0) {
                    target = causes[causes.length - 1];
                }
            }

            String errorName;
            final Throwable cause = target.getCause();
            if (cause != null) {
                errorName = cause.getClass().getCanonicalName();
            } else {
                errorName = target.getClass().getCanonicalName();
            }

            if (DropboxDataStore.isTransientFailure(e)) {
                config.incomplete.set(true);
            }
            final FailureUrlService failureUrlService = ComponentUtil.getComponent(FailureUrlService.class);
            failureUrlService.store(dataConfig, errorName, failureUrl, target);
        } catch (final Throwable t) {
            logger.warn("Crawling Access Exception at : {}", path, t);
            if (DropboxDataStore.isTransientFailure(t)) {
                config.incomplete.set(true);
            }
            final FailureUrlService failureUrlService = ComponentUtil.getComponent(FailureUrlService.class);
            failureUrlService.store(dataConfig, t.getClass().getCanonicalName(), failureUrl, t);
        }
    }

    /**
     * Generates a URL for a Paper document from its ID.
     *
     * @param docId The ID of the Paper document.
     * @return The generated URL.
     * @throws URISyntaxException If the URL syntax is invalid.
     */
    protected String getUrlFromId(final String docId) throws URISyntaxException {
        return new URIBuilder().setScheme("https").setHost("paper.dropbox.com").setPath("/doc/" + docId).build().toASCIIString();
    }

    /**
     * Generates a URL for a Paper document from its path.
     *
     * @param path The path of the Paper document.
     * @return The generated URL.
     * @throws URISyntaxException If the URL syntax is invalid.
     */
    protected String getUrlFromPath(final String path) throws URISyntaxException {
        return new URIBuilder().setScheme("https").setHost("www.dropbox.com").setPath("/home" + path).build().toASCIIString();
    }

    /**
     * Extracts the content of a Paper document.
     *
     * @param in The input stream of the document.
     * @param mimeType The MIME type of the document.
     * @param url The URL of the document.
     * @param ignoreError Whether to ignore errors during content extraction.
     * @return The extracted content.
     */
    protected String getPaperContents(final InputStream in, final String mimeType, final String url, final boolean ignoreError) {
        try {
            return ComponentUtil.getExtractorFactory()
                    .builder(in, null)
                    .mimeType(mimeType)
                    .extractorName(extractorName)
                    .extract()
                    .getContent();
        } catch (final Exception e) {
            if (!ignoreError && !ComponentUtil.getFessConfig().isCrawlerIgnoreContentException()) {
                throw new DataStoreCrawlingException(url, "Failed to get paper contents", e);
            }
            if (logger.isDebugEnabled()) {
                logger.warn("Failed to get paper contents: {}", url, e);
            } else {
                logger.warn("Failed to get paper contents: {}. {}", url, e.getMessage());
            }
            return StringUtil.EMPTY;
        }
    }

    /**
     * Gets the role of a team member.
     *
     * @param member The team member information.
     * @return The role of the team member.
     */
    protected String getMemberRole(final TeamMemberInfo member) {
        return ComponentUtil.getSystemHelper().getSearchRoleByUser(member.getProfile().getEmail());
    }

    /**
     * Describes a Dropbox API failure for logging: the exception type and, when available,
     * the HTTP status or the underlying I/O error. The access token is never included.
     *
     * @param e The Dropbox exception.
     * @return A short description of the failure.
     */
    protected String describe(final DbxException e) {
        final StringBuilder buf = new StringBuilder(e.getClass().getSimpleName());
        if (e instanceof final BadResponseCodeException ex) {
            buf.append(" (HTTP ").append(ex.getStatusCode()).append(')');
        } else if (e instanceof InvalidAccessTokenException) {
            buf.append(" (HTTP 401)");
        } else if (e instanceof NetworkIOException && e.getCause() != null) {
            buf.append(" (").append(e.getCause().getClass().getSimpleName()).append(')');
        }
        return buf.toString();
    }

    /**
     * Creates a new Dropbox client.
     *
     * @param paramMap The DataStore parameters.
     * @return A new Dropbox client.
     */
    protected DropboxClient createClient(final DataStoreParams paramMap) {
        return new DropboxClient(paramMap);
    }

}
