Dropbox Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-dropbox/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-dropbox/actions/workflows/maven.yml)
==========================

## Overview

Dropbox Data Store is an extension for Fess Data Store Crawling.

It is experimental: since the move to version 8 of the Dropbox Java SDK it has not been verified with a
Dropbox account.

## Installation

Install it from the Fess admin UI, under System > Plugin, or place the jar
manually:

1. Download `fess-ds-dropbox-X.X.X.jar` from the
   [CodeLibs repository](https://maven.codelibs.org/release/org/codelibs/fess/fess-ds-dropbox/)
   (15.7.0 and earlier are on
   [Maven Central](https://repo1.maven.org/maven2/org/codelibs/fess/fess-ds-dropbox/)).
2. Copy it to `$FESS_HOME/app/WEB-INF/plugin` (`/usr/share/fess/app/WEB-INF/plugin`
   for a package install).
3. Restart Fess.

## Getting Started

### Parameters

```properties
access_token=**********
basic_plan=false
```

| Key            | Value |
|----------------| --- |
| *access_token* | An access token of Dropbox (Generated on [App Console](https://www.dropbox.com/developers/apps)). It expires after about four hours, so use *refresh_token* for scheduled crawls. Not used when *refresh_token* is set. |
| *refresh_token* | A refresh token of Dropbox, used to get access tokens as they are needed. See [Refresh token](#refresh-token). |
| *app_key*      | The app key of your Dropbox app. Required with *refresh_token*. |
| *app_secret*   | The app secret of your Dropbox app. Required with *refresh_token*. |
| *basic_plan*   | This parameter is set to `true` if the target for crawling is under the Basic plan. The default value is `false`. |
| *use_team_folder_members* | The files of a team folder get only the members of that folder, directly or through a group. Set `false` to give them to every team member. The default value is `true`. See [Team folders](#team-folders). |
| *proxy_host*   | The host name of an HTTP proxy to connect to Dropbox through. When it is not set, Dropbox is accessed directly (the JVM proxy properties are not used). Optional. |
| *proxy_port*   | The port of the HTTP proxy. Required when *proxy_host* is set. |

### Files which cannot be read

When Dropbox answers a download or an export with HTTP 401, 429 or 5xx, or the network fails, the request
may succeed later. The file is then recorded in the failure URL list, also with `ignore_error=true`, the
crawl processes everything else and ends in failure, and Fess does not delete the documents of earlier
crawls.

Keeping the documents of a failed crawl needs Fess 15.11 or later. A document with an expiry date still
expires while the failure lasts if it is not read again.

### Refresh token

> **Experimental.** The refresh token authentication is new, and its parameters and behaviour may change. Try it,
> and if something does not work as you expect, please report it in
> [Issues](https://github.com/codelibs/fess-ds-dropbox/issues).

With a refresh token, the data store gets a new access token by itself:

```properties
refresh_token=**********
app_key=**********
app_secret=**********
```

To get a refresh token (see the [OAuth guide](https://developers.dropbox.com/oauth-guide) of Dropbox):

1. Open your app in the [App Console](https://www.dropbox.com/developers/apps), select the scopes the crawl
   needs on the Permissions tab, and note the app key and the app secret.
2. Open this URL in a browser, with your app key, and allow the access. `token_access_type=offline` is what
   makes Dropbox issue a refresh token. Dropbox then shows an authorization code.

   ```
   https://www.dropbox.com/oauth2/authorize?client_id=<APP_KEY>&response_type=code&token_access_type=offline
   ```

3. Exchange the code, which can be used only once, for the tokens:

   ```
   curl https://api.dropboxapi.com/oauth2/token \
       -d grant_type=authorization_code \
       -d code=<AUTHORIZATION_CODE> \
       -d client_id=<APP_KEY> \
       -d client_secret=<APP_SECRET>
   ```

4. Set the `refresh_token` of the response to *refresh_token*.

After you change the scopes of the app, get a new refresh token. Unlike the other parameters,
*refresh_token*, *app_key* and *app_secret* are not variables of the scripts.

### Scripts (Dropbox)

```properties
url=file.url
title=file.name
content=file.contents
mimetype=file.mimetype
filetype=file.filetype
filename=file.name
content_length=file.size
last_modified=file.client_modified
role=file.roles
```

| Key | Value |
| --- | --- |
| *file.url* | The preview link of the file. |
| *file.contents* | The text contents of the file. |
| *file.mimetype* | The MIME type of the file. |
| *file.filetype* | The file type ot the file. |
| *file.name* | The name of the file. |
| *file.path_display* | The path of the file. |
| *file.size* | The size of the file. |
| *file.client_modified* | The last time the file was modified. (client) |
| *file.server_modified* | The last time the file was modified. (server) |

### Scripts (DropboxPaper)

```properties
title=paper.title
content=paper.contents
url=paper.url
mimetype=paper.mimetype
filetype=paper.filetype
role=paper.roles
```

| Key | Value |
| --- | --- |
| *paper.url* | The preview link of the paper. |
| *paper.contents* | The text contents of the paper. |
| *paper.mimetype* | The MIME type of the paper. |
| *paper.filetype* | The file type ot the paper. |
| *paper.title* | The title of the paper. |
| *paper.owner* | The owner of the paper. |

### Roles

Add parameter `default_permissions` and script `role`.

```properties
default_permissions={role}admin
```

```properties
role=file.roles
```

```properties
role=paper.roles
```

Without the `role` script, neither the member roles nor `default_permissions` reach the documents, and the
crawl logs a WARN.

### Team folders

The URL of a team folder file is `https://www.dropbox.com/home/<team folder name>/<path in the team folder>`.

Only active team folders are crawled. A team folder which is archived, or being archived, is skipped.

The files of a team folder get the roles of the members of that folder, directly or through a group:

- Only owners, editors and viewers (with or without comments) of the folder count. A user or a group with
  traverse access, which leads only to a folder inside it, or with no access gets no role. A user who is also a
  member of a group which can view the folder gets the role.
- The token also needs the scopes to list the members of a shared folder (`sharing.read`) and of a
  group (`groups.read`). Without them the crawl fails (`groups.read` is used for the folders which have a
  group among their members). A token does not get a scope added to the app after it was issued, so get a
  new one.
- If the members of a folder cannot be listed, the folder is not indexed and the crawl fails, so the
  documents of earlier crawls are kept.
- If no team member can view the team folder itself, for example when members are added only to
  folders inside it, its files get no member role and are found only through `default_permissions`. The
  crawl logs a WARN.
- The members are taken from the team folder itself. A folder inside it with its own members gets the
  members of the team folder, not its own, even if Dropbox does not give some of them access to it.

In a team with a shared team root, a folder at the top of that root whose name is the display name of a team
member is taken as the folder of that member and is not crawled as a team folder. In other team folders, every
folder is crawled.

With `use_team_folder_members=false`, the files of a team folder get the roles of every member of the team,
and these two scopes are not needed.

If this does not work as you expect, please report it in
[Issues](https://github.com/codelibs/fess-ds-dropbox/issues).
