Dropbox Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-dropbox/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-dropbox/actions/workflows/maven.yml)
==========================

## Overview

Dropbox Data Store is an extension for Fess Data Store Crawling.

## Download

See [Maven Repository](https://repo1.maven.org/maven2/org/codelibs/fess/fess-ds-dropbox/).

## Installation

See [Plugin](https://fess.codelibs.org/13.4/admin/plugin-guide.html) of Administration guide.

## Getting Started

### Parameters

```properties
access_token=**********
basic_plan=false
```

| Key            | Value |
|----------------| --- |
| *access_token* | An access token of Dropbox (Generated on [App Console](https://www.dropbox.com/developers/apps)) |
| *basic_plan*   | This parameter is set to `true` if the target for crawling is under the Basic plan. The default value is `false`. |
| *use_team_folder_members* | The files of a team folder get only the members of that folder, directly or through a group. Set `false` to give them to every team member. The default value is `true`. See [Team folders](#team-folders). |
| *proxy_host*   | The host name of an HTTP proxy to connect to Dropbox through. When it is not set, Dropbox is accessed directly (the JVM proxy properties are not used). Optional. |
| *proxy_port*   | The port of the HTTP proxy. Required when *proxy_host* is set. |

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

Without the `role` script, neither the member roles nor `default_permissions` reach the documents.

### Team folders

The files of a team folder get the roles of the members of that folder, directly or through a group:

- The token also needs the scopes to list the members of a shared folder (`sharing.read`) and of a
  group (`groups.read`). Without them the crawl fails (`groups.read` is used for the folders which have a
  group among their members). A token does not get a scope added to the app after it was issued, so get a
  new one.
- If the members of a folder cannot be listed, the folder is not indexed and the crawl fails. The documents
  of earlier crawls stay until they expire. When they have no expiration date ("Delete old documents" is
  off), or with `keep_expires_docs=false`, Fess 15.10 deletes them even though the crawl fails.
- If no team member is a member of the team folder itself, for example when members are added only to
  folders inside it, its files get no member role and are found only through `default_permissions`. The
  crawl logs a WARN.
- The members are taken from the team folder itself. A folder inside it with its own members gets the
  members of the team folder, not its own, even if Dropbox does not give some of them access to it.

With `use_team_folder_members=false`, the files of a team folder get the roles of every member of the team,
and these two scopes are not needed.
