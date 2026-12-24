Dropbox Data Store for Fess
[![Java CI with Maven](https://github.com/codelibs/fess-ds-dropbox/actions/workflows/maven.yml/badge.svg)](https://github.com/codelibs/fess-ds-dropbox/actions/workflows/maven.yml)
==========================

## Overview

Dropbox Data Store is an extension for Fess Data Store Crawling.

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
| *access_token* | An access token of Dropbox (Generated on [App Console](https://www.dropbox.com/developers/apps)) |
| *basic_plan*   | This parameter is set to `true` if the target for crawling is under the Basic plan. The default value is `false`. |
| *use_team_folder_members* | When `true`, the files of a team folder get only the members of that folder, directly or through a group, instead of every team member. The default value is `false`. See [Team folders](#team-folders). |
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
role=paper.roles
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

By default, the files of a team folder get the roles of every member of the team. With
`use_team_folder_members=true`, they get the roles of the members of that folder only:

- The access token also needs the scopes to list the members of a shared folder (`sharing.read`) and of a
  group (`groups.read`).
- If the members of a folder cannot be listed, the folder is not indexed and the crawl fails, so the
  documents of earlier crawls are kept.
- If no team member is a member of the team folder itself, for example when members are added only to
  folders inside it, its files get no member role and are found only through `default_permissions`. The
  crawl logs a WARN.
- The members are taken from the team folder itself. A folder inside it with its own members gets the
  members of the team folder.

If this does not work as you expect, please report it in
[Issues](https://github.com/codelibs/fess-ds-dropbox/issues).
