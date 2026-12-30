# Upgrading

Notes for moving an existing installation to a newer release: what to re-crawl or re-check after the upgrade. The current behaviour is described in [README.md](README.md).

## 15.11.0

### URLs of team folder files include the team folder name

In a team account, the URL of a team folder file was `https://www.dropbox.com/home/<path in the team folder>`.
Files with the same path in different team folders had the same URL, so only one of them was in the index. The
URL is now `https://www.dropbox.com/home/<team folder name>/<path in the team folder>`. The script value
`file.path_display` is unchanged.

- Every team folder file is indexed as a new document. The documents with the old URLs stay until they expire
  (about three days with the default settings), so both are found until then.
- `include_pattern` and `exclude_pattern` match the URL. Check the patterns which match team folder files.

### Team folder files are found only by the members of the folder

Before this release, every team member could find the files of every team folder. The files of a team folder
now get the roles of the members of that folder, directly or through a group, because
`use_team_folder_members` is `true` by default.

- Before the next crawl, add the scopes `sharing.read` and `groups.read` to the Dropbox app and set a new
  token (`refresh_token` or `access_token`). Without them the crawl fails.
- A folder inside a team folder gets the members of the team folder, not its own. A member who was added only
  to such a folder does not get a role on its team folder documents.
- The team folder documents of earlier crawls, which every team member can find, stay until they expire
  (see above). Delete them if they must not be found until then.
- To keep giving the files to every team member, set `use_team_folder_members=false`.

### Traverse access to a team folder no longer gives its files

A user or a group with traverse access or no access to a team folder could find every file of that team folder.
Only owners, editors and viewers get a role on them now. The new documents do not replace the old ones when their
roles differ, so the documents of earlier crawls stay until they expire (about three days with the default
settings). Delete them if they must not be found until then.

### Archived team folders are not crawled

Archived team folders, and those being archived, were crawled like active ones. They are now skipped. Their
documents from earlier crawls stay until they expire (about three days with the default settings). Delete them
if they must not be found until then.
