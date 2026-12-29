# Upgrading

## Upgrading to 15.10.3

### Archived team folders are not crawled

Archived team folders, and those being archived, were crawled like active ones. They are now skipped. Their
documents from earlier crawls stay until they expire (about three days with the default settings). Delete them
if they must not be found until then.

## Upgrading to 15.10.1

### Team folder files are found only by the members of the folder

Before this release, every team member could find the files of every team folder. The files of a team folder
now get the roles of the members of that folder, directly or through a group, because
`use_team_folder_members` is `true` by default.

- Before the next crawl, add the scopes `sharing.read` and `groups.read` to the Dropbox app and set a new
  `access_token`. Without them the crawl fails, and the team folders whose members cannot be listed are not
  indexed (`groups.read` is used only for the folders which have a group among their members).
- Check that the scripts of the data store have `role=file.roles`. Without it, the member roles do not reach
  the documents. The README of earlier releases showed `role=paper.roles` for files, which does not work there.
- A folder inside a team folder gets the members of the team folder, not its own. A member who was added only
  to such a folder does not get a role on its team folder documents.
- The new documents do not replace the old ones when their roles differ, so the documents which every team
  member can find stay until they expire (about three days with the default settings). Delete them if they
  must not be found until then.
- To keep giving the files to every team member, set `use_team_folder_members=false`.
