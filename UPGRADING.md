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
