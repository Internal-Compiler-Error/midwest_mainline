# 4. A category and tags are names a torrent carries

Date: 2026-11-29. Status: accepted (MID-16).

## Context

Every torrent sat in one flat list. Users sort theirs: by what it is (one category, often with
a folder of its own) and by anything else (tags), and want the list narrowed to one of either
with a click.

The question was where the truth lives. qBittorrent keeps a table of categories and refuses a
torrent a category that isn't in it; a torrent then refers to a row of that table, and the two
have to be kept in step: when the table is lost, edited by hand, or changed while a torrent
isn't loaded.

## Decision

**A torrent's category and tags are plain names in its own resume file** (`category`, `tags`,
each written only when set). A name is up to 100 characters, kept trimmed, with no control
characters (`labels::name`). They belong to the session's entry for the torrent, not to its
progress, so a torrent being checked, moved or looked up, or one that failed, is still in its
category, and every row a front end gets has them (`TorrentRow`).

**The settings say what there is to say about a category**: `Settings::categories`, a name to
a `Category`, which today is an optional folder. An entry there also keeps a category listed
while no torrent has it. A torrent's category doesn't have to be one of them: `categories()`
lists the settings' and any other a torrent has. So a lost or reset `settings.json` costs the
folders and not the sorting, and nothing has to be reconciled when the two disagree.

**The folder is a default for adding, and nothing else.** A torrent added with a category and
no folder of its own goes to the category's (`Settings::dir_for`; the HTTP API applies it, and
the app's add dialog shows it before anything is written). Putting a torrent in a category
later, changing a category's folder and deleting a category move nothing: a move is asked for
as a move (`move_to`).

**Deleting a category is an operation of its own** (`remove_category`): out of the settings,
and off every torrent in the session. It is done once every torrent is out of the category,
so a list of the categories asked for next no longer has it. Taking the entry out of the
settings by hand only forgets its folder.

**Tags have no table at all.** A tag exists while a torrent has it.

**Filtering is the front end's.** The list is light (ADR 3) and every row has its labels, so
the app narrows what it already has: chips for state, category and tag (one of each at most,
all of them and the typed words having to fit), each with its count. The HTTP API has no
filter parameters; a client filters the list it gets.

## Consequences

- Operations: `set_category`, `set_tags`, `categories`, `define_category`, `remove_category`
  on `Control`; `category`/`tags` on `POST /torrents` and `PATCH /torrents/{id}`, and
  `/categories` in the HTTP API.
- Every summary row carries its tags, a list, where ADR 3 asks that a list's row hold figures
  and not lists. Tags are a handful of short names a torrent, and the list is narrowed by
  them on every poll, so they're there; a client that tags by the hundred pays for it.
- A torrent waiting for a download slot writes its resume file while it waits (it wrote none
  until it ran, and one that had never run was gone at the next start).
- A BEP 46 successor takes its predecessor's category and tags, as it does its priorities.
- A category or tags set while a torrent's entry shows a failure aren't written until it runs
  again, and a retry reads the resume file's; the same is true of its other switches.

## Not done

- **Renaming a category.** It's making the new one, moving the torrents over and deleting the
  old one, which a front end can do with what's there.
- **Moving files with the category** (qBittorrent's automatic torrent management).
- **Nested categories** (`Films/Documentaries`): a `/` is an ordinary character in a name.
- **The category and tags in the details panel**: they're in the list's columns (off until
  asked for) and its menu.
