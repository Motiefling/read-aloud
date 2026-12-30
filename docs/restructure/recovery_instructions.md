# Recovering lost chapters (current app, before the restructure)

**What happened.** "Strongest Abandoned Young Master" lost chapters 1,144–2,392 from the
database, though their Chinese text is still on the drive. The cause: after a server restart,
the app shows the novel's old job as *interrupted* with **Resume** and **Dismiss**. Dismiss
cancels the job, and cancelling deletes every chapter that isn't translated yet. It does this
even though processing had already carried on after the restart. Two other novels each lost
one chapter the same way: "I Possessed the Demon Emperor" ch. 5 and "Return to Cultivation
and Become a Stay-at-Home Dad" ch. 487.

**Until the new version is running, avoid Dismiss and Cancel on jobs.** If an interrupted job
shows up after a restart, press Resume, or leave it alone: processing continues anyway.

`scripts/recover_orphan_chapters.py` puts those chapters back as **scraped**, from the text
files already on the drive (nothing is downloaded again). The normal pipeline then translates
and narrates them. Tested on a copy of the dev database: it found the same 1,251 chapters, and
the app ran normally afterwards.

## Steps (on the server, in the read-aloud folder)

Replace `/data/audiobooks.db` and `/data/novels` with the real paths of the database and
the novels folder.

1. **Stop the server** (and the worker), so nothing writes to the database meanwhile.

2. **Back up the database.** The script won't run without a backup.
   ```
   cp /data/audiobooks.db /data/audiobooks.backup-before-recovery.db
   ```

3. **Dry run** (changes nothing). It lists, per novel, which chapter numbers it would add:
   ```
   python scripts/recover_orphan_chapters.py --db /data/audiobooks.db --novels-dir /data/novels \
       --backup /data/audiobooks.backup-before-recovery.db
   ```
   Expect about 1,251 chapters, almost all for "Strongest Abandoned Young Master" (1144-2392).
   Empty text files are listed as skipped; that's expected.

4. **Apply**: the same command with `--apply` at the end. To do one novel only, add
   `--novel <novel id>`.

5. **Start the server and check.**
   - The novel lists about 2,384 chapters; the new ones show as scraped, with no title yet.
   - Put the novel in the queue (if it isn't already) so the worker translates them.
   - Running the dry run again reports 0 chapters.

## Good to know

- The recovered chapters have no title and no source link (the text file has neither), so
  they show as "Chapter N" until translated. **"Check for updates" won't work for this novel**,
  because it reads the last chapter's link. Use "Scrape more chapters" instead: it starts from
  the last narrated chapter.
- To undo, stop the server and copy the backup back over `audiobooks.db`.
- You don't have to run this: the new version's migration recovers the same chapters by itself
  at cutover.
