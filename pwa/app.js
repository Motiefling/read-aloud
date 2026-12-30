/**
 * Light Novel Audiobook PWA — Main Application Script
 *
 * Handles: navigation, API calls, audio playback, auto-advance,
 * Media Session API, playback position sync, and WebSocket notifications.
 */

// ===================== Configuration =====================

const API_BASE = window.location.origin + "/api";
const WS_URL = `${window.location.protocol === "https:" ? "wss" : "ws"}://${window.location.host}/ws/notifications`;
const PLAYBACK_SAVE_INTERVAL = 10000; // save position every 10 seconds

// ===================== State =====================

let novels = [];
let currentNovel = null;
let chapters = [];
let currentChapter = null;
// Playback state — the novel/chapter list that's actually playing audio.
// Distinct from currentNovel/chapters (which track what's being *viewed*) so
// autoplay, mark-as-read, media session, and position saves don't get
// hijacked when the user navigates to a different novel mid-playback.
let playingNovel = null;
let playingChapters = [];
let ws = null;
let playbackSaveTimer = null;
let listenedChapters = {}; // { novelId: [chapterNumbers] }
let resumeState = null; // the user's most recent playback position
let preloadedAudio = null; // { chapterNumber, url, audio } — next chapter preloaded for gapless advance
let wakeLockRelease = null; // function to release the Web Lock (via AbortController)
let chapterTransition = false; // true during loadChapter() to suppress pause side-effects
let userPaused = false; // true when user explicitly pauses (vs. browser/OS interrupting)

// Sort state (stored per user on the server)
let novelSortOrder = "newest"; // "newest" or "oldest"
let chapterSortOrder = "asc"; // "asc" or "desc"
let hideReadChapters = false; // hide listened chapters
let notes = [];
const noteSearch = { text: "", ids: null, token: 0, timer: null };
let novelFilter = "all"; // "all", "ready", "processing" or "attention"
let novelSortBy = "added"; // "added" or "played"
let novelTagFilter = { include: [], exclude: [] }; // tags a novel must all have, and must have none of
let progress = {}; // { novelId: chapter number last played }
let playedAt = {}; // { novelId: last played time in ms }

// ===================== DOM Elements =====================

const audio = document.getElementById("audio-player");
const libraryView = document.getElementById("library-view");
const chaptersView = document.getElementById("chapters-view");
const novelList = document.getElementById("novel-list");
const chapterList = document.getElementById("chapter-list");
const chaptersTitle = document.getElementById("chapters-title");
const playerBar = document.getElementById("player-bar");
const requestModal = document.getElementById("request-modal");

// Player controls
const btnPlayPause = document.getElementById("btn-play-pause");
const btnSkipBack = document.getElementById("btn-skip-back");
const btnSkipForward = document.getElementById("btn-skip-forward");
const btnPrevChapter = document.getElementById("btn-prev-chapter");
const btnNextChapter = document.getElementById("btn-next-chapter");
const playerScrubber = document.getElementById("player-scrubber");
const speedControl = document.getElementById("speed-control");
const speedDisplay = document.getElementById("speed-display");
const speedBar = document.getElementById("player-speed-bar");
const btnSpeed = document.getElementById("btn-speed");
const btnSleep = document.getElementById("btn-sleep");
const sleepModal = document.getElementById("sleep-modal");
const sleepStatus = document.getElementById("sleep-status");
const btnSleepOff = document.getElementById("btn-sleep-off");
const sleepCustomAmount = document.getElementById("sleep-custom-amount");
const sleepCustomMode = document.getElementById("sleep-custom-mode");
const sleep = { timer: null, tick: null };
const playerCurrentTime = document.getElementById("player-current-time");
const playerDuration = document.getElementById("player-duration");
const playerNovelTitle = document.getElementById("player-novel-title");
const playerChapterTitle = document.getElementById("player-chapter-title");

// ===================== Server Reachability =====================

const offlineBanner = document.getElementById("offline-banner");

async function apiGet(url) {
    try {
        const res = await fetch(url);
        offlineBanner.classList.toggle("hidden", !res.headers.has("X-Server-Unreachable"));
        return res;
    } catch (e) {
        offlineBanner.classList.remove("hidden");
        throw e;
    }
}

document.getElementById("btn-retry-connection").addEventListener("click", async () => {
    await loadUserState();
    await loadNovels();
    if (document.getElementById("queue-view").classList.contains("active")) {
        await loadQueue();
    }
    if (currentNovel && chaptersView.classList.contains("active")) {
        await Promise.all([
            loadChapters(currentNovel.id),
            loadNovelJobs(currentNovel.id),
            loadNotes(currentNovel.id),
        ]);
    }
});

// ===================== Navigation =====================

function isDesktop() {
    return window.matchMedia("(min-width: 768px)").matches;
}

function showView(viewId) {
    document.querySelectorAll(".view").forEach((v) => v.classList.remove("active"));
    document.getElementById(viewId).classList.add("active");
    if (isDesktop()) {
        // On desktop, library sidebar is always visible alongside the selected view
        document.getElementById("library-view").classList.add("active");
    }
}

document.getElementById("btn-back-library").addEventListener("click", () => {
    stopJobPolling();
    showView("library-view");
    loadNovels();
});

document.getElementById("btn-back-from-queue").addEventListener("click", () => {
    stopQueuePolling();
    showView("library-view");
    loadNovels();
});

document.getElementById("btn-queue").addEventListener("click", () => {
    showView("queue-view");
    loadQueue();
    startQueuePolling();
});

// Sort toggles
const novelFilterModal = document.getElementById("novel-filter-modal");

function allNovelTags() {
    return [...new Set(novels.flatMap((novel) => novel.tags || []))].sort();
}

function activeTagFilter() {
    const known = allNovelTags();
    return {
        include: novelTagFilter.include.filter((tag) => known.includes(tag)),
        exclude: novelTagFilter.exclude.filter((tag) => known.includes(tag)),
    };
}

function tagToggle(tag, mode, pressed) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = `tag-toggle ${mode}`;
    button.dataset.tag = tag;
    button.dataset.mode = mode;
    button.setAttribute("aria-pressed", String(pressed));
    button.setAttribute("aria-label", `${mode === "include" ? "Include" : "Exclude"} ${tag}`);
    button.textContent = mode === "include" ? "+" : "\u2212";
    return button;
}

function toggleTagFilter(tag, mode) {
    const active = activeTagFilter();
    const other = mode === "include" ? "exclude" : "include";
    setNovelTagFilter({
        [mode]: active[mode].includes(tag) ? active[mode].filter((t) => t !== tag) : [...active[mode], tag],
        [other]: active[other].filter((t) => t !== tag),
    });
    renderTagOptions();
}

function renderTagOptions() {
    const container = document.getElementById("novel-tag-options");
    container.replaceChildren();
    const tags = allNovelTags();
    if (tags.length === 0) {
        const empty = document.createElement("p");
        empty.className = "option-empty";
        empty.textContent = "No tags yet. Add some from a novel's page.";
        container.appendChild(empty);
        return;
    }
    const active = activeTagFilter();
    for (const tag of tags) {
        const pill = document.createElement("div");
        pill.className = "tag-filter-pill" + (active.exclude.includes(tag) ? " excluded" : "");
        const name = document.createElement("span");
        name.className = "tag-name";
        name.textContent = tag;
        pill.append(
            tagToggle(tag, "include", active.include.includes(tag)),
            name,
            tagToggle(tag, "exclude", active.exclude.includes(tag)),
        );
        container.appendChild(pill);
    }
}

function syncNovelFilterInputs() {
    renderTagOptions();
    novelFilterModal.querySelector('[name="novel-sort-by"]').value = novelSortBy;
    novelFilterModal.querySelector('[name="novel-order"]').value = novelSortOrder;
    novelFilterModal.querySelector('[name="novel-filter"]').value = novelFilter;
    novelFilterModal.querySelector('[name="novel-note-search"]').value = noteSearch.text;
}

function setNovelOrder(order) {
    novelSortOrder = order;
    saveSetting("novel_sort", novelSortOrder);
    updateSortButtonLabels();
    renderNovelList();
}

function setNovelSortBy(sortBy) {
    novelSortBy = sortBy;
    saveSetting("novel_sort_by", novelSortBy);
    updateSortButtonLabels();
    renderNovelList();
}

function setNovelTagFilter(filter) {
    novelTagFilter = filter;
    saveSetting("novel_tags", novelTagFilter);
    updateSortButtonLabels();
    renderNovelList();
}

function setNovelFilter(filter) {
    novelFilter = filter;
    saveSetting("novel_filter", novelFilter);
    updateSortButtonLabels();
    renderNovelList();
}

document.getElementById("btn-sort-novels").addEventListener("click", () => {
    syncNovelFilterInputs();
    novelFilterModal.classList.remove("hidden");
});

document.getElementById("btn-close-novel-filter").addEventListener("click", () => {
    novelFilterModal.classList.add("hidden");
});

novelFilterModal.addEventListener("click", (e) => {
    if (e.target === novelFilterModal) novelFilterModal.classList.add("hidden");
});

document.getElementById("btn-reset-novel-filter").addEventListener("click", () => {
    setNovelSortBy("added");
    setNovelOrder("newest");
    setNovelFilter("all");
    setNovelTagFilter({ include: [], exclude: [] });
    setNoteSearch("");
    syncNovelFilterInputs();
});

novelFilterModal.addEventListener("change", (e) => {
    if (e.target.name === "novel-sort-by") setNovelSortBy(e.target.value);
    if (e.target.name === "novel-order") setNovelOrder(e.target.value);
    if (e.target.name === "novel-filter") setNovelFilter(e.target.value);
});

novelFilterModal.addEventListener("input", (e) => {
    if (e.target.name === "novel-note-search") setNoteSearch(e.target.value);
});

async function runNoteSearch(text, token) {
    try {
        const res = await fetch(`${API_BASE}/notes/search?q=${encodeURIComponent(text)}`);
        if (!res.ok || token !== noteSearch.token) return;
        noteSearch.ids = new Set((await res.json()).novel_ids);
        updateSortButtonLabels();
        renderNovelList();
    } catch (e) {
        console.error("Failed to search notes:", e);
    }
}

function setNoteSearch(value) {
    const text = value.trim();
    noteSearch.text = value;
    noteSearch.token += 1;
    clearTimeout(noteSearch.timer);
    if (!text) {
        noteSearch.ids = null;
        updateSortButtonLabels();
        renderNovelList();
        return;
    }
    const { token } = noteSearch;
    noteSearch.timer = setTimeout(() => runNoteSearch(text, token), 300);
}

novelFilterModal.addEventListener("click", (e) => {
    const button = e.target.closest(".tag-toggle");
    if (button) toggleTagFilter(button.dataset.tag, button.dataset.mode);
});

document.getElementById("btn-sort-chapters").addEventListener("click", () => {
    chapterSortOrder = chapterSortOrder === "asc" ? "desc" : "asc";
    saveSetting("chapter_sort", chapterSortOrder);
    updateSortButtonLabels();
    renderChapterList();
});

// Hide-read toggle
const btnHideRead = document.getElementById("btn-hide-read");
function updateHideReadButton() {
    btnHideRead.classList.toggle("active", hideReadChapters);
    btnHideRead.title = hideReadChapters ? "Show all chapters" : "Hide read chapters";
}
updateHideReadButton();

btnHideRead.addEventListener("click", () => {
    hideReadChapters = !hideReadChapters;
    saveSetting("hide_read", hideReadChapters);
    updateHideReadButton();
    renderChapterList();
});

const chaptersActions = document.getElementById("chapters-actions");
const chaptersMore = document.getElementById("chapters-more");
const chaptersOverflow = document.getElementById("chapters-overflow");
const btnMoreActions = document.getElementById("btn-more-actions");
const actionButtons = [...chaptersActions.querySelectorAll(":scope > button")];
const collapseOrder = [
    "btn-check-updates",
    "btn-rename-novel",
    "btn-post-replace",
    "btn-pre-replace",
    "btn-add-chapters",
    "btn-edit-tags",
    "btn-notes",
    "btn-sort-chapters",
    "btn-hide-read",
];

function setOverflowOpen(open) {
    chaptersOverflow.classList.toggle("open", open);
    btnMoreActions.setAttribute("aria-expanded", String(open));
}

function refreshOverflowLabels() {
    for (const button of chaptersOverflow.children) {
        button.querySelector(".overflow-label").textContent = button.title;
    }
}

function inlineActionsWidth() {
    const items = [...chaptersActions.children].filter((el) => !el.hidden);
    const gap = parseFloat(getComputedStyle(chaptersActions).columnGap) || 0;
    return items.reduce((sum, el) => sum + el.offsetWidth, 0) + gap * Math.max(0, items.length - 1);
}

function layoutHeaderActions() {
    const available = chaptersActions.clientWidth;
    if (!available) return;
    for (const button of actionButtons) chaptersActions.insertBefore(button, chaptersMore);
    chaptersMore.hidden = true;
    const collapsed = new Set();
    for (const id of collapseOrder) {
        if (inlineActionsWidth() <= available) break;
        collapsed.add(id);
        chaptersMore.hidden = false;
        for (const button of actionButtons) {
            if (collapsed.has(button.id)) chaptersOverflow.appendChild(button);
        }
    }
    if (chaptersMore.hidden) setOverflowOpen(false);
    refreshOverflowLabels();
}

btnMoreActions.addEventListener("click", (e) => {
    e.stopPropagation();
    refreshOverflowLabels();
    setOverflowOpen(!chaptersOverflow.classList.contains("open"));
});

chaptersOverflow.addEventListener("click", () => setOverflowOpen(false));
document.addEventListener("click", () => setOverflowOpen(false));

const headerRow = chaptersActions.parentElement;
const headerRowSize = { width: 0 };
new ResizeObserver(() => {
    if (headerRow.clientWidth === headerRowSize.width) return;
    headerRowSize.width = headerRow.clientWidth;
    layoutHeaderActions();
}).observe(headerRow);

// Close any open chapter dropdown when clicking outside
document.addEventListener("click", (e) => {
    if (!e.target.closest(".chapter-actions")) {
        document.querySelectorAll(".chapter-dropdown.open").forEach((d) => d.classList.remove("open"));
    }
});

function updateSortButtonLabels() {
    const novelBtn = document.getElementById("btn-sort-novels");
    const tagFilter = activeTagFilter();
    const filtered = novelFilter !== "all" || novelSortOrder !== "newest" || novelSortBy !== "added"
        || tagFilter.include.length > 0 || tagFilter.exclude.length > 0;
    novelBtn.classList.toggle("filter-active", filtered || noteSearch.ids !== null);
    novelBtn.title = filtered ? "Sort and filter novels (customised)" : "Sort and filter novels";

    const chapterBtn = document.getElementById("btn-sort-chapters");
    chapterBtn.title = chapterSortOrder === "asc" ? "Oldest first" : "Newest first";
    chapterBtn.querySelector(".material-icons").textContent = chapterSortOrder === "asc"
        ? "arrow_upward"
        : "arrow_downward";
}

// ===================== Novel Library =====================

async function loadNovels() {
    try {
        const [novelsRes, jobsRes] = await Promise.all([
            apiGet(`${API_BASE}/novels`),
            apiGet(`${API_BASE}/jobs`),
        ]);
        if (!novelsRes.ok) return;
        novels = await novelsRes.json();

        // Tag novels that have interrupted jobs
        if (jobsRes.ok) {
            const allJobs = await jobsRes.json();
            const interruptedNovelIds = new Set(
                allJobs.filter((j) => j.status === "interrupted").map((j) => j.novel_id),
            );
            for (const novel of novels) {
                novel._hasInterruptedJob = interruptedNovelIds.has(novel.id);
            }
        }

        renderNovelList();
    } catch (e) {
        console.error("Failed to load novels:", e);
    }
}

function novelCategory(novel) {
    if (novel.status === "failed" || novel._hasInterruptedJob) return "attention";
    const busy = ["scraping", "active", "queued", "paused"].includes(novel.queue_status)
        || ["pending", "processing", "scraped"].includes(novel.status);
    return busy ? "processing" : "ready";
}

function novelProgressHtml(novel) {
    const chapter = progress[novel.id];
    if (!chapter || chapter < 1) return "";
    const total = novel.total_chapters || 0;
    const label = total >= chapter ? `Chapter ${chapter} of ${total}` : `Chapter ${chapter}`;
    const percent = total >= chapter ? Math.round((chapter / total) * 100) : 0;
    return `<div class="novel-progress"><span class="novel-progress-label">${label}</span>` +
        (percent > 0 ? `<span class="novel-progress-bar"><span style="width: ${percent}%"></span></span>` : "") +
        `</div>`;
}

function renderNovelList() {
    novelList.innerHTML = "";
    if (novels.length === 0) {
        novelList.innerHTML =
            '<p style="color: var(--text-secondary); text-align: center; padding: 2rem;">' +
            "No novels yet. Tap + to request one.</p>";
        return;
    }
    // API returns newest-first by default; reverse for oldest-first
    const { include, exclude } = activeTagFilter();
    const sorted = novels.filter((n) => {
        const tags = n.tags || [];
        return (novelFilter === "all" || novelCategory(n) === novelFilter)
            && (noteSearch.ids === null || noteSearch.ids.has(n.id))
            && include.every((tag) => tags.includes(tag))
            && !exclude.some((tag) => tags.includes(tag));
    });
    if (novelSortOrder === "oldest") sorted.reverse();
    if (novelSortBy === "played") {
        const direction = novelSortOrder === "oldest" ? -1 : 1;
        sorted.sort((a, b) => {
            const playedA = playedAt[a.id] || 0;
            const playedB = playedAt[b.id] || 0;
            if (!playedA || !playedB) return Number(playedB > 0) - Number(playedA > 0);
            return (playedB - playedA) * direction;
        });
    }
    if (sorted.length === 0) {
        novelList.innerHTML =
            '<p style="color: var(--text-secondary); text-align: center; padding: 2rem;">' +
            "No novels match this filter.</p>";
        return;
    }
    for (const novel of sorted) {
        const card = document.createElement("div");
        const isActive = currentNovel && currentNovel.id === novel.id;
        card.className = "novel-card" + (isActive ? " active" : "");

        const readyCount = novel.processed_chapters || 0;
        const totalCount = novel.total_chapters || 0;
        let statusText = novel.status;
        if (novel.queue_status === "scraping") {
            statusText = "Scraping chapters...";
        } else if (novel.queue_status === "active") {
            statusText = totalCount > 0
                ? `Processing ${readyCount}/${totalCount} chapters`
                : "Processing...";
        } else if (novel.queue_status === "paused") {
            statusText = "Paused";
            if (readyCount > 0) statusText += ` \u2014 ${readyCount}/${totalCount} done`;
        } else if (novel.queue_status === "queued") {
            statusText = `Queued (#${novel.queue_position})`;
            if (readyCount > 0) statusText += ` \u2014 ${readyCount}/${totalCount} done`;
        } else if (["pending", "processing", "scraped"].includes(novel.status)) {
            statusText = totalCount > 0
                ? `Processing... ${readyCount}/${totalCount} chapters`
                : "Processing...";
        } else if (novel.status === "completed") {
            statusText = `${totalCount} chapters`;
        } else if (novel.status === "failed") {
            statusText = "Failed";
        }

        // Check if this novel has interrupted jobs (from server restart)
        if (novel._hasInterruptedJob) {
            statusText += " — interrupted, tap to resume";
        }

        card.innerHTML =
            `<div class="novel-card-body">` +
            `<div class="novel-title">${escapeHtml(novel.title)}</div>` +
            `<div class="novel-status">${statusText}</div>` +
            novelProgressHtml(novel) +
            ((novel.tags || []).length > 0
                ? `<div class="tag-list">${novel.tags.map((tag) => `<span class="tag-chip">${escapeHtml(tag)}</span>`).join("")}</div>`
                : "") +
            `</div>` +
            `<button class="btn-delete-novel" aria-label="Delete novel" title="Delete novel"><span class="material-icons">close</span></button>`;

        card.querySelector(".novel-card-body").addEventListener("click", () => openNovel(novel));
        card.querySelector(".btn-delete-novel").addEventListener("click", (e) => {
            e.stopPropagation();
            deleteNovel(novel);
        });

        novelList.appendChild(card);
    }
}

async function deleteNovel(novel) {
    if (!confirm(`Delete "${novel.title}" and all its audio files?`)) return;
    try {
        const res = await fetch(`${API_BASE}/novels/${novel.id}`, { method: "DELETE" });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to delete novel");
            return;
        }
        // If we were viewing this novel, go back to library
        if (currentNovel && currentNovel.id === novel.id) {
            currentNovel = null;
            showView("library-view");
        }
        await loadNovels();
    } catch (e) {
        console.error("Failed to delete novel:", e);
        alert("Failed to delete novel");
    }
}

let jobPollTimer = null;

async function openNovel(novel) {
    stopQueuePolling();
    currentNovel = novel;
    const titleLink = document.getElementById("chapters-title-link");
    titleLink.textContent = novel.title;
    titleLink.href = novel.source_url || "#";
    showView("chapters-view");
    renderNovelList(); // Update active highlight in sidebar
    notes = [];
    chapters = [];
    chapterList.innerHTML = "";
    renderJobStatus([]);
    hideNovelResumeBanner();
    await Promise.all([loadChapters(novel.id), loadNovelJobs(novel.id), loadNotes(novel.id)]);
    await showNovelResumeBanner(novel);
}

function startJobPolling() {
    stopJobPolling();
    jobPollTimer = setInterval(async () => {
        if (!currentNovel) return;
        await loadNovelJobs(currentNovel.id);
        // loadNovelJobs will call stopJobPolling() if no active jobs remain,
        // so only refresh chapters if we're still polling
        if (jobPollTimer) {
            await loadChapters(currentNovel.id);
            // Re-fetch novel metadata so title updates appear promptly
            await refreshNovelMetadata(currentNovel.id);
        }
    }, 10000);
}

async function refreshNovelMetadata(novelId) {
    try {
        const res = await apiGet(`${API_BASE}/novels/${novelId}`);
        if (!res.ok) return;
        const novel = await res.json();
        if (novel.title && novel.title !== currentNovel.title) {
            currentNovel.title = novel.title;
            const titleLink = document.getElementById("chapters-title-link");
            if (titleLink) titleLink.textContent = novel.title;
        }
    } catch (e) {
        console.error("Failed to refresh novel metadata:", e);
    }
}

function stopJobPolling() {
    if (jobPollTimer) {
        clearInterval(jobPollTimer);
        jobPollTimer = null;
    }
}

// ===================== Check for Updates =====================

document.getElementById("btn-check-updates").addEventListener("click", async () => {
    if (!currentNovel) return;
    const btn = document.getElementById("btn-check-updates");
    btn.disabled = true;
    btn.textContent = "...";
    try {
        const res = await fetch(`${API_BASE}/novels/${currentNovel.id}/check-updates`, {
            method: "POST",
        });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to check for updates");
            btn.disabled = false;
            btn.innerHTML = '<span class="material-icons">refresh</span>';
            return;
        }
        const data = await res.json();
        await loadNovelJobs(currentNovel.id);
        pollCheckJob(data.job_id);
    } catch (e) {
        console.error("Failed to check for updates:", e);
        alert("Failed to check for updates");
        btn.disabled = false;
        btn.innerHTML = '<span class="material-icons">refresh</span>';
    }
});

async function pollCheckJob(jobId) {
    const btn = document.getElementById("btn-check-updates");
    const poll = setInterval(async () => {
        try {
            const res = await fetch(`${API_BASE}/jobs/${jobId}`);
            if (!res.ok) { clearInterval(poll); btn.disabled = false; btn.innerHTML = '<span class="material-icons">refresh</span>'; return; }
            const job = await res.json();

            if (job.status === "completed") {
                clearInterval(poll);
                btn.disabled = false;
                btn.innerHTML = '<span class="material-icons">refresh</span>';
                const hasUpdates = job.current_step === "Updates available";
                if (hasUpdates) {
                    if (confirm("New chapters available. Proceed to download?")) {
                        // Trigger add-chapters with no cap (download all new chapters)
                        try {
                            const addRes = await fetch(`${API_BASE}/novels/${currentNovel.id}/add-chapters`, {
                                method: "POST",
                                headers: { "Content-Type": "application/json" },
                                body: JSON.stringify({}),
                            });
                            if (addRes.ok) {
                                await loadNovelJobs(currentNovel.id);
                                startJobPolling();
                            } else {
                                const err = await addRes.json();
                                alert(err.detail || "Failed to start download");
                            }
                        } catch (e) {
                            console.error("Failed to start chapter download:", e);
                            alert("Failed to start chapter download");
                        }
                    }
                } else {
                    alert("No new chapters found.");
                }
                if (currentNovel) {
                    await loadNovelJobs(currentNovel.id);
                }
            } else if (job.status === "failed" || job.status === "cancelled") {
                clearInterval(poll);
                btn.disabled = false;
                btn.innerHTML = '<span class="material-icons">refresh</span>';
                if (job.status === "failed") {
                    alert("Check failed: " + (job.error_message || "Unknown error"));
                }
                if (currentNovel) await loadNovelJobs(currentNovel.id);
            }
        } catch (e) {
            clearInterval(poll);
            btn.disabled = false;
            btn.innerHTML = '<span class="material-icons">refresh</span>';
            console.error("Poll failed:", e);
        }
    }, 2000);
}

// ===================== Novel Rename =====================

document.getElementById("btn-rename-novel").addEventListener("click", async () => {
    if (!currentNovel) return;
    const newTitle = prompt("Rename novel:", currentNovel.title);
    if (newTitle === null || newTitle.trim() === "" || newTitle.trim() === currentNovel.title) return;
    try {
        const res = await fetch(`${API_BASE}/novels/${currentNovel.id}`, {
            method: "PATCH",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ title: newTitle.trim() }),
        });
        if (res.ok) {
            currentNovel.title = newTitle.trim();
            const titleLink = document.getElementById("chapters-title-link");
            titleLink.textContent = newTitle.trim();
        } else {
            alert("Failed to rename novel");
        }
    } catch (e) {
        console.error("Failed to rename novel:", e);
    }
});

// ===================== Novel Tags =====================

const tagsModal = document.getElementById("tags-modal");
const tagChips = document.getElementById("tag-chips");
const tagInput = document.getElementById("tag-input");
const tagSuggestions = document.getElementById("tag-suggestions");

function renderTagEditor() {
    tagChips.replaceChildren();
    const current = currentNovel.tags || [];
    for (const tag of current) {
        const chip = document.createElement("span");
        chip.className = "tag-chip";
        const text = document.createElement("span");
        text.textContent = tag;
        const remove = document.createElement("button");
        remove.type = "button";
        remove.className = "tag-remove";
        remove.setAttribute("aria-label", `Remove ${tag}`);
        remove.textContent = "\u00d7";
        remove.addEventListener("click", () => saveNovelTags(current.filter((t) => t !== tag)));
        chip.append(text, remove);
        tagChips.appendChild(chip);
    }
    tagSuggestions.replaceChildren(
        ...allNovelTags().filter((tag) => !current.includes(tag)).map((tag) => {
            const option = document.createElement("option");
            option.value = tag;
            return option;
        }),
    );
}

async function saveNovelTags(tags) {
    try {
        const res = await fetch(`${API_BASE}/novels/${currentNovel.id}/tags`, {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ tags }),
        });
        if (!res.ok) {
            const err = await res.json().catch(() => ({}));
            alert(err.detail || "Failed to save tags");
            return;
        }
        const saved = await res.json();
        currentNovel.tags = saved.tags;
        const listed = novels.find((novel) => novel.id === currentNovel.id);
        if (listed) listed.tags = saved.tags;
        renderTagEditor();
        renderNovelList();
    } catch (e) {
        console.error("Failed to save tags:", e);
    }
}

document.getElementById("btn-edit-tags").addEventListener("click", () => {
    if (!currentNovel) return;
    tagInput.value = "";
    renderTagEditor();
    tagsModal.classList.remove("hidden");
    tagInput.focus();
});

document.getElementById("btn-close-tags").addEventListener("click", () => {
    tagsModal.classList.add("hidden");
});

tagsModal.addEventListener("click", (e) => {
    if (e.target === tagsModal) tagsModal.classList.add("hidden");
});

tagInput.addEventListener("keydown", (e) => {
    if (e.key !== "Enter" && e.key !== ",") return;
    e.preventDefault();
    const tag = tagInput.value.replaceAll(",", "").trim();
    if (!tag) return;
    tagInput.value = "";
    saveNovelTags([...(currentNovel.tags || []), tag]);
});

// ===================== Notes =====================

const notesModal = document.getElementById("notes-modal");
const notesBrowser = document.getElementById("notes-browser");
const notesList = document.getElementById("notes-list");
const noteEditor = document.getElementById("note-editor");
const noteScope = document.getElementById("note-scope");
const noteChapter = document.getElementById("note-chapter");
const noteTitle = document.getElementById("note-title");
const noteBody = document.getElementById("note-body");
const noteShared = document.getElementById("note-shared");
const btnDeleteNote = document.getElementById("btn-delete-note");
const editingNote = { note: null };

async function loadNotes(novelId) {
    try {
        const res = await fetch(`${API_BASE}/novels/${novelId}/notes`);
        if (!res.ok || !currentNovel || currentNovel.id !== novelId) return;
        notes = await res.json();
        renderChapterList();
    } catch (e) {
        console.error("Failed to load notes:", e);
    }
}

function chapterNoteCount(chapterNumber) {
    return notes.filter((note) => note.chapter_number === chapterNumber).length;
}

function chapterHeading(chapterNumber) {
    const chapter = chapters.find((ch) => ch.chapter_number === chapterNumber);
    const name = chapter && (chapter.title_english || (chapter.title !== "Untitled" ? chapter.title : ""));
    return name ? `Chapter ${chapterNumber}: ${name}` : `Chapter ${chapterNumber}`;
}

function noteCard(note) {
    const card = document.createElement("div");
    card.className = "note-card";
    const head = document.createElement("div");
    head.className = "note-card-head";
    const title = document.createElement("span");
    title.className = "note-card-title";
    title.textContent = note.title || "Untitled note";
    head.appendChild(title);
    if (!note.mine) {
        const author = document.createElement("span");
        author.className = "note-badge";
        author.textContent = `by ${note.author}`;
        head.appendChild(author);
    } else if (note.shared) {
        const badge = document.createElement("span");
        badge.className = "note-badge";
        badge.textContent = "Shared";
        head.appendChild(badge);
    }
    if (note.mine) {
        const edit = document.createElement("button");
        edit.type = "button";
        edit.className = "note-edit";
        edit.setAttribute("aria-label", "Edit note");
        edit.innerHTML = '<span class="material-icons">edit</span>';
        edit.addEventListener("click", () => openNoteEditor(note));
        head.appendChild(edit);
    }
    card.appendChild(head);
    if (note.body) {
        const body = document.createElement("div");
        body.className = "note-body";
        body.textContent = note.body;
        card.appendChild(body);
    }
    return card;
}

function renderNotesList() {
    notesList.replaceChildren();
    document.getElementById("notes-heading").textContent = currentNovel ? `Notes: ${currentNovel.title}` : "Notes";
    if (notes.length === 0) {
        const empty = document.createElement("p");
        empty.className = "modal-help";
        empty.textContent = "No notes yet.";
        notesList.appendChild(empty);
        return;
    }
    const groups = [];
    for (const note of notes) {
        const last = groups[groups.length - 1];
        if (last && last.chapter === note.chapter_number) {
            last.items.push(note);
        } else {
            groups.push({ chapter: note.chapter_number, items: [note] });
        }
    }
    for (const group of groups) {
        const heading = document.createElement("h3");
        heading.className = "notes-group-heading";
        heading.textContent = group.chapter === null ? "Novel" : chapterHeading(group.chapter);
        notesList.appendChild(heading);
        for (const note of group.items) notesList.appendChild(noteCard(note));
    }
}

function showNotesBrowser() {
    noteEditor.classList.add("hidden");
    notesBrowser.classList.remove("hidden");
    renderNotesList();
}

function defaultNoteChapter() {
    if (playingNovel && currentNovel && playingNovel.id === currentNovel.id && currentChapter) {
        return currentChapter.chapter_number;
    }
    return null;
}

function syncNoteScope() {
    noteChapter.hidden = noteScope.value !== "chapter";
}

function openNoteEditor(note, chapterNumber) {
    editingNote.note = note || null;
    const chapter = note ? note.chapter_number : (chapterNumber ?? defaultNoteChapter());
    document.getElementById("note-editor-heading").textContent = note ? "Edit note" : "New note";
    noteScope.value = chapter === null ? "book" : "chapter";
    noteChapter.value = chapter === null ? "" : chapter;
    noteTitle.value = note ? note.title : "";
    noteBody.value = note ? note.body : "";
    noteShared.checked = note ? note.shared : false;
    btnDeleteNote.hidden = !note;
    syncNoteScope();
    notesBrowser.classList.add("hidden");
    noteEditor.classList.remove("hidden");
    notesModal.classList.remove("hidden");
    (note ? noteBody : noteTitle).focus();
}

function openNotes() {
    if (!currentNovel) return;
    showNotesBrowser();
    notesModal.classList.remove("hidden");
}

async function saveNote() {
    const chapterNumber = noteScope.value === "chapter" ? parseInt(noteChapter.value, 10) : null;
    if (noteScope.value === "chapter" && !Number.isInteger(chapterNumber)) {
        noteChapter.focus();
        return;
    }
    if (!noteTitle.value.trim() && !noteBody.value.trim()) {
        noteTitle.focus();
        return;
    }
    const existing = editingNote.note;
    const url = existing ? `${API_BASE}/notes/${existing.id}` : `${API_BASE}/novels/${currentNovel.id}/notes`;
    try {
        const res = await fetch(url, {
            method: existing ? "PUT" : "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                chapter_number: chapterNumber,
                title: noteTitle.value,
                body: noteBody.value,
                shared: noteShared.checked,
            }),
        });
        if (!res.ok) {
            const err = await res.json().catch(() => ({}));
            alert(typeof err.detail === "string" ? err.detail : "Failed to save note");
            return;
        }
        await loadNotes(currentNovel.id);
        showNotesBrowser();
    } catch (e) {
        console.error("Failed to save note:", e);
    }
}

async function deleteNote() {
    const existing = editingNote.note;
    if (!existing || !confirm("Delete this note?")) return;
    try {
        const res = await fetch(`${API_BASE}/notes/${existing.id}`, { method: "DELETE" });
        if (!res.ok) return;
        await loadNotes(currentNovel.id);
        showNotesBrowser();
    } catch (e) {
        console.error("Failed to delete note:", e);
    }
}

document.getElementById("btn-notes").addEventListener("click", openNotes);
document.getElementById("btn-new-note").addEventListener("click", () => openNoteEditor(null));
document.getElementById("btn-cancel-note").addEventListener("click", showNotesBrowser);
document.getElementById("btn-close-notes").addEventListener("click", () => notesModal.classList.add("hidden"));
btnDeleteNote.addEventListener("click", deleteNote);
noteScope.addEventListener("change", syncNoteScope);
noteEditor.addEventListener("submit", (e) => {
    e.preventDefault();
    saveNote();
});
notesModal.addEventListener("click", (e) => {
    if (e.target === notesModal) notesModal.classList.add("hidden");
});

// ===================== Chapter List =====================

async function loadChapters(novelId) {
    try {
        const res = await apiGet(`${API_BASE}/novels/${novelId}/chapters`);
        if (!res.ok) {
            showChaptersUnavailable(novelId);
            return;
        }
        chapters = await res.json();
        // Keep the playing playlist in sync so newly-ready chapters become
        // eligible for autoplay if we're refreshing the currently-playing novel.
        if (playingNovel && playingNovel.id === novelId) {
            playingChapters = chapters;
        }
        renderChapterList();
    } catch (e) {
        console.error("Failed to load chapters:", e);
        showChaptersUnavailable(novelId);
    }
}

function showChaptersUnavailable(novelId) {
    if (currentNovel?.id !== novelId || chapters.length > 0) return;
    chapterList.innerHTML =
        '<p style="color: var(--text-secondary); text-align: center; padding: 2rem;">' +
        "Couldn't load chapters.</p>";
}

function renderChapterList() {
    chapterList.innerHTML = "";
    if (chapters.length === 0) {
        chapterList.innerHTML =
            '<p style="color: var(--text-secondary); text-align: center; padding: 2rem;">' +
            "No chapters yet. Processing may still be running.</p>";
        return;
    }
    // API returns ascending by chapter_number; sort based on user preference
    const sorted = [...chapters];
    if (chapterSortOrder === "desc") {
        sorted.sort((a, b) => b.chapter_number - a.chapter_number);
    }

    let hiddenCount = 0;

    for (const ch of sorted) {
        const isReady = ch.status === "audio_ready";
        const isError = ch.status === "error";
        const isPlaying =
            currentChapter && currentChapter.chapter_number === ch.chapter_number;
        const listened = currentNovel && isChapterListened(currentNovel.id, ch.chapter_number);

        // Hide read chapters (but never hide the currently-playing chapter)
        if (hideReadChapters && listened && !isPlaying) {
            hiddenCount++;
            continue;
        }

        const item = document.createElement("div");
        item.className = "chapter-item" + (listened ? " chapter-listened" : "");

        let statusLabel = ch.status;
        if (isReady && ch.audio_duration_seconds) {
            statusLabel = formatTime(ch.audio_duration_seconds);
        }

        const chTitle = ch.title_english
            ? ch.title_english
            : ch.title && ch.title !== "Untitled"
                ? ch.title
                : `Chapter ${ch.chapter_number}`;

        const listenedIcon = listened ? '<span class="material-icons chapter-listened-icon" title="Listened">check_circle</span>' : "";

        let staleIcon = "";
        if (isReady && (ch.translation_stale || ch.audio_stale)) {
            const reason = ch.translation_stale
                ? "Translation rules changed since this chapter was processed"
                : "TTS rules changed since this chapter's audio was generated";
            staleIcon = `<span class="material-icons chapter-stale-icon" title="${reason}">sync_problem</span>`;
        }

        const noteCount = chapterNoteCount(ch.chapter_number);
        const noteIcon = noteCount > 0
            ? `<span class="material-icons chapter-note-icon" title="${noteCount} note${noteCount === 1 ? "" : "s"}">sticky_note_2</span>`
            : "";

        item.innerHTML =
            `<span class="chapter-number">${ch.chapter_number}</span>` +
            `<span class="chapter-title">${escapeHtml(chTitle)}</span>` +
            `${noteIcon}` +
            `${staleIcon}` +
            `${listenedIcon}` +
            `<span class="chapter-status${isPlaying ? " playing" : ""}">${isReady ? statusLabel : ch.status}</span>` +
            `<span class="chapter-actions">` +
            `<button class="btn-ch-menu" aria-label="Chapter options"><span class="material-icons">more_vert</span></button>` +
            `<div class="chapter-dropdown"></div>` +
            `</span>`;

        // Build dropdown menu items
        const dropdown = item.querySelector(".chapter-dropdown");
        const menuBtn = item.querySelector(".btn-ch-menu");

        menuBtn.addEventListener("click", (e) => {
            e.stopPropagation();
            document.querySelectorAll(".chapter-dropdown.open").forEach((d) => {
                if (d !== dropdown) d.classList.remove("open");
            });
            dropdown.classList.toggle("open");
        });

        // Play (audio_ready only)
        if (isReady) {
            const btnPlay = document.createElement("button");
            btnPlay.innerHTML = isPlaying
                ? '<span class="material-icons">play_arrow</span> Playing'
                : '<span class="material-icons">play_arrow</span> Play';
            btnPlay.addEventListener("click", (e) => {
                e.stopPropagation();
                dropdown.classList.remove("open");
                loadChapter(ch);
            });
            dropdown.appendChild(btnPlay);
        }

        // Mark as read / unread
        if (currentNovel) {
            const btnToggleRead = document.createElement("button");
            btnToggleRead.innerHTML = listened
                ? '<span class="material-icons">check_circle</span> Mark unread'
                : '<span class="material-icons">check_circle_outline</span> Mark as read';
            btnToggleRead.addEventListener("click", (e) => {
                e.stopPropagation();
                dropdown.classList.remove("open");
                if (listened) {
                    unmarkChapterListened(currentNovel.id, ch.chapter_number);
                } else {
                    markChapterListened(currentNovel.id, ch.chapter_number);
                }
                renderChapterList();
            });
            dropdown.appendChild(btnToggleRead);
        }

        const btnAddNote = document.createElement("button");
        btnAddNote.innerHTML = '<span class="material-icons">note_add</span> Add note';
        btnAddNote.addEventListener("click", (e) => {
            e.stopPropagation();
            dropdown.classList.remove("open");
            openNoteEditor(null, ch.chapter_number);
        });
        dropdown.appendChild(btnAddNote);

        // Rename
        if (!isError) {
            const btnRename = document.createElement("button");
            btnRename.innerHTML = '<span class="material-icons">edit</span> Rename';
            btnRename.addEventListener("click", async (e) => {
                e.stopPropagation();
                dropdown.classList.remove("open");
                const newTitle = prompt("Rename chapter:", ch.title_english || ch.title || `Chapter ${ch.chapter_number}`);
                if (newTitle === null || newTitle.trim() === "") return;
                try {
                    const res = await fetch(
                        `${API_BASE}/novels/${currentNovel.id}/chapters/${ch.chapter_number}`,
                        { method: "PATCH", headers: { "Content-Type": "application/json" },
                          body: JSON.stringify({ title: newTitle.trim() }) },
                    );
                    if (res.ok) { ch.title_english = newTitle.trim(); renderChapterList(); }
                } catch (err) { console.error("Failed to rename chapter:", err); }
            });
            dropdown.appendChild(btnRename);
        }

        // Re-process (audio_ready only) — full re-translate + re-TTS
        if (isReady) {
            const btnReprocess = document.createElement("button");
            btnReprocess.innerHTML = '<span class="material-icons">refresh</span> Re-process';
            btnReprocess.addEventListener("click", async (e) => {
                e.stopPropagation();
                dropdown.classList.remove("open");
                if (!confirm(
                    `Re-process chapter ${ch.chapter_number}?\n\n` +
                    `This will re-translate and re-generate the audio using the ` +
                    `current settings. The result may differ slightly from the ` +
                    `existing version.`
                )) return;
                try {
                    const res = await fetch(
                        `${API_BASE}/novels/${currentNovel.id}/chapters/${ch.chapter_number}/retry`,
                        { method: "POST" },
                    );
                    if (res.ok) {
                        await loadNovelJobs(currentNovel.id);
                        startJobPolling();
                        await loadChapters(currentNovel.id);
                    } else {
                        const err = await res.json().catch(() => ({}));
                        alert(err.detail || "Failed to re-process chapter");
                    }
                } catch (err) { console.error("Failed to re-process chapter:", err); }
            });
            dropdown.appendChild(btnReprocess);

            // Re-process TTS only — reuse existing translation, regenerate audio
            const btnReprocessTts = document.createElement("button");
            btnReprocessTts.innerHTML = '<span class="material-icons">graphic_eq</span> Re-process TTS';
            btnReprocessTts.addEventListener("click", async (e) => {
                e.stopPropagation();
                dropdown.classList.remove("open");
                if (!confirm(
                    `Re-generate audio for chapter ${ch.chapter_number}?\n\n` +
                    `This skips translation and re-runs only Kokoro using the ` +
                    `current English text and the latest TTS find/replace rules.`
                )) return;
                try {
                    const res = await fetch(
                        `${API_BASE}/novels/${currentNovel.id}/chapters/${ch.chapter_number}/reprocess-tts`,
                        { method: "POST" },
                    );
                    if (res.ok) {
                        await loadNovelJobs(currentNovel.id);
                        startJobPolling();
                        await loadChapters(currentNovel.id);
                    } else {
                        const err = await res.json().catch(() => ({}));
                        alert(err.detail || "Failed to re-process TTS");
                    }
                } catch (err) { console.error("Failed to re-process TTS:", err); }
            });
            dropdown.appendChild(btnReprocessTts);
        }

        // Retry (error chapters)
        if (isError) {
            const btnRetry = document.createElement("button");
            btnRetry.innerHTML = '<span class="material-icons">refresh</span> Retry';
            btnRetry.addEventListener("click", async (e) => {
                e.stopPropagation();
                dropdown.classList.remove("open");
                try {
                    const res = await fetch(
                        `${API_BASE}/novels/${currentNovel.id}/chapters/${ch.chapter_number}/retry`,
                        { method: "POST" },
                    );
                    if (res.ok) {
                        await loadNovelJobs(currentNovel.id);
                        startJobPolling();
                        await loadChapters(currentNovel.id);
                    } else { alert("Failed to retry chapter"); }
                } catch (err) { console.error("Failed to retry chapter:", err); }
            });
            dropdown.appendChild(btnRetry);
        }

        // Delete (always available)
        const btnDelete = document.createElement("button");
        btnDelete.innerHTML = '<span class="material-icons">delete</span> Delete';
        btnDelete.className = "destructive";
        btnDelete.addEventListener("click", async (e) => {
            e.stopPropagation();
            dropdown.classList.remove("open");
            if (!confirm(`Delete chapter ${ch.chapter_number}?`)) return;
            try {
                const res = await fetch(
                    `${API_BASE}/novels/${currentNovel.id}/chapters/${ch.chapter_number}`,
                    { method: "DELETE" },
                );
                if (res.ok) { await loadChapters(currentNovel.id); }
                else { alert("Failed to delete chapter"); }
            } catch (err) { console.error("Failed to delete chapter:", err); }
        });
        dropdown.appendChild(btnDelete);

        // Click row to play (audio_ready chapters only)
        if (isReady) {
            item.addEventListener("click", (e) => {
                if (e.target.closest(".chapter-actions")) return;
                loadChapter(ch);
            });
        } else if (!isError) {
            item.style.opacity = "0.5";
        }

        chapterList.appendChild(item);
    }

    // Show count of hidden chapters
    if (hiddenCount > 0) {
        const notice = document.createElement("p");
        notice.style.cssText = "color: var(--text-secondary); text-align: center; padding: 0.75rem; font-size: 0.85rem;";
        notice.textContent = `${hiddenCount} read chapter${hiddenCount === 1 ? "" : "s"} hidden`;
        chapterList.appendChild(notice);
    }
}

// ===================== Job Status =====================

const jobStatus = document.getElementById("job-status");

async function loadNovelJobs(novelId) {
    if (!jobStatus) return;
    try {
        const res = await apiGet(`${API_BASE}/jobs`);
        if (!res.ok) return;
        const allJobs = await res.json();
        const activeJobs = allJobs.filter(
            (j) => j.novel_id === novelId &&
                   (j.status === "queued" || j.status === "running" || j.status === "interrupted"),
        );
        renderJobStatus(activeJobs);

        // Start or stop polling based on whether there are active jobs
        const hasRunning = activeJobs.some((j) => j.status === "queued" || j.status === "running");
        if (hasRunning && !jobPollTimer) {
            startJobPolling();
        } else if (!hasRunning) {
            stopJobPolling();
        }
    } catch (e) {
        console.error("Failed to load jobs:", e);
    }
}

function renderJobStatus(jobs) {
    if (!jobStatus) return;
    if (jobs.length === 0) {
        jobStatus.classList.add("hidden");
        return;
    }
    jobStatus.classList.remove("hidden");
    jobStatus.innerHTML = "";
    for (const job of jobs) {
        const item = document.createElement("div");
        item.className = "job-item";
        const pct = Math.round(job.progress_percent || 0);
        const stepText = job.current_step || job.status;

        if (job.status === "interrupted") {
            item.innerHTML =
                `<div class="job-info">` +
                `<span class="job-step job-interrupted">${escapeHtml(stepText)}</span>` +
                `</div>` +
                `<div class="job-actions-row">` +
                `<button class="btn-resume-job" title="Resume job">Resume</button>` +
                `<button class="btn-dismiss-job" title="Dismiss">Dismiss</button>` +
                `</div>`;
            item.querySelector(".btn-resume-job").addEventListener("click", () => retryJob(job.id));
            item.querySelector(".btn-dismiss-job").addEventListener("click", () => dismissJob(job.id));
        } else {
            item.innerHTML =
                `<div class="job-info">` +
                `<span class="job-step">${escapeHtml(stepText)} (${pct}%)</span>` +
                `</div>` +
                `<div class="job-bar"><div class="job-bar-fill" style="width:${pct}%"></div></div>` +
                `<button class="btn-cancel-job" title="Cancel job">Cancel</button>`;
            item.querySelector(".btn-cancel-job").addEventListener("click", () => cancelJob(job.id));
        }
        jobStatus.appendChild(item);
    }
}

async function cancelJob(jobId) {
    if (!confirm("Cancel this job?")) return;
    try {
        const res = await fetch(`${API_BASE}/jobs/${jobId}`, { method: "DELETE" });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to cancel job");
            return;
        }
        if (currentNovel) {
            await loadNovelJobs(currentNovel.id);
            await loadChapters(currentNovel.id);
        }
    } catch (e) {
        console.error("Failed to cancel job:", e);
    }
}

async function retryJob(jobId) {
    try {
        const res = await fetch(`${API_BASE}/jobs/${jobId}/retry`, { method: "POST" });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to resume job");
            return;
        }
        if (currentNovel) {
            await loadNovelJobs(currentNovel.id);
            await loadChapters(currentNovel.id);
            startJobPolling();
        }
    } catch (e) {
        console.error("Failed to retry job:", e);
        alert("Failed to resume job");
    }
}

async function dismissJob(jobId) {
    try {
        const res = await fetch(`${API_BASE}/jobs/${jobId}`, { method: "DELETE" });
        if (!res.ok) {
            // If already completed/cancelled, just reload
            if (res.status !== 400) {
                const err = await res.json();
                alert(err.detail || "Failed to dismiss job");
                return;
            }
        }
        if (currentNovel) {
            await loadNovelJobs(currentNovel.id);
            await loadChapters(currentNovel.id);
        }
    } catch (e) {
        console.error("Failed to dismiss job:", e);
    }
}

// ===================== Processing Queue =====================

let queuePollTimer = null;
let queueSortable = null;

async function loadQueue() {
    try {
        const res = await apiGet(`${API_BASE}/queue`);
        if (!res.ok) return;
        const queueItems = await res.json();
        renderQueue(queueItems);
    } catch (e) {
        console.error("Failed to load queue:", e);
    }
}

function _buildQueueItemHTML(item) {
    let statusText;
    if (item.queue_status === "scraping") {
        statusText = "Scraping chapters...";
    } else if (item.queue_status === "active") {
        statusText = `Processing ch. ${item.processed_chapters}/${item.total_chapters}`;
    } else if (item.queue_status === "paused") {
        statusText = "Paused";
        if (item.processed_chapters > 0) {
            statusText += ` \u2014 ${item.processed_chapters}/${item.total_chapters} done`;
        }
    } else {
        statusText = `Queued (#${item.queue_position})`;
        if (item.scraped_chapters > 0 && item.scraped_chapters > item.processed_chapters) {
            statusText += ` \u2014 ${item.scraped_chapters - item.processed_chapters} chapters waiting`;
        }
    }
    const pct = item.total_chapters > 0
        ? Math.round(item.processed_chapters / item.total_chapters * 100)
        : 0;
    const isPaused = item.queue_status === "paused";
    const pauseBtn = item.queue_status === "scraping" ? "" :
        `<button class="btn-queue-pause" aria-label="${isPaused ? "Resume" : "Pause"}" ` +
        `title="${isPaused ? "Resume processing" : "Pause processing"}" ` +
        `data-novel-id="${item.novel_id}" data-paused="${isPaused}">` +
        `${isPaused ? '<span class="material-icons">play_arrow</span>' : '<span class="material-icons">pause</span>'}` +
        `</button>`;
    return (
        `<span class="queue-drag-handle material-icons" title="Drag to reorder">drag_indicator</span>` +
        `<div class="queue-item-body">` +
        `<div class="queue-item-title">${escapeHtml(item.title)}</div>` +
        `<div class="queue-item-status">${statusText}</div>` +
        (item.total_chapters > 0
            ? `<div class="queue-item-bar"><div class="queue-item-bar-fill" style="width:${pct}%"></div></div>`
            : "") +
        `</div>` +
        pauseBtn +
        `<button class="btn-queue-remove" aria-label="Remove from queue" title="Remove from queue"><span class="material-icons">close</span></button>`
    );
}

function renderQueue(items) {
    const queueList = document.getElementById("queue-list");
    if (!queueList) return;

    if (items.length === 0) {
        if (queueSortable) {
            queueSortable.destroy();
            queueSortable = null;
        }
        queueList.innerHTML = '<p class="queue-empty">No novels in the processing queue.</p>';
        return;
    }

    function _attachQueueItemListeners(el, item) {
        el.querySelector(".btn-queue-remove").addEventListener("click", () => removeFromQueue(item.novel_id, item.title));
        const pauseBtn = el.querySelector(".btn-queue-pause");
        if (pauseBtn) {
            pauseBtn.addEventListener("click", () => togglePauseNovel(item.novel_id, pauseBtn.dataset.paused === "true"));
        }
    }

    // Build a map of existing DOM nodes by novel_id for in-place updates
    const existingNodes = {};
    queueList.querySelectorAll(".queue-item").forEach((el) => {
        existingNodes[el.dataset.novelId] = el;
    });

    const newIds = items.map((i) => i.novel_id);
    const oldIds = [...queueList.querySelectorAll(".queue-item")].map((el) => el.dataset.novelId);
    const structureChanged = newIds.length !== oldIds.length || newIds.some((id, i) => id !== oldIds[i]);

    if (!structureChanged && queueSortable) {
        // Same items in same order — just update text/bars in place
        for (const item of items) {
            const el = existingNodes[item.novel_id];
            if (el) {
                el.className = "queue-item" + (item.queue_status === "active" ? " active" : "") +
                    (item.queue_status === "paused" ? " paused" : "");
                el.innerHTML = _buildQueueItemHTML(item);
                _attachQueueItemListeners(el, item);
            }
        }
        return;
    }

    // Structure changed — full rebuild
    queueList.innerHTML = "";
    for (const item of items) {
        const el = document.createElement("div");
        el.className = "queue-item" + (item.queue_status === "active" ? " active" : "") +
            (item.queue_status === "paused" ? " paused" : "");
        el.dataset.novelId = item.novel_id;
        el.innerHTML = _buildQueueItemHTML(item);
        _attachQueueItemListeners(el, item);
        queueList.appendChild(el);
    }

    // Initialize or reinitialize SortableJS
    if (queueSortable) {
        queueSortable.destroy();
        queueSortable = null;
    }
    if (typeof Sortable === "undefined") {
        console.error("SortableJS not loaded — drag-to-reorder disabled");
        return;
    }
    try {
        queueSortable = new Sortable(queueList, {
            handle: ".queue-drag-handle",
            draggable: ".queue-item",
            filter: ".btn-queue-remove, .btn-queue-pause",
            animation: 150,
            forceFallback: true,
            fallbackClass: "sortable-fallback",
            ghostClass: "sortable-ghost",
            chosenClass: "sortable-chosen",
            onStart: () => {
                stopQueuePolling();
            },
            onEnd: async () => {
                const novelIds = [...queueList.querySelectorAll(".queue-item")]
                    .map((el) => el.dataset.novelId);
                try {
                    await fetch(`${API_BASE}/queue/reorder`, {
                        method: "PUT",
                        headers: { "Content-Type": "application/json" },
                        body: JSON.stringify({ novel_ids: novelIds }),
                    });
                    await loadQueue();
                } catch (e) {
                    console.error("Failed to reorder queue:", e);
                }
                startQueuePolling();
            },
        });
        console.log("SortableJS initialized on queue list");
    } catch (e) {
        console.error("SortableJS initialization failed:", e);
    }
}

async function togglePauseNovel(novelId, isPaused) {
    const action = isPaused ? "resume" : "pause";
    try {
        const res = await fetch(`${API_BASE}/queue/${novelId}/${action}`, { method: "PUT" });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || `Failed to ${action} novel`);
            return;
        }
        await loadQueue();
    } catch (e) {
        console.error(`Failed to ${action} novel:`, e);
    }
}

async function removeFromQueue(novelId, title) {
    if (!confirm(`Remove "${title}" from the processing queue?`)) return;
    try {
        const res = await fetch(`${API_BASE}/queue/${novelId}`, { method: "DELETE" });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to remove from queue");
            return;
        }
        await loadQueue();
    } catch (e) {
        console.error("Failed to remove from queue:", e);
    }
}

function startQueuePolling() {
    stopQueuePolling();
    queuePollTimer = setInterval(() => {
        loadQueue();
    }, 10000);
}

function stopQueuePolling() {
    if (queuePollTimer) {
        clearInterval(queuePollTimer);
        queuePollTimer = null;
    }
}

// ===================== Audio Playback =====================

// --- Next-chapter preloading for gapless background playback ---

function getNextReadyChapter(afterChapterNumber) {
    // Find the lowest-numbered ready chapter strictly after the current one,
    // so autoplay skips gaps left by deleted chapters (e.g. 3 -> 5 when 4 is gone).
    // Searches playingChapters (the playlist captured at playback start) so the
    // user navigating to a different novel mid-playback doesn't redirect autoplay.
    let best = null;
    for (const c of playingChapters) {
        if (c.status !== "audio_ready") continue;
        if (c.chapter_number <= afterChapterNumber) continue;
        if (!best || c.chapter_number < best.chapter_number) best = c;
    }
    return best;
}

function preloadNextChapter() {
    if (!playingNovel || !currentChapter) return;
    const next = getNextReadyChapter(currentChapter.chapter_number);
    if (!next) {
        preloadedAudio = null;
        return;
    }
    // Already preloaded for this chapter?
    if (preloadedAudio && preloadedAudio.chapterNumber === next.chapter_number) return;
    const url = `${API_BASE}/novels/${playingNovel.id}/chapters/${next.chapter_number}/audio`;
    const preAudio = new Audio();
    preAudio.preload = "auto";
    preAudio.src = url;
    preloadedAudio = { chapterNumber: next.chapter_number, url, audio: preAudio };
}

// --- Web Locks API — keep page alive while audio is playing ---

function acquireWebLock() {
    if (wakeLockRelease) return; // already held
    if (!navigator.locks) return; // API not supported
    const controller = new AbortController();
    // Request a lock that we hold indefinitely (until we abort).
    // The browser won't fully freeze a page that holds a Web Lock.
    navigator.locks.request("audio_playback", { signal: controller.signal }, () => {
        // Return a promise that never resolves — held until aborted
        return new Promise(() => {});
    }).catch(() => {}); // AbortError when we release — expected
    wakeLockRelease = () => {
        controller.abort();
        wakeLockRelease = null;
    };
}

function releaseWebLock() {
    if (wakeLockRelease) wakeLockRelease();
}

function loadChapter(chapter, { autoplay = true } = {}) {
    hideNovelResumeBanner();
    chapterTransition = true; // suppress pause handler side-effects
    currentChapter = chapter;
    // Snapshot the novel/playlist that owns this chapter, so subsequent
    // navigation doesn't redirect autoplay/mark-as-read to a different novel.
    // When auto-advance calls loadChapter, the chapter belongs to playingNovel
    // (not necessarily currentNovel), so we leave the snapshot alone in that
    // case and only refresh it when the user starts a chapter from the
    // currently-viewed novel.
    if (currentNovel && chapter.novel_id === currentNovel.id) {
        playingNovel = currentNovel;
        playingChapters = chapters;
    }
    const currentSpeed = parseFloat(speedControl.value);

    // Update media session metadata first so the notification stays alive
    updateMediaSession();

    // If we have a preloaded audio element for this chapter, use it directly (gapless)
    if (preloadedAudio && preloadedAudio.chapterNumber === chapter.chapter_number) {
        audio.src = preloadedAudio.url;
        // The browser should serve this from cache since the preload already fetched it
    } else {
        audio.src = `${API_BASE}/novels/${playingNovel.id}/chapters/${chapter.chapter_number}/audio`;
    }
    audio.load();
    audio.playbackRate = currentSpeed;
    preloadedAudio = null;

    playerNovelTitle.textContent = playingNovel.title;
    playerChapterTitle.textContent = chapter.title_english
        ? chapter.title_english
        : chapter.title && chapter.title !== "Untitled"
            ? chapter.title
            : `Chapter ${chapter.chapter_number}`;
    playerBar.classList.remove("hidden");

    if (autoplay) {
        audio.play().finally(() => { chapterTransition = false; });
        startPlaybackSaving();
    } else {
        chapterTransition = false;
    }
    renderChapterList(); // refresh to highlight current
    savePlaybackPosition();
    // Preload the chapter after this one
    preloadNextChapter();
}

function formatTime(seconds) {
    const mins = Math.floor(seconds / 60);
    const secs = Math.floor(seconds % 60);
    return `${mins}:${secs.toString().padStart(2, "0")}`;
}

// Play/Pause
btnPlayPause.addEventListener("click", () => {
    if (audio.paused) {
        userPaused = false;
        audio.play();
    } else {
        userPaused = true;
        audio.pause();
    }
});

audio.addEventListener("play", () => {
    userPaused = false;
    if (sleepTimeExpired()) cancelSleepTimer();
    btnPlayPause.innerHTML = '<span class="material-icons">pause</span>'; // pause icon
    if ("mediaSession" in navigator) navigator.mediaSession.playbackState = "playing";
    acquireWebLock(); // prevent browser from freezing the page
});

audio.addEventListener("pause", () => {
    btnPlayPause.innerHTML = '<span class="material-icons">play_arrow</span>'; // play icon
    if (chapterTransition) return; // don't tear down notification during chapter switch
    if ("mediaSession" in navigator) navigator.mediaSession.playbackState = "paused";
    releaseWebLock();
});

// Skip forward/back
btnSkipBack.addEventListener("click", () => {
    audio.currentTime = Math.max(0, audio.currentTime - 15);
});

btnSkipForward.addEventListener("click", () => {
    audio.currentTime = Math.min(audio.duration, audio.currentTime + 15);
});

// Previous/Next chapter
btnPrevChapter.addEventListener("click", () => {
    if (!currentChapter) return;
    const prevNum = currentChapter.chapter_number - 1;
    const prev = chapters.find(
        (c) => c.chapter_number === prevNum && c.status === "audio_ready",
    );
    if (prev) loadChapter(prev);
});

btnNextChapter.addEventListener("click", () => {
    if (!currentChapter) return;
    const next = getNextReadyChapter(currentChapter.chapter_number);
    if (next) loadChapter(next);
});

// Playback speed (stored per user on the server)
function showSpeed(speed) {
    const label = `${speed.toFixed(1)}x`;
    speedDisplay.textContent = label;
    btnSpeed.textContent = label;
}

btnSpeed.addEventListener("click", () => {
    const open = !speedBar.classList.toggle("hidden");
    btnSpeed.setAttribute("aria-expanded", String(open));
    btnSpeed.classList.toggle("active", open);
});

speedControl.addEventListener("input", () => {
    const speed = parseFloat(speedControl.value);
    audio.playbackRate = speed;
    showSpeed(speed);
    saveSetting("playback_speed", speed);
    updatePositionState();
});

// ===================== Sleep Timer =====================

function formatRemaining(ms) {
    const total = Math.max(0, Math.ceil(ms / 1000));
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const seconds = String(total % 60).padStart(2, "0");
    return hours > 0
        ? `${hours}:${String(minutes).padStart(2, "0")}:${seconds}`
        : `${minutes}:${seconds}`;
}

function sleepLabel() {
    if (!sleep.timer) return "";
    return sleep.timer.mode === "time"
        ? formatRemaining(sleep.timer.endsAt - Date.now())
        : `${sleep.timer.remaining} ch`;
}

function updateSleepUi() {
    const active = sleep.timer !== null;
    const label = sleepLabel();
    btnSleep.classList.toggle("active", active);
    btnSleep.querySelector(".material-icons").textContent = active ? "snooze" : "alarm_off";
    btnSleep.querySelector(".sleep-remaining").textContent = label;
    btnSleep.setAttribute("aria-label", active ? `Sleep timer, ${label} left` : "Sleep timer off");
    btnSleepOff.hidden = !active;
    if (!active) {
        sleepStatus.textContent = "The timer is off.";
    } else if (sleep.timer.mode === "time") {
        sleepStatus.textContent = `Pausing in ${label}.`;
    } else {
        const left = sleep.timer.remaining;
        sleepStatus.textContent = `Pausing after ${left} more chapter${left === 1 ? "" : "s"}.`;
    }
}

function cancelSleepTimer() {
    clearInterval(sleep.tick);
    sleep.tick = null;
    sleep.timer = null;
    updateSleepUi();
}

function startSleepTimer(mode, amount) {
    cancelSleepTimer();
    if (mode === "time") {
        sleep.timer = { mode, endsAt: Date.now() + amount * 60000 };
        sleep.tick = setInterval(() => {
            checkSleepTimer();
            if (sleep.timer) updateSleepUi();
        }, 1000);
    } else {
        sleep.timer = { mode, remaining: amount };
    }
    updateSleepUi();
}

function sleepTimeExpired() {
    return sleep.timer !== null && sleep.timer.mode === "time" && Date.now() >= sleep.timer.endsAt;
}

function checkSleepTimer() {
    if (!sleepTimeExpired()) return;
    if (!audio.paused) {
        userPaused = true;
        audio.pause();
    }
    releaseScreenAwake();
    cancelSleepTimer();
}

function consumeSleepChapter() {
    if (!sleep.timer || sleep.timer.mode !== "chapters") return false;
    sleep.timer.remaining -= 1;
    if (sleep.timer.remaining > 0) {
        updateSleepUi();
        return false;
    }
    cancelSleepTimer();
    releaseScreenAwake();
    return true;
}

btnSleep.addEventListener("click", () => {
    updateSleepUi();
    sleepModal.classList.remove("hidden");
});

document.getElementById("btn-close-sleep").addEventListener("click", () => {
    sleepModal.classList.add("hidden");
});

sleepModal.addEventListener("click", (e) => {
    if (e.target === sleepModal) sleepModal.classList.add("hidden");
});

document.getElementById("sleep-presets").addEventListener("click", (e) => {
    const button = e.target.closest("button[data-mode]");
    if (!button) return;
    startSleepTimer(button.dataset.mode, parseInt(button.dataset.amount, 10));
    sleepModal.classList.add("hidden");
});

document.getElementById("btn-sleep-custom-start").addEventListener("click", () => {
    const mode = sleepCustomMode.value;
    const amount = parseInt(sleepCustomAmount.value, 10);
    const limit = mode === "time" ? 720 : 99;
    if (!Number.isInteger(amount) || amount < 1 || amount > limit) {
        sleepCustomAmount.focus();
        return;
    }
    startSleepTimer(mode, amount);
    sleepCustomAmount.value = "";
    sleepModal.classList.add("hidden");
});

btnSleepOff.addEventListener("click", () => {
    cancelSleepTimer();
    sleepModal.classList.add("hidden");
});

function applySavedSpeed(speed) {
    if (typeof speed === "number" && speed >= 0.5 && speed <= 3.0) {
        speedControl.value = speed;
        showSpeed(speed);
        audio.playbackRate = speed;
    }
}

// Progress scrubber
playerScrubber.addEventListener("input", () => {
    if (audio.duration) {
        audio.currentTime = (playerScrubber.value / 100) * audio.duration;
    }
});

audio.addEventListener("loadedmetadata", () => {
    updatePositionState();
});

audio.addEventListener("timeupdate", () => {
    checkSleepTimer();
    if (audio.duration) {
        playerScrubber.value = (audio.currentTime / audio.duration) * 100;
        playerCurrentTime.textContent = formatTime(audio.currentTime);
        playerDuration.textContent = formatTime(audio.duration);
        updatePositionState();
        // Mark as listened once past 90%
        if (playingNovel && currentChapter && audio.currentTime / audio.duration > 0.9) {
            markChapterListened(playingNovel.id, currentChapter.chapter_number);
        }
        // Preload next chapter when 80% through current one
        if (playingNovel && currentChapter && audio.currentTime / audio.duration > 0.8) {
            preloadNextChapter();
        }
    }
});

// ===================== Auto-Advance =====================

audio.addEventListener("ended", async () => {
    if (playingNovel && currentChapter) {
        markChapterListened(playingNovel.id, currentChapter.chapter_number);
        // Only re-render the visible chapter list if the playing novel is the one being viewed
        if (currentNovel && currentNovel.id === playingNovel.id) renderChapterList();
    }
    savePlaybackPosition();
    if (!currentChapter) return;
    const stopAfterThis = consumeSleepChapter();
    if (stopAfterThis) userPaused = true;
    const nextChapter = getNextReadyChapter(currentChapter.chapter_number);
    if (nextChapter) {
        loadChapter(nextChapter, { autoplay: !stopAfterThis });
    } else {
        releaseWebLock();
    }
});

// ===================== Media Session API =====================

function updateMediaSession() {
    if (!("mediaSession" in navigator) || !currentChapter || !playingNovel) return;

    const artwork = playingNovel.cover_image_path
        ? [{ src: `${API_BASE}/novels/${playingNovel.id}/cover`, sizes: "512x512", type: "image/jpeg" }]
        : [
            { src: "icons/icon-192.png", sizes: "192x192", type: "image/png" },
            { src: "icons/icon-512.png", sizes: "512x512", type: "image/png" },
        ];

    navigator.mediaSession.metadata = new MediaMetadata({
        title: currentChapter.title_english || currentChapter.title || `Chapter ${currentChapter.chapter_number}`,
        artist: playingNovel.title,
        album: "Light Novel Audiobook",
        artwork,
    });

    navigator.mediaSession.setActionHandler("play", () => { userPaused = false; audio.play(); });
    navigator.mediaSession.setActionHandler("pause", () => { userPaused = true; audio.pause(); });
    navigator.mediaSession.setActionHandler("stop", () => {
        userPaused = true;
        audio.pause();
        audio.currentTime = 0;
    });

    // Use previoustrack/nexttrack for 15-second seek since those buttons
    // reliably show in Android notifications. Chapter navigation is handled
    // by auto-advance and the in-app UI.
    navigator.mediaSession.setActionHandler("previoustrack", () => {
        audio.currentTime = Math.max(0, audio.currentTime - 15);
        updatePositionState();
    });
    navigator.mediaSession.setActionHandler("nexttrack", () => {
        audio.currentTime = Math.min(audio.duration, audio.currentTime + 15);
        updatePositionState();
    });
    navigator.mediaSession.setActionHandler("seekbackward", (details) => {
        audio.currentTime = Math.max(
            0,
            audio.currentTime - (details.seekOffset || 15),
        );
        updatePositionState();
    });
    navigator.mediaSession.setActionHandler("seekforward", (details) => {
        audio.currentTime = Math.min(
            audio.duration,
            audio.currentTime + (details.seekOffset || 15),
        );
        updatePositionState();
    });
    navigator.mediaSession.setActionHandler("seekto", (details) => {
        if (details.fastSeek && "fastSeek" in audio) {
            audio.fastSeek(details.seekTime);
        } else {
            audio.currentTime = details.seekTime;
        }
        updatePositionState();
    });
}

function updatePositionState() {
    if (!("mediaSession" in navigator) || !audio.duration || !isFinite(audio.duration)) return;
    navigator.mediaSession.setPositionState({
        duration: audio.duration,
        playbackRate: audio.playbackRate,
        position: audio.currentTime,
    });
}

// ===================== Water Lock =====================

const waterLock = document.getElementById("water-lock");
const waterLockTrack = document.getElementById("water-lock-track");
const waterLockKnob = document.getElementById("water-lock-knob");
const lockState = { screen: null, drag: null, fullscreen: false, pushedHistory: false };

function isWaterLocked() {
    return !waterLock.classList.contains("hidden");
}

function refreshWaterLock() {
    if (!isWaterLocked()) return;
    document.getElementById("water-lock-novel").textContent = playerNovelTitle.textContent;
    document.getElementById("water-lock-chapter").textContent = playerChapterTitle.textContent;
    document.getElementById("water-lock-time").textContent = formatTime(audio.currentTime || 0);
}

async function keepScreenAwake() {
    if (!navigator.wakeLock || (lockState.screen && !lockState.screen.released)) return;
    try {
        const screen = await navigator.wakeLock.request("screen");
        if (isWaterLocked()) {
            lockState.screen = screen;
        } else {
            await screen.release();
        }
    } catch (e) {
        console.warn("Could not keep the screen awake:", e);
    }
}

function releaseScreenAwake() {
    if (lockState.screen) lockState.screen.release().catch(() => {});
    lockState.screen = null;
}

function moveKnob(offset) {
    waterLockKnob.style.transform = `translateX(${offset}px)`;
}

function knobTravel() {
    return waterLockTrack.clientWidth - waterLockKnob.offsetWidth - 2 * waterLockKnob.offsetLeft;
}

function resetKnob() {
    lockState.drag = null;
    moveKnob(0);
}

function engageWaterLock() {
    resetKnob();
    waterLock.classList.remove("hidden");
    document.activeElement?.blur();
    refreshWaterLock();
    keepScreenAwake();
    history.pushState({ waterLock: true }, "");
    lockState.pushedHistory = true;
    if (!document.fullscreenElement && document.documentElement.requestFullscreen) {
        document.documentElement.requestFullscreen({ navigationUI: "hide" })
            .then(() => { lockState.fullscreen = true; })
            .catch(() => {});
    }
}

function releaseWaterLock() {
    resetKnob();
    waterLock.classList.add("hidden");
    releaseScreenAwake();
    if (lockState.fullscreen && document.fullscreenElement) document.exitFullscreen().catch(() => {});
    lockState.fullscreen = false;
    if (lockState.pushedHistory && history.state?.waterLock) history.back();
    lockState.pushedHistory = false;
}

document.getElementById("btn-water-lock").addEventListener("click", engageWaterLock);

waterLockKnob.addEventListener("pointerdown", (e) => {
    if (lockState.drag && lockState.drag.offset > 0) return;
    e.preventDefault();
    lockState.drag = { pointerId: e.pointerId, startX: e.clientX, offset: 0 };
    waterLockKnob.setPointerCapture?.(e.pointerId);
});

waterLockKnob.addEventListener("pointermove", (e) => {
    const { drag } = lockState;
    if (!drag || drag.pointerId !== e.pointerId) return;
    drag.offset = Math.min(Math.max(0, e.clientX - drag.startX), knobTravel());
    moveKnob(drag.offset);
});

waterLockKnob.addEventListener("pointerup", (e) => {
    const { drag } = lockState;
    if (!drag || drag.pointerId !== e.pointerId) return;
    const travel = knobTravel();
    if (travel > 0 && drag.offset >= travel * 0.9) {
        releaseWaterLock();
    } else {
        resetKnob();
    }
});

waterLockKnob.addEventListener("pointercancel", (e) => {
    if (lockState.drag?.pointerId === e.pointerId) resetKnob();
});

for (const type of ["touchstart", "touchmove", "contextmenu"]) {
    waterLock.addEventListener(type, (e) => e.preventDefault(), { passive: false });
}

window.addEventListener("popstate", () => {
    if (isWaterLocked()) history.pushState({ waterLock: true }, "");
});

document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible" && isWaterLocked()) keepScreenAwake();
});

for (const type of ["timeupdate", "loadedmetadata"]) {
    audio.addEventListener(type, refreshWaterLock);
}

audio.addEventListener("play", () => {
    if (isWaterLocked()) keepScreenAwake();
});

// ===================== Playback Position Sync =====================

async function savePlaybackPosition() {
    if (!playingNovel || !currentChapter) return;
    const state = {
        chapter_number: currentChapter.chapter_number,
        position_seconds: audio.currentTime,
        playback_speed: audio.playbackRate,
    };
    resumeState = { novel_id: playingNovel.id, ...state };
    const previouslyPlayed = playedAt[playingNovel.id] || 0;
    const mostRecentlyPlayed = Math.max(0, ...Object.values(playedAt));
    playedAt[playingNovel.id] = Date.now();
    const chapterChanged = progress[playingNovel.id] !== state.chapter_number;
    progress[playingNovel.id] = state.chapter_number;
    if (chapterChanged || (novelSortBy === "played" && previouslyPlayed < mostRecentlyPlayed)) renderNovelList();
    try {
        await fetch(`${API_BASE}/novels/${playingNovel.id}/playback`, {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(state),
            keepalive: true,
        });
    } catch (e) {
        console.error("Failed to save playback position:", e);
    }
}

async function loadPlaybackPosition(novelId) {
    try {
        const res = await fetch(`${API_BASE}/novels/${novelId}/playback`);
        if (res.ok) {
            const data = await res.json();
            // Server returns default chapter_number=1, position=0 when no state saved
            // Check if it's a real saved state (position > 0 or chapter > 1)
            if (data.position_seconds > 0 || data.chapter_number > 1) {
                return data;
            }
        }
    } catch (e) {
        console.error("Failed to load playback position from server:", e);
    }
    return null;
}

function startPlaybackSaving() {
    stopPlaybackSaving();
    playbackSaveTimer = setInterval(savePlaybackPosition, PLAYBACK_SAVE_INTERVAL);
}

function stopPlaybackSaving() {
    if (playbackSaveTimer) {
        clearInterval(playbackSaveTimer);
        playbackSaveTimer = null;
    }
}

audio.addEventListener("pause", () => {
    savePlaybackPosition();
    stopPlaybackSaving();
});

audio.addEventListener("play", () => {
    startPlaybackSaving();
});

// Save position when page is closed or hidden (e.g. switching tabs, closing app)
window.addEventListener("beforeunload", () => {
    savePlaybackPosition();
});

document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "hidden") {
        savePlaybackPosition();
    } else if (document.visibilityState === "visible") {
        // Returning from background — if audio was playing but the browser/OS paused it, nudge it.
        // Do NOT resume if the user explicitly paused before switching tabs.
        if (!userPaused && currentChapter && audio.src && audio.paused && !audio.ended && audio.readyState >= 2) {
            audio.play().catch(() => {});
        }
        // Re-establish Web Lock if we're playing
        if (!audio.paused) {
            acquireWebLock();
        }
    }
});

// ===================== WebSocket Notifications =====================

function connectWebSocket() {
    try {
        ws = new WebSocket(WS_URL);
        ws.onmessage = (event) => {
            const data = JSON.parse(event.data);
            handleNotification(data);
        };
        ws.onclose = () => {
            // Reconnect after a short delay
            setTimeout(connectWebSocket, 5000);
        };
        ws.onerror = () => {
            ws.close();
        };
    } catch (e) {
        console.error("WebSocket connection failed:", e);
        setTimeout(connectWebSocket, 5000);
    }
}

function handleNotification(data) {
    if (data.type === "job_progress") {
        loadNovels();
        if (currentNovel) loadNovelJobs(currentNovel.id);
    } else if (data.type === "chapter_complete") {
        if (currentNovel && currentNovel.id === data.novel_id) {
            loadChapters(currentNovel.id);
        }
    } else if (data.type === "novel_complete") {
        loadNovels();
        if (currentNovel && currentNovel.id === data.novel_id) {
            loadChapters(currentNovel.id);
            loadNovelJobs(currentNovel.id);
        }
    }
}

// ===================== Voice Settings =====================

let previewAudio = null;
let previewCache = {}; // voice_id -> Audio element

document.getElementById("btn-settings").addEventListener("click", () => {
    stopQueuePolling();
    showView("settings-view");
    loadVoices();
});

document.getElementById("btn-back-from-settings").addEventListener("click", () => {
    if (previewAudio) { previewAudio.pause(); }
    if (isDesktop() && currentNovel) {
        showView("chapters-view");
    } else {
        showView("library-view");
    }
});

async function loadVoices() {
    const voiceList = document.getElementById("voice-list");
    const currentLabel = document.getElementById("current-voice-label");
    voiceList.innerHTML = '<p style="color: var(--text-secondary);">Loading voices...</p>';

    try {
        const res = await fetch(`${API_BASE}/settings/voices`);
        if (!res.ok) return;
        const data = await res.json();
        currentLabel.textContent = `Current voice: ${data.current_voice}`;
        renderVoiceList(data.voices, data.current_voice);
    } catch (e) {
        console.error("Failed to load voices:", e);
        voiceList.innerHTML = '<p style="color: var(--accent);">Failed to load voices.</p>';
    }
}

function renderVoiceList(voices, currentVoice) {
    const voiceList = document.getElementById("voice-list");
    voiceList.innerHTML = "";

    for (const voice of voices) {
        const card = document.createElement("div");
        card.className = "voice-card" + (voice.id === currentVoice ? " voice-active" : "");

        card.innerHTML =
            `<div class="voice-info">` +
            `<span class="voice-name">${escapeHtml(voice.name)}</span>` +
            `<span class="voice-meta">${voice.accent} ${voice.gender} &middot; Grade ${voice.grade}</span>` +
            `</div>` +
            `<div class="voice-actions">` +
            `<button class="btn-preview-voice" title="Preview"><span class="material-icons">play_arrow</span></button>` +
            `<button class="btn-select-voice">${voice.id === currentVoice ? "Active" : "Select"}</button>` +
            `</div>`;

        const btnPreview = card.querySelector(".btn-preview-voice");
        btnPreview.addEventListener("click", () => previewVoice(voice.id, btnPreview));

        const btnSelect = card.querySelector(".btn-select-voice");
        if (voice.id !== currentVoice) {
            btnSelect.addEventListener("click", () => selectVoice(voice.id));
        } else {
            btnSelect.disabled = true;
        }

        voiceList.appendChild(card);
    }
}

async function previewVoice(voiceId, btn) {
    // If already playing this voice, pause it
    if (previewAudio && previewAudio._voiceId === voiceId && !previewAudio.paused) {
        previewAudio.pause();
        btn.innerHTML = '<span class="material-icons">play_arrow</span>';
        return;
    }

    // Stop any other preview that's playing
    if (previewAudio && !previewAudio.paused) {
        previewAudio.pause();
        // Reset all preview buttons
        document.querySelectorAll(".btn-preview-voice").forEach(b => { b.innerHTML = '<span class="material-icons">play_arrow</span>'; });
    }

    // Resume if paused midway
    if (previewAudio && previewAudio._voiceId === voiceId && previewAudio.currentTime > 0) {
        previewAudio.play();
        btn.innerHTML = '<span class="material-icons">pause</span>';
        return;
    }

    // Check cache first, otherwise fetch
    if (previewCache[voiceId]) {
        previewAudio = previewCache[voiceId];
        previewAudio.currentTime = 0;
    } else {
        btn.textContent = "...";
        btn.disabled = true;

        try {
            // Fetch the audio as a blob so we can reuse it
            const res = await fetch(`${API_BASE}/settings/voices/${voiceId}/preview`);
            if (!res.ok) {
                throw new Error(`HTTP ${res.status}`);
            }
            const blob = await res.blob();
            const url = URL.createObjectURL(blob);
            previewAudio = new Audio(url);
            previewAudio._voiceId = voiceId;
            previewCache[voiceId] = previewAudio;
        } catch (e) {
            console.error("Preview failed:", e);
            btn.innerHTML = '<span class="material-icons">play_arrow</span>';
            btn.disabled = false;
            alert("Failed to generate preview");
            return;
        }
    }

    previewAudio._voiceId = voiceId;
    previewAudio.onended = () => {
        btn.innerHTML = '<span class="material-icons">play_arrow</span>';
    };
    previewAudio.onerror = () => {
        btn.innerHTML = '<span class="material-icons">play_arrow</span>';
        btn.disabled = false;
        alert("Failed to play preview");
    };

    try {
        await previewAudio.play();
        btn.innerHTML = '<span class="material-icons">pause</span>';
        btn.disabled = false;
    } catch (e) {
        console.error("Preview play failed:", e);
        btn.innerHTML = '<span class="material-icons">play_arrow</span>';
        btn.disabled = false;
    }
}

async function selectVoice(voiceId) {
    try {
        const res = await fetch(`${API_BASE}/settings/voices/select`, {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ voice: voiceId }),
        });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to select voice");
            return;
        }
        await loadVoices();
    } catch (e) {
        console.error("Failed to select voice:", e);
        alert("Failed to select voice");
    }
}

// ===================== Request Novel =====================

document.getElementById("btn-request-novel").addEventListener("click", () => {
    requestModal.classList.remove("hidden");
});

document.getElementById("btn-cancel-request").addEventListener("click", () => {
    requestModal.classList.add("hidden");
});

document.getElementById("request-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const url = document.getElementById("novel-url").value.trim();
    const title = document.getElementById("novel-title").value.trim();
    const startChapterUrl = document.getElementById("novel-start-url").value.trim();
    const maxChaptersVal = document.getElementById("novel-max-chapters").value.trim();
    const maxChapters = maxChaptersVal ? parseInt(maxChaptersVal) : null;

    if (!url) return;

    try {
        const res = await fetch(`${API_BASE}/novels`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                url,
                title: title || null,
                max_chapters: maxChapters,
                start_chapter_url: startChapterUrl || null,
            }),
        });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to submit novel");
            return;
        }
        document.getElementById("novel-url").value = "";
        document.getElementById("novel-title").value = "";
        document.getElementById("novel-start-url").value = "";
        document.getElementById("novel-max-chapters").value = "";
        requestModal.classList.add("hidden");
        await loadNovels();
    } catch (e) {
        console.error("Failed to request novel:", e);
        alert("Failed to submit novel request");
    }
});

// ===================== Add More Chapters =====================

const addChaptersModal = document.getElementById("add-chapters-modal");

document.getElementById("btn-add-chapters").addEventListener("click", () => {
    document.querySelector("#add-chapters-modal h2").textContent = "Download More Chapters";
    document.querySelector("#add-chapters-modal label[for='add-chapters-count']").textContent = "How many more chapters?";
    document.getElementById("add-chapters-start-url").value = "";
    document.getElementById("add-chapters-count").placeholder = "All remaining";
    addChaptersModal.classList.remove("hidden");
});

document.getElementById("btn-cancel-add-chapters").addEventListener("click", () => {
    addChaptersModal.classList.add("hidden");
});

document.getElementById("add-chapters-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    if (!currentNovel) return;

    const startUrl = document.getElementById("add-chapters-start-url").value.trim();
    const countVal = document.getElementById("add-chapters-count").value.trim();
    const maxChapters = countVal ? parseInt(countVal) : null;

    try {
        const res = await fetch(`${API_BASE}/novels/${currentNovel.id}/add-chapters`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
                max_chapters: maxChapters,
                start_url: startUrl || null,
            }),
        });
        if (!res.ok) {
            const err = await res.json();
            alert(err.detail || "Failed to add chapters");
            return;
        }
        document.getElementById("add-chapters-start-url").value = "";
        document.getElementById("add-chapters-count").value = "";
        addChaptersModal.classList.add("hidden");
        await loadNovelJobs(currentNovel.id);
        startJobPolling();
    } catch (e) {
        console.error("Failed to add chapters:", e);
        alert("Failed to add chapters");
    }
});

// ===================== Listened Chapters Tracking =====================

function sendListened(method, novelId, chapterNumber) {
    fetch(`${API_BASE}/me/listened/${novelId}/${chapterNumber}`, { method })
        .catch((e) => console.error("Failed to save listened state:", e));
}

function markChapterListened(novelId, chapterNumber) {
    if (!listenedChapters[novelId]) listenedChapters[novelId] = [];
    if (!listenedChapters[novelId].includes(chapterNumber)) {
        listenedChapters[novelId].push(chapterNumber);
        sendListened("PUT", novelId, chapterNumber);
    }
}

function unmarkChapterListened(novelId, chapterNumber) {
    if (!listenedChapters[novelId]) return;
    const idx = listenedChapters[novelId].indexOf(chapterNumber);
    if (idx !== -1) {
        listenedChapters[novelId].splice(idx, 1);
        sendListened("DELETE", novelId, chapterNumber);
    }
}

function isChapterListened(novelId, chapterNumber) {
    return listenedChapters[novelId]?.includes(chapterNumber) || false;
}

// ===================== Utilities =====================

function escapeHtml(text) {
    const div = document.createElement("div");
    div.textContent = text;
    return div.innerHTML;
}

// ===================== Find/Replace Modal =====================

const replacementsModal = document.getElementById("replacements-modal");
const replacementsTitle = document.getElementById("replacements-title");
const replacementsHelp = document.getElementById("replacements-help");
const replacementsTbody = document.getElementById("replacements-tbody");
const phoneticKeyboard = document.getElementById("phonetic-keyboard");
const btnAddReplacement = document.getElementById("btn-add-replacement");

// Pinyin tone marks + apostrophe + schwa cover the most common Kokoro
// mispronunciations the user wants to fix (e.g. "feng shui" -> "fĕng shwā'").
const PHONETIC_KEYS = [
    "ā", "á", "ǎ", "à",
    "ē", "é", "ě", "è",
    "ī", "í", "ǐ", "ì",
    "ō", "ó", "ǒ", "ò",
    "ū", "ú", "ǔ", "ù",
    "ǖ", "ǘ", "ǚ", "ǜ",
    "ə", "'",
];

let activeReplacementKind = null; // "pre" | "post"
let lastFocusedReplaceInput = null;

function openReplacementsModal(kind) {
    if (!currentNovel) return;
    activeReplacementKind = kind;
    if (kind === "pre") {
        replacementsTitle.textContent = "Find & Replace — Chinese source";
        replacementsHelp.textContent =
            "Substitutions applied to the raw Chinese text before translation. " +
            "Useful for pinning English placeholders so Qwen passes them through unchanged.";
    } else {
        replacementsTitle.textContent = "Find & Replace — English / TTS";
        replacementsHelp.textContent =
            "Whole-word, case-insensitive substitutions applied to the English " +
            "translation before Kokoro generates audio. Use the keyboard icon " +
            "next to a row to insert phonetic characters.";
    }
    phoneticKeyboard.classList.add("hidden");
    lastFocusedReplaceInput = null;
    replacementsTbody.innerHTML = '<tr><td colspan="4" style="padding:1rem;text-align:center;color:var(--text-secondary);">Loading…</td></tr>';
    replacementsModal.classList.remove("hidden");
    loadReplacements();
}

function closeReplacementsModal() {
    replacementsModal.classList.add("hidden");
    activeReplacementKind = null;
    // Refresh chapter list so any staleness flags update after edits
    if (currentNovel) loadChapters(currentNovel.id);
}

async function loadReplacements() {
    if (!currentNovel || !activeReplacementKind) return;
    try {
        const res = await fetch(
            `${API_BASE}/novels/${currentNovel.id}/replacements/${activeReplacementKind}`,
        );
        if (!res.ok) {
            replacementsTbody.innerHTML = '<tr><td colspan="4" style="padding:1rem;text-align:center;color:#ff4444;">Failed to load rules</td></tr>';
            return;
        }
        const rows = await res.json();
        renderReplacementRows(rows);
    } catch (e) {
        console.error("Failed to load replacements:", e);
    }
}

function renderReplacementRows(rows) {
    replacementsTbody.innerHTML = "";
    if (rows.length === 0) {
        const tr = document.createElement("tr");
        tr.innerHTML = '<td colspan="4" style="padding:1rem;text-align:center;color:var(--text-secondary);">No rules yet — tap the + button to add one.</td>';
        replacementsTbody.appendChild(tr);
        return;
    }
    for (const row of rows) {
        replacementsTbody.appendChild(buildReplacementRow(row));
    }
}

function buildReplacementRow(row) {
    // row may be a saved {id, novel_id, is_global, find_text, replace_text}
    // or an unsaved draft {id: null, ...}
    const tr = document.createElement("tr");
    tr.dataset.id = row.id || "";

    const tdGlobal = document.createElement("td");
    tdGlobal.className = "col-global";
    const cb = document.createElement("input");
    cb.type = "checkbox";
    cb.checked = !!row.is_global;
    tdGlobal.appendChild(cb);

    const tdFind = document.createElement("td");
    tdFind.className = "col-find";
    const findInput = document.createElement("input");
    findInput.type = "text";
    findInput.value = row.find_text || "";
    findInput.placeholder = activeReplacementKind === "pre" ? "Chinese text" : "English word(s)";
    tdFind.appendChild(findInput);

    const tdReplace = document.createElement("td");
    tdReplace.className = "col-replace";
    const replaceWrap = document.createElement("div");
    replaceWrap.className = "replace-cell";
    const replaceInput = document.createElement("input");
    replaceInput.type = "text";
    replaceInput.value = row.replace_text || "";
    replaceInput.placeholder = "Replacement";
    replaceWrap.appendChild(replaceInput);
    if (activeReplacementKind === "post") {
        const kbBtn = document.createElement("button");
        kbBtn.type = "button";
        kbBtn.className = "btn-keyboard";
        kbBtn.title = "Phonetic keyboard";
        kbBtn.innerHTML = '<span class="material-icons" style="font-size:1.05rem;">keyboard</span>';
        kbBtn.addEventListener("click", () => {
            replaceInput.focus();
            togglePhoneticKeyboard(replaceInput, kbBtn);
        });
        replaceWrap.appendChild(kbBtn);
    }
    tdReplace.appendChild(replaceWrap);

    const tdActions = document.createElement("td");
    tdActions.className = "col-actions";
    const delBtn = document.createElement("button");
    delBtn.type = "button";
    delBtn.className = "btn-row-delete";
    delBtn.title = "Delete row";
    delBtn.innerHTML = '<span class="material-icons" style="font-size:1.1rem;">close</span>';
    delBtn.addEventListener("click", () => deleteReplacementRow(tr));
    tdActions.appendChild(delBtn);

    tr.appendChild(tdGlobal);
    tr.appendChild(tdFind);
    tr.appendChild(tdReplace);
    tr.appendChild(tdActions);

    // Track focus so the phonetic keyboard inserts into the right field
    replaceInput.addEventListener("focus", () => { lastFocusedReplaceInput = replaceInput; });

    // Persistence: create on first save (when both fields populated), then
    // PATCH on subsequent edits. Save on blur and on checkbox change.
    let saveTimer = null;
    const scheduleSave = () => {
        clearTimeout(saveTimer);
        saveTimer = setTimeout(() => persistReplacementRow(tr, cb, findInput, replaceInput), 400);
    };
    findInput.addEventListener("input", scheduleSave);
    replaceInput.addEventListener("input", scheduleSave);
    cb.addEventListener("change", () => persistReplacementRow(tr, cb, findInput, replaceInput));
    findInput.addEventListener("blur", () => persistReplacementRow(tr, cb, findInput, replaceInput));
    replaceInput.addEventListener("blur", () => persistReplacementRow(tr, cb, findInput, replaceInput));

    return tr;
}

async function persistReplacementRow(tr, cb, findInput, replaceInput) {
    const findText = findInput.value;
    const replaceText = replaceInput.value;
    const isGlobal = cb.checked;
    const id = tr.dataset.id;

    if (!findText) return; // Don't save until find is non-empty

    // De-duplicate: if a save is already in flight for this row, skip.
    if (tr.dataset.saving === "1") return;
    tr.dataset.saving = "1";
    try {
        if (!id) {
            const res = await fetch(
                `${API_BASE}/novels/${currentNovel.id}/replacements/${activeReplacementKind}`,
                {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({
                        find_text: findText,
                        replace_text: replaceText,
                        is_global: isGlobal,
                    }),
                },
            );
            if (res.ok) {
                const created = await res.json();
                tr.dataset.id = created.id;
            }
        } else {
            await fetch(`${API_BASE}/replacements/${activeReplacementKind}/${id}`, {
                method: "PATCH",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    find_text: findText,
                    replace_text: replaceText,
                    is_global: isGlobal,
                }),
            });
        }
    } catch (e) {
        console.error("Failed to save replacement:", e);
    } finally {
        tr.dataset.saving = "";
    }
}

async function deleteReplacementRow(tr) {
    const id = tr.dataset.id;
    if (id) {
        try {
            await fetch(`${API_BASE}/replacements/${activeReplacementKind}/${id}`, {
                method: "DELETE",
            });
        } catch (e) {
            console.error("Failed to delete replacement:", e);
            return;
        }
    }
    tr.remove();
    if (replacementsTbody.children.length === 0) {
        renderReplacementRows([]);
    }
}

function addEmptyReplacementRow() {
    // Clear placeholder row if present
    if (replacementsTbody.children.length === 1 && replacementsTbody.firstElementChild.cells.length === 1) {
        replacementsTbody.innerHTML = "";
    }
    const tr = buildReplacementRow({});
    replacementsTbody.appendChild(tr);
    tr.querySelector(".col-find input").focus();
}

function togglePhoneticKeyboard(targetInput, kbBtn) {
    if (!phoneticKeyboard.classList.contains("hidden") && lastFocusedReplaceInput === targetInput) {
        phoneticKeyboard.classList.add("hidden");
        kbBtn.classList.remove("active");
        return;
    }
    if (phoneticKeyboard.children.length === 0) {
        for (const ch of PHONETIC_KEYS) {
            const b = document.createElement("button");
            b.type = "button";
            b.textContent = ch;
            b.addEventListener("click", () => insertAtCursor(lastFocusedReplaceInput, ch));
            phoneticKeyboard.appendChild(b);
        }
    }
    document.querySelectorAll(".btn-keyboard.active").forEach((b) => b.classList.remove("active"));
    kbBtn.classList.add("active");
    lastFocusedReplaceInput = targetInput;
    phoneticKeyboard.classList.remove("hidden");
}

function insertAtCursor(input, text) {
    if (!input) return;
    const start = input.selectionStart ?? input.value.length;
    const end = input.selectionEnd ?? input.value.length;
    input.value = input.value.slice(0, start) + text + input.value.slice(end);
    const newPos = start + text.length;
    input.setSelectionRange(newPos, newPos);
    input.focus();
    input.dispatchEvent(new Event("input", { bubbles: true }));
}

document.getElementById("btn-pre-replace").addEventListener("click", () => openReplacementsModal("pre"));
document.getElementById("btn-post-replace").addEventListener("click", () => openReplacementsModal("post"));
document.getElementById("btn-close-replacements").addEventListener("click", closeReplacementsModal);
btnAddReplacement.addEventListener("click", addEmptyReplacementRow);
replacementsModal.addEventListener("click", (e) => {
    if (e.target === replacementsModal) closeReplacementsModal();
});

// ===================== Service Worker Registration =====================

if ("serviceWorker" in navigator) {
    navigator.serviceWorker
        .register("sw.js", { updateViaCache: "none" })
        .then((reg) => console.log("Service Worker registered:", reg.scope))
        .catch((err) => console.error("Service Worker registration failed:", err));
}

// ===================== Resume Listening =====================

const resumeBanner = document.getElementById("resume-banner");
const resumeDetail = document.getElementById("resume-detail");

document.getElementById("btn-dismiss-resume").addEventListener("click", () => {
    resumeBanner.classList.add("hidden");
});

document.getElementById("btn-resume-listening").addEventListener("click", async () => {
    if (!resumeState || !resumeState.novel_id) return;

    const novel = novels.find((n) => String(n.id) === String(resumeState.novel_id));
    if (!novel) return;

    resumeBanner.classList.add("hidden");
    await openNovel(novel);
    await resumePlaybackForNovel(novel.id);
});

async function resumePlaybackForNovel(novelId) {
    hideNovelResumeBanner();
    const pos = await loadPlaybackPosition(novelId);
    if (!pos || !pos.chapter_number) return;

    const chapter = chapters.find(
        (c) => c.chapter_number === pos.chapter_number && c.status === "audio_ready",
    );
    if (!chapter) return;

    currentChapter = chapter;
    playingNovel = currentNovel;
    playingChapters = chapters;
    const currentSpeed = pos.playback_speed || parseFloat(speedControl.value);
    audio.src = `${API_BASE}/novels/${playingNovel.id}/chapters/${chapter.chapter_number}/audio`;
    audio.load();
    audio.playbackRate = currentSpeed;
    speedControl.value = currentSpeed;
    showSpeed(currentSpeed);

    playerNovelTitle.textContent = playingNovel.title;
    playerChapterTitle.textContent = chapter.title_english
        ? chapter.title_english
        : chapter.title && chapter.title !== "Untitled"
            ? chapter.title
            : `Chapter ${chapter.chapter_number}`;
    playerBar.classList.remove("hidden");

    // Seek to saved position once metadata loads
    audio.addEventListener("loadedmetadata", function seekOnce() {
        audio.removeEventListener("loadedmetadata", seekOnce);
        if (pos.position_seconds && pos.position_seconds < audio.duration) {
            audio.currentTime = pos.position_seconds;
        }
    });

    updateMediaSession();
    renderChapterList();
    // Don't auto-play on resume — let the user press play
}

const novelResumeBanner = document.getElementById("novel-resume-banner");
const novelResumeDetail = document.getElementById("novel-resume-detail");

function hideNovelResumeBanner() {
    novelResumeBanner.classList.add("hidden");
}

async function showNovelResumeBanner(novel) {
    if (playingNovel && playingNovel.id === novel.id) return;
    const pos = await loadPlaybackPosition(novel.id);
    if (!pos || !currentNovel || currentNovel.id !== novel.id) return;
    if (playingNovel && playingNovel.id === novel.id) return;
    const chapter = chapters.find(
        (c) => c.chapter_number === pos.chapter_number && c.status === "audio_ready",
    );
    if (!chapter) return;
    const timeStr = pos.position_seconds ? ` at ${formatTime(pos.position_seconds)}` : "";
    novelResumeDetail.textContent = `Chapter ${chapter.chapter_number}${timeStr}`;
    novelResumeBanner.classList.remove("hidden");
}

document.getElementById("btn-dismiss-novel-resume").addEventListener("click", hideNovelResumeBanner);

document.getElementById("btn-novel-resume").addEventListener("click", async () => {
    if (!currentNovel) return;
    hideNovelResumeBanner();
    await resumePlaybackForNovel(currentNovel.id);
});

function showResumeBanner() {
    if (!resumeState || !resumeState.novel_id) return;
    if (!(resumeState.position_seconds > 0 || resumeState.chapter_number > 1)) return;

    const novel = novels.find((n) => String(n.id) === String(resumeState.novel_id));
    if (!novel) return;

    const timeStr = resumeState.position_seconds ? ` at ${formatTime(resumeState.position_seconds)}` : "";
    resumeDetail.textContent = `${novel.title} — Chapter ${resumeState.chapter_number}${timeStr}`;
    resumeBanner.classList.remove("hidden");
}

// ===================== Init =====================

const LEGACY_STORAGE_KEYS = [
    "novel_sort",
    "chapter_sort",
    "hide_read",
    "playback_speed",
    "listened_chapters",
    "playback_state",
    "last_novel_id",
];

function readLegacyJson(key) {
    try {
        return JSON.parse(localStorage.getItem(key));
    } catch {
        return null;
    }
}

function collectLegacyState() {
    const settings = {};
    for (const key of ["novel_sort", "chapter_sort"]) {
        const value = localStorage.getItem(key);
        if (value !== null) settings[key] = value;
    }
    const hideRead = localStorage.getItem("hide_read");
    if (hideRead !== null) settings.hide_read = hideRead === "true";
    const speed = parseFloat(localStorage.getItem("playback_speed"));
    if (Number.isFinite(speed)) settings.playback_speed = speed;

    const listened = {};
    const legacyListened = readLegacyJson("listened_chapters") || {};
    for (const [novelId, numbers] of Object.entries(legacyListened)) {
        if (Array.isArray(numbers)) listened[novelId] = numbers.filter(Number.isInteger);
    }

    const playback = {};
    const state = readLegacyJson("playback_state");
    if (
        state && state.novel_id
        && Number.isInteger(state.chapter_number)
        && Number.isFinite(state.position_seconds)
        && Number.isFinite(state.playback_speed)
    ) {
        playback[state.novel_id] = {
            chapter_number: state.chapter_number,
            position_seconds: state.position_seconds,
            playback_speed: state.playback_speed,
        };
    }

    return { settings, listened, playback };
}

async function migrateLegacyState() {
    if (!LEGACY_STORAGE_KEYS.some((key) => localStorage.getItem(key) !== null)) return;
    const res = await fetch(`${API_BASE}/me/migrate`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(collectLegacyState()),
    });
    if (!res.ok) throw new Error(`Migration failed: HTTP ${res.status}`);
    LEGACY_STORAGE_KEYS.forEach((key) => localStorage.removeItem(key));
}

function saveSetting(key, value) {
    fetch(`${API_BASE}/me/settings/${key}`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ value }),
    }).catch((e) => console.error(`Failed to save setting ${key}:`, e));
}

function applyUserState(me) {
    const settings = me.settings;
    if (settings.novel_sort) novelSortOrder = settings.novel_sort;
    if (settings.chapter_sort) chapterSortOrder = settings.chapter_sort;
    if (settings.novel_filter) novelFilter = settings.novel_filter;
    if (settings.novel_tags) {
        novelTagFilter = {
            include: Array.isArray(settings.novel_tags.include) ? settings.novel_tags.include : [],
            exclude: Array.isArray(settings.novel_tags.exclude) ? settings.novel_tags.exclude : [],
        };
    }
    if (settings.novel_sort_by) novelSortBy = settings.novel_sort_by;
    playedAt = Object.fromEntries(
        Object.entries(me.played).map(([novelId, time]) => [novelId, Date.parse(`${time.replace(" ", "T")}Z`)]),
    );
    progress = me.progress || {};
    hideReadChapters = settings.hide_read === true;
    listenedChapters = me.listened;
    resumeState = me.resume;
    applySavedSpeed(settings.playback_speed);
    document.getElementById("current-user-label").textContent = me.user_id === "local"
        ? "Using local profile (missing Tailscale Identity)"
        : `Signed in as ${me.user_id}`;
}

async function loadUserState() {
    try {
        await migrateLegacyState();
        const res = await apiGet(`${API_BASE}/me`);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        applyUserState(await res.json());
    } catch (e) {
        console.error("Failed to load user state:", e);
    }
}

async function init() {
    await loadUserState();
    updateSortButtonLabels();
    updateHideReadButton();
    await loadNovels();
    connectWebSocket();
    showResumeBanner();
}

init();
