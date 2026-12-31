import re
from pathlib import Path


PLUGIN_ROOT = Path(__file__).resolve().parents[1] / "jellyfin-plugin"
PLUGIN_SOURCE = PLUGIN_ROOT / "Vanguarr"
HANDOVER_SOURCE = PLUGIN_SOURCE / "Services" / "VanguarrHandoverService.cs"
HANDOVER_TASK = PLUGIN_SOURCE / "Services" / "VanguarrHandoverTask.cs"
HANDOVER_MODELS = PLUGIN_SOURCE / "Handover" / "HandoverModels.cs"
HANDOVER_MERGER = PLUGIN_SOURCE / "Handover" / "HandoverStateMerger.cs"
HANDOVER_JOURNAL = PLUGIN_SOURCE / "Handover" / "HandoverJournal.cs"
PLUGIN_CONFIGURATION = PLUGIN_SOURCE / "PluginConfiguration.cs"
CONFIG_PAGE = PLUGIN_SOURCE / "Configuration" / "configPage.html"
CSPROJ = PLUGIN_SOURCE / "Vanguarr.csproj"


def _method_body(source: str, signature: str) -> str:
    start = source.index(signature)
    brace = source.index("{", start)
    depth = 0
    for index in range(brace, len(source)):
        if source[index] == "{":
            depth += 1
        elif source[index] == "}":
            depth -= 1
            if depth == 0:
                return source[start : index + 1]
    raise AssertionError(f"{signature} body was not terminated")


def test_handover_settings_default_to_off_and_report_only() -> None:
    source = PLUGIN_CONFIGURATION.read_text(encoding="utf-8")

    assert "public bool HandoverEnabled { get; set; } = false;" in source
    assert "public bool HandoverReportOnly { get; set; } = true;" in source
    assert "public int HandoverSettlingMinutes { get; set; } = 30;" in source
    assert "public int HandoverIntervalMinutes { get; set; } = 15;" in source


def test_handover_task_does_nothing_while_it_is_off() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    run = _method_body(service, "public async Task<HandoverReport?> RunAsync(")

    off_check = run.index("if (!config.HandoverEnabled)")
    lock_and_run = run.index("RunLockedAsync(config, cancellationToken)")
    assert off_check < lock_and_run
    assert "nothing was read or changed" in run


def test_handover_config_page_exposes_the_four_settings() -> None:
    page = CONFIG_PAGE.read_text(encoding="utf-8")

    for field in (
        "HandoverEnabled",
        "HandoverReportOnly",
        "HandoverSettlingMinutes",
        "HandoverIntervalMinutes",
    ):
        assert f'id="{field}"' in page
        assert f"document.querySelector('#{field}')" in page
        assert f"config.{field}" in page

    # Report-only is on unless the saved configuration says otherwise.
    assert "config.HandoverReportOnly !== false" in page


def test_handover_journals_before_any_write_and_orders_the_removal_steps() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    handover = _method_body(service, "private async Task HandOverMovieAsync(")

    journal = handover.index("WriteJournalSnapshot(entry);")
    copy = handover.index("SaveUserState(user, local, plan.Merged, cancellationToken);")
    read_back = handover.index("if (!ReadBackBeforeRemoval(")
    reroute = handover.index("await RerouteLinksAsync(remote, local)")
    zero = handover.index("ZeroRemoteStateAsync(remote, users, cancellationToken);")
    remove = handover.index("RemoveRemoteAsync(remote);")
    after = handover.index("var (afterOk, restored) = ReadBackAfterRemoval(")

    assert journal < copy < read_back < reroute < zero < remove < after
    assert "aborted_read_back_mismatch" in handover
    assert "aborted_active_session" in handover


def test_handover_reads_back_before_removal_then_again_after() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    before = _method_body(service, "private bool ReadBackBeforeRemoval(")
    after = _method_body(service, "private (bool Verified, int Restored) ReadBackAfterRemoval(")

    for body in (before, after):
        assert "ReadUserState(user, local)" in body
        assert "SaveUserState(user, local, plan.Merged, cancellationToken)" in body
        assert "SetJournalUserState(entry, plan.UserId" in body

    # The after-removal read-back restores from the snapshot and records that it did.
    assert "restoredCount++" in after
    assert "SetJournalUserRestored(entry, plan.UserId" in after
    assert "_libraryManager.RegisterItem(local)" in after


def test_handover_removes_only_when_no_session_is_active() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    gates = _method_body(service, "private List<string> CollectGateBlockers(")
    sessions = _method_body(service, "private bool IsItemActive(")

    assert "IsItemActive(local) || IsItemActive(remote)" in gates
    assert "session.NowPlayingItem?.Id == item.Id" in sessions
    assert "session.FullNowPlayingItem?.Id == item.Id" in sessions
    # A session list that cannot be read must block, not allow.
    assert "return true;" in sessions


def test_handover_gates_on_settling_probe_and_file_state() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    gates = _method_body(service, "private List<string> CollectGateBlockers(")

    assert 'local file does not exist' in gates
    assert 'local file is empty' in gates
    assert "now - file.LastWriteTimeUtc < settling" in gates
    assert "now - local.DateCreated < settling" in gates
    assert "(local.RunTimeTicks ?? 0) <= 0" in gates
    assert "HasMediaStreams(local)" in gates


def test_handover_copy_writes_through_the_library_manager_item_instance() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    handover = _method_body(service, "private async Task HandOverMovieAsync(")
    resolve = _method_body(service, "private BaseItem ResolveCachedItem(")

    assert "local = ResolveCachedItem(local);" in handover
    assert "remote = ResolveCachedItem(remote);" in handover
    assert "_libraryManager.GetItemById(item.Id) ?? item" in resolve
    assert handover.index("_libraryManager.RegisterItem(local);") > handover.index(
        "SaveUserState(user, local, plan.Merged, cancellationToken);"
    )


def test_handover_merge_rules_never_overwrite_with_less() -> None:
    merger = HANDOVER_MERGER.read_text(encoding="utf-8")

    assert "Played: local.Played || remote.Played," in merger
    assert "PlayCount: Math.Max(local.PlayCount, remote.PlayCount)," in merger
    assert "IsFavorite: local.IsFavorite || remote.IsFavorite," in merger
    assert "Likes: local.Likes ?? remote.Likes," in merger
    assert "Rating: local.Rating ?? remote.Rating," in merger
    assert "AudioStreamIndex: local.AudioStreamIndex ?? fittedAudioIndex," in merger
    assert "SubtitleStreamIndex: local.SubtitleStreamIndex ?? fittedSubtitleIndex)" in merger
    assert "remotePlayedAt > localPlayedAt" in merger
    assert "localPlayedAt > remotePlayedAt" in merger
    assert "Math.Max(local.PlaybackPositionTicks, remote.PlaybackPositionTicks)" in merger
    assert "stream.Type == streamType" in merger
    assert "stream.Language" in merger and "stream.Codec" in merger


def test_handover_zeroes_the_streamed_rows_before_removal() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    zero = _method_body(service, "private void ZeroRemoteStateAsync(")
    remove = _method_body(service, "private void RemoveRemoteAsync(")

    assert "SaveUserState(user, remote, HandoverUserState.Blank, cancellationToken);" in zero
    assert "DeleteOptions { DeleteFileLocation = false }" in remove
    assert "notifyParentItem: true" in remove


def test_handover_reroutes_links_only_on_jellyfin_12_3() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    reroute = _method_body(service, "private async Task RerouteLinksAsync(")
    csproj = CSPROJ.read_text(encoding="utf-8")

    guarded, _, rest = reroute.partition("#else")
    assert "#if JELLYFIN_12_3" in guarded
    assert "_libraryManager.RerouteLinkedChildReferencesAsync(remote.Id, local.Id)" in guarded
    assert "RerouteLinkedChildReferencesAsync" not in rest
    assert "#endif" in rest

    net10 = csproj[csproj.index("'$(TargetFramework)' == 'net10.0'\">") :]
    assert "JELLYFIN_12_3" in net10.split("</PropertyGroup>")[0]
    net9 = csproj[csproj.index("'$(TargetFramework)' == 'net9.0'\">") :]
    assert "JELLYFIN_12_3" not in net9.split("</PropertyGroup>")[0]


def test_show_handover_is_report_only_and_never_writes_or_removes() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    shows = _method_body(service, "private List<HandoverShowReport> BuildShowReports(")
    episodes = _method_body(service, "private List<Episode> EpisodesOf(")
    models = HANDOVER_MODELS.read_text(encoding="utf-8")

    for body in (shows, episodes):
        assert "SaveUserData" not in body
        assert "DeleteItem" not in body
        assert "SaveItems" not in body
        assert "UpdateToRepository" not in body

    show_report = models[models.index("public sealed class HandoverShowReport") : models.index("public static class HandoverStatus")]
    assert "report-only by Ben's decision" in show_report
    assert "never removed" in show_report
    assert "Add missing seasons and episodes" in show_report


def test_handover_task_is_a_scheduled_task_for_the_task_manager() -> None:
    task = HANDOVER_TASK.read_text(encoding="utf-8")

    assert "public sealed class VanguarrHandoverTask : IScheduledTask" in task
    assert 'public string Key => "Vanguarr.Jellyfin.Handover";' in task
    assert 'public string Category => "Vanguarr";' in task
    assert "await _handover.RunAsync(cancellationToken)" in task
    assert "HandoverIntervalMinutes" in task
    assert "TaskTriggerInfoType.IntervalTrigger" in task


def test_handover_journal_writes_the_file_immediately_and_keeps_a_snapshot() -> None:
    journal = HANDOVER_JOURNAL.read_text(encoding="utf-8")

    assert 'Path.Combine(applicationPaths.DataPath, "vanguarr")' in journal
    assert '"handover-journal.json"' in journal
    assert "File.Move(temporaryPath, _filePath, overwrite: true)" in journal
    assert "MaxEntries" in journal
    # A journal that cannot be read must throw instead of letting a handover proceed on stale data.
    assert "throw;" in journal


def test_handover_counts_streamed_movies_without_a_local_copy() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    run = _method_body(service, "private async Task<HandoverReport> RunLockedAsync(")

    assert "report.StreamedMoviesWithoutLocalCopy++;" in run
    assert "report.UnmatchedStreamedMoviesSample.Count < UnmatchedSampleLimit" in run
    assert "UnmatchedSampleLimit = 25" in service


def test_handover_report_is_written_next_to_the_journal() -> None:
    service = HANDOVER_SOURCE.read_text(encoding="utf-8")
    write_report = _method_body(service, "private void WriteReportFile(")

    assert '"handover-report.json"' in service
    assert "File.Move(temporaryPath, ReportPath, overwrite: true)" in write_report
    run = _method_body(service, "private async Task<HandoverReport> RunLockedAsync(")
    assert "WriteReportFile(report);" in run
    assert "report.Shows = BuildShowReports(users);" in run
