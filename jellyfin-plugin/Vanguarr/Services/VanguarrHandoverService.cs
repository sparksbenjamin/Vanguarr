using System.Text.Json;
using BaseItemKind = Jellyfin.Data.Enums.BaseItemKind;
using Jellyfin.Database.Implementations.Entities;
using MediaBrowser.Common.Configuration;
using MediaBrowser.Controller.Entities;
using MediaBrowser.Controller.Entities.TV;
using MediaBrowser.Controller.Library;
using MediaBrowser.Controller.Session;
using MediaBrowser.Model.Dto;
using MediaBrowser.Model.Entities;
using Microsoft.Extensions.Logging;
using Vanguarr.Jellyfin.Handover;

namespace Vanguarr.Jellyfin.Services;

/// <summary>
/// The quiet handover: when a title exists as a Gelato (Remote) item and as a local file, move every
/// user's watch state to the local item, read it back, then remove the streamed item.
/// </summary>
/// <remarks>
/// Nothing is written unless HandoverEnabled is on and HandoverReportOnly is off. The journal snapshot
/// is written before the first state write, and the local item's state is read back both before and
/// after the removal, with the saved snapshot restored if anything changed. Show twins are reported
/// only: by Ben's decision Gelato's "Add missing seasons and episodes to your own series" option
/// stays off, so there is no show write path at all and no streamed show or episode is ever removed.
/// </remarks>
public sealed class VanguarrHandoverService
{
    private const string GelatoStreamRowTag = "gelato-stream";
    private const string GelatoPathPrefix = "gelato://";
    private const int UnmatchedSampleLimit = 25;

    private static readonly SemaphoreSlim RunLock = new(1, 1);

    private static readonly JsonSerializerOptions ReportSerializerOptions = new()
    {
        WriteIndented = true,
    };

    private readonly ILibraryManager _libraryManager;
    private readonly IUserDataManager _userDataManager;
    private readonly IUserManager _userManager;
    private readonly ISessionManager _sessionManager;
    private readonly IMediaSourceManager _mediaSourceManager;
    private readonly IApplicationPaths _applicationPaths;
    private readonly HandoverJournal _journal;
    private readonly ILogger<VanguarrHandoverService> _logger;

    public VanguarrHandoverService(
        ILibraryManager libraryManager,
        IUserDataManager userDataManager,
        IUserManager userManager,
        ISessionManager sessionManager,
        IMediaSourceManager mediaSourceManager,
        IApplicationPaths applicationPaths,
        HandoverJournal journal,
        ILogger<VanguarrHandoverService> logger)
    {
        _libraryManager = libraryManager;
        _userDataManager = userDataManager;
        _userManager = userManager;
        _sessionManager = sessionManager;
        _mediaSourceManager = mediaSourceManager;
        _applicationPaths = applicationPaths;
        _journal = journal;
        _logger = logger;
    }

    public string ReportPath => Path.Combine(_applicationPaths.DataPath, "vanguarr", "handover-report.json");

    public string JournalPath => _journal.FilePath;

    public async Task<HandoverReport?> RunAsync(CancellationToken cancellationToken)
    {
        var config = Plugin.Instance?.Configuration ?? new PluginConfiguration();
        if (!config.HandoverEnabled)
        {
            _logger.LogDebug("Vanguarr handover is off (HandoverEnabled is false); nothing was read or changed.");
            return null;
        }

        if (!await RunLock.WaitAsync(0, cancellationToken).ConfigureAwait(false))
        {
            _logger.LogInformation("Vanguarr handover is already running; this run was skipped.");
            return null;
        }

        try
        {
            return await RunLockedAsync(config, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            RunLock.Release();
        }
    }

    private async Task<HandoverReport> RunLockedAsync(PluginConfiguration config, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        var settlingMinutes = Math.Max(1, config.HandoverSettlingMinutes);
        var settling = TimeSpan.FromMinutes(settlingMinutes);
        var report = new HandoverReport
        {
            GeneratedAtUtc = now.ToString("O"),
            ReportOnly = config.HandoverReportOnly,
            SettlingMinutes = settlingMinutes,
        };

        var users = GetAllUsers();
        var movies = _libraryManager
            .GetItemList(new InternalItemsQuery
            {
                Recursive = true,
                IncludeItemTypes = [BaseItemKind.Movie],
            })
            .ToList();

        var localMovies = movies.Where(IsLocalMovie).ToList();
        var remoteMovies = movies
            .Where(IsRemoteMovie)
            .OrderBy(movie => movie.SortName, StringComparer.OrdinalIgnoreCase)
            .ThenBy(movie => movie.Id)
            .ToList();
        var localByProvider = BuildLocalIndex(localMovies);

        foreach (var remote in remoteMovies)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var local = FindLocalTwin(remote, localByProvider);
            if (local is null)
            {
                report.StreamedMoviesWithoutLocalCopy++;
                if (report.UnmatchedStreamedMoviesSample.Count < UnmatchedSampleLimit)
                {
                    report.UnmatchedStreamedMoviesSample.Add(new HandoverUnmatchedMovie
                    {
                        RemoteItemId = remote.Id,
                        RemotePath = remote.Path ?? string.Empty,
                        Title = remote.Name ?? string.Empty,
                        ProductionYear = remote.ProductionYear,
                        ProviderIds = ProviderKeys(remote).ToList(),
                    });
                }

                continue;
            }

            try
            {
                var movieReport = BuildMovieReport(remote, local, users, settling, now);
                report.Movies.Add(movieReport);

                if (!movieReport.Ready)
                {
                    movieReport.Status = HandoverStatus.Blocked;
                    movieReport.Action = "blocked";
                    continue;
                }

                if (config.HandoverReportOnly)
                {
                    movieReport.Status = HandoverStatus.ReportOnly;
                    movieReport.Action =
                        "would copy each user's state to the local item, reroute playlist and collection links, "
                        + "zero the streamed item's rows and remove the streamed item (report-only: nothing changed)";
                    continue;
                }

                await HandOverMovieAsync(remote, local, movieReport, users, settling, now, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // One title failing must not stop the rest of the run or lose the report.
                _logger.LogError(
                    ex,
                    "Vanguarr handover failed on {Title} ({RemoteId}); continuing with the next title.",
                    remote.Name,
                    remote.Id);
                var failed = report.Movies.FirstOrDefault(movie => movie.RemoteItemId == remote.Id);
                if (failed is null)
                {
                    failed = new HandoverMovieReport
                    {
                        RemoteItemId = remote.Id,
                        RemotePath = remote.Path ?? string.Empty,
                        Title = remote.Name ?? string.Empty,
                        ProductionYear = remote.ProductionYear,
                        LocalItemId = local.Id,
                        LocalPath = local.Path,
                    };
                    report.Movies.Add(failed);
                }

                failed.Status = HandoverStatus.Failed;
                failed.Error = ex.Message;
                failed.Action = "failed before any write completed";
            }
        }

        report.Shows = BuildShowReports(users);
        report.Summary = BuildSummary(report);
        WriteReportFile(report);
        LogReport(report);
        return report;
    }

    private List<User> GetAllUsers()
    {
#if JELLYFIN_12_3
        return _userManager.GetUsers().ToList();
#else
        return _userManager.Users.ToList();
#endif
    }

    // ---------------------------------------------------------------------
    // Discovery
    // ---------------------------------------------------------------------

    private static bool HasTag(BaseItem item, string tag)
    {
        return item.Tags is not null && item.Tags.Contains(tag, StringComparer.OrdinalIgnoreCase);
    }

    private static bool IsRemoteMovie(BaseItem item)
    {
        if (item.IsVirtualItem || item.ChannelId != Guid.Empty || item.SourceType == SourceType.Channel)
        {
            return false;
        }

        if (HasTag(item, GelatoStreamRowTag))
        {
            return false;
        }

        return item.LocationType == LocationType.Remote
            || (item.Path?.StartsWith(GelatoPathPrefix, StringComparison.OrdinalIgnoreCase) ?? false);
    }

    private static bool IsLocalMovie(BaseItem item)
    {
        return item.LocationType == LocationType.FileSystem
            && !item.IsVirtualItem
            && item.ChannelId == Guid.Empty
            && item.SourceType != SourceType.Channel
            && !string.IsNullOrWhiteSpace(item.Path)
            && !item.Path.StartsWith(GelatoPathPrefix, StringComparison.OrdinalIgnoreCase);
    }

    private static bool IsRemoteSeries(BaseItem item)
    {
        if (item.IsVirtualItem || item.ChannelId != Guid.Empty || item.SourceType == SourceType.Channel)
        {
            return false;
        }

        return item.LocationType == LocationType.Remote
            || (item.Path?.StartsWith(GelatoPathPrefix, StringComparison.OrdinalIgnoreCase) ?? false);
    }

    private static Dictionary<string, BaseItem> BuildLocalIndex(IEnumerable<BaseItem> localItems)
    {
        var index = new Dictionary<string, BaseItem>(StringComparer.OrdinalIgnoreCase);
        foreach (var item in localItems.OrderBy(entry => entry.Id))
        {
            foreach (var key in ProviderKeys(item))
            {
                index.TryAdd(key, item);
            }
        }

        return index;
    }

    private static BaseItem? FindLocalTwin(BaseItem remote, Dictionary<string, BaseItem> localByProvider)
    {
        foreach (var key in ProviderKeys(remote))
        {
            if (localByProvider.TryGetValue(key, out var twin) && twin.Id != remote.Id)
            {
                return twin;
            }
        }

        return null;
    }

    private static IEnumerable<string> ProviderKeys(BaseItem item)
    {
        var providers = item.ProviderIds;
        if (providers is null || providers.Count == 0)
        {
            yield break;
        }

        foreach (var name in new[] { "Tmdb", "Imdb", "Tvdb" })
        {
            foreach (var pair in providers)
            {
                if (string.Equals(pair.Key, name, StringComparison.OrdinalIgnoreCase)
                    && !string.IsNullOrWhiteSpace(pair.Value))
                {
                    yield return $"{name}:{pair.Value.Trim()}";
                    break;
                }
            }
        }
    }

    // ---------------------------------------------------------------------
    // Report and gates
    // ---------------------------------------------------------------------

    private HandoverMovieReport BuildMovieReport(
        BaseItem remote,
        BaseItem local,
        List<User> users,
        TimeSpan settling,
        DateTime now)
    {
        var report = new HandoverMovieReport
        {
            RemoteItemId = remote.Id,
            RemotePath = remote.Path ?? string.Empty,
            Title = remote.Name ?? string.Empty,
            ProductionYear = remote.ProductionYear,
            LocalItemId = local.Id,
            LocalPath = local.Path,
            Blockers = CollectGateBlockers(remote, local, settling, now),
        };
        report.Ready = report.Blockers.Count == 0;
        report.PlaylistsAndCollections.AddRange(FindLinkedParents(remote.Id));

        foreach (var user in users)
        {
            var localState = ReadUserState(user, local);
            var remoteState = ReadUserState(user, remote);
            var (audioIndex, subtitleIndex) = FitStreamChoices(local, remote, user, localState, remoteState);
            report.Users.Add(new HandoverUserPlan
            {
                UserId = user.Id,
                Username = user.Username,
                Local = localState,
                Remote = remoteState,
                Merged = HandoverStateMerger.Merge(localState, remoteState, audioIndex, subtitleIndex),
            });
        }

        return report;
    }

    private List<string> CollectGateBlockers(BaseItem remote, BaseItem local, TimeSpan settling, DateTime now)
    {
        var blockers = new List<string>();

        if (IsItemActive(local) || IsItemActive(remote))
        {
            blockers.Add("a session is playing or holding this title, or sessions could not be read");
        }

        if (string.IsNullOrWhiteSpace(local.Path))
        {
            blockers.Add("the local item has no file path");
            return blockers;
        }

        FileInfo file;
        try
        {
            file = new FileInfo(local.Path);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Vanguarr handover could not read the local file path {Path}.", local.Path);
            blockers.Add("the local file path could not be read");
            return blockers;
        }

        if (!file.Exists)
        {
            blockers.Add("the local file does not exist");
            return blockers;
        }

        if (file.Length == 0)
        {
            blockers.Add("the local file is empty");
        }

        if (now - file.LastWriteTimeUtc < settling)
        {
            blockers.Add($"the local file changed less than {settling.TotalMinutes:0} minutes ago");
        }

        if (local.DateCreated != default && now - local.DateCreated < settling)
        {
            blockers.Add($"the local item was added less than {settling.TotalMinutes:0} minutes ago");
        }

        if ((local.RunTimeTicks ?? 0) <= 0)
        {
            blockers.Add("the local item has no runtime yet (not probed)");
        }

        if (!HasMediaStreams(local))
        {
            blockers.Add("the local item has no media streams yet (not probed)");
        }

        return blockers;
    }

    private bool IsItemActive(BaseItem item)
    {
        try
        {
            foreach (var session in _sessionManager.Sessions)
            {
                if (session is null)
                {
                    continue;
                }

                if (session.NowPlayingItem?.Id == item.Id || session.FullNowPlayingItem?.Id == item.Id)
                {
                    return true;
                }
            }

            return false;
        }
        catch (Exception ex)
        {
            // Without a session list the handover cannot prove the item is idle, so it blocks.
            _logger.LogWarning(
                ex,
                "Vanguarr handover could not read the sessions; treating {ItemId} as in use.",
                item.Id);
            return true;
        }
    }

    private bool HasMediaStreams(BaseItem item)
    {
        try
        {
            var sources = _mediaSourceManager.GetStaticMediaSources(item, false, null);
            return sources.Any(source => source.MediaStreams is { Count: > 0 });
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Vanguarr handover could not read media streams of {ItemId}.", item.Id);
            return false;
        }
    }

    private List<string> FindLinkedParents(Guid remoteId)
    {
        var names = new List<string>();
        try
        {
            var containers = _libraryManager.GetItemList(new InternalItemsQuery
            {
                Recursive = true,
                IncludeItemTypes = [BaseItemKind.Playlist, BaseItemKind.BoxSet],
            });

            foreach (var container in containers.OfType<Folder>())
            {
                if (container.LinkedChildren?.Any(link => link.ItemId == remoteId) == true)
                {
                    names.Add($"{container.GetBaseItemKind()}: {container.Name}");
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Vanguarr handover could not list playlists and collections.");
        }

        return names;
    }

    // ---------------------------------------------------------------------
    // User state helpers
    // ---------------------------------------------------------------------

    private HandoverUserState ReadUserState(User user, BaseItem item)
    {
        var data = _userDataManager.GetUserData(user, item);
        return data is null ? HandoverUserState.Blank : ToState(data);
    }

    private static HandoverUserState ToState(UserItemData data)
    {
        return new HandoverUserState(
            data.Played,
            data.PlayCount,
            data.PlaybackPositionTicks,
            data.LastPlayedDate,
            data.IsFavorite,
            data.Likes,
            data.Rating,
            data.AudioStreamIndex,
            data.SubtitleStreamIndex);
    }

    private void SaveUserState(User user, BaseItem item, HandoverUserState state, CancellationToken cancellationToken)
    {
        var keys = item.GetUserDataKeys();
        var data = new UserItemData
        {
            Key = keys.Count > 0 ? keys[0] : item.Id.ToString(),
            Played = state.Played,
            PlayCount = state.PlayCount,
            PlaybackPositionTicks = state.PlaybackPositionTicks,
            LastPlayedDate = state.LastPlayedDate,
            IsFavorite = state.IsFavorite,
            Rating = state.Rating,
            AudioStreamIndex = state.AudioStreamIndex,
            SubtitleStreamIndex = state.SubtitleStreamIndex,
        };

        // Likes is derived from Rating; only set it when a saved state somehow carries one alone.
        if (state.Likes is not null && state.Rating is null)
        {
            data.Likes = state.Likes;
        }

        _userDataManager.SaveUserData(user, item, data, UserDataSaveReason.UpdateUserData, cancellationToken);
    }

    private (int? Audio, int? Subtitle) FitStreamChoices(
        BaseItem local,
        BaseItem remote,
        User user,
        HandoverUserState localState,
        HandoverUserState remoteState)
    {
        var audioIndex = localState.AudioStreamIndex;
        var subtitleIndex = localState.SubtitleStreamIndex;
        if (audioIndex is not null && subtitleIndex is not null)
        {
            return (audioIndex, subtitleIndex);
        }

        if (remoteState.AudioStreamIndex is null && remoteState.SubtitleStreamIndex is null)
        {
            // Nothing chosen on the streamed side to carry over; avoid asking the streamed item for streams.
            return (audioIndex, subtitleIndex);
        }

        var localStreams = GetMediaStreams(local, user);
        if (localStreams.Count == 0)
        {
            return (audioIndex, subtitleIndex);
        }

        var remoteStreams = GetMediaStreams(remote, user);
        audioIndex ??= HandoverStateMerger.MapStreamIndex(
            remoteState.AudioStreamIndex,
            remoteStreams,
            localStreams,
            MediaStreamType.Audio);
        subtitleIndex ??= HandoverStateMerger.MapStreamIndex(
            remoteState.SubtitleStreamIndex,
            remoteStreams,
            localStreams,
            MediaStreamType.Subtitle);
        return (audioIndex, subtitleIndex);
    }

    private IReadOnlyList<MediaStream> GetMediaStreams(BaseItem item, User user)
    {
        try
        {
            var sources = _mediaSourceManager.GetStaticMediaSources(item, false, user);
            return sources.Count > 0 && sources[0].MediaStreams is { } streams ? streams : [];
        }
        catch (Exception ex)
        {
            _logger.LogDebug(
                ex,
                "Vanguarr handover could not read media streams of {ItemId} for user={UserName}.",
                item.Id,
                user.Username);
            return [];
        }
    }

    // ---------------------------------------------------------------------
    // Movie handover: journal, copy, read back, reroute, zero, remove, read back
    // ---------------------------------------------------------------------

    private async Task HandOverMovieAsync(
        BaseItem remote,
        BaseItem local,
        HandoverMovieReport report,
        List<User> users,
        TimeSpan settling,
        DateTime now,
        CancellationToken cancellationToken)
    {
        var usersById = users.ToDictionary(user => user.Id);

        // Work on the library manager's own item instances: UserDataManager rehydrates UserData on the
        // instance it is handed, and the single-item API path reads that instance from the library
        // cache. Writing to a list-only copy would leave the cached item showing the old state.
        local = ResolveCachedItem(local);
        remote = ResolveCachedItem(remote);

        var entry = new HandoverJournalEntry
        {
            StartedAtUtc = DateTime.UtcNow.ToString("O"),
            RemoteItemId = remote.Id,
            RemotePath = remote.Path ?? string.Empty,
            Title = remote.Name ?? string.Empty,
            LocalItemId = local.Id,
            LocalPath = local.Path ?? string.Empty,
            Users = report.Users
                .Select(plan => new HandoverJournalUser
                {
                    UserId = plan.UserId,
                    Username = plan.Username,
                    LocalBefore = plan.Local,
                    RemoteBefore = plan.Remote,
                    Merged = plan.Merged,
                })
                .ToList(),
            Outcome = "snapshot",
        };

        // 1. The snapshot is on disk before the first state write.
        WriteJournalSnapshot(entry);

        // 2. Copy the merged state onto the local item for every user that gains something.
        try
        {
            foreach (var plan in report.Users)
            {
                if (plan.Merged == plan.Local || !usersById.TryGetValue(plan.UserId, out var user))
                {
                    continue;
                }

                SaveUserState(user, local, plan.Merged, cancellationToken);
            }
        }
        catch (Exception ex)
        {
            entry.FinishedAtUtc = DateTime.UtcNow.ToString("O");
            entry.Outcome = "copy_failed";
            _journal.Save(entry);
            report.Status = HandoverStatus.Failed;
            report.Error = ex.Message;
            report.Action = "failed while copying state to the local item; nothing was removed";
            _logger.LogError(ex, "Vanguarr handover could not copy state for {Title} ({RemoteId}).", report.Title, remote.Id);
            return;
        }

        // Put the instance that now carries the merged state into the library cache so single-item
        // reads (and anything else holding the cached item) see it immediately.
        _libraryManager.RegisterItem(local);

        // 3. Read back before removal; a mismatch is retried once from the snapshot, then aborts.
        if (!ReadBackBeforeRemoval(local, report, usersById, entry, cancellationToken))
        {
            entry.FinishedAtUtc = DateTime.UtcNow.ToString("O");
            entry.Outcome = "aborted_read_back_mismatch";
            _journal.Save(entry);
            report.Status = HandoverStatus.Aborted;
            report.Error = "the local item did not read back as the merged state; nothing was removed";
            report.Action = "aborted";
            _logger.LogWarning(
                "Vanguarr handover aborted {Title}: the local item did not read back as merged; nothing was removed.",
                report.Title);
            return;
        }

        // The item may have started playing while the state was being copied: check again.
        if (IsItemActive(local) || IsItemActive(remote))
        {
            entry.FinishedAtUtc = DateTime.UtcNow.ToString("O");
            entry.Outcome = "aborted_active_session";
            _journal.Save(entry);
            report.Status = HandoverStatus.Aborted;
            report.Error = "a session started on the title during the handover; nothing was removed, state was copied";
            report.Action = "aborted (retry later)";
            _logger.LogInformation(
                "Vanguarr handover paused {Title}: a session became active; the state was copied and nothing was removed.",
                report.Title);
            return;
        }

        // 4. Playlist and collection entries move to the local item before the streamed one goes.
        await RerouteLinksAsync(remote, local).ConfigureAwait(false);

        // 5. Zero the streamed item's own rows so nothing valuable parks on the placeholder.
        ZeroRemoteStateAsync(remote, users, cancellationToken);

        // 6. Remove the streamed item (never its file: it has none).
        try
        {
            RemoveRemoteAsync(remote);
        }
        catch (Exception ex)
        {
            entry.FinishedAtUtc = DateTime.UtcNow.ToString("O");
            entry.Outcome = "delete_failed";
            _journal.Save(entry);
            report.Status = HandoverStatus.Failed;
            report.Error = ex.Message;
            report.Action = "failed to remove the streamed item; the local state was copied";
            _logger.LogError(ex, "Vanguarr handover could not remove the streamed item {Title} ({ItemId}).", report.Title, remote.Id);
            return;
        }

        // 7. Read back after removal; anything that changed is restored from the saved snapshot.
        var (afterOk, restored) = ReadBackAfterRemoval(local, report, usersById, entry, cancellationToken);

        entry.FinishedAtUtc = DateTime.UtcNow.ToString("O");
        entry.Outcome = restored > 0
            ? "restored_after_removal"
            : afterOk ? "verified_and_removed" : "restore_failed_after_removal";
        _journal.Save(entry);

        report.Status = restored > 0
            ? HandoverStatus.RestoredAfterRemoval
            : afterOk ? HandoverStatus.HandedOver : HandoverStatus.Failed;
        report.Error = afterOk ? null : "the local item did not read back as the snapshot after removal";
        report.Action = afterOk
            ? (restored > 0
                ? "handed over; local state changed after removal and was restored from the snapshot"
                : "handed over; local state verified before and after removal")
            : "handed over but the local state could not be verified after removal";
        _logger.LogInformation(
            "Vanguarr handover {Outcome} {Title}: remote={RemoteId} local={LocalId} restored={Restored} settling={SettlingMinutes}m.",
            entry.Outcome,
            report.Title,
            remote.Id,
            local.Id,
            restored,
            settling.TotalMinutes);
    }

    private BaseItem ResolveCachedItem(BaseItem item)
    {
        return _libraryManager.GetItemById(item.Id) ?? item;
    }

    private void WriteJournalSnapshot(HandoverJournalEntry entry)
    {
        // Throws when the journal cannot be written or read; the caller has written nothing yet.
        _journal.Save(entry);
    }

    private void ZeroRemoteStateAsync(BaseItem remote, List<User> users, CancellationToken cancellationToken)
    {
        foreach (var user in users)
        {
            var state = ReadUserState(user, remote);
            if (state.IsBlank)
            {
                continue;
            }

            SaveUserState(user, remote, HandoverUserState.Blank, cancellationToken);
        }
    }

    private async Task RerouteLinksAsync(BaseItem remote, BaseItem local)
    {
#if JELLYFIN_12_3
        await _libraryManager.RerouteLinkedChildReferencesAsync(remote.Id, local.Id).ConfigureAwait(false);
        _logger.LogInformation(
            "Vanguarr handover rerouted playlist and collection links from {RemoteId} to {LocalId}.",
            remote.Id,
            local.Id);
#else
        _logger.LogWarning(
            "Vanguarr handover left playlist and collection links alone on this Jellyfin version (no linked-children reroute API); remote={RemoteId} local={LocalId}.",
            remote.Id,
            local.Id);
        await Task.CompletedTask.ConfigureAwait(false);
#endif
    }

    private void RemoveRemoteAsync(BaseItem remote)
    {
        _libraryManager.DeleteItem(remote, new DeleteOptions { DeleteFileLocation = false }, notifyParentItem: true);
    }

    private bool ReadBackBeforeRemoval(
        BaseItem local,
        HandoverMovieReport report,
        Dictionary<Guid, User> usersById,
        HandoverJournalEntry entry,
        CancellationToken cancellationToken)
    {
        var allVerified = true;
        foreach (var plan in report.Users)
        {
            if (!usersById.TryGetValue(plan.UserId, out var user))
            {
                allVerified = false;
                continue;
            }

            var actual = ReadUserState(user, local);
            if (actual != plan.Merged)
            {
                // One restore from the snapshot, then check again.
                SaveUserState(user, local, plan.Merged, cancellationToken);
                actual = ReadUserState(user, local);
            }

            SetJournalUserState(entry, plan.UserId, after: actual, afterRemoval: false);
            if (actual != plan.Merged)
            {
                allVerified = false;
                _logger.LogWarning(
                    "Vanguarr handover read-back mismatch after copy: title={Title} user={UserName} expected={Expected} actual={Actual}.",
                    report.Title,
                    plan.Username,
                    plan.Merged,
                    actual);
            }
        }

        return allVerified;
    }

    private (bool Verified, int Restored) ReadBackAfterRemoval(
        BaseItem local,
        HandoverMovieReport report,
        Dictionary<Guid, User> usersById,
        HandoverJournalEntry entry,
        CancellationToken cancellationToken)
    {
        var allVerified = true;
        var restoredCount = 0;
        foreach (var plan in report.Users)
        {
            if (!usersById.TryGetValue(plan.UserId, out var user))
            {
                allVerified = false;
                continue;
            }

            var actual = ReadUserState(user, local);
            if (actual != plan.Merged)
            {
                // The local state changed across the removal: put the saved snapshot back and verify.
                restoredCount++;
                SaveUserState(user, local, plan.Merged, cancellationToken);
                actual = ReadUserState(user, local);
                SetJournalUserRestored(entry, plan.UserId, verified: actual == plan.Merged);
                if (actual != plan.Merged)
                {
                    allVerified = false;
                    _logger.LogError(
                        "Vanguarr handover could not restore local state after removal: title={Title} user={UserName} expected={Expected} actual={Actual}.",
                        report.Title,
                        plan.Username,
                        plan.Merged,
                        actual);
                }
                else
                {
                    _logger.LogWarning(
                        "Vanguarr handover restored local state from the snapshot after removal: title={Title} user={UserName}.",
                        report.Title,
                        plan.Username);
                }
            }

            SetJournalUserState(entry, plan.UserId, after: actual, afterRemoval: true);
        }

        if (restoredCount > 0)
        {
            _libraryManager.RegisterItem(local);
        }

        return (allVerified, restoredCount);
    }

    private static void SetJournalUserState(HandoverJournalEntry entry, Guid userId, HandoverUserState after, bool afterRemoval)
    {
        var user = entry.Users.FirstOrDefault(item => item.UserId == userId);
        if (user is null)
        {
            return;
        }

        if (afterRemoval)
        {
            user.LocalAfterRemoval = after;
        }
        else
        {
            user.LocalAfterCopy = after;
        }
    }

    private static void SetJournalUserRestored(HandoverJournalEntry entry, Guid userId, bool verified)
    {
        var user = entry.Users.FirstOrDefault(item => item.UserId == userId);
        if (user is null)
        {
            return;
        }

        user.Restored = true;
        user.RestoreVerified = verified;
    }

    // ---------------------------------------------------------------------
    // Shows: report only
    // ---------------------------------------------------------------------

    private List<HandoverShowReport> BuildShowReports(List<User> users)
    {
        var shows = new List<HandoverShowReport>();
        var series = _libraryManager
            .GetItemList(new InternalItemsQuery
            {
                Recursive = true,
                IncludeItemTypes = [BaseItemKind.Series],
            })
            .OfType<Series>()
            .ToList();
        var remoteSeries = series.Where(IsRemoteSeries).ToList();
        if (remoteSeries.Count == 0)
        {
            return shows;
        }

        var localSeries = series
            .Where(item => item.LocationType == LocationType.FileSystem && !item.IsVirtualItem && item.ChannelId == Guid.Empty)
            .Cast<BaseItem>()
            .ToList();
        var localByProvider = BuildLocalIndex(localSeries);

        foreach (var remote in remoteSeries)
        {
            if (FindLocalTwin(remote, localByProvider) is not Series local)
            {
                continue;
            }

            var remoteEpisodes = EpisodesOf(remote);
            var localEpisodes = EpisodesOf(local);
            var localSlots = localEpisodes
                .Select(episode => (episode.ParentIndexNumber, episode.IndexNumber))
                .ToHashSet();

            var pairs = 0;
            var pairsWithState = 0;
            var streamedOnly = 0;
            foreach (var episode in remoteEpisodes)
            {
                if (localSlots.Contains((episode.ParentIndexNumber, episode.IndexNumber)))
                {
                    pairs++;
                    if (users.Any(user => !ReadUserState(user, episode).IsBlank))
                    {
                        pairsWithState++;
                    }
                }
                else
                {
                    streamedOnly++;
                }
            }

            var localOnly = localEpisodes.Count(episode => !remoteEpisodes.Any(other =>
                other.ParentIndexNumber == episode.ParentIndexNumber && other.IndexNumber == episode.IndexNumber));

            shows.Add(new HandoverShowReport
            {
                RemoteSeriesId = remote.Id,
                Title = remote.Name ?? string.Empty,
                LocalSeriesId = local.Id,
                RemoteEpisodes = remoteEpisodes.Count,
                LocalEpisodes = localEpisodes.Count,
                EpisodePairs = pairs,
                EpisodePairsWithStreamedState = pairsWithState,
                LocalOnlyEpisodes = localOnly,
                StreamedOnlyEpisodes = streamedOnly,
            });
        }

        return shows;
    }

    private List<Episode> EpisodesOf(Series series)
    {
        return _libraryManager
            .GetItemList(new InternalItemsQuery
            {
                AncestorIds = [series.Id],
                IncludeItemTypes = [BaseItemKind.Episode],
                Recursive = true,
            })
            .OfType<Episode>()
            .ToList();
    }

    // ---------------------------------------------------------------------
    // Report output
    // ---------------------------------------------------------------------

    private static string BuildSummary(HandoverReport report)
    {
        var ready = report.Movies.Count(movie => movie.Ready);
        var handedOver = report.Movies.Count(movie =>
            movie.Status is HandoverStatus.HandedOver or HandoverStatus.RestoredAfterRemoval);
        var blocked = report.Movies.Count(movie => movie.Status == HandoverStatus.Blocked);
        var failed = report.Movies.Count(movie => movie.Status is HandoverStatus.Failed or HandoverStatus.Aborted);

        return (report.ReportOnly ? "report-only" : "write")
            + $" run: {report.Movies.Count} streamed movie(s) with a local copy ({ready} ready, {blocked} blocked, "
            + $"{handedOver} handed over, {failed} failed or aborted), "
            + $"{report.StreamedMoviesWithoutLocalCopy} streamed movie(s) with no local copy left alone, "
            + $"{report.Shows.Count} show twin(s) reported only.";
    }

    private void WriteReportFile(HandoverReport report)
    {
        try
        {
            var directory = Path.GetDirectoryName(ReportPath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            var json = JsonSerializer.Serialize(report, ReportSerializerOptions);
            var temporaryPath = ReportPath + ".tmp";
            File.WriteAllText(temporaryPath, json);
            File.Move(temporaryPath, ReportPath, overwrite: true);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Vanguarr handover could not write the report to {Path}.", ReportPath);
        }
    }

    private void LogReport(HandoverReport report)
    {
        _logger.LogInformation("Vanguarr handover finished: {Summary} Report: {ReportPath}", report.Summary, ReportPath);
        foreach (var movie in report.Movies)
        {
            var changes = movie.Users.Count(user => user.LocalChanges);
            _logger.LogInformation(
                "Vanguarr handover [{Status}] {Title}: remote={RemoteId} local={LocalId} users={Users} stateChanges={Changes} blockers=[{Blockers}] links=[{Links}] {Action}",
                movie.Status,
                movie.Title,
                movie.RemoteItemId,
                movie.LocalItemId,
                movie.Users.Count,
                changes,
                string.Join("; ", movie.Blockers),
                string.Join("; ", movie.PlaylistsAndCollections),
                movie.Action);
        }

        foreach (var show in report.Shows)
        {
            _logger.LogInformation(
                "Vanguarr handover show twin (report only) {Title}: remoteSeries={RemoteId} localSeries={LocalId} remoteEpisodes={RemoteEpisodes} localEpisodes={LocalEpisodes} pairs={Pairs} pairsWithStreamedState={PairsWithState} streamedOnly={StreamedOnly} localOnly={LocalOnly}",
                show.Title,
                show.RemoteSeriesId,
                show.LocalSeriesId,
                show.RemoteEpisodes,
                show.LocalEpisodes,
                show.EpisodePairs,
                show.EpisodePairsWithStreamedState,
                show.StreamedOnlyEpisodes,
                show.LocalOnlyEpisodes);
        }
    }
}
