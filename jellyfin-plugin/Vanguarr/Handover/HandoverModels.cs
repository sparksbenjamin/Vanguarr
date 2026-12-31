namespace Vanguarr.Jellyfin.Handover;

/// <summary>
/// One user's watch state on a single Jellyfin item, copied out of <c>UserItemData</c> so a
/// handover can journal, compare and restore it.
/// </summary>
public sealed record HandoverUserState(
    bool Played,
    int PlayCount,
    long PlaybackPositionTicks,
    DateTime? LastPlayedDate,
    bool IsFavorite,
    bool? Likes,
    double? Rating,
    int? AudioStreamIndex,
    int? SubtitleStreamIndex)
{
    public static readonly HandoverUserState Blank = new(
        Played: false,
        PlayCount: 0,
        PlaybackPositionTicks: 0,
        LastPlayedDate: null,
        IsFavorite: false,
        Likes: null,
        Rating: null,
        AudioStreamIndex: null,
        SubtitleStreamIndex: null);

    public bool IsBlank =>
        !Played
        && PlayCount == 0
        && PlaybackPositionTicks == 0
        && !IsFavorite
        && LastPlayedDate is null
        && Likes is null
        && Rating is null
        && AudioStreamIndex is null
        && SubtitleStreamIndex is null;
}

/// <summary>
/// What a report or a journal entry says about one user for one title.
/// </summary>
public sealed class HandoverUserPlan
{
    public Guid UserId { get; set; }

    public string Username { get; set; } = string.Empty;

    public HandoverUserState Local { get; set; } = HandoverUserState.Blank;

    public HandoverUserState Remote { get; set; } = HandoverUserState.Blank;

    public HandoverUserState Merged { get; set; } = HandoverUserState.Blank;

    public bool LocalChanges => Merged != Local;
}

/// <summary>
/// One movie the handover looked at: a Gelato (Remote) item and its local twin, with the gates that
/// decide whether it may be handed over.
/// </summary>
public sealed class HandoverMovieReport
{
    public Guid RemoteItemId { get; set; }

    public string RemotePath { get; set; } = string.Empty;

    public string Title { get; set; } = string.Empty;

    public int? ProductionYear { get; set; }

    public Guid? LocalItemId { get; set; }

    public string? LocalPath { get; set; }

    public bool Ready { get; set; }

    public List<string> Blockers { get; set; } = [];

    public List<HandoverUserPlan> Users { get; set; } = [];

    public List<string> PlaylistsAndCollections { get; set; } = [];

    public string Status { get; set; } = HandoverStatus.Planned;

    public string Action { get; set; } = string.Empty;

    public string? Error { get; set; }
}

/// <summary>
/// A streamed movie that has no local copy yet: listed as a sample so an operator can see what the
/// handover is leaving alone (the count of all of them sits on the report).
/// </summary>
public sealed class HandoverUnmatchedMovie
{
    public Guid RemoteItemId { get; set; }

    public string RemotePath { get; set; } = string.Empty;

    public string Title { get; set; } = string.Empty;

    public int? ProductionYear { get; set; }

    public List<string> ProviderIds { get; set; } = [];
}

/// <summary>
/// Report-only view of one show twin (a Gelato series next to a local series). The show write path is
/// not built while Ben has not decided on Gelato's "Add missing seasons and episodes" option.
/// </summary>
public sealed class HandoverShowReport
{
    public Guid RemoteSeriesId { get; set; }

    public string Title { get; set; } = string.Empty;

    public Guid? LocalSeriesId { get; set; }

    public string Status { get; set; } = HandoverStatus.ReportOnly;

    public int RemoteEpisodes { get; set; }

    public int LocalEpisodes { get; set; }

    public int EpisodePairs { get; set; }

    public int EpisodePairsWithStreamedState { get; set; }

    public int LocalOnlyEpisodes { get; set; }

    public int StreamedOnlyEpisodes { get; set; }

    public string Note { get; set; } =
        "Show handover is report-only by Ben's decision: Gelato's 'Add missing seasons and episodes "
        + "to your own series' option stays off. A streamed show or episode is never removed and "
        + "nothing on a show is written.";
}

public static class HandoverStatus
{
    public const string Planned = "planned";
    public const string ReportOnly = "report_only";
    public const string Blocked = "blocked";
    public const string HandedOver = "handed_over";
    public const string RestoredAfterRemoval = "restored_after_removal";
    public const string Aborted = "aborted";
    public const string Failed = "failed";
}

/// <summary>
/// The whole report for one run, written next to the journal in the plugin data folder.
/// </summary>
public sealed class HandoverReport
{
    public string GeneratedAtUtc { get; set; } = string.Empty;

    public bool ReportOnly { get; set; } = true;

    public int SettlingMinutes { get; set; }

    public int StreamedMoviesWithoutLocalCopy { get; set; }

    public List<HandoverUnmatchedMovie> UnmatchedStreamedMoviesSample { get; set; } = [];

    public List<HandoverMovieReport> Movies { get; set; } = [];

    public List<HandoverShowReport> Shows { get; set; } = [];

    public string Summary { get; set; } = string.Empty;
}

/// <summary>
/// One journal entry: the snapshot taken before any write for one title, then the outcome. The snapshot
/// is what an undo (or the read-back restore) writes back.
/// </summary>
public sealed class HandoverJournalEntry
{
    public string StartedAtUtc { get; set; } = string.Empty;

    public string FinishedAtUtc { get; set; } = string.Empty;

    public Guid RemoteItemId { get; set; }

    public string RemotePath { get; set; } = string.Empty;

    public string Title { get; set; } = string.Empty;

    public Guid LocalItemId { get; set; }

    public string LocalPath { get; set; } = string.Empty;

    public List<HandoverJournalUser> Users { get; set; } = [];

    public string Outcome { get; set; } = "snapshot";
}

public sealed class HandoverJournalUser
{
    public Guid UserId { get; set; }

    public string Username { get; set; } = string.Empty;

    public HandoverUserState LocalBefore { get; set; } = HandoverUserState.Blank;

    public HandoverUserState RemoteBefore { get; set; } = HandoverUserState.Blank;

    public HandoverUserState Merged { get; set; } = HandoverUserState.Blank;

    public HandoverUserState LocalAfterCopy { get; set; } = HandoverUserState.Blank;

    public HandoverUserState LocalAfterRemoval { get; set; } = HandoverUserState.Blank;

    public bool Restored { get; set; }

    public bool RestoreVerified { get; set; }
}
