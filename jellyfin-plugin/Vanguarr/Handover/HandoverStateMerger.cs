using MediaBrowser.Model.Entities;

namespace Vanguarr.Jellyfin.Handover;

/// <summary>
/// Pure merge rules for a handover: never overwrite with less.
/// </summary>
public static class HandoverStateMerger
{
    /// <summary>
    /// Merges the streamed copy's state into the local copy's state.
    /// </summary>
    /// <param name="local">The state the local item already holds for the user.</param>
    /// <param name="remote">The state the streamed (Gelato) item holds for the user.</param>
    /// <param name="fittedAudioIndex">The streamed item's audio choice mapped onto the local file, if any.</param>
    /// <param name="fittedSubtitleIndex">The streamed item's subtitle choice mapped onto the local file, if any.</param>
    /// <remarks>
    /// Played if either side is played; the higher play count; the later last played date with the
    /// resume position that belongs to it (equal dates keep the further position); heart if either
    /// side has one; a rating if either side has one (the local value wins when both differ); an
    /// audio or subtitle choice only when the local item had none and the streamed choice still fits
    /// the local file's streams.
    /// </remarks>
    public static HandoverUserState Merge(
        HandoverUserState local,
        HandoverUserState remote,
        int? fittedAudioIndex,
        int? fittedSubtitleIndex)
    {
        var (lastPlayed, position) = PickTimeline(local, remote);

        return new HandoverUserState(
            Played: local.Played || remote.Played,
            PlayCount: Math.Max(local.PlayCount, remote.PlayCount),
            PlaybackPositionTicks: position,
            LastPlayedDate: lastPlayed,
            IsFavorite: local.IsFavorite || remote.IsFavorite,
            Likes: local.Likes ?? remote.Likes,
            Rating: local.Rating ?? remote.Rating,
            AudioStreamIndex: local.AudioStreamIndex ?? fittedAudioIndex,
            SubtitleStreamIndex: local.SubtitleStreamIndex ?? fittedSubtitleIndex);
    }

    private static (DateTime? LastPlayed, long Position) PickTimeline(HandoverUserState local, HandoverUserState remote)
    {
        var localPlayedAt = local.LastPlayedDate;
        var remotePlayedAt = remote.LastPlayedDate;

        if (remotePlayedAt is not null && (localPlayedAt is null || remotePlayedAt > localPlayedAt))
        {
            return (remotePlayedAt, remote.PlaybackPositionTicks);
        }

        if (localPlayedAt is not null && (remotePlayedAt is null || localPlayedAt > remotePlayedAt))
        {
            return (localPlayedAt, local.PlaybackPositionTicks);
        }

        // Equal dates, or neither has one: keep the further resume position.
        return (localPlayedAt ?? remotePlayedAt, Math.Max(local.PlaybackPositionTicks, remote.PlaybackPositionTicks));
    }

    /// <summary>
    /// Maps a stream index the user chose on the streamed item onto the local item's streams, by the
    /// stream's type, language and codec. Returns null when the choice has no match on the local file.
    /// </summary>
    public static int? MapStreamIndex(
        int? remoteIndex,
        IReadOnlyList<MediaStream> remoteStreams,
        IReadOnlyList<MediaStream> localStreams,
        MediaStreamType streamType)
    {
        if (remoteIndex is null)
        {
            return null;
        }

        var remoteStream = remoteStreams.FirstOrDefault(stream =>
            stream.Index == remoteIndex.Value && stream.Type == streamType);
        if (remoteStream is null)
        {
            return null;
        }

        var match = localStreams.FirstOrDefault(stream =>
            stream.Type == streamType
            && stream.Index >= 0
            && string.Equals(stream.Language ?? string.Empty, remoteStream.Language ?? string.Empty, StringComparison.OrdinalIgnoreCase)
            && string.Equals(stream.Codec ?? string.Empty, remoteStream.Codec ?? string.Empty, StringComparison.OrdinalIgnoreCase));

        return match?.Index;
    }
}
