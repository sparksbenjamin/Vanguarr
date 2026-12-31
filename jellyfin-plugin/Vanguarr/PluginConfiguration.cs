using MediaBrowser.Model.Plugins;

namespace Vanguarr.Jellyfin;

public class PluginConfiguration : BasePluginConfiguration
{
    public string VanguarrBaseUrl { get; set; } = "http://vanguarr:8000";

    public string SuggestionsApiKey { get; set; } = string.Empty;

    public int SyncIntervalMinutes { get; set; } = 15;

    public int SuggestionLimit { get; set; } = 20;

    public string SuggestedMoviesName { get; set; } = "Suggested Movies";

    public string SuggestedShowsName { get; set; } = "Suggested Shows";

    /// <summary>
    /// Runs the quiet handover: moves every user's watch state from a Gelato (Remote) copy to the local
    /// copy and removes the streamed copy. Off by default; the task does nothing at all while this is off.
    /// </summary>
    public bool HandoverEnabled { get; set; } = false;

    /// <summary>
    /// Report-only mode. On by default: the handover task lists what it would do and changes nothing.
    /// Switch this off only after reading a report on the live server.
    /// </summary>
    public bool HandoverReportOnly { get; set; } = true;

    /// <summary>
    /// How long a local item and its file must have been quiet before a handover touches it.
    /// </summary>
    public int HandoverSettlingMinutes { get; set; } = 30;

    /// <summary>
    /// Default interval for the handover task when Jellyfin first registers it.
    /// </summary>
    public int HandoverIntervalMinutes { get; set; } = 15;
}
