using MediaBrowser.Model.Tasks;
using Microsoft.Extensions.Logging;

namespace Vanguarr.Jellyfin.Services;

/// <summary>
/// Scheduled task for the quiet handover. Off by default (HandoverEnabled); report-only until
/// HandoverReportOnly is switched off, so a first run on a live server changes nothing.
/// </summary>
public sealed class VanguarrHandoverTask : IScheduledTask
{
    private readonly VanguarrHandoverService _handover;
    private readonly ILogger<VanguarrHandoverTask> _logger;

    public VanguarrHandoverTask(
        VanguarrHandoverService handover,
        ILogger<VanguarrHandoverTask> logger)
    {
        _handover = handover;
        _logger = logger;
    }

    public string Name => "Vanguarr handover";

    public string Key => "Vanguarr.Jellyfin.Handover";

    public string Description =>
        "Moves every user's watch state from a Gelato (streamed) copy to the local copy, verifies it, and then removes the streamed copy. "
        + "Off by default; while HandoverReportOnly is on it only writes the handover report and changes nothing.";

    public string Category => "Vanguarr";

    public async Task ExecuteAsync(IProgress<double> progress, CancellationToken cancellationToken)
    {
        _logger.LogDebug("Vanguarr handover task started.");
        await _handover.RunAsync(cancellationToken).ConfigureAwait(false);
        progress.Report(100);
    }

    public IEnumerable<TaskTriggerInfo> GetDefaultTriggers()
    {
        var minutes = Math.Max(1, Plugin.Instance?.Configuration?.HandoverIntervalMinutes ?? 15);
        yield return new TaskTriggerInfo
        {
            Type = TaskTriggerInfoType.IntervalTrigger,
            IntervalTicks = TimeSpan.FromMinutes(minutes).Ticks,
        };
    }
}
