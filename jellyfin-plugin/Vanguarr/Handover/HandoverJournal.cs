using System.Text.Json;
using MediaBrowser.Common.Configuration;
using Microsoft.Extensions.Logging;

namespace Vanguarr.Jellyfin.Handover;

/// <summary>
/// The handover journal: a snapshot of every user's state on both items, written before any write, and
/// the outcome afterwards. Kept under the plugin data folder so a handover can be undone, and so the
/// read-back restore has a copy that does not depend on the server's memory.
/// </summary>
public sealed class HandoverJournal
{
    private const int MaxEntries = 100;

    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        WriteIndented = true,
    };

    private readonly string _filePath;
    private readonly ILogger<HandoverJournal> _logger;
    private readonly object _gate = new();

    public HandoverJournal(IApplicationPaths applicationPaths, ILogger<HandoverJournal> logger)
    {
        var directory = Path.Combine(applicationPaths.DataPath, "vanguarr");
        _filePath = Path.Combine(directory, "handover-journal.json");
        _logger = logger;
    }

    public string FilePath => _filePath;

    /// <summary>Adds or updates the entry for one title and writes the file immediately.</summary>
    public void Save(HandoverJournalEntry entry)
    {
        lock (_gate)
        {
            var entries = ReadEntries();
            var existing = entries.FindIndex(item => item.RemoteItemId == entry.RemoteItemId
                && string.Equals(item.StartedAtUtc, entry.StartedAtUtc, StringComparison.Ordinal));
            if (existing >= 0)
            {
                entries[existing] = entry;
            }
            else
            {
                entries.Add(entry);
            }

            if (entries.Count > MaxEntries)
            {
                entries.RemoveRange(0, entries.Count - MaxEntries);
            }

            WriteEntries(entries);
        }
    }

    private List<HandoverJournalEntry> ReadEntries()
    {
        try
        {
            if (!File.Exists(_filePath))
            {
                return [];
            }

            var json = File.ReadAllText(_filePath);
            return JsonSerializer.Deserialize<List<HandoverJournalEntry>>(json, SerializerOptions) ?? [];
        }
        catch (Exception ex)
        {
            // A journal that cannot be read must not let a handover proceed on stale data; the caller
            // asks for it to be readable before writing anything.
            _logger.LogWarning(ex, "Vanguarr handover could not read the journal at {Path}.", _filePath);
            throw;
        }
    }

    private void WriteEntries(List<HandoverJournalEntry> entries)
    {
        var directory = Path.GetDirectoryName(_filePath);
        if (!string.IsNullOrEmpty(directory))
        {
            Directory.CreateDirectory(directory);
        }

        var json = JsonSerializer.Serialize(entries, SerializerOptions);
        var temporaryPath = _filePath + ".tmp";
        File.WriteAllText(temporaryPath, json);
        File.Move(temporaryPath, _filePath, overwrite: true);
    }
}
