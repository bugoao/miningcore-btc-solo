using System.Diagnostics;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using MiningcoreBtcSolo.Rpc;
using MiningcoreBtcSolo.Template;
using MiningcoreBtcSolo.Util;

namespace MiningcoreBtcSolo.P2p;

public sealed class P2pFastPeerManager
{
    private const int MaxPeers = 128;
    private const int MaxAutoPeers = 128;
    private const int MaxAutoHistoryRecords = 4096;
    private const int ProbeAttempts = 5;
    private static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan AutoDiscoveryInterval = TimeSpan.FromMinutes(5);
    internal static readonly TimeSpan PeerConnectionRetryLimit = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan PeerMaintenanceScanInterval = TimeSpan.FromSeconds(5);
    private readonly AppConfig _cfg;
    private readonly TemplateEngine _engine;
    private readonly Func<CancellationToken, Task<List<AutoPeerCandidate>>> _discoverPeers;
    private readonly P2pFastPeer _client;
    private readonly string _peerFilePath;
    private readonly string _autoStateFilePath;
    private readonly SemaphoreSlim _mutationGate = new(1, 1);
    private readonly SemaphoreSlim _autoRefreshSignal = new(0, 1);
    private readonly SemaphoreSlim _peerMaintenanceSignal = new(0, 1);
    private readonly ConcurrentDictionary<string, PeerRuntime> _managed = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, PeerRuntime> _autoManaged = new(StringComparer.OrdinalIgnoreCase);
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentDictionary<string, byte> _blacklistedPeers = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, PersistedAutoPeerRecord> _autoHistory = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<string, PersistedFixedPeerRecord> _fixedHistory = new(StringComparer.OrdinalIgnoreCase);
    private readonly PeerRuntime? _configuredRuntime;
    private readonly string? _configuredPeer;
    private string[] _managedPeers = Array.Empty<string>();
    private string[]? _mirroredPeers;
    private P2pFastAutoSettings _autoSettings = P2pFastAutoSettings.Default;
    private int _autoCandidateCount;
    private long _lastAutoDiscoveryMs;
    private string? _autoDiscoveryError;
    private CancellationToken _serviceToken;
    private int _started;
    private int _stopping;
    private int _fastHistoryDirty;
    private readonly bool _managementEnabled;
    private readonly bool _enabled;

    public P2pFastPeerManager(AppConfig cfg, TemplateEngine engine, BitcoinRpcClient rpc)
        : this(cfg, engine, rpc, null)
    {
    }

    internal P2pFastPeerManager(
        AppConfig cfg, TemplateEngine engine, BitcoinRpcClient rpc,
        Func<CancellationToken, Task<List<AutoPeerCandidate>>>? discoverPeers)
    {
        _cfg = cfg;
        _engine = engine;
        _client = new P2pFastPeer(cfg, engine, rpc);
        _managementEnabled = Guid.TryParse(cfg.Api.P2pFastPeerUuid, out _);
        try
        {
            _configuredPeer = string.IsNullOrWhiteSpace(cfg.Bitcoind.P2pFastPeer)
                ? null
                : NormalizeConfiguredPeer(cfg.Bitcoind.P2pFastPeer, cfg.NetworkName);
        }
        catch (ArgumentException ex)
        {
            SoloLog.Warn("invalid p2p fast peer ignored", ("error", ex.Message));
        }
        if (_configuredPeer != null)
            _configuredRuntime = new PeerRuntime(_configuredPeer, exemptFromRetryLimit: true);

        _enabled = _managementEnabled || _configuredPeer != null;
        var dataDir = string.IsNullOrWhiteSpace(cfg.Runtime.DataDir) ? "data" : cfg.Runtime.DataDir;
        var fullDataDir = Path.IsPathRooted(dataDir)
            ? dataDir
            : Path.GetFullPath(Path.Combine(Directory.GetCurrentDirectory(), dataDir));
        _peerFilePath = Path.Combine(fullDataDir, "p2p-fast-peers.json");
        _autoStateFilePath = Path.Combine(fullDataDir, "p2p-fast-auto.json");
        var discovery = new P2pAddressDiscovery(fullDataDir, cfg.NetworkName);
        _discoverPeers = discoverPeers ?? (ct => discovery.DiscoverAsync(
            Volatile.Read(ref _managedPeers).Concat(_autoManaged.Keys)
                .Concat(_configuredPeer != null ? [_configuredPeer] : Array.Empty<string>()),
            Volatile.Read(ref _autoSettings).EnableIpv6,
            peer => _blacklistedPeers.ContainsKey(peer), ct));
    }

    public string PeerFilePath => _peerFilePath;
    public bool IsEnabled => _enabled;

    public async Task RunAsync(CancellationToken ct)
    {
        if (!_enabled)
            return;
        if (Interlocked.Exchange(ref _started, 1) != 0)
            throw new InvalidOperationException("P2P-fast peer manager can only be started once");

        _serviceToken = ct;
        _client.PeerStateChanged += OnPeerStateChanged;
        _client.PeerTcpConnected += OnPeerTcpConnected;
        _engine.P2pFastBlockPublished += OnFastBlockPublished;
        Task? autoMaintenanceTask = null;
        Task? peerMaintenanceTask = null;
        try
        {
            await InitializeAsync(ct);
            _ready.TrySetResult();
            if (_managementEnabled)
                peerMaintenanceTask = PeerMaintenanceLoopAsync(ct);
            if (IsMainnet && _managementEnabled)
                autoMaintenanceTask = AutoPeerMaintenanceLoopAsync(ct);
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            _ready.TrySetCanceled(ct);
        }
        catch (Exception ex)
        {
            _ready.TrySetException(ex);
            throw;
        }
        finally
        {
            Interlocked.Exchange(ref _stopping, 1);
            if (peerMaintenanceTask != null)
            {
                try { await peerMaintenanceTask; }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
            }
            if (autoMaintenanceTask != null)
            {
                try { await autoMaintenanceTask; }
                catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
            }
            try { await StopAllAsync(); }
            finally
            {
                _client.PeerStateChanged -= OnPeerStateChanged;
                _client.PeerTcpConnected -= OnPeerTcpConnected;
                _engine.P2pFastBlockPublished -= OnFastBlockPublished;
            }
        }
    }

    public async Task<IReadOnlyList<P2pFastPeerSnapshot>> GetPeersAsync(CancellationToken ct = default)
    {
        await WaitUntilReadyAsync(ct);
        List<P2pFastPeerSnapshot> result;
        await EnterMutationAsync(ct);
        try
        {
            result = new List<P2pFastPeerSnapshot>(_managed.Count + _autoManaged.Count + 1);
            result.AddRange(_managed.Values.Select(entry => entry.Snapshot(
                isManaged: true, isConfigured: false, isAuto: false, isActive: true)));
            result.AddRange(_autoManaged.Values.Select(entry => entry.Snapshot(
                isManaged: false, isConfigured: false, isAuto: true, isActive: true)));
            if (_configuredRuntime != null)
                result.Add(_configuredRuntime.Snapshot(false, true, true));
        }
        finally { _mutationGate.Release(); }

        var rank = 0;
        foreach (var peer in result.Where(peer => peer.FastBlockCount > 0)
                     .OrderByDescending(peer => peer.FastBlockCount)
                     .ThenByDescending(peer => peer.LastFastBlockMs))
            peer.FastRank = ++rank;

        return result.OrderBy(peer => peer.Peer, StringComparer.OrdinalIgnoreCase).ToArray();
    }

    public async Task<P2pFastAutoStatus> GetAutoStatusAsync(CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        await WaitUntilReadyAsync(ct);
        await EnterMutationAsync(ct);
        try { return CreateAutoStatus(); }
        finally { _mutationGate.Release(); }
    }

    private P2pFastAutoStatus CreateAutoStatus() => new(
            Volatile.Read(ref _autoSettings),
            IsMainnet,
            _autoManaged.Count,
            _blacklistedPeers.Count,
            _blacklistedPeers.Keys.Take(20).ToArray(),
            Volatile.Read(ref _autoCandidateCount),
            Interlocked.Read(ref _lastAutoDiscoveryMs),
            Volatile.Read(ref _autoDiscoveryError));

    public async Task<P2pFastAutoStatus> UpdateAutoSettingsAsync(
        P2pFastAutoSettings settings,
        CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        ArgumentNullException.ThrowIfNull(settings);
        ValidateAutoSettings(settings);
        if (settings.Enabled && !IsMainnet)
            throw new InvalidOperationException("Automatic peer discovery is available only on mainnet");
        await WaitUntilReadyAsync(ct);

        await EnterMutationAsync(ct);
        try
        {
            await SaveAutoStateAsync(ct, settings: settings);
            Volatile.Write(ref _autoSettings, settings);
            RequestAutoRefresh();
            RequestPeerMaintenance();
            if (!settings.Enabled)
                await DisableAutoPeersCoreAsync();
            return CreateAutoStatus();
        }
        finally
        {
            _mutationGate.Release();
        }

    }

    public async Task<P2pFastAutoStatus> ClearBlacklistAsync(CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        await WaitUntilReadyAsync(ct);

        await EnterMutationAsync(ct);
        try
        {
            var removed = _blacklistedPeers.Keys.ToArray();
            if (removed.Length == 0)
                return CreateAutoStatus();

            foreach (var peer in removed)
                _blacklistedPeers.TryRemove(peer, out _);

            try
            {
                await SaveAutoStateAsync(ct);
            }
            catch
            {
                foreach (var peer in removed)
                    _blacklistedPeers.TryAdd(peer, 0);
                throw;
            }
        }
        finally
        {
            _mutationGate.Release();
        }

        if (IsMainnet && Volatile.Read(ref _autoSettings).Enabled)
            RequestAutoRefresh();
        return await GetAutoStatusAsync(ct);
    }

    public async Task<string[]> ExportManagedPeersAsync(CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        await WaitUntilReadyAsync(ct);
        return Volatile.Read(ref _managedPeers).ToArray();
    }

    public async Task AddPeerAsync(string peer, CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        var normalized = NormalizeManagedPeer(peer, _cfg.NetworkName);
        EnsureNotConfiguredPeer(normalized);
        await WaitUntilReadyAsync(ct);
        await EnterMutationAsync(ct);
        try
        {
            await AddFixedPeerAsync(normalized, ct);
        }
        finally
        {
            _mutationGate.Release();
        }
    }

    // Called under _mutationGate; promotion retains the live socket and counters.
    private async Task AddFixedPeerAsync(string peer, CancellationToken ct)
    {
        if (_managedPeers.Contains(peer, StringComparer.OrdinalIgnoreCase))
            throw new InvalidOperationException("Peer is already configured");
        if (_managedPeers.Length >= MaxPeers)
            throw new InvalidOperationException($"A maximum of {MaxPeers} peers is allowed");

        var updated = _managedPeers.Append(peer).ToArray();
        var autoEntry = _autoManaged.GetValueOrDefault(peer);
        var snapshot = autoEntry?.Snapshot(false, false, true, true);
        _autoHistory.TryGetValue(peer, out var storedAutoHistory);
        var fixedSinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var unblacklisted = _blacklistedPeers.TryRemove(peer, out _);
        var hadAutoHistory = _autoHistory.Remove(peer, out var autoHistory);
        var hadFixedHistory = _fixedHistory.TryGetValue(peer, out var fixedHistory);
        _fixedHistory[peer] = new PersistedFixedPeerRecord(
            peer, snapshot?.FastBlockCount ?? storedAutoHistory?.FastBlockCount ?? 0,
            snapshot?.LastFastBlockMs ?? storedAutoHistory?.LastFastBlockMs ?? 0, fixedSinceMs);
        try
        {
            await SaveAutoStateAsync(ct, fixedPeers: updated);
        }
        catch
        {
            if (unblacklisted)
                _blacklistedPeers.TryAdd(peer, 0);
            if (hadAutoHistory)
                _autoHistory[peer] = autoHistory!;
            if (hadFixedHistory)
                _fixedHistory[peer] = fixedHistory!;
            else
                _fixedHistory.Remove(peer);
            throw;
        }

        Volatile.Write(ref _managedPeers, updated);
        if (autoEntry != null)
        {
            autoEntry.SetFixedSince(fixedSinceMs);
            // Keep the runtime discoverable by publication/state callbacks throughout the move.
            _managed[peer] = autoEntry;
            _autoManaged.TryRemove(peer, out _);
            if (!_serviceToken.IsCancellationRequested && Volatile.Read(ref _stopping) == 0)
                autoEntry.TryStart(_serviceToken, StartRuntime);
            RequestAutoRefresh();
        }
        else
        {
            await ReconcilePeersAsync();
        }
        // This file remains an export-compatible mirror. The state snapshot is authoritative.
        await MirrorPeersAsync();
    }

    public async Task<bool> RemovePeerAsync(string peer, CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        var normalized = NormalizeManagedPeer(peer, _cfg.NetworkName);
        await WaitUntilReadyAsync(ct);
        await EnterMutationAsync(ct);
        try
        {
            var current = _managedPeers;
            var isManual = current.Contains(normalized, StringComparer.OrdinalIgnoreCase);
            var isAuto = _autoManaged.TryGetValue(normalized, out var autoEntry);
            if (!isManual && !isAuto)
                return false;

            var entry = isAuto ? autoEntry : _managed.GetValueOrDefault(normalized);
            if (entry == null)
                return false;
            entry.ReserveRemoval();
            await RemoveReservedPeersAsync([entry], ct);
            RequestPeerMaintenance();
            RequestAutoRefresh();
            return true;
        }
        finally
        {
            _mutationGate.Release();
        }
    }

    public async Task ImportPeersAsync(IReadOnlyList<string> peers, CancellationToken ct = default)
    {
        EnsureManagementEnabled();
        ArgumentNullException.ThrowIfNull(peers);
        if (peers.Count > MaxPeers)
            throw new ArgumentException($"A maximum of {MaxPeers} peers is allowed", nameof(peers));

        var normalized = new List<string>(peers.Count);
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var peer in peers)
        {
            var value = NormalizeManagedPeer(peer, _cfg.NetworkName);
            if (!seen.Add(value))
                throw new ArgumentException($"Duplicate peer: {value}", nameof(peers));
            normalized.Add(value);
        }

        await WaitUntilReadyAsync(ct);
        await EnterMutationAsync(ct);
        try
        {
            var updated = new List<string>(Math.Min(MaxPeers, _managedPeers.Length + normalized.Count));
            var updatedSet = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var entry in _managed.Values)
            {
                if (!entry.Snapshot(true, false, true).State.Equals("connected", StringComparison.Ordinal) ||
                    _blacklistedPeers.ContainsKey(entry.Peer))
                    continue;
                updated.Add(entry.Peer);
                updatedSet.Add(entry.Peer);
            }

            foreach (var peer in normalized)
            {
                if (IsConfiguredPeer(peer) || _autoManaged.ContainsKey(peer) ||
                    _blacklistedPeers.ContainsKey(peer) || !updatedSet.Add(peer))
                    continue;
                if (updated.Count >= MaxPeers)
                    continue;
                updated.Add(peer);
            }

            var updatedPeers = updated.ToArray();
            var removed = _managedPeers.Except(updatedPeers, StringComparer.OrdinalIgnoreCase).ToArray();
            var entries = removed.Select(peer => _managed[peer]).ToArray();
            foreach (var entry in entries)
                entry.ReserveRemoval();
            var blacklistedBefore = _blacklistedPeers.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);
            try
            {
                foreach (var peer in removed)
                    _blacklistedPeers.TryAdd(peer, 0);
                await SaveAutoStateAsync(ct, fixedPeers: updatedPeers);
            }
            catch
            {
                foreach (var peer in removed)
                    if (!blacklistedBefore.Contains(peer))
                        _blacklistedPeers.TryRemove(peer, out _);
                foreach (var entry in entries)
                    entry.CancelRemoval();
                Interlocked.Exchange(ref _fastHistoryDirty, 1);
                throw;
            }
            Volatile.Write(ref _managedPeers, updatedPeers);
            foreach (var peer in removed)
            {
                _autoHistory.Remove(peer);
                _fixedHistory.Remove(peer);
            }
            await ReconcilePeersAsync();
            await MirrorPeersAsync();
            RequestPeerMaintenance();
        }
        finally
        {
            _mutationGate.Release();
        }
    }

    public async Task<double> ProbePeerAsync(string peer, CancellationToken ct = default)
    {
        var normalized = NormalizeManagedPeer(peer, _cfg.NetworkName);
        await WaitUntilReadyAsync(ct);
        var entry = FindEntry(normalized)
                    ?? throw new InvalidOperationException("Peer is not active or configured");
        try
        {
            var result = await ProbeMinimumAsync(normalized, ct);
            entry.SetPing(result.MinimumMs, result.SuccessfulSamples, null);
            return result.MinimumMs;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException)
        {
            entry.SetPing(null, 0, ex.Message);
            throw;
        }
    }

    internal static (string Host, int Port) ParseEndpoint(
        string peer,
        string network,
        bool allowDefaultPort)
    {
        var text = peer.Trim();
        string host;
        string? portText;
        if (text.StartsWith("[", StringComparison.Ordinal))
        {
            var close = text.IndexOf(']');
            if (close < 0 || close + 1 >= text.Length || text[close + 1] != ':')
                throw new ArgumentException("IPv6 peers must use [address]:port format", nameof(peer));
            host = text[1..close];
            portText = text[(close + 2)..];
            if (!IPAddress.TryParse(host, out var ip) || ip.AddressFamily != AddressFamily.InterNetworkV6)
                throw new ArgumentException("Invalid IPv6 address", nameof(peer));
            host = ip.ToString();
        }
        else
        {
            var colon = text.LastIndexOf(':');
            if (colon < 0)
            {
                if (!allowDefaultPort)
                    throw new ArgumentException("Peer must use host:port format", nameof(peer));
                host = text;
                portText = null;
            }
            else
            {
                if (text.IndexOf(':') != colon)
                    throw new ArgumentException("IPv6 peers must use [address]:port format", nameof(peer));
                host = text[..colon];
                portText = text[(colon + 1)..];
            }
        }

        if (!IsValidHost(host))
            throw new ArgumentException("Invalid peer host name or IP address", nameof(peer));
        var port = portText == null
            ? allowDefaultPort
                ? DefaultPort(network)
                : throw new ArgumentException("Peer must use host:port format", nameof(peer))
            : portText.Length > 0 && portText.All(ch => ch is >= '0' and <= '9') &&
              int.TryParse(portText, out var parsed) && parsed is >= 1 and <= 65535
                ? parsed
                : throw new ArgumentException("Peer port must be 1..65535", nameof(peer));
        return (host, port);
    }

    public static string NormalizeManagedPeer(string peer, string network)
    {
        if (string.IsNullOrWhiteSpace(peer))
            throw new ArgumentException("Peer is required", nameof(peer));
        var endpoint = ParseEndpoint(peer, network, allowDefaultPort: false);
        var host = endpoint.Host.Contains(':') ? $"[{endpoint.Host}]" : endpoint.Host.ToLowerInvariant();
        return $"{host}:{endpoint.Port}";
    }

    private async Task InitializeAsync(CancellationToken ct)
    {
        string[] peers = Array.Empty<string>();
        if (_managementEnabled)
        {
            Directory.CreateDirectory(Path.GetDirectoryName(_peerFilePath)!);
            if (File.Exists(_peerFilePath))
            {
                try
                {
                    var stored = JsonSerializer.Deserialize<string[]>(await File.ReadAllTextAsync(_peerFilePath, ct))
                                 ?? Array.Empty<string>();
                    peers = NormalizeStoredPeers(stored);
                }
                catch (Exception ex) when (ex is JsonException or IOException or ArgumentException)
                {
                    SoloLog.Warn("p2p fast peer file could not be loaded; configured peer remains active",
                        ("path", _peerFilePath), ("error", ex.Message));
                }
            }

            if (File.Exists(_autoStateFilePath))
            {
                try
                {
                    var persisted = JsonSerializer.Deserialize<PersistedAutoPeerState>(
                        await File.ReadAllTextAsync(_autoStateFilePath, ct), AppConfig.JsonOptions());
                    if (persisted?.FixedPeers != null)
                        peers = NormalizeStoredPeers(persisted.FixedPeers);
                    if (persisted?.Settings != null)
                    {
                        try
                        {
                            ValidateAutoSettings(persisted.Settings);
                            Volatile.Write(ref _autoSettings, persisted.Settings);
                        }
                        catch (ArgumentException ex)
                        {
                            SoloLog.Warn("invalid stored p2p settings ignored", ("error", ex.Message));
                        }
                    }
                    if (persisted?.BlacklistedPeers != null)
                    {
                        foreach (var peer in persisted.BlacklistedPeers)
                        {
                            try { _blacklistedPeers.TryAdd(NormalizeConfiguredPeer(peer, _cfg.NetworkName), 0); }
                            catch (ArgumentException) { }
                        }
                    }

                    // Old cooldown entries represented peers already rejected or evicted.
                    if (persisted?.Cooldowns != null)
                    {
                        foreach (var peer in persisted.Cooldowns)
                        {
                            if (peer == null)
                                continue;
                            try { _blacklistedPeers.TryAdd(NormalizeConfiguredPeer(peer.Peer, _cfg.NetworkName), 0); }
                            catch (ArgumentException) { }
                        }
                    }
                    if (persisted?.PeerHistory != null)
                    {
                        foreach (var record in persisted.PeerHistory)
                        {
                            if (record == null)
                                continue;
                            string normalized;
                            try { normalized = NormalizeConfiguredPeer(record.Peer, _cfg.NetworkName); }
                            catch (ArgumentException) { continue; }
                            if (!_blacklistedPeers.ContainsKey(normalized) &&
                                record.FastBlockCount is >= 0 and <= 1_000_000_000_000 &&
                                IsUnixMilliseconds(record.LastFastBlockMs) &&
                                IsUnixMilliseconds(record.AutoSelectedMs) &&
                                record.LastFastBlockMs <= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() &&
                                record.AutoSelectedMs <= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
                                _autoHistory[normalized] = record with { Peer = normalized };
                        }
                    }
                    if (persisted?.FixedPeerHistory != null)
                    {
                        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                        foreach (var record in persisted.FixedPeerHistory)
                        {
                            if (record == null)
                                continue;
                            string normalized;
                            try { normalized = NormalizeConfiguredPeer(record.Peer, _cfg.NetworkName); }
                            catch (ArgumentException) { continue; }
                            if ((persisted.FixedPeers == null || peers.Contains(normalized, StringComparer.OrdinalIgnoreCase)) &&
                                !_blacklistedPeers.ContainsKey(normalized) &&
                                record.FastBlockCount is >= 0 and <= 1_000_000_000_000 &&
                                IsUnixMilliseconds(record.LastFastBlockMs) &&
                                record.FixedSinceMs > 0 && IsUnixMilliseconds(record.FixedSinceMs) &&
                                record.LastFastBlockMs <= nowMs && record.FixedSinceMs <= nowMs)
                                _fixedHistory[normalized] = record with { Peer = normalized };
                        }
                        // Recover older two-file promotions that committed history before the peer list.
                        if (persisted.FixedPeers == null)
                            peers = NormalizeStoredPeers(peers.Concat(_fixedHistory.Keys));
                    }
                }
                catch (Exception ex) when (ex is JsonException or IOException or ArgumentException)
                {
                    SoloLog.Warn("automatic p2p peer state could not be loaded; defaults will be used",
                        ("path", _autoStateFilePath), ("error", ex.Message));
                }
            }

            var recovered = peers.Where(peer => !_blacklistedPeers.ContainsKey(peer)).ToList();
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var peer in recovered.ToArray())
            {
                if (!_fixedHistory.TryGetValue(peer, out var history))
                    _fixedHistory[peer] = history = new PersistedFixedPeerRecord(peer, 0, 0, now);
                if (!HasPeerBecomeInactive(history.LastFastBlockMs, history.FixedSinceMs, now, _autoSettings.FixedInactiveHours))
                    continue;
                recovered.Remove(peer);
                BlacklistPeer(peer);
            }
            // A saved winner must not depend on another getaddr round, including when discovery is disabled.
            foreach (var history in _autoHistory.Values.OrderByDescending(record => record.LastFastBlockMs).ToArray())
            {
                if (history.FastBlockCount <= 0 || IsConfiguredPeer(history.Peer) ||
                    recovered.Contains(history.Peer, StringComparer.OrdinalIgnoreCase) ||
                    _blacklistedPeers.ContainsKey(history.Peer))
                    continue;
                if (HasPeerBecomeInactive(history.LastFastBlockMs, history.AutoSelectedMs, now, _autoSettings.FixedInactiveHours))
                {
                    BlacklistPeer(history.Peer);
                    continue;
                }
                if (recovered.Count >= MaxPeers)
                    continue;
                recovered.Add(history.Peer);
                _fixedHistory[history.Peer] = new PersistedFixedPeerRecord(
                    history.Peer, history.FastBlockCount, history.LastFastBlockMs, now);
                _autoHistory.Remove(history.Peer);
            }
            peers = recovered.ToArray();
        }

        Volatile.Write(ref _managedPeers, peers);
        if (_managementEnabled)
        {
            await SaveAutoStateAsync(ct);
            await MirrorPeersAsync();
        }
        await ReconcilePeersAsync();
        SoloLog.Info("p2p fast peer manager ready",
            ("configured_peer", _configuredPeer ?? "none"),
            ("management_enabled", _managementEnabled),
            ("managed_peers", peers.Length),
            ("peer_file", _managementEnabled ? _peerFilePath : "disabled"));
    }

    private string[] NormalizeStoredPeers(IEnumerable<string> peers)
    {
        var result = new List<string>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var peer in peers)
        {
            if (result.Count == MaxPeers)
            {
                SoloLog.Warn("p2p fast peer limit reached; remaining stored peers ignored",
                    ("max_peers", MaxPeers));
                break;
            }
            try
            {
                var normalized = NormalizeConfiguredPeer(peer, _cfg.NetworkName);
                if (IsConfiguredPeer(normalized))
                    continue;
                if (seen.Add(normalized))
                    result.Add(normalized);
            }
            catch (ArgumentException ex)
            {
                SoloLog.Warn("invalid p2p fast peer ignored", ("peer", peer), ("error", ex.Message));
            }
        }
        return result.ToArray();
    }

    private async Task ReconcilePeersAsync()
    {
        var canStart = Volatile.Read(ref _stopping) == 0 && !_serviceToken.IsCancellationRequested;
        if (canStart && _configuredRuntime != null && _configuredRuntime.TryStart(_serviceToken, StartRuntime))
            SoloLog.Info("p2p fast configured peer enabled", ("peer", _configuredRuntime.Peer));

        var desired = _managedPeers;
        var wanted = new HashSet<string>(desired, StringComparer.OrdinalIgnoreCase);
        foreach (var entry in _managed.Values.ToArray())
        {
            if (wanted.Contains(entry.Peer))
                continue;
            _managed.TryRemove(entry.Peer, out _);
            await StopRuntimeAsync(entry);
        }

        foreach (var peer in desired)
        {
            if (_managed.ContainsKey(peer))
                continue;
            var entry = new PeerRuntime(peer);
            if (!_fixedHistory.TryGetValue(peer, out var history))
                _fixedHistory[peer] = history = new PersistedFixedPeerRecord(
                    peer, 0, 0, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
            entry.SetFixedSince(history.FixedSinceMs);
            entry.RestoreFastHistory(history.FastBlockCount, history.LastFastBlockMs);
            _managed.TryAdd(peer, entry);
            if (canStart)
                entry.TryStart(_serviceToken, StartRuntime);
        }
    }

    private void StartRuntime(PeerRuntime entry, CancellationToken token)
    {
        entry.ConnectionTask = _client.RunPeerLoopAsync(entry.Peer, token);
    }

    private async Task AutoPeerMaintenanceLoopAsync(CancellationToken ct)
    {
        var initialScan = true;
        while (!ct.IsCancellationRequested)
        {
            if (!initialScan)
            {
                try
                {
                    await _autoRefreshSignal.WaitAsync(AutoDiscoveryInterval, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    return;
                }
            }
            initialScan = false;

            try
            {
                if (Volatile.Read(ref _autoSettings).Enabled)
                    await RefreshAutoPeersAsync(ct);
                else if (!_autoManaged.IsEmpty)
                    await DisableAutoPeersAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                Volatile.Write(ref _autoDiscoveryError, ex.Message);
                SoloLog.Warn("automatic p2p peer refresh failed", ("error", ex.Message));
            }

        }
    }

    private void RequestAutoRefresh()
    {
        try
        {
            _autoRefreshSignal.Release();
        }
        catch (SemaphoreFullException)
        {
        }
    }

    private void RequestPeerMaintenance()
    {
        try { _peerMaintenanceSignal.Release(); }
        catch (SemaphoreFullException) { }
    }

    private async Task RefreshAutoPeersAsync(CancellationToken ct)
    {
        if (!IsMainnet || !Volatile.Read(ref _autoSettings).Enabled)
            return;

        // Discovery sockets/cache work never hold the peer-edit/publication locks.
        var candidates = await DiscoverMainnetPeersAsync(ct);
        Interlocked.Exchange(ref _lastAutoDiscoveryMs, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        Volatile.Write(ref _autoDiscoveryError, null);

        await _mutationGate.WaitAsync(ct);
        try
        {
            var settings = Volatile.Read(ref _autoSettings);
            if (!settings.Enabled)
                return;

            if (!settings.EnableIpv6)
                candidates.RemoveAll(candidate => IsIpv6PeerEndpoint(candidate.Peer));
            Volatile.Write(ref _autoCandidateCount, candidates.Count);
            await PromoteFastPeersAsync(ct);

            var now = DateTimeOffset.UtcNow;

            var candidateByPeer = candidates.ToDictionary(candidate => candidate.Peer,
                StringComparer.OrdinalIgnoreCase);
            foreach (var entry in _autoManaged.Values)
            {
                if (candidateByPeer.TryGetValue(entry.Peer, out var candidate) && candidate.PingMs.HasValue)
                    entry.SetDiscoveryPing(candidate.PingMs);

                var snapshot = entry.Snapshot(false, false, true, true);
                _autoHistory[entry.Peer] = new PersistedAutoPeerRecord(
                    entry.Peer,
                    snapshot.FastBlockCount,
                    snapshot.LastFastBlockMs,
                    snapshot.AutoSelectedMs);
            }

            if (!settings.EnableIpv6)
            {
                foreach (var entry in _autoManaged.Values.ToArray())
                {
                    if (!IsIpv6PeerEndpoint(entry.Peer) || !entry.TryReserveAutoRotation())
                        continue;
                    await StopRuntimeAsync(entry);
                    var snapshot = entry.Snapshot(false, false, true, true);
                    _autoHistory[entry.Peer] = new PersistedAutoPeerRecord(
                        entry.Peer, snapshot.FastBlockCount, snapshot.LastFastBlockMs, snapshot.AutoSelectedMs);
                    _autoManaged.TryRemove(entry.Peer, out _);
                }
            }

            foreach (var entry in _autoManaged.Values.ToArray())
            {
                if (!entry.TryReserveTimeoutRemoval(now.ToUnixTimeMilliseconds(), settings.InactiveHours, isAuto: true))
                    continue;

                await RemoveReservedPeersAsync([entry], ct);
            }

            // Keep peers that have actually won a fast-job race, then prefer lower
            // measured connect time among peers with equal observed fast activity.
            var keep = _autoManaged.Values
                .Select(entry => (Entry: entry, Snapshot: entry.Snapshot(false, false, true, true)))
                .OrderByDescending(item => item.Snapshot.FastBlockCount)
                .ThenByDescending(item => item.Snapshot.LastFastBlockMs)
                .ThenBy(item => item.Snapshot.DiscoveryPingMs ?? double.MaxValue)
                .ThenBy(item => item.Snapshot.AutoSelectedMs)
                .Take(settings.TargetPeers)
                .Select(item => item.Entry.Peer)
                .ToHashSet(StringComparer.OrdinalIgnoreCase);

            foreach (var entry in _autoManaged.Values.ToArray())
            {
                if (!keep.Contains(entry.Peer) && entry.TryReserveAutoRotation())
                    await RemoveReservedPeersAsync([entry], ct);
            }

            var manual = Volatile.Read(ref _managedPeers);
            foreach (var candidate in OrderAutoCandidates(candidates, _autoHistory))
            {
                if (_autoManaged.Count >= settings.TargetPeers)
                    break;
                if (IsConfiguredPeer(candidate.Peer) ||
                    manual.Contains(candidate.Peer, StringComparer.OrdinalIgnoreCase) ||
                    _autoManaged.ContainsKey(candidate.Peer) ||
                    _blacklistedPeers.ContainsKey(candidate.Peer))
                    continue;

                _autoHistory.TryGetValue(candidate.Peer, out var history);
                if (history != null && HasPeerBecomeInactive(
                        history.LastFastBlockMs,
                        history.AutoSelectedMs,
                        now.ToUnixTimeMilliseconds(),
                        settings.InactiveHours))
                {
                    BlacklistPeer(candidate.Peer);
                    continue;
                }

                var entry = new PeerRuntime(candidate.Peer);
                entry.SetAutoSelected(
                    history?.AutoSelectedMs > 0 ? history.AutoSelectedMs : now.ToUnixTimeMilliseconds(),
                    candidate.PingMs);
                if (history != null)
                    entry.RestoreFastHistory(history.FastBlockCount, history.LastFastBlockMs);
                else
                    _autoHistory[candidate.Peer] = new PersistedAutoPeerRecord(
                        candidate.Peer, 0, 0, now.ToUnixTimeMilliseconds());
                if (!_autoManaged.TryAdd(candidate.Peer, entry))
                {
                    if (history == null)
                        _autoHistory.Remove(candidate.Peer);
                    continue;
                }
                entry.TryStart(_serviceToken, StartRuntime);
                if (history?.FastBlockCount > 0)
                    RequestPeerMaintenance();
            }

            PruneAutoHistory(now);
            await SaveAutoStateAsync(ct);
        }
        finally
        {
            _mutationGate.Release();
        }
    }

    private async Task DisableAutoPeersAsync(CancellationToken ct)
    {
        await _mutationGate.WaitAsync(ct);
        try
        {
            // A newer settings request may have re-enabled discovery while this call waited.
            if (!Volatile.Read(ref _autoSettings).Enabled)
                await DisableAutoPeersCoreAsync();
        }
        finally
        {
            _mutationGate.Release();
        }
    }

    private async Task DisableAutoPeersCoreAsync()
    {
        await PromoteFastPeersAsync(CancellationToken.None);
        foreach (var entry in _autoManaged.Values.ToArray())
            await StopRuntimeAsync(entry);
        // Sockets have stopped: a final publication can no longer race the winner check.
        await SaveAutoStateAsync(CancellationToken.None);
        await PromoteFastPeersAsync(CancellationToken.None);
        _autoManaged.Clear();
    }

    private async Task RemoveReservedPeersAsync(PeerRuntime[] entries, CancellationToken ct)
    {
        if (entries.Length == 0)
            return;
        var removed = entries.Select(entry => entry.Peer).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var updated = _managedPeers.Where(peer => !removed.Contains(peer)).ToArray();
        var newlyBlacklisted = new List<string>();
        try
        {
            foreach (var peer in removed)
                if (_blacklistedPeers.TryAdd(peer, 0))
                    newlyBlacklisted.Add(peer);
            await SaveAutoStateAsync(ct, fixedPeers: updated);
        }
        catch
        {
            foreach (var peer in newlyBlacklisted)
                _blacklistedPeers.TryRemove(peer, out _);
            foreach (var entry in entries)
                entry.CancelRemoval();
            Interlocked.Exchange(ref _fastHistoryDirty, 1);
            throw;
        }
        Volatile.Write(ref _managedPeers, updated);
        foreach (var entry in entries)
        {
            // Leave the runtime visible until its last callbacks have completed.
            await StopRuntimeAsync(entry);
            _managed.TryRemove(entry.Peer, out _);
            _autoManaged.TryRemove(entry.Peer, out _);
        }
        await MirrorPeersAsync();
    }

    private async Task PeerMaintenanceLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await _peerMaintenanceSignal.WaitAsync(PeerMaintenanceScanInterval, ct);
                await MaintainPeersAsync(ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                Interlocked.Exchange(ref _fastHistoryDirty, 1);
                SoloLog.Warn("p2p fast peer maintenance failed", ("error", ex.Message));
            }
        }
    }

    private async Task MaintainPeersAsync(CancellationToken ct)
    {
        await _mutationGate.WaitAsync(ct);
        try
        {
            var historyDirty = Interlocked.Exchange(ref _fastHistoryDirty, 0) != 0;
            await PromoteFastPeersAsync(ct);

            var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var settings = Volatile.Read(ref _autoSettings);
            var removedFixed = _managed.Values
                .Where(entry => entry.TryReserveTimeoutRemoval(nowMs, settings.FixedInactiveHours, isAuto: false))
                .ToArray();
            var expiredAuto = _autoManaged.Values
                .Where(entry => entry.TryReserveTimeoutRemoval(nowMs, settings.InactiveHours, isAuto: true))
                .ToArray();
            if (removedFixed.Length == 0 && expiredAuto.Length == 0)
            {
                if (historyDirty)
                    await SaveAutoStateAsync(ct);
                await MirrorPeersAsync();
                return;
            }

            await RemoveReservedPeersAsync(removedFixed.Concat(expiredAuto).ToArray(), ct);
            await PromoteFastPeersAsync(ct);

            SoloLog.Warn("p2p fast peers removed after timeout",
                ("fixed_peers", removedFixed.Length),
                ("automatic_peers", expiredAuto.Length),
                ("retry_limit_minutes", PeerConnectionRetryLimit.TotalMinutes),
                ("fixed_inactive_hours", settings.FixedInactiveHours));
            RequestAutoRefresh();
        }
        finally
        {
            _mutationGate.Release();
        }
    }

    private async Task PromoteFastPeersAsync(CancellationToken ct)
    {
        foreach (var entry in _autoManaged.Values.ToArray())
        {
            if (_managedPeers.Length >= MaxPeers)
                break;
            if (entry.Snapshot(false, false, true, true).FastBlockCount <= 0)
                continue;
            await AddFixedPeerAsync(entry.Peer, ct);
            SoloLog.Info("automatic p2p fast peer pinned after fast block publication", ("peer", entry.Peer));
        }
        // Winners saved while the pool was disabled or during shutdown remain eligible.
        foreach (var history in _autoHistory.Values.Where(record => record.FastBlockCount > 0).ToArray())
        {
            if (_managedPeers.Length >= MaxPeers)
                break;
            if (_autoManaged.ContainsKey(history.Peer) || _managed.ContainsKey(history.Peer) ||
                IsConfiguredPeer(history.Peer) || _blacklistedPeers.ContainsKey(history.Peer))
                continue;
            await AddFixedPeerAsync(history.Peer, ct);
        }
    }

    private void PruneAutoHistory(DateTimeOffset now)
    {
        var retained = new HashSet<string>(_autoManaged.Keys, StringComparer.OrdinalIgnoreCase);
        var retentionCutoff = now.AddDays(-30).ToUnixTimeMilliseconds();
        foreach (var pair in _autoHistory.ToArray())
        {
            if (!retained.Contains(pair.Key) &&
                Math.Max(pair.Value.LastFastBlockMs, pair.Value.AutoSelectedMs) < retentionCutoff)
                _autoHistory.Remove(pair.Key);
        }

        if (_autoHistory.Count <= MaxAutoHistoryRecords)
            return;

        foreach (var key in _autoHistory
                     .Where(pair => !retained.Contains(pair.Key))
                     .OrderBy(pair => Math.Max(pair.Value.LastFastBlockMs, pair.Value.AutoSelectedMs))
                     .Take(_autoHistory.Count - MaxAutoHistoryRecords)
                     .Select(pair => pair.Key)
                     .ToArray())
            _autoHistory.Remove(key);

    }

    internal Task<List<AutoPeerCandidate>> DiscoverMainnetPeersAsync(CancellationToken ct) =>
        _discoverPeers(ct);

    private static IEnumerable<AutoPeerCandidate> OrderAutoCandidates(
        IEnumerable<AutoPeerCandidate> candidates,
        IReadOnlyDictionary<string, PersistedAutoPeerRecord> history) =>
        candidates
            .OrderBy(candidate => history.TryGetValue(candidate.Peer, out var record) && record.FastBlockCount > 0
                ? 0
                : 1)
            .ThenByDescending(candidate => history.TryGetValue(candidate.Peer, out var record)
                ? record.FastBlockCount
                : 0)
            .ThenByDescending(candidate => history.TryGetValue(candidate.Peer, out var record)
                ? record.LastFastBlockMs
                : 0)
            .ThenBy(candidate => candidate.PingMs.HasValue ? 0 : candidate.SourcePriority + 1)
            .ThenBy(candidate => candidate.PingMs ?? double.MaxValue)
            .ThenByDescending(candidate => candidate.AddressTimeMs)
            .ThenBy(candidate => candidate.Peer, StringComparer.OrdinalIgnoreCase);

    internal static bool TryNormalizePublicEndpoint(string? address, int? port, out string endpoint)
    {
        endpoint = string.Empty;
        if (string.IsNullOrWhiteSpace(address))
            return false;

        string host;
        int endpointPort;
        if (port.HasValue)
        {
            host = address.StartsWith("[", StringComparison.Ordinal) && address.EndsWith("]", StringComparison.Ordinal)
                ? address[1..^1]
                : address;
            endpointPort = port.Value;
        }
        else
        {
            try
            {
                var parsed = ParseEndpoint(address, "mainnet", allowDefaultPort: false);
                host = parsed.Host;
                endpointPort = parsed.Port;
            }
            catch (ArgumentException)
            {
                return false;
            }
        }

        if (endpointPort is < 1 or > 65535 || !IPAddress.TryParse(host, out var ip))
            return false;
        if (ip.IsIPv4MappedToIPv6)
            ip = ip.MapToIPv4();
        if (!IsPublicAddress(ip))
            return false;

        var formattedHost = ip.AddressFamily == AddressFamily.InterNetworkV6 ? $"[{ip}]" : ip.ToString();
        try
        {
            endpoint = NormalizeManagedPeer($"{formattedHost}:{endpointPort}", "mainnet");
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private static bool IsPublicAddress(IPAddress address)
    {
        var bytes = address.GetAddressBytes();
        if (address.AddressFamily == AddressFamily.InterNetworkV6)
        {
            // Global unicast IPv6 is currently allocated from 2000::/3.
            if ((bytes[0] & 0xe0) != 0x20)
                return false;
            return !(bytes[0] == 0x20 && bytes[1] == 0x01 && bytes[2] == 0x0d && bytes[3] == 0xb8);
        }

        var first = bytes[0];
        var second = bytes[1];
        return first != 0 && first != 10 && first != 127 && first < 224 &&
               !(first == 100 && second is >= 64 and <= 127) &&
               !(first == 169 && second == 254) &&
               !(first == 172 && second is >= 16 and <= 31) &&
               !(first == 192 && second == 168) &&
               !(first == 192 && second == 0 && bytes[2] is 0 or 2) &&
               !(first == 198 && second is 18 or 19) &&
               !(first == 198 && second == 51 && bytes[2] == 100) &&
               !(first == 203 && second == 0 && bytes[2] == 113);
    }

    // The fixed list, settings, blacklist and activity history commit in one atomic rename.
    private async Task SaveAutoStateAsync(
        CancellationToken ct, string[]? fixedPeers = null, P2pFastAutoSettings? settings = null)
    {
        var peers = (fixedPeers ?? _managedPeers).Where(peer => !_blacklistedPeers.ContainsKey(peer)).ToArray();
        var fixedSet = peers.ToHashSet(StringComparer.OrdinalIgnoreCase);
        var fixedHistory = _fixedHistory.Where(pair => fixedSet.Contains(pair.Key))
            .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.OrdinalIgnoreCase);
        var autoHistory = _autoHistory.Where(pair => !fixedSet.Contains(pair.Key) && !_blacklistedPeers.ContainsKey(pair.Key))
            .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.OrdinalIgnoreCase);
        foreach (var entry in _managed.Values)
        {
            if (!fixedSet.Contains(entry.Peer))
                continue;
            var snapshot = entry.Snapshot(true, false, true);
            fixedHistory[entry.Peer] = new PersistedFixedPeerRecord(
                entry.Peer, snapshot.FastBlockCount, snapshot.LastFastBlockMs, snapshot.FixedSinceMs);
        }
        foreach (var entry in _autoManaged.Values)
        {
            if (_blacklistedPeers.ContainsKey(entry.Peer))
                continue;
            var snapshot = entry.Snapshot(false, false, true, true);
            if (fixedSet.Contains(entry.Peer))
                fixedHistory[entry.Peer] = new PersistedFixedPeerRecord(entry.Peer,
                    snapshot.FastBlockCount, snapshot.LastFastBlockMs, fixedHistory[entry.Peer].FixedSinceMs);
            else
                autoHistory[entry.Peer] = new PersistedAutoPeerRecord(
                    entry.Peer, snapshot.FastBlockCount, snapshot.LastFastBlockMs, snapshot.AutoSelectedMs);
        }
        foreach (var peer in peers)
            fixedHistory.TryAdd(peer, new PersistedFixedPeerRecord(peer, 0, 0, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()));
        var state = new PersistedAutoPeerState(
            settings ?? Volatile.Read(ref _autoSettings),
            _blacklistedPeers.Keys.OrderBy(peer => peer, StringComparer.OrdinalIgnoreCase).ToArray(),
            autoHistory.Values.ToArray())
        {
            FixedPeers = peers,
            FixedPeerHistory = fixedHistory.Values.ToArray()
        };
        var temp = _autoStateFilePath + ".tmp";
        var json = JsonSerializer.Serialize(state, AppConfig.JsonOptions());
        try
        {
            await File.WriteAllTextAsync(temp, json, ct);
            ct.ThrowIfCancellationRequested();
            File.Move(temp, _autoStateFilePath, overwrite: true);
            _fixedHistory.Clear();
            foreach (var pair in fixedHistory)
                _fixedHistory.Add(pair.Key, pair.Value);
            _autoHistory.Clear();
            foreach (var pair in autoHistory)
                _autoHistory.Add(pair.Key, pair.Value);
        }
        finally
        {
            if (File.Exists(temp))
                File.Delete(temp);
        }
    }

    private static void ValidateAutoSettings(P2pFastAutoSettings settings)
    {
        if (settings.TargetPeers is < 1 or > MaxAutoPeers)
            throw new ArgumentOutOfRangeException(nameof(settings), $"Automatic peer target must be 1..{MaxAutoPeers}");
        if (settings.InactiveHours is < 1 or > 168)
            throw new ArgumentOutOfRangeException(nameof(settings), "Automatic peer inactivity timeout must be 1..168 hours");
        if (settings.FixedInactiveHours is < 1 or > 168)
            throw new ArgumentOutOfRangeException(nameof(settings), "Fixed peer inactivity timeout must be 1..168 hours");
    }

    private static bool IsUnixMilliseconds(long value) =>
        value >= 0 && value <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

    internal static bool HasPeerBecomeInactive(
        long lastFastBlockMs,
        long selectedMs,
        long nowMs,
        int inactiveHours)
    {
        var lastActivityMs = lastFastBlockMs > 0 ? lastFastBlockMs : selectedMs;
        if (lastActivityMs <= 0 || !IsUnixMilliseconds(lastActivityMs) || !IsUnixMilliseconds(nowMs))
            return true;
        if (lastActivityMs > nowMs)
            return false;
        return nowMs - lastActivityMs >= TimeSpan.FromHours(inactiveHours).TotalMilliseconds;
    }

    internal static bool HasPeerRetryLimitElapsed(
        long retryStartedTimestamp,
        long nowTimestamp,
        TimeSpan retryLimit)
    {
        if (retryStartedTimestamp <= 0 || nowTimestamp < retryStartedTimestamp || retryLimit <= TimeSpan.Zero)
            return false;
        return Stopwatch.GetElapsedTime(retryStartedTimestamp, nowTimestamp) >= retryLimit;
    }

    internal static bool HasPeerConnectionBeenStable(
        long connectedStartedTimestamp,
        long disconnectedTimestamp,
        TimeSpan stableDuration)
    {
        if (connectedStartedTimestamp <= 0 || disconnectedTimestamp < connectedStartedTimestamp ||
            stableDuration <= TimeSpan.Zero)
            return false;
        return Stopwatch.GetElapsedTime(connectedStartedTimestamp, disconnectedTimestamp) >= stableDuration;
    }

    internal static long GetRetryStartedTimestampAfterDisconnect(
        long retryStartedTimestamp,
        long connectedStartedTimestamp,
        long disconnectedTimestamp,
        TimeSpan stableDuration)
    {
        if (HasPeerConnectionBeenStable(connectedStartedTimestamp, disconnectedTimestamp, stableDuration))
            return 0;
        if (retryStartedTimestamp > 0)
            return retryStartedTimestamp;
        return connectedStartedTimestamp > 0 ? connectedStartedTimestamp : disconnectedTimestamp;
    }

    internal static bool IsIpv6PeerEndpoint(string peer) =>
        peer.StartsWith("[", StringComparison.Ordinal);

    private void BlacklistPeer(string peer)
    {
        _blacklistedPeers.TryAdd(peer, 0);
        _autoHistory.Remove(peer);
        _fixedHistory.Remove(peer);
    }

    private bool IsMainnet => _cfg.NetworkName.Equals("mainnet", StringComparison.OrdinalIgnoreCase) ||
                              _cfg.NetworkName.Equals("bitcoin", StringComparison.OrdinalIgnoreCase);

    private async Task RunInitialProbeAsync(PeerRuntime entry, CancellationToken ct)
    {
        try
        {
            var result = await ProbeMinimumAsync(entry.Peer, ct);
            entry.SetPing(result.MinimumMs, result.SuccessfulSamples, null);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex) { entry.SetPing(null, 0, ex.Message); }
    }

    private async Task<ProbeResult> ProbeMinimumAsync(string peer, CancellationToken ct)
    {
        var (host, port) = ParseEndpoint(peer, _cfg.NetworkName, allowDefaultPort: false);
        var samples = new List<double>(ProbeAttempts);
        string? lastError = null;
        for (var i = 0; i < ProbeAttempts; i++)
        {
            using var client = new TcpClient();
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(ProbeTimeout);
            var timer = Stopwatch.StartNew();
            try
            {
                await client.ConnectAsync(host, port, timeout.Token);
                timer.Stop();
                samples.Add(timer.Elapsed.TotalMilliseconds);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                timer.Stop();
                lastError = ex is OperationCanceledException
                    ? $"TCP connect timed out after {ProbeTimeout.TotalSeconds:0} seconds"
                    : ex.Message;
            }
        }

        if (samples.Count == 0)
            throw new IOException(lastError ?? "TCP connect failed");
        return new ProbeResult(samples.Min(), samples.Count);
    }

    private async Task SavePeersAsync(string[] peers, CancellationToken ct)
    {
        var temp = _peerFilePath + ".tmp";
        var json = JsonSerializer.Serialize(peers, AppConfig.JsonOptions());
        try
        {
            await File.WriteAllTextAsync(temp, json, ct);
            File.Move(temp, _peerFilePath, overwrite: true);
        }
        finally
        {
            if (File.Exists(temp))
                File.Delete(temp);
        }
    }

    private async Task MirrorPeersAsync()
    {
        if (_mirroredPeers != null && _managedPeers.SequenceEqual(_mirroredPeers, StringComparer.OrdinalIgnoreCase))
            return;
        try
        {
            await SavePeersAsync(_managedPeers, CancellationToken.None);
            _mirroredPeers = _managedPeers;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            SoloLog.Warn("p2p peer export mirror could not be updated; state snapshot remains authoritative", ("error", ex.Message));
        }
    }

    private PeerRuntime? FindEntry(string peer)
    {
        if (_managed.TryGetValue(peer, out var managed))
            return managed;
        if (_autoManaged.TryGetValue(peer, out var automatic))
            return automatic;
        return _configuredPeer != null && peer.Equals(_configuredPeer, StringComparison.OrdinalIgnoreCase)
            ? _configuredRuntime
            : null;
    }

    private void OnPeerStateChanged(string peer, string state, string? error) =>
        FindEntry(peer)?.SetState(state, error);

    private void OnPeerTcpConnected(string peer, double latencyMs)
    {
        var entry = FindEntry(peer);
        if (entry == null)
            return;
        entry.RecordTcpConnected(latencyMs);
        entry.EnsureInitialProbeRunning(token => RunInitialProbeAsync(entry, token));
    }

    private void OnFastBlockPublished(string peer)
    {
        var entry = FindEntry(peer);
        if (entry == null)
            return;
        if (!entry.RecordFastBlock())
            return;
        if (_managementEnabled)
        {
            Interlocked.Exchange(ref _fastHistoryDirty, 1);
            RequestPeerMaintenance();
        }
    }

    private bool IsConfiguredPeer(string peer) =>
        _configuredPeer != null && peer.Equals(_configuredPeer, StringComparison.OrdinalIgnoreCase);

    private void EnsureNotConfiguredPeer(string peer)
    {
        if (IsConfiguredPeer(peer))
            throw new InvalidOperationException("Peer is already configured as bitcoind.p2p_fast_peer");
    }

    private void EnsureManagementEnabled()
    {
        if (!_managementEnabled)
            throw new InvalidOperationException("P2P-fast peer management is disabled");
    }

    private async Task WaitUntilReadyAsync(CancellationToken ct)
    {
        if (Volatile.Read(ref _started) == 0)
            throw new InvalidOperationException("P2P-fast peer manager is not running");
        await _ready.Task.WaitAsync(ct);
        EnsureRunning();
    }

    private void EnsureRunning()
    {
        if (Volatile.Read(ref _stopping) != 0 || _serviceToken.IsCancellationRequested)
            throw new InvalidOperationException("P2P-fast peer manager is stopping");
    }

    private async Task EnterMutationAsync(CancellationToken ct)
    {
        await _mutationGate.WaitAsync(ct);
        try { EnsureRunning(); }
        catch
        {
            _mutationGate.Release();
            throw;
        }
    }

    private async Task StopAllAsync()
    {
        await _mutationGate.WaitAsync();
        try
        {
            foreach (var entry in _managed.Values.ToArray())
                await StopRuntimeAsync(entry);
            foreach (var entry in _autoManaged.Values.ToArray())
                await StopRuntimeAsync(entry);
            if (_configuredRuntime != null)
                await StopRuntimeAsync(_configuredRuntime);
            if (_managementEnabled && _ready.Task.IsCompletedSuccessfully)
            {
                try
                {
                    await SaveAutoStateAsync(CancellationToken.None);
                    await PromoteFastPeersAsync(CancellationToken.None);
                    await MirrorPeersAsync();
                }
                catch (Exception ex) { SoloLog.Warn("failed to save p2p peer history at shutdown", ("error", ex.Message)); }
            }
            _managed.Clear();
            _autoManaged.Clear();
        }
        finally { _mutationGate.Release(); }
    }

    private static async Task StopRuntimeAsync(PeerRuntime entry) => await entry.StopAsync();

    private static string NormalizeConfiguredPeer(string peer, string network)
    {
        if (string.IsNullOrWhiteSpace(peer))
            throw new ArgumentException("Peer is empty", nameof(peer));
        var endpoint = ParseEndpoint(peer, network, allowDefaultPort: true);
        var host = endpoint.Host.Contains(':') ? $"[{endpoint.Host}]" : endpoint.Host.ToLowerInvariant();
        return $"{host}:{endpoint.Port}";
    }

    private static int DefaultPort(string network) => network.ToLowerInvariant() switch
    {
        "mainnet" or "bitcoin" => 8333,
        "testnet" => 18333,
        "regtest" => 18444,
        _ => throw new InvalidOperationException($"unsupported P2P network: {network}")
    };

    private static bool IsValidHost(string host)
    {
        if (string.IsNullOrWhiteSpace(host) || host.Length > 253 || host.Any(char.IsWhiteSpace))
            return false;
        if (IPAddress.TryParse(host, out _))
            return true;
        return Regex.IsMatch(host, @"^[a-zA-Z0-9_](?:[a-zA-Z0-9_.-]*[a-zA-Z0-9_-])?$");
    }

    private readonly record struct ProbeResult(double MinimumMs, int SuccessfulSamples);

    private sealed class PeerRuntime
    {
        private readonly object _gate = new();
        private readonly bool _exemptFromRetryLimit;
        private CancellationTokenSource? _cts;
        private string _state = "connecting";
        private string? _lastError;
        private string? _probeError;
        private double? _tcpPingMs;
        private int _pingSamples;
        private long _fastBlockCount;
        private long _connectionCount;
        private long _reconnectCount;
        private long _firstConnectedMs;
        private long _connectedSinceMs;
        private long _connectedSinceTimestamp;
        private long _lastConnectedMs;
        private long _lastFastBlockMs;
        private long _autoSelectedMs;
        private long _fixedSinceMs;
        private bool _initialProbeStarted;
        private bool _removalPending;
        private double? _discoveryPingMs;
        private long _retryStartedTimestamp;

        public PeerRuntime(string peer, bool exemptFromRetryLimit = false)
        {
            Peer = peer;
            _exemptFromRetryLimit = exemptFromRetryLimit;
        }

        public string Peer { get; }
        public Task? ConnectionTask { get; set; }
        public Task? ProbeTask { get; private set; }

        public bool TryReserveTimeoutRemoval(long nowMs, int inactiveHours, bool isAuto)
        {
            lock (_gate)
            {
                if (_removalPending || _exemptFromRetryLimit)
                    return false;
                var retryExpired = _state != "connected" &&
                    HasPeerRetryLimitElapsed(_retryStartedTimestamp, Stopwatch.GetTimestamp(), PeerConnectionRetryLimit);
                var inactive = (!isAuto || _fastBlockCount == 0) && HasPeerBecomeInactive(
                    _lastFastBlockMs, isAuto ? _autoSelectedMs : _fixedSinceMs, nowMs, inactiveHours);
                if (!retryExpired && !inactive)
                    return false;
                _removalPending = true;
                return true;
            }
        }

        public bool TryReserveAutoRotation()
        {
            lock (_gate)
            {
                if (_removalPending || _fastBlockCount > 0)
                    return false;
                _removalPending = true;
                return true;
            }
        }

        public void ReserveRemoval()
        {
            lock (_gate)
                _removalPending = true;
        }

        public void CancelRemoval()
        {
            lock (_gate)
                _removalPending = false;
        }

        public bool TryStart(CancellationToken serviceToken, Action<PeerRuntime, CancellationToken> start)
        {
            lock (_gate)
            {
                if (_cts is { IsCancellationRequested: false })
                    return false;
                _cts?.Dispose();
                _cts = CancellationTokenSource.CreateLinkedTokenSource(serviceToken);
                start(this, _cts.Token);
                return true;
            }
        }

        public async Task StopAsync()
        {
            Task? connection;
            Task? probe;
            CancellationTokenSource? cts;
            lock (_gate)
            {
                cts = _cts;
                if (cts == null)
                    return;
                connection = ConnectionTask;
                probe = ProbeTask;
                _cts = null;
                ConnectionTask = null;
                ProbeTask = null;
            }

            try
            {
                cts.Cancel();
                await Task.WhenAll(new[] { connection, probe }.OfType<Task>());
            }
            catch (OperationCanceledException) { }
            catch (Exception ex) { SoloLog.Debug("p2p peer stopped", ("peer", Peer), ("error", ex.Message)); }
            finally { cts.Dispose(); }
        }

        public void EnsureInitialProbeRunning(Func<CancellationToken, Task> start)
        {
            lock (_gate)
            {
                if (_cts is not { IsCancellationRequested: false } cts || _initialProbeStarted)
                    return;
                _initialProbeStarted = true;
                ProbeTask = start(cts.Token);
            }
        }

        public void SetState(string state, string? error)
        {
            lock (_gate)
            {
                var nowTimestamp = Stopwatch.GetTimestamp();
                if (state == "connecting" && _retryStartedTimestamp == 0)
                    _retryStartedTimestamp = nowTimestamp;
                else if (state == "failed" && _state == "connected")
                {
                    _retryStartedTimestamp = GetRetryStartedTimestampAfterDisconnect(
                        _retryStartedTimestamp,
                        _connectedSinceTimestamp,
                        nowTimestamp,
                        PeerConnectionRetryLimit);
                }

                if (state == "connecting" && _state is ("failed" or "reconnecting" or "connected"))
                    _reconnectCount++;
                _state = state;
                if (error != null)
                    _lastError = error;
                else if (state == "connected")
                    _lastError = null;

                if (state == "connected")
                {
                    _connectedSinceTimestamp = nowTimestamp;
                    var now = UtcNowMs();
                    _connectedSinceMs = now;
                    _lastConnectedMs = now;
                    if (_firstConnectedMs == 0)
                        _firstConnectedMs = now;
                }
                else if (state is "connecting" or "failed" or "reconnecting" or "handshaking")
                {
                    _connectedSinceMs = 0;
                    if (state == "failed")
                        _connectedSinceTimestamp = 0;
                }
            }
        }

        public void SetPing(double? latencyMs, int samples, string? error)
        {
            lock (_gate)
            {
                _tcpPingMs = latencyMs.HasValue ? Math.Round(latencyMs.Value, 2) : null;
                _pingSamples = samples;
                _probeError = error;
            }
        }

        public void RecordTcpConnected(double latencyMs)
        {
            lock (_gate)
            {
                _connectionCount++;
                var now = UtcNowMs();
                _lastConnectedMs = now;
                _discoveryPingMs = Math.Round(latencyMs, 2);
                if (_pingSamples == 0 || !_tcpPingMs.HasValue)
                    _tcpPingMs = Math.Round(latencyMs, 2);
            }
        }

        public bool RecordFastBlock()
        {
            lock (_gate)
            {
                _fastBlockCount++;
                _lastFastBlockMs = UtcNowMs();
                return !_removalPending;
            }
        }

        public void RestoreFastHistory(long count, long lastFastBlockMs)
        {
            lock (_gate)
            {
                _fastBlockCount = count;
                _lastFastBlockMs = lastFastBlockMs;
            }
        }

        public void SetAutoSelected(long selectedMs, double? discoveryPingMs)
        {
            lock (_gate)
            {
                _autoSelectedMs = selectedMs;
                _discoveryPingMs = discoveryPingMs;
            }
        }

        public void SetFixedSince(long fixedSinceMs)
        {
            lock (_gate)
                _fixedSinceMs = fixedSinceMs;
        }

        public void SetDiscoveryPing(double? discoveryPingMs)
        {
            if (!discoveryPingMs.HasValue)
                return;
            lock (_gate)
                _discoveryPingMs = discoveryPingMs;
        }

        public P2pFastPeerSnapshot Snapshot(bool isManaged, bool isConfigured, bool isActive, bool isAuto = false)
        {
            lock (_gate)
            {
                return new P2pFastPeerSnapshot(
                    Peer,
                    isManaged,
                    isConfigured,
                    isAuto,
                    isActive,
                    _state,
                    _tcpPingMs,
                    _pingSamples,
                    _fastBlockCount,
                    _connectionCount,
                    _reconnectCount,
                    _firstConnectedMs,
                    _connectedSinceMs,
                    _lastConnectedMs,
                    _lastError,
                    _probeError,
                    _lastFastBlockMs,
                    _autoSelectedMs,
                    _discoveryPingMs)
                {
                    FixedSinceMs = _fixedSinceMs
                };
            }
        }

        private static long UtcNowMs() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    }
}

public sealed record P2pFastPeerSnapshot(
    string Peer,
    bool IsManaged,
    bool IsConfigured,
    bool IsAuto,
    bool IsActive,
    string State,
    double? TcpPingMs,
    int PingSamples,
    long FastBlockCount,
    long ConnectionCount,
    long ReconnectCount,
    long FirstConnectedMs,
    long ConnectedSinceMs,
    long LastConnectedMs,
    string? LastError,
    string? ProbeError,
    long LastFastBlockMs,
    long AutoSelectedMs,
    double? DiscoveryPingMs)
{
    public int FastRank { get; set; }
    public long FixedSinceMs { get; init; }
}

public sealed record P2pFastAutoSettings(
    bool Enabled,
    int TargetPeers,
    int InactiveHours,
    bool EnableIpv6 = false,
    int FixedInactiveHours = 24)
{
    public static P2pFastAutoSettings Default { get; } = new(true, 30, 24, false);
}

public sealed record P2pFastAutoStatus(
    P2pFastAutoSettings Settings,
    bool Available,
    int ActivePeers,
    int BlacklistedPeers,
    string[] BlacklistedPeerSample,
    int CandidatePeers,
    long LastDiscoveryMs,
    string? LastError);

internal sealed record PersistedAutoPeerState(
    P2pFastAutoSettings? Settings,
    string[]? BlacklistedPeers,
    PersistedAutoPeerRecord[]? PeerHistory)
{
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public PersistedAutoCooldown[]? Cooldowns { get; init; }
    public PersistedFixedPeerRecord[]? FixedPeerHistory { get; init; }
    public string[]? FixedPeers { get; init; }
}

internal sealed record PersistedFixedPeerRecord(
    string Peer,
    long FastBlockCount,
    long LastFastBlockMs,
    long FixedSinceMs);

internal sealed record PersistedAutoCooldown(string Peer, string RetryAfterUtc);

internal sealed record PersistedAutoPeerRecord(
    string Peer,
    long FastBlockCount,
    long LastFastBlockMs,
    long AutoSelectedMs);

internal readonly record struct AutoPeerCandidate(
    string Peer,
    double? PingMs,
    long AddressTimeMs,
    int SourcePriority);
