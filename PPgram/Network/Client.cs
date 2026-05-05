using System;
using System.IO;
using System.Net.Quic;
using System.Net.Sockets;
using System.Runtime.Versioning;
using System.Threading;
using System.Threading.Tasks;
using Google.Protobuf;
using PPgram.Logging;
using PPgram.Protobuf;

namespace PPgram.Network;

public sealed record ReconnectAttemptInfo(Exception? LastError, DateTimeOffset NextReconnectAtLocal);

[SupportedOSPlatform("linux")]
[SupportedOSPlatform("macos")]
[SupportedOSPlatform("windows")]
public sealed class PPClient(PPTransport transport) : IAsyncDisposable
{
    private readonly PPTransport _transport = transport;
    private readonly Lock _reconnectLock = new();
    private CancellationTokenSource? _reconnectLoopCts;
    private CancellationTokenSource? _reconnectDelayWakeCts;
    private Task? _reconnectLoopTask;
    private bool _isWaitingForReconnectDelay;
    private bool _disposed;
    public bool IsConnected => _transport.IsConnected;
    public ReconnectAttemptInfo? LastReconnectAttemptInfo { get; private set; }
    public event Action<ReconnectAttemptInfo?>? ReconnectAttemptChanged;

    public async Task ConnectAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        EnsureConnectLoopStarted();
        if (IsConnected)
        {
            return;
        }

        try
        {
            await _transport.ConnectAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex) when (IsNetworkFailure(ex))
        {
            AppLog.Warning("PPClient", $"Initial connect failed: {ex.Message}. Connect loop will retry.");
        }
    }

    public Task DisconnectAsync(long errorCode = 0, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _transport.DisconnectAsync(errorCode, cancellationToken);
    }

    public bool ForceReconnectNow()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        EnsureConnectLoopStarted();

        CancellationTokenSource? delayWakeCts = null;
        lock (_reconnectLock)
        {
            if (!_isWaitingForReconnectDelay)
            {
                return false;
            }

            delayWakeCts = _reconnectDelayWakeCts;
        }

        delayWakeCts?.Cancel();
        return true;
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        await StopConnectLoopAsync();
        await _transport.DisposeAsync();
    }

    public async Task<(ResponseEnvelope Envelope, TResponse? Response)> RequestAsync<TRequest, TResponse>(
        string op,
        TRequest? request = null,
        CancellationToken cancellationToken = default)
        where TRequest : class, IMessage
        where TResponse : class, IMessage<TResponse>, new()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!IsConnected)
        {
            throw new PPNetworkException($"Network failure during request '{op}'. Client is not connected.");
        }

        try
        {
            return await _transport.RequestAsync<TRequest, TResponse>(op, request, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex) when (IsNetworkFailure(ex))
        {
            throw new PPNetworkException(
                $"Network failure during request '{op}'. Connection or stream was closed.",
                ex);
        }
    }

    private static bool IsNetworkFailure(Exception ex)
    {
        return ex is SocketException
            || ex.InnerException is SocketException
            || ex is QuicException
            || ex is EndOfStreamException
            || ex is IOException
            || (ex is InvalidOperationException ioe && ioe.Message.Contains("not connected", StringComparison.OrdinalIgnoreCase));
    }

    private void EnsureConnectLoopStarted()
    {
        CancellationTokenSource? ctsToStart = null;
        lock (_reconnectLock)
        {
            if (_reconnectLoopTask is not null)
            {
                return;
            }

            ctsToStart = new CancellationTokenSource();
            _reconnectLoopCts = ctsToStart;
        }

        _reconnectLoopTask = Task.Run(() => ConnectLoopAsync(ctsToStart.Token), CancellationToken.None);
    }

    private async Task ConnectLoopAsync(CancellationToken cancellationToken)
    {
        var delay = TimeSpan.FromSeconds(1);
        var maxDelay = TimeSpan.FromSeconds(10);
        Exception? lastError;

        while (!cancellationToken.IsCancellationRequested && !_disposed)
        {
            try
            {
                if (!IsConnected)
                {
                    await _transport.ConnectAsync(cancellationToken);
                    AppLog.Info("PPClient", "Connection established.");
                    lastError = null;
                    PublishReconnectAttemptInfo(null);
                    delay = TimeSpan.FromSeconds(1);
                }

                await Task.Delay(TimeSpan.FromSeconds(1), cancellationToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                lastError = ex;
                var nextAt = DateTimeOffset.UtcNow + delay;
                var attemptInfo = new ReconnectAttemptInfo(lastError, nextAt.ToLocalTime());
                PublishReconnectAttemptInfo(attemptInfo);
                if (IsNetworkFailure(ex))
                {
                    AppLog.Warning("PPClient", $"Connect attempt failed: {ex.Message}. Next attempt at {attemptInfo.NextReconnectAtLocal:yyyy-MM-ddTHH:mm:sszzz}.");
                }
                else
                {
                    AppLog.Error("PPClient", $"Unexpected connect-loop failure. Next attempt at {attemptInfo.NextReconnectAtLocal:yyyy-MM-ddTHH:mm:sszzz}.", ex);
                }

                using var delayWakeCts = new CancellationTokenSource();
                CancellationTokenSource? priorDelayWakeCts;
                lock (_reconnectLock)
                {
                    priorDelayWakeCts = _reconnectDelayWakeCts;
                    _reconnectDelayWakeCts = delayWakeCts;
                    _isWaitingForReconnectDelay = true;
                }

                priorDelayWakeCts?.Dispose();
                try
                {
                    using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(
                        cancellationToken,
                        delayWakeCts.Token);
                    await Task.Delay(delay, delayCts.Token);
                }
                catch (OperationCanceledException) when (delayWakeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    AppLog.Info("PPClient", "Reconnect delay interrupted by ForceReconnectNow.");
                }
                finally
                {
                    lock (_reconnectLock)
                    {
                        if (ReferenceEquals(_reconnectDelayWakeCts, delayWakeCts))
                        {
                            _reconnectDelayWakeCts = null;
                        }

                        _isWaitingForReconnectDelay = false;
                    }
                }

                var nextDelaySeconds = Math.Min(delay.TotalSeconds * 2, maxDelay.TotalSeconds);
                delay = TimeSpan.FromSeconds(nextDelaySeconds);
            }
        }
    }

    private void PublishReconnectAttemptInfo(ReconnectAttemptInfo? info)
    {
        LastReconnectAttemptInfo = info;
        ReconnectAttemptChanged?.Invoke(info);
    }

    private async Task StopConnectLoopAsync()
    {
        Task? loopTask;
        CancellationTokenSource? cts;
        lock (_reconnectLock)
        {
            loopTask = _reconnectLoopTask;
            cts = _reconnectLoopCts;
            _reconnectLoopTask = null;
            _reconnectLoopCts = null;
        }

        if (cts is not null)
        {
            cts.Cancel();
            cts.Dispose();
        }

        CancellationTokenSource? delayWakeCts;
        lock (_reconnectLock)
        {
            delayWakeCts = _reconnectDelayWakeCts;
            _reconnectDelayWakeCts = null;
            _isWaitingForReconnectDelay = false;
        }
        if (delayWakeCts is not null)
        {
            delayWakeCts.Cancel();
            delayWakeCts.Dispose();
        }

        if (loopTask is not null)
        {
            try
            {
                await loopTask;
            }
            catch (OperationCanceledException)
            {
            }
        }
    }
}
