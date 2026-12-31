using System.Diagnostics;

namespace ConsultaProcessor;

/// Garante no máximo <limite> inícios de chamada em qualquer intervalo <janela>.
public sealed class JanelaDeslizanteLimiter(int limite, TimeSpan janela)
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Queue<long> _inicios = new();
    private long _pausadoAte;

    public async Task AguardarAsync(CancellationToken ct)
    {
        await _gate.WaitAsync(ct);
        try
        {
            while (true)
            {
                var agora = Stopwatch.GetTimestamp();
                while (_inicios.TryPeek(out var t) && Stopwatch.GetElapsedTime(t, agora) >= janela)
                    _inicios.Dequeue();

                var pausa = Stopwatch.GetElapsedTime(agora, Interlocked.Read(ref _pausadoAte));
                if (pausa <= TimeSpan.Zero && _inicios.Count < limite)
                {
                    _inicios.Enqueue(agora);
                    return;
                }

                var espera = pausa > TimeSpan.Zero
                    ? pausa
                    : janela - Stopwatch.GetElapsedTime(_inicios.Peek(), agora);
                await Task.Delay(espera + TimeSpan.FromMilliseconds(1), ct);
            }
        }
        finally { _gate.Release(); }
    }

    public void Pausar(TimeSpan duracao) => Interlocked.Exchange(ref _pausadoAte,
        Stopwatch.GetTimestamp() + (long)(duracao.TotalSeconds * Stopwatch.Frequency));
}
