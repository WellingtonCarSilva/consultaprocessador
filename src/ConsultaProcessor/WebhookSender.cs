using System.Net.Http.Json;

namespace ConsultaProcessor;

public sealed class WebhookSender(IConfiguration config, ILogger<WebhookSender> log)
{
    private readonly HttpClient _http = new(new SocketsHttpHandler
    {
        AllowAutoRedirect = false,
        PooledConnectionLifetime = TimeSpan.FromMinutes(2)
    }) { Timeout = TimeSpan.FromSeconds(5) };

    private readonly string[] _hosts =
        config.GetSection("Webhook:HostsPermitidos").Get<string[]>() ?? [];

    public async Task<bool> EnviarAsync(string url, Resposta resposta)
    {
        // Evita que a mensagem faça o serviço chamar endereços não autorizados (SSRF).
        if (!Uri.TryCreate(url, UriKind.Absolute, out var uri)
            || uri.Scheme is not ("http" or "https")
            || !_hosts.Contains(uri.Host, StringComparer.OrdinalIgnoreCase))
        {
            log.LogWarning("{Id}: callback não permitido", resposta.Id);
            return false;
        }

        for (var tentativa = 1; tentativa <= 3; tentativa++)
        {
            try
            {
                using var req = new HttpRequestMessage(HttpMethod.Post, uri)
                    { Content = JsonContent.Create(resposta) };
                req.Headers.TryAddWithoutValidation("Idempotency-Key", resposta.Id);
                using var res = await _http.SendAsync(req);
                if (res.IsSuccessStatusCode) return true;
                log.LogWarning("{Id}: webhook retornou {Status}", resposta.Id, (int)res.StatusCode);
            }
            catch (Exception e) when (e is HttpRequestException or TaskCanceledException)
            {
                log.LogWarning("{Id}: webhook falhou: {Erro}", resposta.Id, e.Message);
            }
            if (tentativa < 3) await Task.Delay(500 * tentativa);
        }
        return false;
    }
}
