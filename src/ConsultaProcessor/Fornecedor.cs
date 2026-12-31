namespace ConsultaProcessor;

public record Solicitacao(string Id, string ClienteId, string CallbackUrl);

public record Resposta(string Id, string ClienteId, string Status, object? Dados);

public class LimiteExcedidoException : Exception;

public interface IFornecedorClient
{
    Task<object> ConsultarAsync(Solicitacao s, CancellationToken ct);
}

// Troque pela chamada real (HttpClient), lançando LimiteExcedidoException no HTTP 429.
public class FornecedorSimulado : IFornecedorClient
{
    public async Task<object> ConsultarAsync(Solicitacao s, CancellationToken ct)
    {
        await Task.Delay(Random.Shared.Next(100, 400), ct);
        return new { nome = $"Cliente {s.ClienteId}" };
    }
}
