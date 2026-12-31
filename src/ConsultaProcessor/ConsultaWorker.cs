using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace ConsultaProcessor;

public sealed class ConsultaWorker(
    IFornecedorClient fornecedor, WebhookSender webhook, IConfiguration config, ILogger<ConsultaWorker> log) : BackgroundService
{
    private readonly OffsetTracker _offsets = new();
    // Margem de 20 ms contra variação de rede.
    private readonly JanelaDeslizanteLimiter _limiter = new(
        config.GetValue("RateLimit", 25), TimeSpan.FromMilliseconds(1020));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        var servidor = config["Kafka:Servidor"] ?? "localhost:9092";
        var topico = config["Kafka:Topico"] ?? "consultas";

        //Cria os tópicos no kafka, tanto de consulta quanto o dlq
        await CriarTopicosAsync(servidor, topico, topico + ".dlq");

        //instancia o consumer do kafka
        using var consumer = new ConsumerBuilder<Ignore, string>(new ConsumerConfig
            {
                BootstrapServers = servidor,
                GroupId = "consulta-processor",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true,
                EnableAutoOffsetStore = false
            })
            .SetPartitionsRevokedHandler((_, p) => _offsets.Remover(p))
            .Build();

        //instancia o produtor do topico dlq
        using var dlq = new ProducerBuilder<Null, string>(
            new ProducerConfig { BootstrapServers = servidor, Acks = Acks.All }).Build();

        //cria um canal em memória para processamento dos itens pendentes
        var canalProcessador = Channel.CreateBounded<Item>(new BoundedChannelOptions(50)
        {
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait
        });


        // Etapa separada: webhook lento não ocupa os workers que consomem o rate limit.
        
        //cria um canal para envio da resposta do webhook para quem solicitou o processamento,
        //esse canal fica apartado pois o limite de consultas por segundo é apenas na integração com o fornecedor
        var canalWebhook = Channel.CreateBounded<(Item Item, Resposta Resposta, string Url)>(500);

        using var falha = new CancellationTokenSource();
        using var abortar = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, falha.Token);

        //funcão que será usada para a consulta e retorno do webhook
        Task[] Iniciar(int quantidade, Func<Task> trabalho) => Enumerable.Range(0, quantidade)
            .Select(_ => Task.Run(async () =>
            {
                try { await trabalho(); }
                catch { falha.Cancel(); throw; }           }))
            .ToArray();

        //50 workers que consomem o canalProcessador e consultam o fornecedor
        var consultasTasks = Iniciar(config.GetValue("Workers", 50), async () =>
        {
            //lê todos os itens pendentes no canal de processamento de consultas
            await foreach (var item in canalProcessador.Reader.ReadAllAsync(falha.Token))
            {
                //realiza consulta por consulta considerando cada worker, podendo ter até 50 em paralelo
                var (s, resposta) = await ConsultarAsync(item, dlq, topico + ".dlq");
                //mensagem inválida (já enviada à DLQ): conclui, pois não há webhook a enviar
                if (s is null) _offsets.Concluir(item, consumer);
                //se processou com sucesso ou erro, inclui fila de envios de webhook
                else await canalWebhook.Writer.WriteAsync((item, resposta!, s.CallbackUrl), falha.Token);
            }
        });

        //20 workers que consomem o canalWebhook e enviam a resposta ao solicitante
        var webhooksTasks = Iniciar(config.GetValue("Webhook:Workers", 20), async () =>
        {
            await foreach (var (item, resposta, url) in canalWebhook.Reader.ReadAllAsync(falha.Token))
            {
                //Se houve falha no envio do webhook envia para o topico dlq
                if (!await webhook.EnviarAsync(url, resposta))
                    await EnviarDlqAsync(item, dlq, topico + ".dlq");
                //Marca o item como concluido
                _offsets.Concluir(item, consumer);
            }
        });

        //consumidor se inscreve no tópico do kafka com as mensagens pendentes de processamento
        consumer.Subscribe(topico);
        try
        {
            while (!abortar.IsCancellationRequested)
            {
                try
                {
                    //obtém a mensagem no tópico kafka para processamento
                    var item = new Item(consumer.Consume(abortar.Token));
                    //registra o item como pendente
                    _offsets.Registrar(item);
                    //adiciona no canal para processar a consulta junto ao fornecedor
                    //este canal limita quantos itens ficam esperando 
                    //uma vez cheio ele impede que novas mensagens sejam obtidas do kafka
                    await canalProcessador.Writer.WriteAsync(item, abortar.Token); // backpressure
                }
                catch (ConsumeException e) when (!e.Error.IsFatal)
                {
                    log.LogWarning("Erro de consumo: {Erro}", e.Error.Reason);
                }
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            //impede que novos itens sejam escritos no canal de processamento
            canalProcessador.Writer.Complete();
            try
            {
                //aguarda o processamento dos workers
                try { await Task.WhenAll(consultasTasks); }
                finally
                {
                    //impede que novos itens sejam escritos no canal de envios de webhook
                    canalWebhook.Writer.Complete();
                    //aguarda o processamento dos workers de envio para o webhook
                    await Task.WhenAll(webhooksTasks);
                }
            }
            //fecha a comunicação do consumidor com o kafka
            finally { consumer.Close(); }
        }
    }

    private async Task<(Solicitacao?, Resposta?)> ConsultarAsync(
        Item item, IProducer<Null, string> dlq, string topicoDlq)
    {
        Solicitacao solicitacao;
        try
        {
            solicitacao = JsonSerializer.Deserialize<Solicitacao>(
                item.Msg.Message.Value, JsonSerializerOptions.Web)
                ?? throw new JsonException("Mensagem vazia");
            if (solicitacao.Id is null || solicitacao.ClienteId is null || solicitacao.CallbackUrl is null)
                throw new JsonException("Campos obrigatórios ausentes");
        }
        catch (JsonException e)
        {
            log.LogError(e, "Mensagem inválida");
            await EnviarDlqAsync(item, dlq, topicoDlq);
            return (null, null);
        }

        //realiza até 3 tentativas para consulta da solicitação junto ao fornecedor, caso não tenha sucesso, envia para o tópico dlq
        // e devolve uma mensagem de erro para o webhook
        for (var tentativa = 1; ; tentativa++)
        {
            //o _limiter é o responsável por controlar o limite de requisições por segundo
            await _limiter.AguardarAsync(CancellationToken.None);
            try
            {
                var cronometro = Stopwatch.StartNew();
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                var dados = await fornecedor.ConsultarAsync(solicitacao, timeout.Token);
                log.LogInformation("{Id} consultado em {Ms} ms", solicitacao.Id, cronometro.ElapsedMilliseconds);
                return (solicitacao, new Resposta(solicitacao.Id, solicitacao.ClienteId, "sucesso", dados));
            }
            catch (Exception e) when (tentativa < 3)
            {
                log.LogWarning("{Id}: tentativa {N} falhou: {Erro}", solicitacao.Id, tentativa, e.Message);
                if (e is LimiteExcedidoException) _limiter.Pausar(TimeSpan.FromSeconds(1));
                else await Task.Delay(200 * tentativa);
            }
            catch (Exception e)
            {
                log.LogError(e, "{Id}: falha definitiva", solicitacao.Id);
                await EnviarDlqAsync(item, dlq, topicoDlq);
                return (solicitacao, new Resposta(solicitacao.Id, solicitacao.ClienteId, "erro", null));
            }
        }
    }

    private static Task EnviarDlqAsync(Item item, IProducer<Null, string> dlq, string topico) =>
        dlq.ProduceAsync(topico, new Message<Null, string> { Value = item.Msg.Message.Value });

    private static async Task CriarTopicosAsync(string servidor, params string[] nomes)
    {
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = servidor }).Build();
        try
        {
            await admin.CreateTopicsAsync(nomes.Select(n =>
                new TopicSpecification { Name = n, NumPartitions = 3, ReplicationFactor = 1 }));
        }
        catch (CreateTopicsException e) when (e.Results.All(r =>
            r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists)) { }
    }
}
