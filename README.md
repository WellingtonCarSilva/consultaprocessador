# ConsultaProcessor

Consome solicitações de consulta do Kafka e chama o fornecedor que possui um limite de 25 req/s.

## Fluxo

    Kafka "consultas" -> consumidor -> Channel (50) -> workers -> limitador -> fornecedor
                                                                      falha -> "consultas.dlq"
    fornecedor -> Channel (500) -> workers de webhook -> solicitante

## Lógica

1. **Kafka como fila.** Guarda o excedente de forma durável e evita ficar consultando um banco (polling).
2. **Channel limitado (backpressure).** Com 50 itens na memória, o consumidor para de ler. O restante espera no Kafka.
3. **Workers em paralelo (TPL).** A concorrência necessária é vazão x latência: a 25 req/s e 400 ms por chamada, são cerca de 10 chamadas simultâneas. Os 50 workers dão folga para até ~2 s de latência.
4. **Janela deslizante.** No máximo 25 chamadas *iniciadas* em qualquer intervalo de 1,02 s (~24,5 req/s). Com o sistema ocioso, até 25 solicitações saem imediatamente, o que reduz o tempo de resposta. As novas tentativas também contam no limite.
5. **Offsets em ordem.** As chamadas terminam fora de ordem, então o offset só avança até a última mensagem sem pendências anteriores.
6. **Falhas.** São 3 tentativas, com timeout de 5 s. Um HTTP 429 pausa todos os workers por 1 s. Falhas definitivas vão para a DLQ.

## Tempo de resposta esperado

Para N solicitações que chegam juntas, a última começa após cerca de `(ceil(N/25) - 1) x 1,02 s`. Com 100, são ~3 s; com 1.000, ~40 s.

## Webhook

Depois da consulta, o resultado vai para um segundo Channel, com 20 workers próprios. São 3 tentativas de `POST` para o `callbackUrl`, com o cabeçalho `Idempotency-Key`. O offset só é confirmado após a entrega ou o envio para a DLQ. Se o webhook ficar lento por muito tempo, o Channel (500) enche e o consumo desacelera.

Corpo enviado: `{"id","clienteId","status":"sucesso|erro","dados"}`

Só são aceitos hosts listados em `Webhook:HostsPermitidos` (`appsettings.json`). Em produção, use HTTPS e assine o corpo (HMAC).

## Como executar

Requer SDK do .NET 11 e Docker. Na pasta da solution:

    docker compose up -d --wait
    dotnet build ConsultaProcessor.slnx

Terminal 1 (recebe os webhooks):

    dotnet run --project src/WebhookReceiver

Terminal 2 (processador, que cria os tópicos):

    dotnet run --project src/ConsultaProcessor

Terminal 3 (gera 100 solicitações, em bash):

    seq 100 | sed 's|.*|{"id":"&","clienteId":"c&","callbackUrl":"http://localhost:5080/webhook"}|' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic consultas

## Limites desta versão

- **Uma instância.** O limitador é local. Com várias, divida o `RateLimit` ou use um limitador distribuído.
- **Entrega "pelo menos uma vez".** O solicitante deve ignorar `id` repetido.
- **Fornecedor simulado.** Implemente `IFornecedorClient` com a chamada real.
