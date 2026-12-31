using Confluent.Kafka;

namespace ConsultaProcessor;

public sealed class Item(ConsumeResult<Ignore, string> msg)
{
    public ConsumeResult<Ignore, string> Msg { get; } = msg;
    public bool Concluido { get; set; }
}

/// Só avança o offset quando todas as mensagens anteriores da partição terminaram.
public sealed class OffsetTracker
{
    private readonly Lock _lock = new();
    private readonly Dictionary<TopicPartition, Queue<Item>> _pendentes = [];

    public void Registrar(Item item)
    {
        lock (_lock)
        {
            var tp = item.Msg.TopicPartition;
            if (!_pendentes.TryGetValue(tp, out var fila)) _pendentes[tp] = fila = new();
            fila.Enqueue(item);
        }
    }

    public void Concluir(Item item, IConsumer<Ignore, string> consumer)
    {
        lock (_lock)
        {
            item.Concluido = true;
            if (!_pendentes.TryGetValue(item.Msg.TopicPartition, out var fila)) return;

            Item? ultimo = null;
            while (fila.TryPeek(out var i) && i.Concluido) ultimo = fila.Dequeue();
            if (ultimo is null) return;

            try
            {
                consumer.StoreOffset(new TopicPartitionOffset(
                    ultimo.Msg.TopicPartition, ultimo.Msg.Offset + 1));
            }
            catch (KafkaException) { /* partição revogada: será reprocessada */ }
        }
    }

    public void Remover(IEnumerable<TopicPartitionOffset> particoes)
    {
        lock (_lock)
            foreach (var p in particoes) _pendentes.Remove(p.TopicPartition);
    }
}
