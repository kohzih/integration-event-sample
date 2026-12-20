using System.Text.Json;

// ============================================================
// 第20問の選択肢C：
// 内部のドメインイベントをそのまま公開せず、外部公開用の
// 統合イベントに変換し、必要な項目とイベントID・版数だけを
// 安定した形式で送る。
//
// 送信側（生産管理システム）と受信側（出荷システム）を、
// 名前空間で分けて1つのプログラムに収めたサンプルです。
// ============================================================

// ---------- 送信側：生産管理システム ----------

// 生産指示集約。完了すると内部用のドメインイベントを記録する。
var order = new Production.ProductionOrder(
    orderNo: "MO-2026-001",
    plannedQuantity: 120,
    completedQuantity: 118);

// ユースケース：完了登録とOutboxへの記録を行う。
// 実務では集約の保存とOutboxへの記録を同じトランザクションで行う。
var outbox = new List<Production.OutboxMessage>();
var useCase = new Production.CompleteProductionUseCase(outbox);
useCase.Execute(order);

Console.WriteLine("== 生産管理システム：生産完了を登録しました ==");
Console.WriteLine($"製造番号: {order.OrderNo} / 状態: {order.Status}");
Console.WriteLine();

// 中継処理：Outboxの未送信メッセージをキューへ送る。
// 実務では定期実行の別プロセス。ここではメモリ上のキューで代用する。
var queue = new Queue<string>();
foreach (var message in outbox.Where(m => !m.Sent))
{
    queue.Enqueue(message.Json);
    message.Sent = true;
    Console.WriteLine("== 中継処理：統合イベントをキューへ送信 ==");
    Console.WriteLine(message.Json);
    Console.WriteLine();
}

// ---------- 受信側：出荷システム ----------

var handler = new Shipping.ProductionCompletedHandler();

// キューは同じメッセージを再送することがあるので、2回配信して確認する。
var json = queue.Dequeue();
handler.Handle(json);
handler.Handle(json); // 再送分：イベントIDで重複を弾く

Console.WriteLine("== 出荷システム：処理結果 ==");
foreach (var plan in handler.ShipmentPlans)
{
    Console.WriteLine(
        $"出荷予定: {plan.OrderNo} / 数量: {plan.Quantity} / 完了日時: {plan.CompletedAt:yyyy-MM-dd HH:mm}");
}

Console.WriteLine();
Console.WriteLine(handler.ShipmentPlans.Count == 1
    ? "OK：再送されても出荷予定は1件だけ登録されました。"
    : "NG：出荷予定が二重登録されています。");

return handler.ShipmentPlans.Count == 1 ? 0 : 1;

namespace Production
{
    // 内部用ドメインイベント。生産管理システムの都合で自由に変更してよい。
    // PlannedQuantity のような内部情報も含む。
    public sealed record ProductionCompleted(
        string OrderNo,
        int PlannedQuantity,
        int CompletedQuantity,
        DateTime CompletedAt);

    // 外部公開用の統合イベント。出荷システムとの約束として安定させる。
    // 必要な項目と、重複判定用のEventId、形式のVersionだけを持つ。
    public sealed record ProductionCompletedIntegrationEvent(
        Guid EventId,
        int Version,
        string OrderNo,
        int CompletedQuantity,
        DateTime CompletedAt);

    public enum ProductionStatus
    {
        InProgress,
        Completed,
    }

    public sealed class ProductionOrder
    {
        private readonly List<object> _domainEvents = new();

        public ProductionOrder(
            string orderNo, int plannedQuantity, int completedQuantity)
        {
            OrderNo = orderNo;
            PlannedQuantity = plannedQuantity;
            CompletedQuantity = completedQuantity;
            Status = ProductionStatus.InProgress;
        }

        public string OrderNo { get; }
        public int PlannedQuantity { get; }
        public int CompletedQuantity { get; }
        public ProductionStatus Status { get; private set; }
        public IReadOnlyList<object> DomainEvents => _domainEvents;

        public void Complete(DateTime completedAt)
        {
            Status = ProductionStatus.Completed;
            _domainEvents.Add(new ProductionCompleted(
                OrderNo, PlannedQuantity, CompletedQuantity, completedAt));
        }
    }

    // Outboxの1行。実務ではDBテーブルにJSONで保存する。
    public sealed class OutboxMessage
    {
        public required string Json { get; init; }
        public bool Sent { get; set; }
    }

    public sealed class CompleteProductionUseCase
    {
        private readonly List<OutboxMessage> _outbox;

        public CompleteProductionUseCase(List<OutboxMessage> outbox)
            => _outbox = outbox;

        public void Execute(ProductionOrder order)
        {
            order.Complete(DateTime.Now);

            foreach (var domainEvent in order.DomainEvents)
            {
                if (domainEvent is not ProductionCompleted completed)
                    continue;

                // 境界で統合イベントへ変換する。
                // 内部モデルが変わっても、ここで吸収すれば外部形式は変わらない。
                var integrationEvent =
                    new ProductionCompletedIntegrationEvent(
                        EventId: Guid.NewGuid(),
                        Version: 1,
                        OrderNo: completed.OrderNo,
                        CompletedQuantity: completed.CompletedQuantity,
                        CompletedAt: completed.CompletedAt);

                // まだ送らず、Outboxに保存するだけ。
                // EventIdはこの時点で固定されるので、再送しても同じIDで届く。
                _outbox.Add(new OutboxMessage
                {
                    Json = JsonSerializer.Serialize(integrationEvent),
                });
            }
        }
    }
}

namespace Shipping
{
    // 受信側で定義する自分のクラス。送信側のクラスは参照しない。
    // JSONの形式だけが、両システムの約束になる。
    public sealed record ProductionCompletedIntegrationEvent(
        Guid EventId,
        int Version,
        string OrderNo,
        int CompletedQuantity,
        DateTime CompletedAt);

    // 出荷システム側のモデル。受信クラスをそのまま業務に使わず変換する。
    public sealed record ShipmentPlan(
        string OrderNo,
        int Quantity,
        DateTime CompletedAt);

    public sealed class ProductionCompletedHandler
    {
        // 処理済みイベントID。実務ではDBテーブルに記録する。
        private readonly HashSet<Guid> _processedEventIds = new();
        private readonly List<ShipmentPlan> _shipmentPlans = new();

        public IReadOnlyList<ShipmentPlan> ShipmentPlans => _shipmentPlans;

        public void Handle(string messageJson)
        {
            var evt = JsonSerializer.Deserialize
                <ProductionCompletedIntegrationEvent>(messageJson)
                ?? throw new InvalidOperationException("メッセージを読めません。");

            if (evt.Version != 1)
                throw new NotSupportedException($"未対応の版数: {evt.Version}");

            // 同じイベントの再送は、ここで弾く（冪等性）。
            if (!_processedEventIds.Add(evt.EventId))
            {
                Console.WriteLine(
                    $"出荷システム：処理済みイベントのためスキップ ({evt.EventId})");
                return;
            }

            _shipmentPlans.Add(new ShipmentPlan(
                evt.OrderNo, evt.CompletedQuantity, evt.CompletedAt));
            
        }
    }
}
