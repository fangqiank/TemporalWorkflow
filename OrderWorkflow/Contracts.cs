namespace OrderWorkflow;

public record OrderInput(
    string OrderId,
    string CustomerId,
    decimal Amount,
    bool SimulatePaymentDecline = false);

public record InventoryReservation(string ReservationId, string OrderId);

public record PaymentResult(string PaymentId, string OrderId, bool Success);

public record ShipmentResult(string ShipmentId, string OrderId);

public record OrderResult(
    string OrderId,
    string FinalStatus,
    string? ReservationId,
    string? PaymentId,
    string? ShipmentId);
