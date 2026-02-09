namespace Jetfyx.FixGateway.Models
{
    public class JetFyxOrderRequest
    {
        // Basic Order Fields
        public string ClOrdID { get; set; } = "";
        public string Symbol { get; set; } = "";
        public string Side { get; set; } = "";       // "Buy" or "Sell"
        public decimal Quantity { get; set; }
        
        // Order Type: "Market", "Limit", "Stop"
        public string OrderType { get; set; } = "Market";
        
        // Price (required for Limit/Stop orders)
        public decimal Price { get; set; } = 0;
        
        // Time in Force: "FOK", "GTC"
        public string TimeInForce { get; set; } = "FOK";
        
        // Tag 1: Account / Taker Login ID (Conformance 6.c)
        // Identifies which trader is placing the order (e.g., "trader_1", "trader_2")
        public string Account { get; set; } = "JETFYX";
        
        // For modifying existing orders
        public string OrigClOrdID { get; set; } = "";  // Original order ID to modify/cancel
        public string RequestType { get; set; } = "New"; // "New" or "Cancel"
    }
}