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
        
        // Time in Force: "IOC", "GTC", "FOK"
        public string TimeInForce { get; set; } = "IOC";
        
        // Stop Loss & Take Profit (optional - for bracket orders)
        public decimal StopLoss { get; set; } = 0;
        public decimal TakeProfit { get; set; } = 0;
        
        // For modifying existing orders (Scenario 1)
        public string OrigClOrdID { get; set; } = "";  // Original order ID to modify
        public string RequestType { get; set; } = "New"; // "New", "ModifySLTP", "Cancel"
    }
}