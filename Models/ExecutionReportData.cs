namespace Jetfyx.FixGateway.Models
{
    public class ExecutionReportData
    {
        // --- Existing fields (backward compatible with trade_stream consumers) ---
        public string ClOrdID { get; set; } = "";
        public string OrderID { get; set; } = "";
        public string Status { get; set; } = "";
        public decimal AvgPx { get; set; }
        public string Reason { get; set; } = "";
        public DateTime Timestamp { get; set; }

        // --- Conformance: ExecType (Tag 150) ---
        public string ExecType { get; set; } = "";
        public char ExecTypeRaw { get; set; }
        public char OrdStatusRaw { get; set; }

        // --- Conformance: Trade Economics ---
        public string Symbol { get; set; } = "";          // Tag 55
        public string Side { get; set; } = "";             // "Buy" or "Sell"
        public char SideRaw { get; set; }                  // '1' or '2'
        public decimal OrderQty { get; set; }              // Tag 38
        public decimal LastPx { get; set; }                // Tag 31
        public decimal LastQty { get; set; }               // Tag 32
        public decimal CumQty { get; set; }                // Tag 14
        public decimal LeavesQty { get; set; }             // Tag 151

        // --- Conformance: Order Classification ---
        public string OrdType { get; set; } = "";          // Tag 40: "Market", "Limit"
        public char OrdTypeRaw { get; set; }
        public string TimeInForce { get; set; } = "";      // Tag 59: "FOK", "GTC"
        public char TimeInForceRaw { get; set; }

        // --- Conformance: Reject Info ---
        public int OrdRejReason { get; set; } = -1;        // Tag 103: -1 = not present
        public string OrdRejReasonText { get; set; } = "";

        // --- Conformance: IDs ---
        public string ExecID { get; set; } = "";            // Tag 17
        public string OrigClOrdID { get; set; } = "";       // Tag 41 (cancel ERs)
    }
}
